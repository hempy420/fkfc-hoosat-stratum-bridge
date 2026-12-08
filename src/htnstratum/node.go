package htnstratum

import (
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/HTND/v2/app/appmessage"
	"github.com/HoosatNetwork/HTND/v2/domain/consensus/model/externalapi"
	"github.com/HoosatNetwork/HTND/v2/infrastructure/network/rpcclient"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// nodeClient is the part of the HTND RPC client the bridge mines with.
type nodeClient interface {
	GetInfo() (*appmessage.GetInfoResponseMessage, error)
	GetBlockTemplate(miningAddress, extraData string) (*appmessage.GetBlockTemplateResponseMessage, error)
	SubmitBlock(block *externalapi.DomainBlock, powHash string) (appmessage.RejectReason, error)
	GetBlockDAGInfo() (*appmessage.GetBlockDAGInfoResponseMessage, error)
	EstimateNetworkHashesPerSecond(startHash string, windowSize uint32) (*appmessage.EstimateNetworkHashesPerSecondResponseMessage, error)
	GetBalancesByAddresses(addresses []string) (*appmessage.GetBalancesByAddressesResponseMessage, error)
	RegisterForNewBlockTemplateNotifications(onNewBlockTemplate func(notification *appmessage.NewBlockTemplateNotificationMessage)) error
	Reconnect() error
	Close() error
}

var errNoNode = errors.New("no hoosat node is connected")

const (
	nodeProbeInterval = 5 * time.Second
	nodeCallTimeout   = 10 * time.Second
	// checks a higher-priority node must pass in a row before the bridge moves back to it
	nodeReturnChecks = 3
	// failed checks in a row before the bridge leaves the node it is using
	nodeFailChecks = 2
)

func dialHoosatNode(address string) (nodeClient, error) {
	c, err := rpcclient.NewRPCClient(address)
	if err != nil {
		return nil, err
	}
	c.SetTimeout(nodeCallTimeout)
	return c, nil
}

type nodeEntry struct {
	addr      string
	client    nodeClient
	connected bool
	synced    bool
	fails     int // failed or unsynced checks in a row
	good      int // synced checks in a row
	lastErr   string
	latency   time.Duration
	stop      chan struct{}
}

// NodeStatus is one row of the node list shown to the user.
type NodeStatus struct {
	Addr      string
	Active    bool
	Connected bool
	Synced    bool
	Err       string
	Latency   time.Duration
}

// nodePool keeps a connection to every configured node, mines on the first
// healthy one in the list and moves down the list when that one fails - like
// the backup pool list of a miner. It moves back up once a node higher in the
// list has been healthy for a few checks.
type nodePool struct {
	mu       sync.RWMutex
	nodes    []*nodeEntry
	active   *nodeEntry
	dial     func(string) (nodeClient, error)
	interval time.Duration
	logger   *zap.SugaredLogger
	switches int

	onNewTemplate func()        // the active node announced a new block template
	onSwitch      func(string)  // the active node changed
	onSynced      func(bool)    // sync state of the active node, after every check
	probed        chan struct{} // receives after every probe (tests, start-up wait)
}

func newNodePool(addrs []string, dial func(string) (nodeClient, error), logger *zap.SugaredLogger) *nodePool {
	p := &nodePool{dial: dial, interval: nodeProbeInterval, logger: logger, probed: make(chan struct{}, 1)}
	p.setNodes(addrs, false)
	return p
}

func cleanNodeList(addrs []string) []string {
	out := []string{}
	seen := map[string]bool{}
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" || seen[a] {
			continue
		}
		seen[a] = true
		out = append(out, a)
	}
	return out
}

// setNodes replaces the node list, keeping the connections of nodes that stay.
func (p *nodePool) setNodes(addrs []string, start bool) {
	addrs = cleanNodeList(addrs)
	p.mu.Lock()
	old := map[string]*nodeEntry{}
	for _, n := range p.nodes {
		old[n.addr] = n
	}
	var fresh []*nodeEntry
	p.nodes = nil
	for _, a := range addrs {
		if n, ok := old[a]; ok {
			p.nodes = append(p.nodes, n)
			delete(old, a)
			continue
		}
		n := &nodeEntry{addr: a, stop: make(chan struct{})}
		p.nodes = append(p.nodes, n)
		fresh = append(fresh, n)
	}
	var removed []*nodeEntry
	for _, n := range old {
		removed = append(removed, n)
		if p.active == n {
			p.active = nil
		}
	}
	p.evaluateLocked()
	p.mu.Unlock()

	for _, n := range removed {
		close(n.stop)
		p.mu.Lock()
		c := n.client
		n.client = nil
		p.mu.Unlock()
		if c != nil {
			go c.Close()
		}
	}
	if start {
		for _, n := range fresh {
			go p.probeLoop(n)
		}
	}
}

func (p *nodePool) start() {
	p.mu.RLock()
	nodes := append([]*nodeEntry(nil), p.nodes...)
	p.mu.RUnlock()
	for _, n := range nodes {
		go p.probeLoop(n)
	}
}

func (p *nodePool) probeLoop(n *nodeEntry) {
	for {
		p.probe(n)
		select {
		case p.probed <- struct{}{}:
		default:
		}
		select {
		case <-n.stop:
			return
		case <-time.After(p.interval):
		}
	}
}

func (p *nodePool) probe(n *nodeEntry) {
	p.mu.RLock()
	client := n.client
	fails := n.fails
	p.mu.RUnlock()

	if client == nil {
		c, err := p.dial(n.addr)
		if err != nil {
			p.record(n, false, false, 0, err)
			return
		}
		// Every node is registered; only the one in use may wake the miners.
		regErr := c.RegisterForNewBlockTemplateNotifications(func(_ *appmessage.NewBlockTemplateNotificationMessage) {
			p.mu.RLock()
			isActive := p.active == n
			cb := p.onNewTemplate
			p.mu.RUnlock()
			if isActive && cb != nil {
				cb()
			}
		})
		if regErr != nil {
			p.logger.Warn("failed to register for block notifications on ", n.addr, ": ", regErr)
		}
		p.mu.Lock()
		select {
		case <-n.stop: // removed from the list while dialling
			p.mu.Unlock()
			c.Close()
			return
		default:
		}
		n.client = c
		p.mu.Unlock()
		client = c
	} else if fails > 0 && fails%6 == 0 {
		// still failing after half a minute: force a new connection. This blocks
		// until the node answers again, which only holds up this node's own loop.
		if err := client.Reconnect(); err != nil {
			p.record(n, false, false, 0, err)
			return
		}
	}

	t0 := time.Now()
	info, err := client.GetInfo()
	if err != nil {
		p.record(n, false, false, 0, err)
		return
	}
	p.record(n, true, info.IsSynced, time.Since(t0), nil)
}

func (p *nodePool) record(n *nodeEntry, connected, synced bool, latency time.Duration, err error) {
	p.mu.Lock()
	n.connected = connected
	n.synced = synced
	n.latency = latency
	if err != nil {
		n.lastErr = err.Error()
	} else {
		n.lastErr = ""
	}
	if connected && synced {
		n.good++
		n.fails = 0
	} else {
		n.good = 0
		n.fails++
	}
	switched := p.evaluateLocked()
	active := p.active
	isSynced := active != nil && active.connected && active.synced
	onSynced, onSwitch := p.onSynced, p.onSwitch
	addr := ""
	if active != nil {
		addr = active.addr
	}
	p.mu.Unlock()

	if onSynced != nil {
		onSynced(isSynced)
	}
	if switched && onSwitch != nil {
		onSwitch(addr)
	}
}

// evaluateLocked picks the node to mine on. It returns true when that changed.
func (p *nodePool) evaluateLocked() bool {
	cur := p.active
	leave := cur == nil || cur.fails >= nodeFailChecks
	var pick *nodeEntry
	beforeCur := cur != nil
	for _, n := range p.nodes {
		if n == cur {
			beforeCur = false
			continue
		}
		if !n.connected || !n.synced {
			continue
		}
		if leave || (beforeCur && n.good >= nodeReturnChecks) {
			pick = n
			break
		}
	}
	if pick == nil && cur == nil {
		// nothing synced yet: at least talk to a node that answers
		for _, n := range p.nodes {
			if n.connected {
				pick = n
				break
			}
		}
	}
	if pick == nil || pick == cur {
		return false
	}
	p.active = pick
	p.switches++
	if p.logger != nil {
		if cur == nil {
			p.logger.Info("using hoosat node ", pick.addr)
		} else {
			p.logger.Warn("switching hoosat node: ", cur.addr, " -> ", pick.addr)
		}
	}
	return true
}

func (p *nodePool) client() (nodeClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.active == nil || p.active.client == nil {
		return nil, errNoNode
	}
	return p.active.client, nil
}

// raw returns the full HTND client of the node in use, for calls outside nodeClient.
func (p *nodePool) raw() (*rpcclient.RPCClient, error) {
	c, err := p.client()
	if err != nil {
		return nil, err
	}
	r, ok := c.(*rpcclient.RPCClient)
	if !ok {
		return nil, errNoNode
	}
	return r, nil
}

func (p *nodePool) activeAddr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.active == nil {
		return ""
	}
	return p.active.addr
}

func (p *nodePool) status() []NodeStatus {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]NodeStatus, 0, len(p.nodes))
	for _, n := range p.nodes {
		out = append(out, NodeStatus{
			Addr: n.addr, Active: n == p.active, Connected: n.connected,
			Synced: n.synced, Err: n.lastErr, Latency: n.latency,
		})
	}
	return out
}

func (p *nodePool) addrs() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]string, 0, len(p.nodes))
	for _, n := range p.nodes {
		out = append(out, n.addr)
	}
	return out
}
