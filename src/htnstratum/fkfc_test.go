package htnstratum

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HoosatNetwork/HTND/v2/app/appmessage"
	"github.com/HoosatNetwork/HTND/v2/domain/consensus/model/externalapi"
	"github.com/HoosatNetwork/HTND/v2/util"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/pow"
	"go.uber.org/zap"
	"gopkg.in/yaml.v2"
)

// ---- a pretend node -------------------------------------------------------

type fakeNode struct {
	addr      string
	down      atomic.Bool
	unsynced  atomic.Bool
	block     *appmessage.RPCBlock
	mu        sync.Mutex
	submitted int
	notify    func(*appmessage.NewBlockTemplateNotificationMessage)
	templates atomic.Int64
}

func (f *fakeNode) GetInfo() (*appmessage.GetInfoResponseMessage, error) {
	if f.down.Load() {
		return nil, fmt.Errorf("node %s is down", f.addr)
	}
	return &appmessage.GetInfoResponseMessage{IsSynced: !f.unsynced.Load()}, nil
}
func (f *fakeNode) GetBlockTemplate(string, string) (*appmessage.GetBlockTemplateResponseMessage, error) {
	if f.down.Load() {
		return nil, fmt.Errorf("node %s is down", f.addr)
	}
	f.templates.Add(1)
	return &appmessage.GetBlockTemplateResponseMessage{Block: f.block, IsSynced: true}, nil
}
func (f *fakeNode) SubmitBlock(*externalapi.DomainBlock, string) (appmessage.RejectReason, error) {
	f.mu.Lock()
	f.submitted++
	f.mu.Unlock()
	return appmessage.RejectReasonNone, nil
}
func (f *fakeNode) GetBlockDAGInfo() (*appmessage.GetBlockDAGInfoResponseMessage, error) {
	return nil, fmt.Errorf("not in the fake")
}
func (f *fakeNode) EstimateNetworkHashesPerSecond(string, uint32) (*appmessage.EstimateNetworkHashesPerSecondResponseMessage, error) {
	return nil, fmt.Errorf("not in the fake")
}
func (f *fakeNode) GetBalancesByAddresses([]string) (*appmessage.GetBalancesByAddressesResponseMessage, error) {
	return &appmessage.GetBalancesByAddressesResponseMessage{}, nil
}
func (f *fakeNode) RegisterForNewBlockTemplateNotifications(cb func(*appmessage.NewBlockTemplateNotificationMessage)) error {
	f.mu.Lock()
	f.notify = cb
	f.mu.Unlock()
	return nil
}
func (f *fakeNode) Reconnect() error { return nil }
func (f *fakeNode) Close() error     { return nil }

func testBlock(t *testing.T, bits uint32) *appmessage.RPCBlock {
	t.Helper()
	raw, err := os.ReadFile("./example_header.json")
	if err != nil {
		t.Fatal(err)
	}
	block := &appmessage.RPCBlock{}
	if err := json.Unmarshal(raw, &block.Header); err != nil {
		t.Fatal(err)
	}
	block.Header.Version = 5 // HooHash v1.1.0
	block.Header.Bits = bits
	return block
}

// ---- node failover --------------------------------------------------------

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestNodePoolFailoverAndReturn(t *testing.T) {
	nodes := map[string]*fakeNode{"main:1": {addr: "main:1"}, "b1:1": {addr: "b1:1"}, "b2:1": {addr: "b2:1"}}
	dial := func(a string) (nodeClient, error) { return nodes[a], nil }
	p := newNodePool([]string{"main:1", "b1:1", "b2:1"}, dial, zap.NewNop().Sugar())
	p.interval = 10 * time.Millisecond
	var switches atomic.Int64
	p.onSwitch = func(string) { switches.Add(1) }
	p.start()

	waitFor(t, "main node in use", func() bool { return p.activeAddr() == "main:1" })

	nodes["main:1"].down.Store(true)
	waitFor(t, "switch to first backup", func() bool { return p.activeAddr() == "b1:1" })

	nodes["b1:1"].unsynced.Store(true) // an unsynced node is no good either
	waitFor(t, "switch to second backup", func() bool { return p.activeAddr() == "b2:1" })

	nodes["b1:1"].unsynced.Store(false)
	waitFor(t, "return to first backup", func() bool { return p.activeAddr() == "b1:1" })

	nodes["main:1"].down.Store(false)
	waitFor(t, "return to main node", func() bool { return p.activeAddr() == "main:1" })

	// only the node in use may wake the miners
	woke := 0
	p.onNewTemplate = func() { woke++ }
	nodes["b1:1"].notify(nil)
	if woke != 0 {
		t.Fatal("a backup node woke the miners")
	}
	nodes["main:1"].notify(nil)
	if woke != 1 {
		t.Fatal("the node in use did not wake the miners")
	}

	// changing the list at run time
	p.setNodes([]string{"b2:1", "main:1"}, true)
	waitFor(t, "new first node in use", func() bool { return p.activeAddr() == "b2:1" })
	if got := strings.Join(p.addrs(), ","); got != "b2:1,main:1" {
		t.Fatalf("node list is %s", got)
	}
}

func TestNodePoolStaysWhenNothingBetter(t *testing.T) {
	nodes := map[string]*fakeNode{"main:1": {addr: "main:1"}, "b1:1": {addr: "b1:1"}}
	nodes["b1:1"].down.Store(true)
	p := newNodePool([]string{"main:1", "b1:1"}, func(a string) (nodeClient, error) { return nodes[a], nil }, zap.NewNop().Sugar())
	p.interval = 5 * time.Millisecond
	p.start()
	waitFor(t, "main node in use", func() bool { return p.activeAddr() == "main:1" })
	nodes["main:1"].down.Store(true)
	time.Sleep(100 * time.Millisecond)
	if p.activeAddr() != "main:1" {
		t.Fatalf("left the main node for a dead backup: %s", p.activeAddr())
	}
}

// ---- stats maths ----------------------------------------------------------

func TestRollingRateUsesUptimeForYoungWorkers(t *testing.T) {
	var r rolling
	now := time.Unix(1_800_000_000, 0)
	start := now.Add(-10 * time.Minute)
	// 10 minutes at exactly 2 GH/s: 2 GH of work every second
	for s := 0; s < 600; s++ {
		r.add(start.Add(time.Duration(s)*time.Second), 2, shareValid)
	}
	for _, window := range []time.Duration{5 * time.Minute, time.Hour, 24 * time.Hour} {
		got := r.rate(now, window, start)
		if math.Abs(got-2)/2 > 0.03 {
			t.Errorf("%s window: got %.3f GH/s, want 2 (the old code showed %.3f for the hour)", window, got, 2.0*600/3600)
		}
	}
	s := r.sum(now, 24*time.Hour)
	if s.valid != 600 {
		t.Errorf("24 h share count %d, want 600", s.valid)
	}
}

func TestStringifyHashrate(t *testing.T) {
	for ghs, want := range map[float64]string{
		0: "0 H/s", 1e-9 * 950: "950.00 H/s", 0.0183: "18.30 MH/s", 1.5: "1.50 GH/s", 2500: "2.50 TH/s", 3.2e6: "3.20 PH/s",
	} {
		if got := stringifyHashrate(ghs); got != want {
			t.Errorf("stringifyHashrate(%g) = %q, want %q", ghs, got, want)
		}
	}
}

func TestTuneDecision(t *testing.T) {
	const spm = 20.0
	perShare := DiffToHash(1) // GH of work per share at difficulty 1
	// a rig that does `ghs` at difficulty `diff` for `secs`
	run := func(diff, ghs float64, secs int) (int, float64) {
		work := ghs * float64(secs)
		shares := int(work / (diff * perShare))
		return shares, float64(shares) * diff * perShare
	}

	// 300 MH/s rig on difficulty 0.0001: ~700 shares a second, must be raised at once
	shares, work := run(0.0001, 0.3, 6)
	next := tuneDecision(0.0001, 6*time.Second, shares, work, spm)
	ideal := 0.3 * 60 / spm / perShare
	if math.Abs(next-ideal)/ideal > 0.1 {
		t.Errorf("flood: got difficulty %g, want about %g", next, ideal)
	}

	// already right: leave it alone
	shares, work = run(ideal, 0.3, 300)
	if next := tuneDecision(ideal, 300*time.Second, shares, work, spm); next != 0 {
		t.Errorf("steady rig was retuned to %g", next)
	}

	// too few shares to judge yet
	if next := tuneDecision(1, 20*time.Second, 2, 2*perShare, spm); next != 0 {
		t.Errorf("retuned after 20 s and 2 shares: %g", next)
	}

	// nothing for two minutes: ease off
	if next := tuneDecision(1, 2*time.Minute, 0, 0, spm); next != 0.25 {
		t.Errorf("silent miner: got %g, want 0.25", next)
	}

	// a CPU miner (1.75 MH/s) on a rig-sized difficulty converges within a few rounds
	diff := 0.02
	for round := 0; round < 12; round++ {
		shares, work = run(diff, 0.00175, 120)
		if n := tuneDecision(diff, 120*time.Second, shares, work, spm); n > 0 {
			diff = n
		}
	}
	idealCPU := 0.00175 * 60 / spm / perShare
	if diff < idealCPU/1.6 || diff > idealCPU*1.6 {
		t.Errorf("CPU miner settled at %g, want about %g", diff, idealCPU)
	}
}

func TestConfigRoundTrip(t *testing.T) {
	cfg := DefaultConfig()
	cfg.BackupNodes = []string{"10.0.0.2:42420", "10.0.0.3:42420"}
	cfg.SharesPerMin = 33
	cfg.GbtCacheTTL = 190 * time.Millisecond
	cfg.PromPort = ":2114"
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("stratum_port: :1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	s := NewSettings(cfg, path)
	s.Update(func(c *BridgeConfig) { c.MinShareDiff = 0.5 })
	if !s.Unsaved() {
		t.Fatal("change not flagged as unsaved")
	}
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	var back BridgeConfig
	if err := yaml.Unmarshal(raw, &back); err != nil {
		t.Fatalf("saved config does not parse: %v\n%s", err, raw)
	}
	want := s.Get()
	if fmt.Sprintf("%+v", back) != fmt.Sprintf("%+v", want) {
		t.Fatalf("round trip changed the settings:\n got %+v\nwant %+v", back, want)
	}
	if bak, err := os.ReadFile(path + ".bak"); err != nil || string(bak) != "stratum_port: :1\n" {
		t.Fatalf("the previous config was not kept as .bak: %v", err)
	}
}

// ---- the whole bridge, with a pretend miner --------------------------------

type testMiner struct {
	t      *testing.T
	conn   net.Conn
	rd     *bufio.Reader
	mu     sync.Mutex
	diff   float64
	jobs   []string
	nextID int
}

func dialMiner(t *testing.T, port string, login string) *testMiner {
	t.Helper()
	var conn net.Conn
	var err error
	for i := 0; i < 100; i++ {
		conn, err = net.Dial("tcp", "127.0.0.1"+port)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	m := &testMiner{t: t, conn: conn, rd: bufio.NewReader(conn), nextID: 10}
	m.send(`{"id":1,"method":"mining.subscribe","params":["test-miner/1.0"]}` + "\n")
	m.send(`{"id":2,"method":"mining.authorize","params":["` + login + `","x"]}` + "\n")
	return m
}

func (m *testMiner) send(s string) {
	if _, err := m.conn.Write([]byte(s)); err != nil {
		m.t.Fatalf("miner write: %v", err)
	}
}

type minerMsg struct {
	Id     any    `json:"id"`
	Method string `json:"method"`
	Params []any  `json:"params"`
	Result any    `json:"result"`
	Error  []any  `json:"error"`
}

// read returns the next message, handling difficulty and job messages itself.
func (m *testMiner) read() minerMsg {
	m.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	raw, err := m.rd.ReadString('\n')
	if err != nil {
		m.t.Fatalf("miner read: %v", err)
	}
	var msg minerMsg
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		m.t.Fatalf("bad message from bridge: %s", raw)
	}
	switch msg.Method {
	case "mining.set_difficulty":
		m.diff = msg.Params[0].(float64)
	case "mining.notify":
		m.jobs = append(m.jobs, msg.Params[0].(string))
	}
	return msg
}

// waitJob reads until a job has arrived.
func (m *testMiner) waitJob() string {
	for len(m.jobs) == 0 {
		m.read()
	}
	return m.jobs[len(m.jobs)-1]
}

// submit sends a share (in two pieces if split is set) and returns the bridge's answer.
func (m *testMiner) submit(job string, nonce uint64, hash string, split bool) minerMsg {
	m.nextID++
	id := m.nextID
	line := fmt.Sprintf(`{"id":%d,"method":"mining.submit","params":["w","%s","%016x","%s"]}`+"\n", id, job, nonce, hash)
	if split {
		m.send(line[:40])
		time.Sleep(30 * time.Millisecond)
		m.send(line[40:])
	} else {
		m.send(line)
	}
	for {
		msg := m.read()
		if f, ok := msg.Id.(float64); ok && int(f) == id && msg.Method == "" {
			return msg
		}
	}
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return fmt.Sprintf(":%d", l.Addr().(*net.TCPAddr).Port)
}

func TestBridgeEndToEnd(t *testing.T) {
	// network target 2^240; share difficulty chosen so about 1 share in 16 is a block
	const netBits = 0x1f010000
	shareDiff := TargetToDiff(netTargetPtr(netBits)) / 16
	block := testBlock(t, netBits)
	node := &fakeNode{addr: "fake:1", block: block}

	cfg := DefaultConfig()
	cfg.StratumPort = freePort(t)
	cfg.MinShareDiff = shareDiff
	cfg.AutoTune = false
	cfg.PrintStats = false
	cfg.TUI = false

	var bridge *Bridge
	ready := make(chan struct{})
	testBridgeHook = func(b *Bridge) { bridge = b; close(ready) }
	defer func() { testBridgeHook = nil }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go listenAndServe(ctx, cfg, "", func(string) (nodeClient, error) { return node, nil })
	<-ready
	var blockEvents atomic.Int64
	go func() {
		for range bridge.blockCh {
			blockEvents.Add(1)
		}
	}()

	addr, err := util.NewAddressPublicKey(make([]byte, 32), util.Bech32PrefixHoosat)
	if err != nil {
		t.Fatal(err)
	}
	m := dialMiner(t, cfg.StratumPort, addr.String()+".rig1")
	job := m.waitJob()
	if math.Abs(m.diff-shareDiff)/shareDiff > 1e-9 {
		t.Fatalf("miner was sent difficulty %g, want %g", m.diff, shareDiff)
	}

	// mine for real with the bridge's own HooHash
	domain, err := appmessage.RPCBlockToDomainBlock(block, new(externalapi.DomainHash).String())
	if err != nil {
		t.Fatal(err)
	}
	shareTarget := DiffToTarget(shareDiff)
	netTarget := CalculateTarget(netBits)
	type found struct {
		nonce uint64
		hash  string
	}
	var hashes, accepted, blocks int
	var first found
	start := time.Now()
	for nonce := uint64(1); accepted < 150 && time.Since(start) < 90*time.Second; nonce++ {
		h := domain.Header.ToMutable()
		h.SetNonce(nonce)
		val, hash := pow.NewState(h).CalculateProofOfWorkValue()
		hashes++
		if val.Cmp(shareTarget) > 0 {
			continue
		}
		if len(m.jobs) > 0 {
			job = m.jobs[len(m.jobs)-1]
		}
		reply := m.submit(job, nonce, hash.String(), accepted == 3)
		if reply.Result != true {
			t.Fatalf("share %d refused: %v", accepted, reply.Error)
		}
		if accepted == 0 {
			first = found{nonce, hash.String()}
			// sending it again must be refused, not credited twice
			again := m.submit(job, nonce, hash.String(), false)
			if again.Result == true || len(again.Error) == 0 || again.Error[0].(float64) != 22 {
				t.Fatalf("duplicate share was not refused as a duplicate: %+v", again)
			}
		}
		accepted++
		if val.Cmp(&netTarget) <= 0 {
			blocks++
			// a block uses up its job; wait for the fresh one like a real miner would
			for before := len(m.jobs); len(m.jobs) == before; {
				m.read()
			}
		}
	}
	elapsed := time.Since(start)
	_ = first
	if accepted < 150 {
		t.Fatalf("only %d shares in %s (%d hashes)", accepted, elapsed, hashes)
	}

	// a share with a wrong hash is invalid
	bad := m.submit(job, 12345, strings.Repeat("ab", 32), false)
	if bad.Result == true {
		t.Fatal("share with a wrong hash was accepted")
	}

	snap := bridge.shares.snapshot()
	if len(snap.Rows) != 1 || snap.Rows[0].Name != "rig1" {
		t.Fatalf("unexpected rows: %+v", snap.Rows)
	}
	row := snap.Rows[0]
	if row.Accepted != int64(accepted) || row.Invalid != 2 || row.Stale != 0 {
		t.Errorf("counts acc/stale/inv = %d/%d/%d, want %d/0/2", row.Accepted, row.Stale, row.Invalid, accepted)
	}

	// THE point of the exercise: the bridge's figure against what the miner really did
	trueRate := float64(hashes) / elapsed.Seconds()
	bridgeWork := bridge.shares.overall.SharesDiff.Load() * 1e9
	bridgeRate := bridgeWork / elapsed.Seconds()
	t.Logf("miner really hashed %.0f H/s; bridge credits %.0f H/s (%.1f%%) from %d shares",
		trueRate, bridgeRate, 100*bridgeRate/trueRate, accepted)
	if ratio := bridgeRate / trueRate; ratio < 0.75 || ratio > 1.25 {
		t.Errorf("bridge hashrate is %.0f%% of the miner's real hashrate", ratio*100)
	}
	for _, col := range []float64{row.Rate5m, row.Rate1h, row.Rate24h} {
		if ratio := col * 1e9 / trueRate; ratio < 0.7 || ratio > 1.3 {
			t.Errorf("a hashrate column shows %.0f%% of the real rate (5m/1h/24h = %.0f/%.0f/%.0f H/s)",
				ratio*100, row.Rate5m*1e9, row.Rate1h*1e9, row.Rate24h*1e9)
			break
		}
	}

	// blocks: counted only for real blocks, each one sent to the node and announced
	node.mu.Lock()
	submitted := node.submitted
	node.mu.Unlock()
	if blocks == 0 {
		t.Fatal("test found no block; the block path was not exercised")
	}
	if submitted != blocks || row.Blocks != int64(blocks) {
		t.Errorf("found %d blocks; node received %d, stats show %d (upstream counted every share: %d)",
			blocks, submitted, row.Blocks, accepted)
	}
	waitFor(t, "block events", func() bool { return blockEvents.Load() == int64(blocks) })

	// identical work is not sent again and again
	jobsBefore := len(m.jobs)
	deadline := time.Now().Add(700 * time.Millisecond)
	m.conn.SetReadDeadline(deadline)
	for time.Now().Before(deadline) {
		raw, err := m.rd.ReadString('\n')
		if err != nil {
			break
		}
		if strings.Contains(raw, "mining.notify") {
			jobsBefore++
		}
	}
	if extra := jobsBefore - len(m.jobs); extra > 1 {
		t.Errorf("%d jobs for unchanged work in 0.7 s; expected at most the 2 s refresh", extra)
	}

	// live setting change reaches the miner
	bridge.Settings.Update(func(c *BridgeConfig) { c.MinShareDiff = shareDiff * 2 })
	m.conn.SetReadDeadline(time.Time{})
	waitFor(t, "new difficulty after a settings change", func() bool {
		m.read()
		return math.Abs(m.diff-shareDiff*2)/shareDiff < 1e-9
	})
}

// ---- the text interface ---------------------------------------------------

func testUIBridge(t *testing.T) *Bridge {
	node := &fakeNode{addr: "10.0.0.10:42420"}
	backup := &fakeNode{addr: "10.0.0.11:42420"}
	backup.down.Store(true)
	cfg := DefaultConfig()
	cfg.RPCServer = node.addr
	cfg.BackupNodes = []string{backup.addr}
	settings := NewSettings(cfg, filepath.Join(t.TempDir(), "config.yaml"))
	api, err := NewHoosatAPI(settings, zap.NewNop().Sugar(), func(a string) (nodeClient, error) {
		if a == node.addr {
			return node, nil
		}
		return backup, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	api.nodes.interval = 10 * time.Millisecond
	api.nodes.start()
	waitFor(t, "node", func() bool { return api.IsSynced() })
	sh := newShareHandler(api.nodes, true, func() {}, false)
	sh.settings = settings
	sh.setSoloDiff(2873.11)
	sh.netHashrate = func() float64 { return 61.7e9 }
	b := &Bridge{Settings: settings, api: api, shares: sh, logs: newLogRing(100), started: time.Now().Add(-3*time.Hour - 12*time.Minute), blockCh: make(chan BlockEvent, 1)}

	now := time.Now()
	add := func(name, miner string, ghs, diff float64, conns int, stalePct int) {
		st := &WorkStats{WorkerName: name, MinerApp: miner, StartTime: now.Add(-2 * time.Hour), conns: conns}
		st.Diff.Store(diff)
		st.LastShare.Store(now.UnixNano())
		for s := 7200; s > 0; s -= 3 {
			kind := shareValid
			if (s/3)%100 < stalePct {
				kind = shareStale
			}
			st.roll.add(now.Add(-time.Duration(s)*time.Second), ghs*3, kind)
		}
		sh.stats[name] = st
	}
	add("rig-6700xt", "FKFC-Miner/0.7.5", 0.1766, 0.012, 1, 3)
	add("rig-6900xt", "FKFC-Miner/0.7.5", 0.2511, 0.018, 1, 2)
	add("rig-6800xt", "FKFC-Miner/0.7.5", 0.3893, 0.027, 1, 2)
	add("cpu-box", "hoo_cpu/1.2.2", 0.00175, 0.00012, 1, 4)
	add("devfee-rig-6700xt", "FKFC-Miner/0.7.5", 0.00177, 0.00012, 3, 3)
	b.logs.Write([]byte("21:14:02 info miner connected: rig-6900xt (10.0.0.50, FKFC-Miner/0.7.5)\n21:15:40 info block found {\"bluescore\": 123456789}\n"))
	return b
}

func TestTUIRender(t *testing.T) {
	b := testUIBridge(t)
	ui := &tui{b: b}
	now := time.Now()
	dump := os.Getenv("FKFC_TUI_DUMP")
	var all []string
	show := func(title string, w, h int) []string {
		lines := ui.render(w, h, now)
		if len(lines) != h {
			t.Errorf("%s: %d lines for a %d-line screen", title, len(lines), h)
		}
		for i, l := range lines {
			if len(l) != w {
				t.Errorf("%s: line %d is %d wide, want %d: %q", title, i, len(l), w, l)
			}
		}
		all = append(all, "=== "+title, strings.Join(lines, "\n"))
		return lines
	}

	main := strings.Join(show("main 120x30", 120, 30), "\n")
	for _, want := range []string{"rig-6800xt", "389.30 MH/s", "devfee-rig-6700xt (x3)", "total (5)", "main, synced", "1 down", "blocks a day"} {
		if !strings.Contains(main, want) {
			t.Errorf("main screen lacks %q", want)
		}
	}
	show("main 80x24", 80, 24)

	// settings: move to shares per minute and change it by typing
	ui.handleKey(keyRune, 's')
	ui.handleKey(keyDown, 0)
	ui.handleKey(keyEnter, 0)
	show("settings, editing", 120, 30)
	for range 5 {
		ui.handleKey(keyBackspace, 0)
	}
	for _, r := range "45" {
		ui.handleKey(keyRune, r)
	}
	ui.handleKey(keyEnter, 0)
	if got := b.Settings.Get().SharesPerMin; got != 45 {
		t.Errorf("typed 45 shares per minute, settings say %d", got)
	}
	ui.handleKey(keyUp, 0)
	ui.handleKey(keyEnter, 0) // toggle auto-tune off
	if b.Settings.Get().autoTune() {
		t.Error("auto-tune did not switch off")
	}
	ui.handleKey(keyRune, 'w')
	if b.Settings.Unsaved() {
		t.Error("W did not save")
	}
	if raw, err := os.ReadFile(b.Settings.Path()); err != nil || !strings.Contains(string(raw), "shares_per_min: 45") {
		t.Errorf("saved config lacks the change: %v", err)
	}
	show("settings", 120, 30)
	ui.handleKey(keyEsc, 0)

	// backup nodes typed in the settings reach the node pool
	b.Settings.Update(func(c *BridgeConfig) { c.BackupNodes = []string{"10.9.9.9:42420", "10.9.9.8:42420"} })
	if got := strings.Join(b.api.nodes.addrs(), ","); got != "10.0.0.10:42420,10.9.9.9:42420,10.9.9.8:42420" {
		t.Errorf("node pool has %s", got)
	}

	// the owl
	for _, art := range [][]string{owlDown, owlMid, owlUp} {
		for i, l := range art {
			if len(l) != 25 {
				t.Errorf("owl art line %d is %d wide, want 25: %q", i, len(l), l)
			}
		}
	}
	ui.handleKey(keyRune, 'o')
	for f := 0; f < 16; f++ {
		for i, l := range owlFrame(f, BlockEvent{Worker: "rig-6800xt", BlueScore: 123456789, Hash: strings.Repeat("ab", 32)}, 3) {
			if got := len(l.fit(owlBoxWidth, false)); got != owlBoxWidth {
				t.Fatalf("owl frame %d line %d is %d wide", f, i, got)
			}
			n := 0
			for _, sg := range l {
				n += len(sg.s)
			}
			if n != owlBoxWidth {
				t.Fatalf("owl frame %d line %d holds %d columns, want %d", f, i, n, owlBoxWidth)
			}
		}
	}
	ui.owlEvent = BlockEvent{Worker: "rig-6800xt", BlueScore: 123456789, Hash: strings.Repeat("ab", 32)}
	for _, f := range []int{0, 2, 9} {
		ui.owlStart = now.Add(-time.Duration(f) * time.Second / owlFPS)
		show(fmt.Sprintf("owl frame %d", f), 120, 30)
	}
	ui.owlStart = time.Time{}

	// quit needs a yes
	if ui.handleKey(keyRune, 'q') {
		t.Error("Q quit without asking")
	}
	if ui.handleKey(keyRune, 'n') {
		t.Error("N quit")
	}
	ui.handleKey(keyRune, 'q')
	if !ui.handleKey(keyRune, 'y') {
		t.Error("Q then Y did not quit")
	}

	if dump != "" {
		os.WriteFile(dump, []byte(strings.Join(all, "\n")+"\n"), 0644)
	}
}

func TestParseKeys(t *testing.T) {
	var got []string
	parseKeys([]byte("s\x1b[A\x1b[B\r\x7fq\x1b\x03\x1b[5~x"), func(k key, r rune) {
		got = append(got, fmt.Sprintf("%d:%c", k, r+'0'*0))
	})
	want := []key{keyRune, keyUp, keyDown, keyEnter, keyBackspace, keyRune, keyEsc, keyCtrlC, keyPgUp, keyRune}
	if len(got) != len(want) {
		t.Fatalf("got %d keys %v, want %d", len(got), got, len(want))
	}
	for i, w := range want {
		if !strings.HasPrefix(got[i], fmt.Sprintf("%d:", w)) {
			t.Errorf("key %d = %s, want kind %d", i, got[i], w)
		}
	}
}

func netTargetPtr(bits uint64) *big.Int {
	v := CalculateTarget(bits)
	return &v
}
