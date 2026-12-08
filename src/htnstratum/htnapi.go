package htnstratum

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HoosatNetwork/HTND/v2/app/appmessage"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/gostratum"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// gbtCacheEntry holds a cached GetBlockTemplate response and the time it was fetched.
type gbtCacheEntry struct {
	template  *appmessage.GetBlockTemplateResponseMessage
	fetchedAt time.Time
}

type HtnApi struct {
	address       string
	blockWaitTime time.Duration
	logger        *zap.SugaredLogger
	nodes         *nodePool
	settings      *Settings

	// synced is the sync state of the node in use, updated by the node pool.
	synced atomic.Bool

	// GBT response cache (per payout address)
	gbtCache    map[string]*gbtCacheEntry
	gbtCacheTTL time.Duration
	gbtCacheMu  sync.Mutex

	// Stats
	gbtCacheHits   uint64
	gbtCacheMisses uint64

	// DO NOT LET GBT RACE!!!
	nodeCallMu sync.Mutex

	// latest network figures, for the stats display
	netHashrate atomic.Uint64
	netDiff     atomic.Uint64 // math.Float64bits

	wake chan struct{} // new template, node switch or sync change: send work now
}

func NewHoosatAPI(settings *Settings, logger *zap.SugaredLogger, dial func(string) (nodeClient, error)) (*HtnApi, error) {
	cfg := settings.Get()
	if dial == nil {
		dial = dialHoosatNode
	}
	api := &HtnApi{
		address:       cfg.RPCServer,
		blockWaitTime: cfg.BlockWaitTime,
		logger:        logger.With(zap.String("component", "hoosatapi")),
		settings:      settings,
		gbtCache:      make(map[string]*gbtCacheEntry),
		gbtCacheTTL:   cfg.GbtCacheTTL,
		wake:          make(chan struct{}, 1),
	}
	api.nodes = newNodePool(cfg.nodeList(), dial, api.logger)
	api.nodes.onNewTemplate = func() {
		// A new block template exists: a cached template would hand miners stale parents.
		api.invalidateGBTCache()
		api.wakeUp()
	}
	api.nodes.onSwitch = func(string) {
		api.invalidateGBTCache()
		api.wakeUp()
	}
	api.nodes.onSynced = func(s bool) {
		if api.synced.Swap(s) != s && s {
			api.wakeUp() // node just became synced; nudge a fresh job out immediately
		}
	}
	settings.OnChange(func(old, now BridgeConfig) {
		api.gbtCacheMu.Lock()
		api.gbtCacheTTL = now.GbtCacheTTL
		clear(api.gbtCache)
		api.gbtCacheMu.Unlock()
		if strings.Join(old.nodeList(), ",") != strings.Join(now.nodeList(), ",") {
			api.nodes.setNodes(now.nodeList(), true)
		}
	})
	return api, nil
}

func (htnApi *HtnApi) wakeUp() {
	// Buffer + non-blocking send so notification callbacks never block.
	select {
	case htnApi.wake <- struct{}{}:
	default:
	}
}

func (htnApi *HtnApi) cacheTTL() time.Duration {
	htnApi.gbtCacheMu.Lock()
	defer htnApi.gbtCacheMu.Unlock()
	return htnApi.gbtCacheTTL
}

type rewardsNode interface {
	GetBlock(hash string, includeTransactions bool) (*appmessage.GetBlockResponseMessage, error)
	GetVirtualSelectedParentChainFromBlock(startHash string, includeAcceptedTransactionIDs bool) (*appmessage.GetVirtualSelectedParentChainFromBlockResponseMessage, error)
	GetBlockDAGInfo() (*appmessage.GetBlockDAGInfoResponseMessage, error)
}

type noRewardsNode struct{}

func (noRewardsNode) GetBlock(string, bool) (*appmessage.GetBlockResponseMessage, error) {
	return nil, errNoNode
}
func (noRewardsNode) GetVirtualSelectedParentChainFromBlock(string, bool) (*appmessage.GetVirtualSelectedParentChainFromBlockResponseMessage, error) {
	return nil, errNoNode
}
func (noRewardsNode) GetBlockDAGInfo() (*appmessage.GetBlockDAGInfoResponseMessage, error) {
	return nil, errNoNode
}

// rawNode gives the rewards pages the node in use.
func (htnApi *HtnApi) rawNode() rewardsNode {
	if htnApi.nodes == nil {
		return noRewardsNode{}
	}
	r, err := htnApi.nodes.raw()
	if err != nil {
		return noRewardsNode{}
	}
	return r
}

func (htnApi *HtnApi) Start(ctx context.Context, blockCb func()) {
	htnApi.nodes.start()
	go htnApi.startBlockTemplateListener(ctx, blockCb)
	go htnApi.startStatsThread(ctx)
	go htnApi.startCacheCleanupThread(ctx)
}

func (htnApi *HtnApi) IsSynced() bool {
	return htnApi.synced.Load()
}

func (htnApi *HtnApi) startStatsThread(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	first := time.After(8 * time.Second)
	for {
		select {
		case <-ctx.Done():
			htnApi.logger.Warn("context cancelled, stopping stats thread")
			return
		case <-first:
		case <-ticker.C:
		}
		node, err := htnApi.nodes.client()
		if err != nil {
			continue
		}
		dagResponse, err := node.GetBlockDAGInfo()
		if err != nil || len(dagResponse.TipHashes) == 0 {
			htnApi.logger.Warn("failed to get network hashrate from hoosat, prom stats will be out of date", zap.Error(err))
			continue
		}
		response, err := node.EstimateNetworkHashesPerSecond(dagResponse.TipHashes[0], 1000)
		if err != nil {
			htnApi.logger.Warn("failed to get network hashrate from hoosat, prom stats will be out of date", zap.Error(err))
			continue
		}
		htnApi.netHashrate.Store(response.NetworkHashesPerSecond)
		RecordNetworkStats(response.NetworkHashesPerSecond, dagResponse.BlockCount, dagResponse.Difficulty)
	}
}

// startCacheCleanupThread periodically evicts expired GBT cache entries so
// the cache map does not grow unbounded when many distinct payout addresses
// are seen over time.
func (htnApi *HtnApi) startCacheCleanupThread(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			htnApi.gbtCacheMu.Lock()
			for addr, entry := range htnApi.gbtCache {
				if time.Since(entry.fetchedAt) >= htnApi.gbtCacheTTL {
					delete(htnApi.gbtCache, addr)
				}
			}
			htnApi.gbtCacheMu.Unlock()
		}
	}
}

func (htnApi *HtnApi) invalidateGBTCache() {
	htnApi.gbtCacheMu.Lock()
	clear(htnApi.gbtCache)
	htnApi.gbtCacheMu.Unlock()
}

func (htnApi *HtnApi) startBlockTemplateListener(ctx context.Context, blockReadyCb func()) {
	wait := htnApi.settings.Get().BlockWaitTime
	blockTicker := time.NewTicker(wait)
	defer blockTicker.Stop()
	lastNotSyncedLog := time.Now().Add(-time.Hour)

	for {
		fromNode := false
		select {
		case <-ctx.Done():
			htnApi.logger.Warn("context cancelled, stopping block update listener")
			return
		case <-htnApi.wake:
			fromNode = true
		case <-blockTicker.C: // timeout, manually check for new blocks
		}
		cfg := htnApi.settings.Get()
		if cfg.BlockWaitTime != wait {
			wait = cfg.BlockWaitTime
			blockTicker.Reset(wait)
		}
		if cfg.MineWhenNotSynced || htnApi.IsSynced() {
			blockReadyCb()
			if fromNode {
				blockTicker.Reset(wait)
			}
			continue
		}
		if time.Since(lastNotSyncedLog) > 30*time.Second {
			if htnApi.nodes.activeAddr() == "" {
				htnApi.logger.Warn("no hoosat node is reachable; mining is paused")
			} else {
				htnApi.logger.Warn("HTN is not synced; mining is paused (set mine_when_not_synced: true to override)")
			}
			lastNotSyncedLog = time.Now()
		}
	}
}

func sanitizeWorkerID(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return s
	}
	s = strings.ReplaceAll(s, " ", "_")
	re := regexp.MustCompile(`[^a-zA-Z0-9._-]`)
	s = re.ReplaceAllString(s, "")
	if len(s) > 32 {
		s = s[:32]
	}
	return s
}

func (htnApi *HtnApi) GetBlockTemplate(client *gostratum.StratumContext, poll int64, vote int64) (*appmessage.GetBlockTemplateResponseMessage, error) {
	payoutAddress := client.WalletAddr
	node, err := htnApi.nodes.client()
	if err != nil {
		return nil, err
	}
	ttl := htnApi.cacheTTL()

	// Build extraData string.
	// For normal mining when caching is enabled, we keep extraData constant so multiple
	// workers can share the cached template for the same payout address.
	// For poll/vote we preserve the previous behavior (includes worker attribution).
	var extraData string
	if poll != 0 && vote != 0 {
		extraData = fmt.Sprintf(`'%s' via %s_%s as worker %s poll %d vote %d`,
			client.RemoteApp, bridgeName, version, sanitizeWorkerID(client.WorkerName), poll, vote)
	} else if ttl > 0 {
		extraData = fmt.Sprintf(`Mined via %s version %s`, bridgeName, version)
	} else {
		extraData = fmt.Sprintf(`'%s' via %s_%s as worker %s`,
			client.RemoteApp, bridgeName, version, sanitizeWorkerID(client.WorkerName))
	}

	// Use cache only for normal mining templates (poll/vote templates must remain uncached,
	// because their extraData differs).
	if ttl > 0 && poll == 0 && vote == 0 {
		htnApi.gbtCacheMu.Lock()
		entry, ok := htnApi.gbtCache[payoutAddress]
		if ok && time.Since(entry.fetchedAt) < ttl {
			cached := entry.template
			htnApi.gbtCacheMu.Unlock()
			atomic.AddUint64(&htnApi.gbtCacheHits, 1)
			return cached, nil
		}
		htnApi.gbtCacheMu.Unlock()
		atomic.AddUint64(&htnApi.gbtCacheMisses, 1)

		// Cache miss or expired – fetch outside the lock.
		// BUT STILL STOP RACING!!
		htnApi.nodeCallMu.Lock()
		template, err := node.GetBlockTemplate(payoutAddress, extraData)
		htnApi.nodeCallMu.Unlock()

		if err != nil {
			return nil, errors.Wrap(err, "failed fetching new block template from hoosat")
		}
		htnApi.gbtCacheMu.Lock()
		htnApi.gbtCache[payoutAddress] = &gbtCacheEntry{template: template, fetchedAt: time.Now()}
		htnApi.gbtCacheMu.Unlock()
		return template, nil
	}

	// Cache disabled or poll/vote path.
	// This has never had a lock, but it needs one to stop cross pollution of GBTs
	htnApi.nodeCallMu.Lock()
	template, err := node.GetBlockTemplate(payoutAddress, extraData)
	htnApi.nodeCallMu.Unlock()

	if err != nil {
		return nil, errors.Wrap(err, "failed fetching new block template from hoosat")
	}
	return template, nil
}
