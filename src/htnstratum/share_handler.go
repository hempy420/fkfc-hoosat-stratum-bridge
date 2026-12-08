package htnstratum

import (
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HoosatNetwork/HTND/v2/app/appmessage"
	"github.com/HoosatNetwork/HTND/v2/domain/consensus/model/externalapi"

	"github.com/HoosatNetwork/HTND/v2/domain/consensus/utils/consensushashing"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/gostratum"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/pow"
	"github.com/pkg/errors"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// WorkStats is one row of the stats table: a worker name, or the address of a
// miner that gave none. Several connections can feed one row.
type WorkStats struct {
	BlocksFound   atomic.Int64
	SharesFound   atomic.Int64
	SharesDiff    atomic.Float64 // all proven work in GH: accepted shares plus stale ones with valid proof of work
	StaleShares   atomic.Int64
	InvalidShares atomic.Int64
	LastShare     atomic.Int64   // unix nanoseconds
	Diff          atomic.Float64 // share difficulty last sent
	WorkerName    string
	MinerApp      string
	StartTime     time.Time
	conns         int // open connections feeding this row (guarded by shareHandler.statsLock)
	roll          rolling
}

// BlockEvent describes a block the node accepted from one of our miners.
type BlockEvent struct {
	Worker    string
	Miner     string
	BlueScore uint64
	Hash      string
	Time      time.Time
}

type shareHandler struct {
	nodes              *nodePool
	settings           *Settings
	stats              map[string]*WorkStats
	statsLock          sync.Mutex
	overall            WorkStats
	start              time.Time
	rollingStats       bool
	soloDiff           atomic.Float64
	tipBlueScore       atomic.Uint64
	submitLock         sync.Mutex
	invalidateGBTCache func()
	onBlockSolved      func()
	onBlock            func(BlockEvent)
	isSynced           func() bool
	netHashrate        func() float64
	mineWhenNotSynced  bool
	logger             *zap.SugaredLogger
}

type BanInfo struct {
	Address string
	Times   int
}

var bans = []BanInfo{}

const bps = 5

func AddressBanned(address string) bool {
	for _, ban := range bans {
		if ban.Address == address {
			if ban.Times > 10 {
				return true
			} else {
				return false
			}
		}
	}
	return false
}

func TryToBan(address string) {
	for i, ban := range bans {
		if ban.Address == address {
			bans[i].Times++
			return
		}
	}
	bans = append(bans, BanInfo{Address: address, Times: 1})
}

func newShareHandler(nodes *nodePool, rollingStats bool, invalidateGBTCache func(), mineWhenNotSynced bool) *shareHandler {
	sh := &shareHandler{
		nodes:              nodes,
		stats:              map[string]*WorkStats{},
		start:              time.Now(),
		rollingStats:       rollingStats,
		invalidateGBTCache: invalidateGBTCache,
		mineWhenNotSynced:  mineWhenNotSynced,
		logger:             zap.NewNop().Sugar(),
	}
	sh.overall.StartTime = sh.start
	return sh
}

func (sh *shareHandler) cfg() BridgeConfig {
	if sh.settings == nil {
		c := DefaultConfig()
		c.RollingStats = sh.rollingStats
		c.MineWhenNotSynced = sh.mineWhenNotSynced
		return c
	}
	return sh.settings.Get()
}

func statsKey(ctx *gostratum.StratumContext) string {
	if ctx.WorkerName != "" {
		return ctx.WorkerName
	}
	return ctx.RemoteAddr
}

func (sh *shareHandler) getCreateStats(ctx *gostratum.StratumContext) *WorkStats {
	key := statsKey(ctx)
	state, _ := ctx.State.(*MiningState)
	sh.statsLock.Lock()
	defer sh.statsLock.Unlock() // InitWorkerCounters below can panic
	stats, found := sh.stats[key]
	if !found {
		stats = &WorkStats{WorkerName: key, StartTime: time.Now()}
		stats.LastShare.Store(time.Now().UnixNano())
		sh.stats[key] = stats
		InitWorkerCounters(ctx)
	}
	if ctx.RemoteApp != "" {
		stats.MinerApp = ctx.RemoteApp
	}
	if state != nil {
		if state.statKeys == nil {
			state.statKeys = map[string]struct{}{}
		}
		if _, ok := state.statKeys[key]; !ok {
			state.statKeys[key] = struct{}{}
			stats.conns++
		}
	}
	return stats
}

// releaseStats is called when a connection closes. A row is removed (when
// asked to) only once the last connection feeding it has gone, so one rig
// reconnecting no longer wipes the row it shares with others.
func (sh *shareHandler) releaseStats(ctx *gostratum.StratumContext, remove bool) {
	state, _ := ctx.State.(*MiningState)
	sh.statsLock.Lock()
	defer sh.statsLock.Unlock()
	if state == nil {
		return
	}
	for key := range state.statKeys {
		if stats, ok := sh.stats[key]; ok {
			stats.conns--
			if stats.conns <= 0 && remove {
				delete(sh.stats, key)
			}
		}
	}
	state.statKeys = nil
}

// count records one share in the worker's row and in the totals. work is the
// proven work in GH (0 when the share proved nothing).
func (sh *shareHandler) count(stats *WorkStats, work float64, kind int) {
	now := time.Now()
	for _, s := range [...]*WorkStats{stats, &sh.overall} {
		switch kind {
		case shareValid:
			s.SharesFound.Add(1)
		case shareStale:
			s.StaleShares.Add(1)
		default:
			s.InvalidShares.Add(1)
		}
		if work > 0 {
			s.SharesDiff.Add(work)
		}
		s.roll.add(now, work, kind)
	}
	if kind == shareValid {
		stats.LastShare.Store(now.UnixNano())
	}
}

type submitInfo struct {
	jobId    int64
	block    *appmessage.RPCBlock
	diff     *hoosatDiff
	state    *MiningState
	noncestr string
	nonceVal uint64
	powHash  *externalapi.DomainHash
}

// ToBig converts a externalapi.DomainHash into a big.Int treated as a little endian string.
func toBig(hash *externalapi.DomainHash) *big.Int {
	// We treat the Hash as little-endian for PoW purposes, but the big package wants the bytes in big-endian, so reverse them.
	buf := hash.ByteSlice()
	blen := len(buf)
	for i := 0; i < blen/2; i++ {
		buf[i], buf[blen-1-i] = buf[blen-1-i], buf[i]
	}
	return new(big.Int).SetBytes(buf)
}

var errJobMissing = fmt.Errorf("job does not exist. stale?")

func validateSubmit(ctx *gostratum.StratumContext, event gostratum.JsonRpcEvent) (*submitInfo, error) {
	if len(event.Params) < 4 {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, fmt.Errorf("malformed event, expected at least 4 params")
	}
	jobIdStr, ok := event.Params[1].(string)
	if !ok {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, fmt.Errorf("unexpected type for param 1: %+v", event.Params...)
	}
	jobId, err := strconv.ParseInt(jobIdStr, 10, 0)
	if err != nil {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, errors.Wrap(err, "job id is not parsable as an number")
	}
	state := GetMiningState(ctx)
	block, diff, exists := state.getJobDiff(int(jobId))
	if !exists {
		RecordWorkerError(ctx.WalletAddr, ErrMissingJob)
		return nil, errJobMissing
	}
	if diff == nil {
		diff = state.currentDiff()
	}
	noncestr, ok := event.Params[2].(string)
	if !ok {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, fmt.Errorf("unexpected type for param 2: %+v", event.Params...)
	}
	powNumStr, ok := event.Params[3].(string)
	if !ok {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, fmt.Errorf("unexpected type for param 3: %+v", event.Params...)
	}
	powHash, err := externalapi.NewDomainHashFromString(strings.Replace(powNumStr, "0x", "", 1))
	if err != nil {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		return nil, fmt.Errorf("unexpected error for param 3: %w", err)
	}

	return &submitInfo{
		jobId:    jobId,
		state:    state,
		block:    block,
		diff:     diff,
		noncestr: strings.Replace(noncestr, "0x", "", 1),
		powHash:  powHash,
	}, nil
}

var (
	ErrStaleShare = fmt.Errorf("stale share")
	ErrDupeShare  = fmt.Errorf("duplicate share")
)

// the max difference between tip blue score and job blue score that we'll accept
// anything greater than this is considered a stale
const workWindow = 8

func (sh *shareHandler) isStale(si *submitInfo) bool {
	score := si.block.Header.BlueScore
	for {
		tip := sh.tipBlueScore.Load()
		if score <= tip {
			return tip-score > workWindow
		}
		if sh.tipBlueScore.CompareAndSwap(tip, score) {
			return false // newest work seen so far: can't be stale
		}
	}
}

func (sh *shareHandler) setSoloDiff(diff float64) {
	sh.soloDiff.Store(diff)
}

// HandleSubmit checks one share. The share is checked against, and credited
// at, the difficulty of the job it was mined on. Hashrate counts every share
// with valid proof of work - including stale ones, which the miner really did
// compute - so the figures here are comparable with what the miner reports.
func (sh *shareHandler) HandleSubmit(ctx *gostratum.StratumContext, event gostratum.JsonRpcEvent, soloMining bool) error {
	state := GetMiningState(ctx)
	stats := sh.getCreateStats(ctx)
	submitInfo, err := validateSubmit(ctx, event)
	if err != nil {
		if errors.Is(err, errJobMissing) {
			sh.count(stats, 0, shareStale)
			RecordStaleShare(ctx)
			return ctx.ReplyStaleShare(event.Id)
		}
		sh.count(stats, 0, shareInvalid)
		RecordInvalidShare(ctx)
		return ctx.ReplyIncorrectData(event.Id)
	}

	submitInfo.nonceVal, err = strconv.ParseUint(submitInfo.noncestr, 16, 64)
	if err != nil || submitInfo.diff == nil {
		RecordWorkerError(ctx.WalletAddr, ErrBadDataFromMiner)
		sh.count(stats, 0, shareInvalid)
		RecordInvalidShare(ctx)
		return ctx.ReplyIncorrectData(event.Id)
	}
	if !state.markNonce(int(submitInfo.jobId), submitInfo.nonceVal) {
		sh.count(stats, 0, shareInvalid)
		RecordDupeShare(ctx)
		return ctx.ReplyDupeShare(event.Id)
	}

	converted, err := appmessage.RPCBlockToDomainBlock(submitInfo.block, submitInfo.powHash.String())
	if err != nil {
		sh.count(stats, 0, shareInvalid)
		RecordInvalidShare(ctx)
		return ctx.ReplyIncorrectData(event.Id)
	}
	mutableHeader := converted.Header.ToMutable()
	mutableHeader.SetNonce(submitInfo.nonceVal)
	powState := pow.NewState(mutableHeader)
	recalculatedPowNum, _ := powState.CalculateProofOfWorkValue()
	submittedPowNum := toBig(submitInfo.powHash)

	if submittedPowNum.Cmp(recalculatedPowNum) != 0 {
		sh.count(stats, 0, shareInvalid)
		RecordInvalidShare(ctx)
		return ctx.ReplyIncorrectPow(event.Id)
	}
	isBlock := recalculatedPowNum.Cmp(&powState.Target) <= 0
	if !isBlock && recalculatedPowNum.Cmp(submitInfo.diff.targetValue) > 0 {
		sh.count(stats, 0, shareInvalid)
		RecordWeakShare(ctx)
		return ctx.ReplyLowDiffShare(event.Id)
	}

	// From here on the proof of work is real: the miner did the work.
	work := submitInfo.diff.hashValue

	if sh.isStale(submitInfo) {
		sh.count(stats, work, shareStale)
		state.tuneRecord(work)
		RecordStaleShare(ctx)
		return ctx.ReplyStaleShare(event.Id)
	}

	// one block per job, as before; further finds on it are ordinary shares
	if isBlock && state.spendJob(int(submitInfo.jobId)) {
		if err := sh.submit(ctx, converted, submitInfo, event.Id); err != nil {
			if strings.Contains(err.Error(), "ErrDuplicateBlock") {
				ctx.Logger.Warn("block rejected, duplicate")
				sh.count(stats, work, shareStale)
				state.tuneRecord(work)
				RecordDupeShare(ctx)
				return ctx.ReplyDupeShare(event.Id)
			} else if strings.Contains(err.Error(), "ErrInvalidPoW") {
				ctx.Logger.Warn("block rejected, incorrect pow")
				sh.count(stats, 0, shareInvalid)
				RecordInvalidShare(ctx)
				return ctx.ReplyIncorrectPow(event.Id)
			}
			ctx.Logger.Warn("block rejected, unknown issue", zap.Error(err))
			sh.count(stats, 0, shareInvalid)
			RecordInvalidShare(ctx)
			return ctx.ReplyBadShare(event.Id)
		}
		hash := consensushashing.BlockHash(converted).String()
		stats.BlocksFound.Add(1)
		sh.overall.BlocksFound.Add(1)
		RecordBlockFound(ctx, submitInfo.nonceVal, converted.Header.BlueScore(), hash)
		ctx.Logger.Info("block found", zap.Uint64("bluescore", converted.Header.BlueScore()), zap.String("hash", hash))
		if sh.onBlock != nil {
			sh.onBlock(BlockEvent{Worker: stats.WorkerName, Miner: ctx.RemoteApp,
				BlueScore: converted.Header.BlueScore(), Hash: hash, Time: time.Now()})
		}
	}

	sh.count(stats, work, shareValid)
	state.tuneRecord(work)
	RecordShareFound(ctx, work)
	return ctx.ReplySuccess(event.Id)
}

func (sh *shareHandler) submit(ctx *gostratum.StratumContext,
	block *externalapi.DomainBlock, submitInfo *submitInfo, _ any) error {
	sh.submitLock.Lock()
	defer sh.submitLock.Unlock()
	// Optionally refuse to submit blocks when the node is not synced.
	// When mine_when_not_synced is true, we still attempt submission (the node
	// will ultimately accept/reject based on its own view of the DAG).
	if sh.isSynced != nil && !sh.isSynced() && !sh.cfg().MineWhenNotSynced {
		return errors.New("node is not synced; refusing to submit block")
	}
	if sh.nodes == nil {
		return errNoNode
	}
	node, err := sh.nodes.client()
	if err != nil {
		return err
	}
	mutable := block.Header.ToMutable()
	mutable.SetNonce(submitInfo.nonceVal)
	block = &externalapi.DomainBlock{
		Header:       mutable.ToImmutable(),
		Transactions: block.Transactions,
	}
	_, err = node.SubmitBlock(block, submitInfo.powHash.String())
	if err == nil && sh.invalidateGBTCache != nil {
		sh.invalidateGBTCache() // We solved a block - clear the cache
	}

	if err == nil && sh.onBlockSolved != nil {
		go sh.onBlockSolved() // Immediately push new jobs to miners without waiting for node notification
	}

	return err
}

// WorkerRow is one line of the stats table.
type WorkerRow struct {
	Name      string
	Miner     string
	Diff      float64
	Rate5m    float64 // GH/s
	Rate1h    float64
	Rate24h   float64
	Accepted  int64
	Stale     int64
	Invalid   int64
	Blocks    int64
	Conns     int
	Uptime    time.Duration
	LastShare time.Duration
}

// StalePct is the share of submitted shares that arrived too late.
func (r WorkerRow) StalePct() float64 {
	total := r.Accepted + r.Stale + r.Invalid
	if total == 0 {
		return 0
	}
	return 100 * float64(r.Stale) / float64(total)
}

// Snapshot is everything the stats display shows.
type Snapshot struct {
	Rows        []WorkerRow
	Total       WorkerRow
	NetHashrate float64 // H/s
	NetDiff     float64
	Rolling     bool
}

func (sh *shareHandler) row(v *WorkStats, now time.Time, rollingCounts bool) WorkerRow {
	r := WorkerRow{
		Name:    v.WorkerName,
		Miner:   v.MinerApp,
		Diff:    v.Diff.Load(),
		Rate5m:  v.roll.rate(now, 5*time.Minute, v.StartTime),
		Rate1h:  v.roll.rate(now, time.Hour, v.StartTime),
		Rate24h: v.roll.rate(now, 24*time.Hour, v.StartTime),
		Blocks:  v.BlocksFound.Load(),
		Conns:   v.conns,
		Uptime:  now.Sub(v.StartTime).Round(time.Second),
	}
	if last := v.LastShare.Load(); last != 0 {
		r.LastShare = now.Sub(time.Unix(0, last)).Round(time.Second)
	}
	if rollingCounts {
		s := v.roll.sum(now, 24*time.Hour)
		r.Accepted, r.Stale, r.Invalid = s.valid, s.stale, s.invalid
	} else {
		r.Accepted, r.Stale, r.Invalid = v.SharesFound.Load(), v.StaleShares.Load(), v.InvalidShares.Load()
	}
	return r
}

func (sh *shareHandler) snapshot() Snapshot {
	now := time.Now()
	rollingCounts := sh.cfg().RollingStats
	snap := Snapshot{NetDiff: sh.soloDiff.Load(), Rolling: rollingCounts}
	sh.statsLock.Lock()
	for _, v := range sh.stats {
		snap.Rows = append(snap.Rows, sh.row(v, now, rollingCounts))
	}
	sh.statsLock.Unlock()
	sort.Slice(snap.Rows, func(i, j int) bool { return snap.Rows[i].Name < snap.Rows[j].Name })

	snap.Total = sh.row(&sh.overall, now, rollingCounts)
	snap.Total.Name = "total"
	// the rate columns of the total are the sum of the rows, so they add up on screen
	snap.Total.Rate5m, snap.Total.Rate1h, snap.Total.Rate24h = 0, 0, 0
	for _, r := range snap.Rows {
		snap.Total.Rate5m += r.Rate5m
		snap.Total.Rate1h += r.Rate1h
		snap.Total.Rate24h += r.Rate24h
		snap.Total.Conns += r.Conns
	}
	if sh.netHashrate != nil {
		snap.NetHashrate = sh.netHashrate()
	}
	if snap.NetHashrate == 0 {
		snap.NetHashrate = DiffToHash(snap.NetDiff) * bps * 1e9
	}
	return snap
}

func (sh *shareHandler) startStatsThread() error {
	for {
		time.Sleep(10 * time.Second)
		cfg := sh.cfg()
		if !cfg.PrintStats {
			continue
		}
		sh.logger.Info("\n" + strings.Join(renderStatsTable(sh.snapshot(), 118, 0, false), "\n"))
	}
}

func GetAverageHashrateGHs(stats *WorkStats) float64 {
	return stats.SharesDiff.Load() / time.Since(stats.StartTime).Seconds()
}

// stringifyHashrate formats a rate given in GH/s.
func stringifyHashrate(ghs float64) string {
	units := [...]string{"H/s", "KH/s", "MH/s", "GH/s", "TH/s", "PH/s", "EH/s"}
	hr := ghs * 1e9
	if hr < 0 || hr != hr {
		hr = 0
	}
	i := 0
	for hr >= 1000 && i < len(units)-1 {
		hr /= 1000
		i++
	}
	if hr == 0 {
		return "0 " + units[0]
	}
	return fmt.Sprintf("%.2f %s", hr, units[i])
}
