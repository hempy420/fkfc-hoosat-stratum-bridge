package htnstratum

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HoosatNetwork/htn-stratum-bridge/src/gostratum"
	"github.com/pkg/errors"
	"go.uber.org/zap"
)

var bigJobRegex = regexp.MustCompile(".*BzMiner.*")

const balanceDelay = time.Minute

// a job whose header has not changed is sent again after this long at the latest
const sameWorkRefresh = 2 * time.Second

type clientListener struct {
	logger           *zap.SugaredLogger
	shareHandler     *shareHandler
	settings         *Settings
	clientLock       sync.RWMutex
	clients          map[int32]*gostratum.StratumContext
	lastBalanceCheck time.Time
	lastNotSyncedLog time.Time
	clientCounter    int32
	extranonceSize   int8
	maxExtranonce    int32
	nextExtranonce   int32
}

func newClientListener(logger *zap.SugaredLogger, shareHandler *shareHandler, settings *Settings, extranonceSize int8) *clientListener {
	return &clientListener{
		logger:         logger,
		settings:       settings,
		extranonceSize: extranonceSize,
		maxExtranonce:  int32(math.Pow(2, (8*math.Min(float64(extranonceSize), 3))) - 1),
		nextExtranonce: 0,
		clientLock:     sync.RWMutex{},
		shareHandler:   shareHandler,
		clients:        make(map[int32]*gostratum.StratumContext),
	}
}

func (c *clientListener) OnConnect(ctx *gostratum.StratumContext) {
	var extranonce int32

	idx := atomic.AddInt32(&c.clientCounter, 1)
	ctx.Id = idx
	c.clientLock.Lock()
	if c.extranonceSize > 0 {
		extranonce = c.nextExtranonce
		if c.nextExtranonce < c.maxExtranonce {
			c.nextExtranonce++
		} else {
			c.nextExtranonce = 0
			c.logger.Warn("wrapped extranonce! new clients may be duplicating work...")
		}
	}
	c.clients[idx] = ctx
	c.clientLock.Unlock()
	ctx.Logger = ctx.Logger.With(zap.Int("client_id", int(ctx.Id)))

	if c.extranonceSize > 0 {
		ctx.Extranonce = fmt.Sprintf("%0*x", c.extranonceSize*2, extranonce)
	}
}

func (c *clientListener) OnDisconnect(ctx *gostratum.StratumContext) {
	ctx.Done()
	c.clientLock.Lock()
	delete(c.clients, ctx.Id)
	c.clientLock.Unlock()
	if ctx.WalletAddr != "" {
		c.logger.Info("miner disconnected: ", statsKey(ctx), " (", ctx.RemoteAddr, ")")
	}
	if c.shareHandler != nil {
		c.shareHandler.releaseStats(ctx, c.settings.Get().RemoveDisconnectedFromStats)
	}
	RecordDisconnect(ctx)
}

func (c *clientListener) connectedClients() []*gostratum.StratumContext {
	c.clientLock.RLock()
	defer c.clientLock.RUnlock()
	out := make([]*gostratum.StratumContext, 0, len(c.clients))
	for _, cl := range c.clients {
		if cl.Connected() {
			out = append(out, cl)
		}
	}
	return out
}

func (c *clientListener) NewBlockAvailable(htnApi *HtnApi) {
	cfg := c.settings.Get()
	if !htnApi.IsSynced() {
		// (mine_when_not_synced is currently disabled upstream as well)
		if time.Since(c.lastNotSyncedLog) > 30*time.Second {
			c.logger.Warn("HTN is not synced; mining is paused, please wait")
			c.lastNotSyncedLog = time.Now()
		}
		return
	}

	clients := c.connectedClients()
	addresses := make([]string, 0, len(clients))
	for _, cl := range clients {
		go c.sendJob(htnApi, cl, cfg)
		if cl.WalletAddr != "" {
			addresses = append(addresses, cl.WalletAddr)
		}
	}

	if time.Since(c.lastBalanceCheck) > balanceDelay {
		c.lastBalanceCheck = time.Now()
		if len(addresses) > 0 {
			go func() {
				node, err := htnApi.nodes.client()
				if err != nil {
					return
				}
				balances, err := node.GetBalancesByAddresses(addresses)
				if err != nil {
					c.logger.Warn("failed to get balances from hoosat, prom stats will be out of date", zap.Error(err))
					return
				}
				RecordBalances(balances)
			}()
		}
	}
}

func (c *clientListener) sendJob(htnApi *HtnApi, client *gostratum.StratumContext, cfg BridgeConfig) {
	state := GetMiningState(client)
	if client.WalletAddr == "" {
		if time.Since(state.connectTime) > time.Second*20 { // timeout passed
			// this happens pretty frequently in gcp/aws land since script-kiddies scrape ports
			client.Logger.Debug("client misconfigured, no miner address specified - disconnecting", zap.String("client", client.String()))
			RecordWorkerError(client.WalletAddr, ErrNoMinerAddress)
			client.Disconnect() // invalid configuration, boot the worker
		}
		return
	}
	template, err := htnApi.GetBlockTemplate(client, cfg.Poll, cfg.Vote)
	if err != nil {
		if strings.Contains(err.Error(), "Could not decode address") {
			RecordWorkerError(client.WalletAddr, ErrInvalidAddressFmt)
			client.Logger.Error(fmt.Sprintf("failed fetching new block template from hoosat, malformed address: %s", err))
			client.Disconnect() // unrecoverable
		} else {
			RecordWorkerError(client.WalletAddr, ErrFailedBlockFetch)
			client.Logger.Error(fmt.Sprintf("failed fetching new block template from hoosat: %s", err))
		}
		return
	}
	bigDiff := CalculateTarget(uint64(template.Block.Header.Bits))
	header, err := SerializeBlockHeader(template.Block)
	if err != nil {
		RecordWorkerError(client.WalletAddr, ErrBadDataFromMiner)
		client.Logger.Error(fmt.Sprintf("failed to serialize block header: %s", err))
		return
	}
	netDiff := TargetToDiff(&bigDiff)
	c.shareHandler.setSoloDiff(netDiff)

	// Work out the share difficulty this job goes out with.
	state.JobLock.Lock()
	state.bigDiff = bigDiff
	first := !state.initialized
	if first {
		state.initialized = true
		state.useBigJob = bigJobRegex.MatchString(client.RemoteApp)
	}
	cur := state.stratumDiff
	want := state.wantDiff
	state.JobLock.Unlock()

	target := 0.0
	switch {
	case cfg.SoloMining:
		target = netDiff
	case cur == nil:
		target = cfg.MinShareDiff
	case want > 0:
		target = want
	case !cfg.autoTune() && cur.diffValue != cfg.MinShareDiff:
		target = cfg.MinShareDiff // fixed difficulty was changed in the settings
	}
	if target > netDiff && netDiff > 0 {
		target = netDiff // never ask for more than a block
	}
	diffChanged := target > 0 && (cur == nil || target != cur.diffValue)
	if want > 0 && !diffChanged {
		// the tuner asked for what the miner already has (or more than a block)
		state.JobLock.Lock()
		state.wantDiff = 0
		state.tuneStart = time.Now()
		state.tuneShares, state.tuneWork = 0, 0
		state.JobLock.Unlock()
	}

	// The node is asked for work several times a second. When nothing changed
	// do not make the miner throw away the work it has in progress.
	if !diffChanged && state.sameWork(header, sameWorkRefresh) {
		return
	}
	if diffChanged {
		state.sameWork(header, 0) // remember the header we are about to send
		d := state.setCurrentDiff(target)
		if cur != nil && cfg.VarDiffStats {
			client.Logger.Info(fmt.Sprintf("share difficulty %g -> %g", cur.diffValue, target))
		}
		c.shareHandler.getCreateStats(client).Diff.Store(d.diffValue)
		sendClientDiff(client, d)
	}

	jobId := state.AddJob(template.Block)
	jobParams := []any{fmt.Sprintf("%d", jobId)}
	if state.useBigJob {
		jobParams = append(jobParams, GenerateLargeJobParams(header, uint64(template.Block.Header.Timestamp)))
	} else {
		jobParams = append(jobParams, GenerateJobHeader(header))
		jobParams = append(jobParams, template.Block.Header.Timestamp)
	}

	// // normal notify flow
	if err := client.Send(gostratum.JsonRpcEvent{
		Version: "2.0",
		Method:  "mining.notify",
		Id:      jobId,
		Params:  jobParams,
	}); err != nil {
		if errors.Is(err, gostratum.ErrorDisconnected) {
			RecordWorkerError(client.WalletAddr, ErrDisconnected)
			return
		}
		RecordWorkerError(client.WalletAddr, ErrFailedSendWork)
		client.Logger.Debug(errors.Wrapf(err, "failed sending work packet %d", jobId).Error())
	}

	RecordNewJob(client)
}

func sendClientDiff(client *gostratum.StratumContext, diff *hoosatDiff) {
	if err := client.Send(gostratum.JsonRpcEvent{
		Version: "2.0",
		Method:  "mining.set_difficulty",
		Params:  []any{diff.diffValue},
	}); err != nil {
		if errors.Is(err, gostratum.ErrorDisconnected) {
			RecordWorkerError(client.WalletAddr, ErrDisconnected)
			return
		}
		RecordWorkerError(client.WalletAddr, ErrFailedSetDiff)
		client.Logger.Debug(errors.Wrap(err, "failed sending difficulty").Error())
		return
	}
}

// ---- auto-tune ------------------------------------------------------------

const (
	tuneInterval = 5 * time.Second
	tuneMinDiff  = 1e-6
)

// tuneDecision looks at what one connection did since its difficulty was last
// set and returns the difficulty it should have (0 = leave it alone).
//
//	diff     current share difficulty
//	elapsed  time at that difficulty
//	shares   proven shares in that time, work their total work in GH
//	spm      shares per minute to aim for
func tuneDecision(diff float64, elapsed time.Duration, shares int, work float64, spm float64) float64 {
	secs := elapsed.Seconds()
	if diff <= 0 || secs < 5 || spm <= 0 {
		return 0
	}
	expected := spm * secs / 60
	flood := float64(shares) >= 40 && float64(shares) > 4*expected // far too many shares: act now
	enough := secs >= 30 && shares >= 12                           // enough shares for a fair estimate
	long := secs >= 120                                            // waited long enough whatever came in
	if !flood && !enough && !long {
		return 0
	}
	var ideal float64
	if shares == 0 {
		ideal = diff / 4 // nothing in two minutes: much too hard
	} else {
		ghs := work / secs
		ideal = ghs * 60 / spm / DiffToHash(1)
	}
	ratio := ideal / diff
	if ratio > 0.67 && ratio < 1.5 {
		return 0 // close enough; changing difficulty for noise helps nobody
	}
	// with few shares the estimate is rough: move only part of the way
	if shares > 0 && shares < 12 && !flood {
		ideal = diff * math.Sqrt(ratio)
	}
	ideal = math.Max(ideal, diff/8)
	ideal = math.Max(ideal, tuneMinDiff)
	return roundDiff(ideal)
}

// roundDiff keeps two significant digits, so difficulties read well.
func roundDiff(d float64) float64 {
	if d <= 0 {
		return d
	}
	mag := math.Pow(10, math.Floor(math.Log10(d))-1)
	return math.Round(d/mag) * mag
}

func (c *clientListener) startTuneThread() {
	for {
		time.Sleep(tuneInterval)
		cfg := c.settings.Get()
		if !cfg.autoTune() {
			continue
		}
		for _, cl := range c.connectedClients() {
			state := GetMiningState(cl)
			state.JobLock.Lock()
			if state.stratumDiff == nil || state.wantDiff > 0 {
				state.JobLock.Unlock()
				continue
			}
			elapsed := time.Since(state.tuneStart)
			next := tuneDecision(state.stratumDiff.diffValue, elapsed, state.tuneShares, state.tuneWork, float64(cfg.SharesPerMin))
			if next > 0 {
				state.wantDiff = next
			} else if elapsed > 10*time.Minute {
				// steady: start a fresh window so the tuner follows the rig as it is now
				state.tuneStart = time.Now()
				state.tuneShares = 0
				state.tuneWork = 0
			}
			state.JobLock.Unlock()
		}
	}
}
