package htnstratum

import (
	"bytes"
	"math/big"
	"sync"
	"time"

	"github.com/HoosatNetwork/HTND/v2/app/appmessage"
	"github.com/HoosatNetwork/htn-stratum-bridge/src/gostratum"
)

const maxjobs = 32

// jobEntry remembers which job id owns a ring slot, so a lookup for an id whose slot has
// since been reused is reported as a missing (stale) job instead of returning another job's block.
// It also keeps the share difficulty the job was sent with: a share is checked and credited at
// the difficulty its miner was working to, not at whatever the difficulty has become since.
type jobEntry struct {
	id     int
	block  *appmessage.RPCBlock
	diff   *hoosatDiff
	nonces map[uint64]struct{} // nonces already submitted for this job
	spent  bool                // a block from this job went to the node; later finds count as shares only
}

type MiningState struct {
	Jobs        map[int]jobEntry
	JobLock     sync.Mutex
	jobCounter  int
	bigDiff     big.Int
	initialized bool
	useBigJob   bool
	connectTime time.Time
	stratumDiff *hoosatDiff // difficulty last sent to the miner; replaced, never modified

	// last job sent, to avoid re-sending identical work
	lastHeader  []byte
	lastJobTime time.Time

	// auto-tune (guarded by JobLock)
	wantDiff   float64 // difficulty to send with the next job, 0 = no change
	tuneStart  time.Time
	tuneShares int
	tuneWork   float64

	// stats rows this connection has contributed to (guarded by shareHandler.statsLock)
	statKeys map[string]struct{}
}

func MiningStateGenerator() any {
	return &MiningState{
		Jobs:        map[int]jobEntry{},
		JobLock:     sync.Mutex{},
		connectTime: time.Now(),
	}
}

func GetMiningState(ctx *gostratum.StratumContext) *MiningState {
	return ctx.State.(*MiningState)
}

func (ms *MiningState) AddJob(job *appmessage.RPCBlock) int {
	// allocate the id under the lock: concurrent job updates for one client must not share an id
	ms.JobLock.Lock()
	ms.jobCounter++
	idx := ms.jobCounter
	ms.Jobs[idx%maxjobs] = jobEntry{id: idx, block: job, diff: ms.stratumDiff, nonces: map[uint64]struct{}{}}
	ms.JobLock.Unlock()
	return idx
}

func (ms *MiningState) GetJob(id int) (*appmessage.RPCBlock, bool) {
	block, _, ok := ms.getJobDiff(id)
	return block, ok
}

func (ms *MiningState) getJobDiff(id int) (*appmessage.RPCBlock, *hoosatDiff, bool) {
	ms.JobLock.Lock()
	entry, exists := ms.Jobs[id%maxjobs]
	ms.JobLock.Unlock()
	if !exists || entry.id != id {
		return nil, nil, false
	}
	return entry.block, entry.diff, true
}

// markNonce records a submitted nonce for a job and reports whether it was new.
func (ms *MiningState) markNonce(id int, nonce uint64) bool {
	ms.JobLock.Lock()
	defer ms.JobLock.Unlock()
	entry, exists := ms.Jobs[id%maxjobs]
	if !exists || entry.id != id || entry.nonces == nil {
		return true
	}
	if _, seen := entry.nonces[nonce]; seen {
		return false
	}
	entry.nonces[nonce] = struct{}{}
	return true
}

// spendJob marks a job as having produced a block and reports whether this call
// was the first to do so. The job stays, so shares still in flight for it are
// checked and credited instead of being refused as unknown. The remembered
// header is dropped so the miner gets fresh work at once.
func (ms *MiningState) spendJob(id int) bool {
	ms.JobLock.Lock()
	defer ms.JobLock.Unlock()
	ms.lastHeader = nil
	entry, ok := ms.Jobs[id%maxjobs]
	if !ok || entry.id != id || entry.spent {
		return false
	}
	entry.spent = true
	ms.Jobs[id%maxjobs] = entry
	return true
}

func (ms *MiningState) RemoveJob(id int) {
	ms.JobLock.Lock()
	// only drop the slot if it still holds this job, not a newer one that reused it
	if entry, ok := ms.Jobs[id%maxjobs]; ok && entry.id == id {
		delete(ms.Jobs, id%maxjobs)
	}
	ms.JobLock.Unlock()
}

func (ms *MiningState) ClearJobs() {
	ms.JobLock.Lock()
	ms.Jobs = make(map[int]jobEntry)
	ms.JobLock.Unlock()
}

// currentDiff returns the difficulty last sent to the miner (nil before the first job).
func (ms *MiningState) currentDiff() *hoosatDiff {
	ms.JobLock.Lock()
	defer ms.JobLock.Unlock()
	return ms.stratumDiff
}

func (ms *MiningState) setCurrentDiff(diff float64) *hoosatDiff {
	d := newHoosatDiff()
	d.setDiffValue(diff)
	ms.JobLock.Lock()
	ms.stratumDiff = d
	ms.wantDiff = 0
	ms.tuneStart = time.Now()
	ms.tuneShares = 0
	ms.tuneWork = 0
	ms.JobLock.Unlock()
	return d
}

// tuneRecord counts one proven share (accepted or stale) towards the auto-tune window.
func (ms *MiningState) tuneRecord(work float64) {
	ms.JobLock.Lock()
	ms.tuneShares++
	ms.tuneWork += work
	ms.JobLock.Unlock()
}

// sameWork reports whether the header was already sent to this miner recently,
// and remembers it if not.
func (ms *MiningState) sameWork(header []byte, refresh time.Duration) bool {
	ms.JobLock.Lock()
	defer ms.JobLock.Unlock()
	if bytes.Equal(ms.lastHeader, header) && time.Since(ms.lastJobTime) < refresh {
		return true
	}
	ms.lastHeader = append(ms.lastHeader[:0], header...)
	ms.lastJobTime = time.Now()
	return false
}
