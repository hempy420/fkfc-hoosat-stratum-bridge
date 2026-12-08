package htnstratum

import (
	"sync"
	"time"
)

// Share outcomes recorded in the rolling counters.
const (
	shareValid = iota
	shareStale
	shareInvalid
)

const (
	fineLen     = 10   // seconds per fine bucket
	fineCount   = 180  // 30 minutes of fine buckets
	coarseLen   = 60   // seconds per coarse bucket
	coarseCount = 1440 // 24 hours of coarse buckets
)

type bucket struct {
	stamp   int64 // unix time / bucket length; says which period the slot holds
	work    float64
	valid   int64
	stale   int64
	invalid int64
}

func (b *bucket) put(stamp int64, work float64, kind int) {
	if b.stamp != stamp {
		*b = bucket{stamp: stamp}
	}
	b.work += work
	switch kind {
	case shareValid:
		b.valid++
	case shareStale:
		b.stale++
	default:
		b.invalid++
	}
}

// rolling keeps the proven work and share counts of the last 24 hours in fixed
// rings: adding a share is O(1) and nothing ever needs cleaning up.
type rolling struct {
	mu     sync.Mutex
	fine   [fineCount]bucket
	coarse [coarseCount]bucket
}

func (r *rolling) add(now time.Time, work float64, kind int) {
	u := now.Unix()
	r.mu.Lock()
	fs := u / fineLen
	r.fine[fs%fineCount].put(fs, work, kind)
	cs := u / coarseLen
	r.coarse[cs%coarseCount].put(cs, work, kind)
	r.mu.Unlock()
}

type windowSum struct {
	work    float64
	valid   int64
	stale   int64
	invalid int64
	seconds float64 // the time the summed buckets really cover
}

// sum adds up the buckets of the last `window`. Windows of up to 30 minutes
// use the 10-second ring, longer ones the 1-minute ring. seconds is the exact
// span covered (whole buckets plus the part of the current one that has
// passed), so work/seconds is not biased by a bucket that is still filling.
func (r *rolling) sum(now time.Time, window time.Duration) windowSum {
	u := now.Unix()
	var out windowSum
	r.mu.Lock()
	defer r.mu.Unlock()
	if window <= fineLen*fineCount*time.Second {
		n := int64(window / (fineLen * time.Second))
		if n < 1 {
			n = 1
		}
		cur := u / fineLen
		for s := cur - n + 1; s <= cur; s++ {
			b := &r.fine[s%fineCount]
			if b.stamp == s {
				out.work += b.work
				out.valid += b.valid
				out.stale += b.stale
				out.invalid += b.invalid
			}
		}
		out.seconds = float64((n-1)*fineLen + u%fineLen)
	} else {
		n := int64(window / (coarseLen * time.Second))
		if n > coarseCount {
			n = coarseCount
		}
		cur := u / coarseLen
		for s := cur - n + 1; s <= cur; s++ {
			b := &r.coarse[s%coarseCount]
			if b.stamp == s {
				out.work += b.work
				out.valid += b.valid
				out.stale += b.stale
				out.invalid += b.invalid
			}
		}
		out.seconds = float64((n-1)*coarseLen + u%coarseLen)
	}
	if out.seconds < 1 {
		out.seconds = 1
	}
	return out
}

// rate returns the average hashrate (GH/s) over the window. A worker that has
// been connected for less than the window is averaged over its own uptime, so
// a rig that joined ten minutes ago is not shown at a sixth of its speed in
// the one-hour column.
func (r *rolling) rate(now time.Time, window time.Duration, start time.Time) float64 {
	s := r.sum(now, window)
	seconds := s.seconds
	if up := now.Sub(start).Seconds(); up < seconds {
		seconds = up
	}
	if seconds < 1 {
		seconds = 1
	}
	return s.work / seconds
}
