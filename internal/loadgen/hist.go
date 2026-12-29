// Package loadgen is the chaos load-generation engine shared by cmd/loadgen
// and the in-process chaos test: persona-driven SSE clients, pre/post health
// scraping of the gateway and mock upstreams, and the Markdown report.
package loadgen

import (
	"math"
	"sync/atomic"
	"time"
)

// Hist is a fixed-size, lock-free, log-scale latency histogram (~5% bucket
// resolution from 1µs up to ~10 minutes). Memory is constant regardless of
// sample count.
type Hist struct {
	buckets [histBuckets]atomic.Uint64
	count   atomic.Uint64
	sumNs   atomic.Uint64
	maxNs   atomic.Uint64
}

const (
	histBuckets = 440
	histBase    = 1.05
	histMinNs   = 1000.0 // 1µs
)

var histLogBase = math.Log(histBase)

func bucketOf(ns float64) int {
	if ns <= histMinNs {
		return 0
	}
	i := int(math.Log(ns/histMinNs)/histLogBase) + 1
	if i >= histBuckets {
		i = histBuckets - 1
	}
	return i
}

func bucketUpperNs(i int) float64 {
	if i == 0 {
		return histMinNs
	}
	return histMinNs * math.Pow(histBase, float64(i))
}

// Observe records one sample.
func (h *Hist) Observe(d time.Duration) {
	ns := float64(d)
	if ns < 0 {
		ns = 0
	}
	h.buckets[bucketOf(ns)].Add(1)
	h.count.Add(1)
	h.sumNs.Add(uint64(ns))
	for {
		cur := h.maxNs.Load()
		if uint64(ns) <= cur || h.maxNs.CompareAndSwap(cur, uint64(ns)) {
			break
		}
	}
}

// Count returns the number of samples.
func (h *Hist) Count() uint64 { return h.count.Load() }

// Mean returns the mean sample.
func (h *Hist) Mean() time.Duration {
	n := h.count.Load()
	if n == 0 {
		return 0
	}
	return time.Duration(h.sumNs.Load() / n)
}

// Quantile returns the upper bound of the bucket containing quantile q
// (0<q<=1), clamped to the observed maximum.
func (h *Hist) Quantile(q float64) time.Duration {
	n := h.count.Load()
	if n == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(n)))
	if target == 0 {
		target = 1
	}
	var cum uint64
	for i := range h.buckets {
		cum += h.buckets[i].Load()
		if cum >= target {
			d := uint64(bucketUpperNs(i))
			if m := h.maxNs.Load(); d > m {
				d = m
			}
			return time.Duration(d)
		}
	}
	return time.Duration(h.maxNs.Load())
}
