package whitewater

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const SlotsPerDay = 96

// VirtualClock is an injectable virtual clock ("time machine") for
// deterministic 24-hour load-curve replay.
type VirtualClock struct {
	nowNs atomic.Int64
}

func NewVirtualClock(startNs int64) *VirtualClock {
	c := &VirtualClock{}
	c.nowNs.Store(startNs)
	return c
}

func (c *VirtualClock) NowNs() int64            { return c.nowNs.Load() }
func (c *VirtualClock) SetNs(ns int64)          { c.nowNs.Store(ns) }
func (c *VirtualClock) Advance(d time.Duration) { c.nowNs.Add(int64(d)) }

func (c *VirtualClock) SlotOfDay() int {
	const dayNs = int64(86_400_000_000_000)
	const slotNs = int64(900_000_000_000)
	rem := c.nowNs.Load() % dayNs
	if rem < 0 {
		rem += dayNs
	}
	slot := int(rem / slotNs)
	if slot >= SlotsPerDay {
		return SlotsPerDay - 1
	}
	return slot
}

// PredictiveAutoTuner adapts batch size and linger from observed arrival
// rate, a [0.0, 1.0] performance slider, server congestion feedback, and
// a 96-slot daily load curve.
type PredictiveAutoTuner struct {
	mu              sync.Mutex
	clock           *VirtualClock
	slider          float64
	maxBatch        int
	maxLinger       time.Duration
	recentRate      float64
	slotRates       [SlotsPerDay]float64
	congestionClamp int
}

func NewPredictiveAutoTuner(clock *VirtualClock, slider float64, maxBatch int, maxLinger time.Duration) *PredictiveAutoTuner {
	if slider < 0 {
		slider = 0
	} else if slider > 1 {
		slider = 1
	}
	if maxBatch < 1 {
		maxBatch = 1
	}
	return &PredictiveAutoTuner{
		clock:     clock,
		slider:    slider,
		maxBatch:  maxBatch,
		maxLinger: maxLinger,
	}
}

func (t *PredictiveAutoTuner) Observe(records int, window time.Duration, fb *ServerFeedback) {
	t.mu.Lock()
	defer t.mu.Unlock()
	secs := math.Max(0.001, window.Seconds())
	rate := float64(records) / secs
	t.recentRate = t.recentRate*0.7 + rate*0.3
	slot := t.clock.SlotOfDay()
	if t.slotRates[slot] == 0 {
		t.slotRates[slot] = rate
	} else {
		t.slotRates[slot] = t.slotRates[slot]*0.6 + rate*0.4
	}
	if fb != nil && (fb.HotKey || fb.Pressure > 0.75 || fb.QueueDepth > 64 || fb.CommitLatencyUs > 100_000) {
		if fb.RecommendedBatchCount > 0 {
			t.congestionClamp = fb.RecommendedBatchCount
		} else {
			t.congestionClamp = 16
		}
	} else {
		t.congestionClamp = 0
	}
}

func (t *PredictiveAutoTuner) Evaluate(inFlight int) (int, time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	effective := math.Max(t.recentRate, t.slotRates[t.clock.SlotOfDay()])
	if inFlight == 0 && effective < 50.0 {
		return 1, 0
	}
	intensity := math.Max(0.05, math.Min(1.0, effective/10000.0))
	cap := int(math.Round(float64(t.maxBatch) * intensity * (0.25 + 0.75*t.slider)))
	if cap < 1 {
		cap = 1
	} else if cap > t.maxBatch {
		cap = t.maxBatch
	}
	if t.congestionClamp > 0 && cap > t.congestionClamp {
		cap = t.congestionClamp
	}
	linger := time.Duration(float64(t.maxLinger) * intensity * t.slider)
	return cap, linger
}
