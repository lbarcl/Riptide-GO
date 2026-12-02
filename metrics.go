package riptide

import "math"

// RollingStat keeps the most recent sampleSize values.
type RollingStat struct {
	values []float64
	next   int
	count  int
}

func NewRollingStat(sampleSize int) *RollingStat {
	if sampleSize < 1 {
		panic("sample size must be positive")
	}
	return &RollingStat{values: make([]float64, sampleSize)}
}

func (r *RollingStat) Add(value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	r.values[r.next] = value
	r.next = (r.next + 1) % len(r.values)
	if r.count < len(r.values) {
		r.count++
	}
}

func (r *RollingStat) Mean() float64 {
	if r.count == 0 {
		return 0
	}
	var sum float64
	for _, v := range r.values[:r.count] {
		sum += v
	}
	return sum / float64(r.count)
}
func (r *RollingStat) Variance() float64 {
	if r.count < 2 {
		return 0
	}
	mean := r.Mean()
	var sum float64
	for _, v := range r.values[:r.count] {
		delta := v - mean
		sum += delta * delta
	}
	return sum / float64(r.count-1)
}
func (r *RollingStat) StandardDev() float64 { return math.Sqrt(r.Variance()) }

// ConnectionMetrics counts message payload bytes and deliveries, like Riptide C#.
type ConnectionMetrics struct {
	UnreliableBytesIn, UnreliableBytesOut, UnreliableIn, UnreliableOut int
	NotifyBytesIn, NotifyBytesOut, NotifyIn, NotifyOut                 int
	NotifyDiscarded, NotifyLost, NotifyDelivered                       int
	RollingNotifyLost, RollingNotifyDelivered                          int
	ReliableBytesIn, ReliableBytesOut, ReliableIn, ReliableOut         int
	ReliableDiscarded, ReliableUniques                                 int
	RollingReliableSends                                               *RollingStat
	notifyLossTracker                                                  uint64
	notifyBufferCount                                                  int
}

func NewConnectionMetrics() *ConnectionMetrics {
	return &ConnectionMetrics{RollingReliableSends: NewRollingStat(64)}
}

func (m *ConnectionMetrics) BytesIn() int {
	return m.UnreliableBytesIn + m.NotifyBytesIn + m.ReliableBytesIn
}
func (m *ConnectionMetrics) BytesOut() int {
	return m.UnreliableBytesOut + m.NotifyBytesOut + m.ReliableBytesOut
}
func (m *ConnectionMetrics) MessagesIn() int                { return m.UnreliableIn + m.NotifyIn + m.ReliableIn }
func (m *ConnectionMetrics) MessagesOut() int               { return m.UnreliableOut + m.NotifyOut + m.ReliableOut }
func (m *ConnectionMetrics) RollingNotifyLossRate() float32 { return float32(m.RollingNotifyLost) / 64 }

// Reset preserves rolling history, as in Riptide C#.
func (m *ConnectionMetrics) Reset() {
	m.UnreliableBytesIn, m.UnreliableBytesOut, m.UnreliableIn, m.UnreliableOut = 0, 0, 0, 0
	m.NotifyBytesIn, m.NotifyBytesOut, m.NotifyIn, m.NotifyOut = 0, 0, 0, 0
	m.NotifyDiscarded, m.NotifyLost, m.NotifyDelivered = 0, 0, 0
	m.ReliableBytesIn, m.ReliableBytesOut, m.ReliableIn, m.ReliableOut = 0, 0, 0, 0
	m.ReliableDiscarded, m.ReliableUniques = 0, 0
}

func (m *ConnectionMetrics) deliveredNotify() {
	m.NotifyDelivered++
	if m.notifyBufferCount < 64 {
		m.RollingNotifyDelivered++
		m.notifyBufferCount++
	} else if m.notifyLossTracker&(uint64(1)<<63) == 0 {
		m.RollingNotifyDelivered++
		m.RollingNotifyLost--
	}
	m.notifyLossTracker = m.notifyLossTracker<<1 | 1
}
func (m *ConnectionMetrics) lostNotify() {
	m.NotifyLost++
	if m.notifyBufferCount < 64 {
		m.RollingNotifyLost++
		m.notifyBufferCount++
	} else if m.notifyLossTracker&(uint64(1)<<63) != 0 {
		m.RollingNotifyDelivered--
		m.RollingNotifyLost++
	}
	m.notifyLossTracker <<= 1
}
