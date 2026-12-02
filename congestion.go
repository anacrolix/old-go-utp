package utp

import (
	"time"
)

// Delay-based congestion control as described in BEP 29 and LEDBAT (RFC
// 6817). The send window grows while the one-way queuing delay measured by
// the peer is below congestionTargetDelay, and shrinks when it is above. Lost
// packets shrink the window the way TCP does.

const (
	// The queuing delay the window aims for.
	congestionTargetDelay = 100 * time.Millisecond
	// The most the window can grow in one round trip, when there is no
	// queuing delay.
	maxCongestionWindowIncreasePerRTT = maxPayloadSize
	minCongestionWindow               = maxPayloadSize
	initialCongestionWindow           = 2 * maxPayloadSize
	// Sends are already limited to maxUnackedSends packets, so a larger window
	// can't be used.
	maxCongestionWindow = maxUnackedSends * maxPayloadSize
	// Each base delay sample covers this long. The base delay is the minimum
	// over the current and previous intervals, so it tracks clock drift and
	// route changes within two intervals.
	baseDelayInterval = time.Minute
)

type congestionControl struct {
	// Bytes allowed in flight.
	window    uint32
	baseDelay baseDelayHistory
	// Losses of sends before this sequence number don't shrink the window
	// again, so a burst of losses within one window halves it only once.
	recoverySeqNr    uint16
	recoverySeqNrSet bool
}

func newCongestionControl() congestionControl {
	return congestionControl{window: initialCongestionWindow}
}

// Adjusts the window for bytes newly acked by a packet from the peer.
// delaySample is the timestamp difference from that packet's header: the
// peer's measurement of the one-way delay of our packets. windowLimited is
// whether the window was full before the ack, as the window shouldn't grow
// when the application isn't using it.
func (cc *congestionControl) onAck(bytesAcked, delaySample uint32, windowLimited bool, now time.Time) {
	if bytesAcked == 0 || delaySample == 0 {
		// 0 means the peer had no timestamp to measure against.
		return
	}
	cc.baseDelay.add(delaySample, now)
	// Wrapping subtraction: the timestamps come from unsynchronized clocks,
	// so only their differences mean anything.
	queuingDelay := time.Duration(delaySample-cc.baseDelay.base()) * time.Microsecond
	// Fraction of the target we are under (positive) or over (negative).
	offTarget := float64(congestionTargetDelay-queuingDelay) / float64(congestionTargetDelay)
	if offTarget > 0 && !windowLimited {
		return
	}
	window := float64(cc.window)
	window += maxCongestionWindowIncreasePerRTT * offTarget * float64(bytesAcked) / window
	cc.window = clampWindow(window)
}

// Shrinks the window after the send with the given sequence number was
// presumed lost. timedOut is true if no ack arrived at all, rather than later
// sends being acked ahead of it. nextSeqNr is the sequence number of the next
// send.
func (cc *congestionControl) onLoss(seqNr, nextSeqNr uint16, timedOut bool) {
	if cc.recoverySeqNrSet && seqLess(seqNr, cc.recoverySeqNr) {
		return
	}
	cc.recoverySeqNr = nextSeqNr
	cc.recoverySeqNrSet = true
	if timedOut {
		cc.window = minCongestionWindow
	} else {
		cc.window = clampWindow(float64(cc.window) / 2)
	}
}

func clampWindow(w float64) uint32 {
	if w < minCongestionWindow {
		return minCongestionWindow
	}
	if w > maxCongestionWindow {
		return maxCongestionWindow
	}
	return uint32(w)
}

// Tracks the minimum one-way delay sample over a sliding period. The samples
// are uTP timestamp differences, which wrap, so they're compared by the sign
// of their difference.
type baseDelayHistory struct {
	cur, prev    uint32
	curSet       bool
	prevSet      bool
	curStartedAt time.Time
}

func (h *baseDelayHistory) add(sample uint32, now time.Time) {
	if !h.curSet || now.Sub(h.curStartedAt) >= baseDelayInterval {
		h.prev, h.prevSet = h.cur, h.curSet
		h.cur, h.curSet = sample, true
		h.curStartedAt = now
		return
	}
	h.cur = wrappingMin(h.cur, sample)
}

func (h *baseDelayHistory) base() uint32 {
	if !h.prevSet {
		return h.cur
	}
	return wrappingMin(h.cur, h.prev)
}

func wrappingMin(a, b uint32) uint32 {
	if int32(b-a) < 0 {
		return b
	}
	return a
}
