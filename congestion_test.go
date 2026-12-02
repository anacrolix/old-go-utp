package utp

import (
	"math"
	"testing"
	"time"

	"github.com/go-quicktest/qt"
)

func TestCongestionWindowFollowsDelay(t *testing.T) {
	now := time.Now()
	cc := newCongestionControl()
	// The first sample sets the base delay, so there is no queuing delay and
	// the window grows.
	cc.onAck(maxPayloadSize, 10_000, true, now)
	qt.Assert(t, qt.IsTrue(cc.window > initialCongestionWindow))

	grown := cc.window
	cc.onAck(maxPayloadSize, 20_000, true, now)
	qt.Assert(t, qt.IsTrue(cc.window > grown))

	grown = cc.window
	cc.onAck(maxPayloadSize, 210_000, true, now)
	qt.Assert(t, qt.IsTrue(cc.window < grown))

	// Right at the target there's no change.
	at := cc.window
	cc.onAck(maxPayloadSize, 110_000, true, now)
	qt.Assert(t, qt.Equals(cc.window, at))
}

func TestCongestionWindowGrowthIsSymmetricWithShrinking(t *testing.T) {
	now := time.Now()
	cc := newCongestionControl()
	cc.window = 10 * maxPayloadSize
	cc.onAck(maxPayloadSize, 1_000, true, now)
	cc.window = 10 * maxPayloadSize
	cc.onAck(maxPayloadSize, 51_000, true, now)
	increase := cc.window - 10*maxPayloadSize
	cc.window = 10 * maxPayloadSize
	cc.onAck(maxPayloadSize, 151_000, true, now)
	decrease := 10*maxPayloadSize - cc.window
	// Equal apart from rounding.
	qt.Assert(t, qt.IsTrue(decrease-increase <= 1))
	// Half way under the target, one packet acked of a 10 packet window
	// grows it by 1/20th of a packet.
	qt.Assert(t, qt.Equals(increase, uint32(maxPayloadSize/20)))
}

func TestCongestionWindowBounds(t *testing.T) {
	now := time.Now()
	cc := newCongestionControl()
	cc.onAck(maxPayloadSize, 1_000, true, now)
	cc.onAck(maxPayloadSize, 100_000_000, true, now)
	qt.Assert(t, qt.Equals(cc.window, uint32(minCongestionWindow)))
	for i := 0; i < 100_000; i++ {
		cc.onAck(maxPayloadSize, 1_000, true, now)
	}
	qt.Assert(t, qt.Equals(cc.window, uint32(maxCongestionWindow)))
}

func TestCongestionWindowDoesNotGrowWhenNotWindowLimited(t *testing.T) {
	now := time.Now()
	cc := newCongestionControl()
	cc.onAck(maxPayloadSize, 1_000, false, now)
	qt.Assert(t, qt.Equals(cc.window, uint32(initialCongestionWindow)))
	// But it still shrinks.
	cc.onAck(maxPayloadSize, 500_000, false, now)
	qt.Assert(t, qt.IsTrue(cc.window < initialCongestionWindow))
}

func TestCongestionControlIgnoresMissingDelay(t *testing.T) {
	cc := newCongestionControl()
	cc.onAck(maxPayloadSize, 0, true, time.Now())
	qt.Assert(t, qt.Equals(cc.window, uint32(initialCongestionWindow)))
	qt.Assert(t, qt.IsFalse(cc.baseDelay.curSet))
}

// The timestamp difference is between unsynchronized clocks, so it can wrap.
func TestCongestionControlDelayWraps(t *testing.T) {
	now := time.Now()
	cc := newCongestionControl()
	cc.window = 10 * maxPayloadSize
	cc.onAck(maxPayloadSize, math.MaxUint32-10_000, true, now)
	cc.onAck(maxPayloadSize, 200_000, true, now)
	qt.Assert(t, qt.Equals(cc.baseDelay.base(), uint32(math.MaxUint32-10_000)))
	qt.Assert(t, qt.IsTrue(cc.window < 10*maxPayloadSize))
}

func TestBaseDelayExpires(t *testing.T) {
	now := time.Now()
	var h baseDelayHistory
	h.add(1_000, now)
	h.add(5_000, now.Add(time.Second))
	qt.Assert(t, qt.Equals(h.base(), uint32(1_000)))
	// The old minimum is still in the previous interval.
	h.add(5_000, now.Add(baseDelayInterval))
	qt.Assert(t, qt.Equals(h.base(), uint32(1_000)))
	// After two intervals it's gone, for example if the route got longer.
	h.add(5_000, now.Add(2*baseDelayInterval))
	qt.Assert(t, qt.Equals(h.base(), uint32(5_000)))
}

func TestCongestionWindowLoss(t *testing.T) {
	cc := newCongestionControl()
	cc.window = 10 * maxPayloadSize
	cc.onLoss(5, 10, false)
	qt.Assert(t, qt.Equals(cc.window, uint32(5*maxPayloadSize)))
	// More losses from the same window don't shrink it again.
	cc.onLoss(6, 12, false)
	cc.onLoss(9, 12, true)
	qt.Assert(t, qt.Equals(cc.window, uint32(5*maxPayloadSize)))
	// A loss of a later send does.
	cc.onLoss(10, 14, false)
	qt.Assert(t, qt.Equals(cc.window, uint32(5*maxPayloadSize/2)))
	cc.onLoss(14, 20, true)
	qt.Assert(t, qt.Equals(cc.window, uint32(minCongestionWindow)))
	cc.onLoss(20, 21, false)
	qt.Assert(t, qt.Equals(cc.window, uint32(minCongestionWindow)))
}
