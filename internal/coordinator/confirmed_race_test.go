package coordinator

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/maltzsama/urutau/position"
)

// The confirmed position is read while the pump runs. A transaction that
// reaches a worker the read has already passed is missed, and the next one,
// found on a later worker, names it as wholly arrived: it must not be
// confirmed for that.
func TestConfirmedPositionIsNotRacedByTheStream(t *testing.T) {
	c, out := streamHarness(t, map[string][]string{"raw.a": {"w0"}, "raw.b": {"w1"}}, nil)
	var first atomic.Uint64 // position of the first transaction in flight
	var bad atomic.Pointer[string]
	stop := make(chan struct{})
	done := make(chan struct{})
	for range 4 {
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Read before: it only grows once its transaction is durable.
				owed := first.Load()
				got := c.confirmedPosition()
				if got == nil || owed == 0 || first.Load() != owed {
					continue
				}
				if limit := position.MustLSN(fmt.Sprintf("0/%X", owed)); got.Compare(limit) >= 0 {
					s := fmt.Sprintf("confirmed %s while the transaction at %s is not durable", got, limit)
					bad.Store(&s)
				}
			}
		}()
	}
	for i := uint64(1); i <= 3000 && bad.Load() == nil; i++ {
		a, b := 0x100*i, 0x100*i+0x80
		pa, pb := fmt.Sprintf("0/%X", a), fmt.Sprintf("0/%X", b)
		first.Store(a)
		out <- streamBatch(t, "raw.a", pa, false, 1)
		out <- streamBatch(t, "raw.b", pb, false, 1)
		inFlight(t, c, "w0", 1)
		inFlight(t, c, "w1", 1)
		first.Store(0)
		ack(c, "w0", "raw.a", pa)
		ack(c, "w1", "raw.b", pb)
	}
	close(stop)
	for range 4 {
		<-done
	}
	if s := bad.Load(); s != nil {
		t.Fatal(*s)
	}
}
