package postgres

import (
	"context"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/faultinject"
)

// statusInterval is how often the reader reports its applied LSN back to
// the server, advancing the slot's confirmed_flush point.
const statusInterval = 10 * time.Second

// aliveInterval bounds how long the reader stays silent while it has work: a
// long transaction to decode, or a record the pipeline has no room for. The
// server drops a client that says nothing for wal_sender_timeout, and its
// request for a reply waits behind the data not read yet.
const aliveInterval = 2 * time.Second

// sendStandby reports the applied LSN, advancing the slot's confirmed
// point server-side. It reports the confirmed (committed) position, not
// the decoded position, to prevent Postgres from discarding WAL for
// events still in flight to the sink.
func (r *Reader) sendStandby(ctx context.Context) error {
	cur := r.confirmedLSN()
	// The commit boundary this window names: the sink commit (the confirmed
	// position) is already durable, the slot is not yet advanced. The
	// crash-recovery matrix arms it to prove the slot's confirmed_flush_lsn
	// never passes the sink's committed position (see commit-boundaries.md).
	// Only when a commit exists — an uncommitted reader has nothing to
	// confirm, and the point would fire on the idle status tick instead.
	if cur != 0 {
		faultinject.At(faultinject.PostgresSlotConfirmBefore,
			"slot", r.cfg.SlotName, "lsn", cur.String())
	}
	r.lastStatus = time.Now()
	if r.sendStatus != nil {
		return r.sendStatus(ctx, cur)
	}
	return pglogrepl.SendStandbyStatusUpdate(ctx, r.conn.PgConn(), pglogrepl.StandbyStatusUpdate{
		WALWritePosition: pglogrepl.LSN(cur),
	})
}

// aliveIn returns how long the reader may still stay silent.
func (r *Reader) aliveIn() time.Duration {
	every := r.aliveEvery
	if every == 0 {
		every = aliveInterval
	}
	return every - time.Since(r.lastStatus)
}

// stayAlive sends a status update when the last one is older than
// aliveInterval.
func (r *Reader) stayAlive(ctx context.Context) error {
	if r.aliveIn() > 0 {
		return nil
	}
	return r.sendStandby(ctx)
}

// emit hands b to the pipeline, which takes ownership once it returns nil. A
// pipeline with no room blocks it: that is the backpressure, and the server
// must keep hearing from the reader meanwhile, or it ends the stream and the
// whole transaction is sent again.
func (r *Reader) emit(ctx context.Context, b *dataplane.Batch) error {
	select {
	case r.batchOut <- b:
		return nil
	default:
	}
	for {
		alive := time.NewTimer(max(r.aliveIn(), 0))
		select {
		case r.batchOut <- b:
			alive.Stop()
			return nil
		case <-ctx.Done():
			alive.Stop()
			return ctx.Err()
		case <-alive.C:
			if err := r.sendStandby(ctx); err != nil {
				return err
			}
		}
	}
}
