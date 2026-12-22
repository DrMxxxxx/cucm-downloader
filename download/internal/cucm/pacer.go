package cucm

import (
	"context"
	"time"
)

// pacer lets one AST request run at a time and keeps a minimum time between the starts of two
// requests. It reads time.Now and uses time.NewTimer directly, so a test can run it inside
// testing/synctest.
type pacer struct {
	interval time.Duration
	slot     chan struct{}
	// last is the start of the latest request. Only the holder of the slot touches it, and the
	// channel operations order those accesses.
	last time.Time
}

func newPacer(interval time.Duration) *pacer {
	return &pacer{interval: interval, slot: make(chan struct{}, 1)}
}

// acquire waits for the slot and then until interval has passed since the last start, and records
// the start of the new request.
//
// ctx ends the wait. It returns release, which the caller must call once when its request is over,
// or ctx.Err() if ctx ended first. Then no slot is held.
func (p *pacer) acquire(ctx context.Context) (release func(), err error) {
	select {
	case p.slot <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if !p.last.IsZero() {
		if wait := p.last.Add(p.interval).Sub(time.Now()); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				<-p.slot
				return nil, ctx.Err()
			}
		}
	}
	p.last = time.Now()
	return func() { <-p.slot }, nil
}
