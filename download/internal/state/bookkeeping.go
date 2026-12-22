package state

import (
	"context"
	"time"
)

// bookkeepingTimeout bounds the writes that must still happen after a shutdown has begun.
const bookkeepingTimeout = 10 * time.Second

// BookkeepingContext returns a context for a state write that must survive the cancellation of
// parent, for example the record of a file that was just stored. It keeps the values of parent
// but ends after bookkeepingTimeout. The caller must call the returned CancelFunc.
func BookkeepingContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), bookkeepingTimeout)
}
