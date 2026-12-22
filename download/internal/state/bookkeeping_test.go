package state_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/drmxxxxx/cucm-downloader/download/internal/state"
)

type contextKey struct{}

func TestBookkeepingContext_ParentCancelled_StaysAliveUntilTenSeconds(t *testing.T) {
	// Catches: a context that follows the parent's cancellation (the write would be lost at
	// shutdown), one that never ends, and one that drops the parent's values.
	synctest.Test(t, func(t *testing.T) {
		parent, cancelParent := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "v"))
		ctx, cancel := state.BookkeepingContext(parent)
		defer cancel()

		cancelParent()
		synctest.Wait()
		if err := ctx.Err(); err != nil {
			t.Fatalf("Err after parent cancel = %v, want nil", err)
		}
		if ctx.Value(contextKey{}) != "v" {
			t.Fatal("value of the parent lost")
		}

		time.Sleep(10*time.Second - time.Nanosecond)
		synctest.Wait()
		if err := ctx.Err(); err != nil {
			t.Fatalf("Err just before 10 s = %v, want nil", err)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if err := ctx.Err(); err != context.DeadlineExceeded {
			t.Fatalf("Err at 10 s = %v, want DeadlineExceeded", err)
		}
	})
}

func TestBookkeepingContext_CancelFunc_EndsContext(t *testing.T) {
	// Catches: a CancelFunc that does not release the context.
	ctx, cancel := state.BookkeepingContext(context.Background())
	cancel()
	if err := ctx.Err(); err != context.Canceled {
		t.Fatalf("Err = %v, want Canceled", err)
	}
}
