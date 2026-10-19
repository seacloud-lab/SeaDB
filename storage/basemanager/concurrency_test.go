package basemanager

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

const concurrencyTestTimeout = time.Second

type modifyRowsResult struct {
	blocker *RowBlocker
	err     error
}

func TestModifyRowsNormalizesPKeys(t *testing.T) {
	cc := newConcurrencyController()
	pks := []uint64{3, 1, 3, 2}

	blocker, err := cc.ModifyRows(context.Background(), pks)
	if err != nil {
		t.Fatalf("modify rows: %v", err)
	}
	defer blocker.Close()

	pks[0] = 0
	if want := []uint64{1, 2, 3}; !slices.Equal(blocker.PKeys(), want) {
		t.Errorf("locked pkeys = %v, want %v", blocker.PKeys(), want)
	}
}

func TestModifyRowsWaitsForOverlappingRows(t *testing.T) {
	cc := newConcurrencyController()
	holder := acquireRows(t, cc, []uint64{2})

	result := modifyRowsAsync(cc, context.Background(), []uint64{1, 2})
	waitForPendingCount(t, cc, 2)
	assertNoResult(t, result)

	holder.Close()
	blocker := awaitBlocker(t, result)
	blocker.Close()
}

func TestModifyRowsAllowsDisjointRows(t *testing.T) {
	cc := newConcurrencyController()
	holder := acquireRows(t, cc, []uint64{1})
	defer holder.Close()

	result := modifyRowsAsync(cc, context.Background(), []uint64{2})
	blocker := awaitBlocker(t, result)
	blocker.Close()
}

func TestModifyRowsPreservesFIFOForOverlappingRows(t *testing.T) {
	cc := newConcurrencyController()
	first := acquireRows(t, cc, []uint64{1})

	secondResult := modifyRowsAsync(cc, context.Background(), []uint64{1, 2})
	waitForPendingCount(t, cc, 2)
	thirdResult := modifyRowsAsync(cc, context.Background(), []uint64{2})
	waitForPendingCount(t, cc, 3)
	assertNoResult(t, secondResult)
	assertNoResult(t, thirdResult)

	first.Close()
	second := awaitBlocker(t, secondResult)
	assertNoResult(t, thirdResult)

	second.Close()
	third := awaitBlocker(t, thirdResult)
	third.Close()
}

func TestModifyRowsCancellationRemovesWaitingBlocker(t *testing.T) {
	cc := newConcurrencyController()
	holder := acquireRows(t, cc, []uint64{1})

	ctx, cancel := context.WithCancel(context.Background())
	result := modifyRowsAsync(cc, ctx, []uint64{1})
	waitForPendingCount(t, cc, 2)
	cancel()

	if got := awaitResult(t, result); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("modify rows error = %v, want %v", got.err, context.Canceled)
	}
	waitForPendingCount(t, cc, 1)

	holder.Close()
	following := acquireRows(t, cc, []uint64{1})
	following.Close()
}

func TestModifyRowsAllowsEmptyPKeys(t *testing.T) {
	cc := newConcurrencyController()
	empty := acquireRows(t, cc, nil)
	defer empty.Close()

	if len(empty.PKeys()) != 0 {
		t.Errorf("locked pkeys = %v, want empty", empty.PKeys())
	}

	following := acquireRows(t, cc, []uint64{1})
	following.Close()
}

func acquireRows(t *testing.T, cc *ConcurrencyController, pks []uint64) *RowBlocker {
	t.Helper()

	blocker, err := cc.ModifyRows(context.Background(), pks)
	if err != nil {
		t.Fatalf("modify rows: %v", err)
	}
	return blocker
}

func modifyRowsAsync(cc *ConcurrencyController, ctx context.Context, pks []uint64) <-chan modifyRowsResult {
	result := make(chan modifyRowsResult, 1)
	go func() {
		blocker, err := cc.ModifyRows(ctx, pks)
		result <- modifyRowsResult{blocker: blocker, err: err}
	}()
	return result
}

func waitForPendingCount(t *testing.T, cc *ConcurrencyController, want int) {
	t.Helper()

	deadline := time.NewTimer(concurrencyTestTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		cc.mutex.Lock()
		got := len(cc.pending)
		cc.mutex.Unlock()
		if got == want {
			return
		}

		select {
		case <-deadline.C:
			t.Fatalf("pending blockers = %d, want %d", got, want)
		case <-ticker.C:
		}
	}
}

func assertNoResult(t *testing.T, result <-chan modifyRowsResult) {
	t.Helper()

	select {
	case got := <-result:
		if got.blocker != nil {
			got.blocker.Close()
		}
		t.Fatal("modify rows completed before its dependency was released")
	default:
	}
}

func awaitBlocker(t *testing.T, result <-chan modifyRowsResult) *RowBlocker {
	t.Helper()

	got := awaitResult(t, result)
	if got.err != nil {
		t.Fatalf("modify rows: %v", got.err)
	}
	if got.blocker == nil {
		t.Fatal("modify rows returned a nil blocker")
	}
	return got.blocker
}

func awaitResult(t *testing.T, result <-chan modifyRowsResult) modifyRowsResult {
	t.Helper()

	select {
	case got := <-result:
		return got
	case <-time.After(concurrencyTestTimeout):
		t.Fatal("timed out waiting for modify rows")
		return modifyRowsResult{}
	}
}
