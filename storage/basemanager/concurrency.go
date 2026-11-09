package basemanager

import (
	"context"
	"slices"
	"sync"
)

type ConcurrencyController struct {
	mutex sync.Mutex

	// pending serves as a FIFO queue of all active or waiting operations.
	// New operations are appended to the end, ensuring fairness.
	pending []*RowBlocker
}

type RowBlocker struct {
	cc   *ConcurrencyController
	pks  []uint64      // The specific rows this operation needs to lock.
	wait *RowBlocker   // The immediate dependency this operation is waiting on.
	done chan struct{} // Signaled when this operation is finished.
}

func newConcurrencyController() *ConcurrencyController {
	return &ConcurrencyController{}
}

// ModifyRows attempts to acquire a "lock" on specific primary keys.
// It returns a blocker that must be closed when the work is done.
func (cc *ConcurrencyController) ModifyRows(ctx context.Context, pks []uint64) (*RowBlocker, error) {
	blocker := new(RowBlocker)
	blocker.cc = cc
	blocker.pks = slices.Clone(pks)
	slices.Sort(blocker.pks)
	blocker.pks = slices.Compact(blocker.pks)
	blocker.done = make(chan struct{})

	cc.mutex.Lock()
	// Find the most recent operation already in the queue that conflicts with
	// us.
	blocker.wait = blocker.findNext(cc.pending)
	// Add ourselves to the queue so subsequent operations can wait on us.
	cc.pending = append(cc.pending, blocker)
	cc.mutex.Unlock()

	for blocker.wait != nil {
		select {
		case <-ctx.Done():
			// If the request times out or is cancelled, we must remove
			// ourselves from the queue to prevent "deadlocking" those behind
			// us.
			blocker.Close()
			return nil, ctx.Err()
		case <-blocker.wait.done:
		}

		cc.mutex.Lock()
		i := slices.Index(cc.pending, blocker)
		if i >= 0 {
			// Re-scan only the operations that were ahead of us in the queue.
			// There might be older conflicts that we haven't waited for yet.
			blocker.wait = blocker.findNext(cc.pending[:i])
		} else {
			blocker.wait = nil
		}
		cc.mutex.Unlock()
	}

	// No more dependencies found; we now "own" these rows.
	return blocker, nil
}

// findNext scans the queue backwards to find the most recent conflict.
// Scanning backwards ensures we build a direct chain to the latest relevant state.
func (blocker *RowBlocker) findNext(queue []*RowBlocker) *RowBlocker {
	for _, item := range slices.Backward(queue) {
		var i, j int
		for i < len(blocker.pks) && j < len(item.pks) {
			if blocker.pks[i] > item.pks[j] {
				j++
				continue
			}
			if blocker.pks[i] < item.pks[j] {
				i++
				continue
			}
			return item
		}
	}
	return nil
}

func (blocker *RowBlocker) PKeys() []uint64 {
	return blocker.pks
}

func (blocker *RowBlocker) Close() {
	blocker.cc.mutex.Lock()
	if i := slices.Index(blocker.cc.pending, blocker); i >= 0 {
		blocker.cc.pending = slices.Delete(blocker.cc.pending, i, i+1)
	}
	blocker.cc.mutex.Unlock()
	close(blocker.done)
}
