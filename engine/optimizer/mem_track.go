package optimizer

import (
	"sync/atomic"
)

type MemTracker struct {
	usedBytes  int64
	limitBytes int64
}

func newHashJoinMemTracker() *MemTracker {
	tracker := new(MemTracker)
	tracker.limitBytes = SQLConfig.HashJoinMemLimit
	return tracker
}

func (tracker *MemTracker) Consume(b int64) {
	if b == 0 {
		return
	}
	atomic.AddInt64(&tracker.usedBytes, b)
}

func (tracker *MemTracker) Release(b int64) {
	if b == 0 {
		return
	}
	tracker.Consume(-b)
}

func (tracker *MemTracker) CheckExceed(b int64) bool {
	return atomic.LoadInt64(&tracker.usedBytes)+b >= tracker.limitBytes && tracker.limitBytes > 0
}
