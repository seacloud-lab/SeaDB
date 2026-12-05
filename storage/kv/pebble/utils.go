package pebble

import (
	"fmt"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/storage/kv/driver"

	log "github.com/sirupsen/logrus"
)

var (
	locksMutex sync.Mutex
	locks      = make(map[string]chan struct{})

	// Ensure that these types implement the driver interfaces.
	_ driver.Driver   = (*Driver)(nil)
	_ driver.KVBase   = (*KVBase)(nil)
	_ driver.RTX      = (*RTX)(nil)
	_ driver.WTX      = (*WTX)(nil)
	_ driver.Batch    = (*Batch)(nil)
	_ driver.Sequence = (*Sequence)(nil)
)

func (d *Driver) IsTxConflict(err error) bool {
	return false
}

func (rtx *RTX) Commit() error {
	return nil
}

func (rtx *RTX) CommitIfNeeded(size int) error {
	return nil
}

func (wtx *WTX) CommitIfNeeded(size int) error {
	return nil
}

// QuietLogger implements the pebble.Logger interface but discards INFO logs.
type QuietLogger struct {
}

func newQuietLogger() *QuietLogger {
	return new(QuietLogger)
}

func (logger *QuietLogger) Infof(format string, args ...any) {
	// do nothing
}

func (logger *QuietLogger) Errorf(format string, args ...any) {
	log.StandardLogger().Errorf(format, args...)
}

func (logger *QuietLogger) Fatalf(format string, args ...any) {
	log.StandardLogger().Fatalf(format, args...)
}

type TimeoutLock struct {
	lock    chan struct{}
	timeout time.Duration
}

func newTimeoutLock(baseID string, timeout time.Duration) TimeoutLock {
	locksMutex.Lock()
	lock, ok := locks[baseID]
	if !ok {
		lock = make(chan struct{}, 1)
		lock <- struct{}{}
		locks[baseID] = lock
	}
	locksMutex.Unlock()

	var mutex TimeoutLock
	mutex.lock = lock
	mutex.timeout = timeout
	return mutex
}

func (mutex *TimeoutLock) Lock() error {
	select {
	case <-mutex.lock:
		return nil
	case <-time.After(mutex.timeout):
		return fmt.Errorf("timeout waiting for lock")
	}
}

func (mutex *TimeoutLock) TryLock() bool {
	select {
	case <-mutex.lock:
		return true
	default:
		return false
	}
}

func (mutex *TimeoutLock) Unlock() {
	mutex.lock <- struct{}{}
}
