package pebble

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble/v2"
)

func TestTxnCountersCommitAndRollback(t *testing.T) {
	db, err := pebbledb.Open(t.TempDir(), &pebbledb.Options{Logger: newQuietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	lock := make(chan struct{}, 1)
	lock <- struct{}{}
	base := &KVBase{dataPrefix: []byte("base/"), wtxLock: TimeoutLock{lock: lock, timeout: time.Second}}
	newWriteTx := func(t *testing.T) *WTX {
		t.Helper()
		if err := base.wtxLock.Lock(); err != nil {
			t.Fatal(err)
		}
		tx := &WTX{base: base, tx: db.NewIndexedBatch()}
		t.Cleanup(tx.Close)
		return tx
	}
	assertValue := func(t *testing.T, key, want []byte) {
		t.Helper()
		tx := &RTX{base: base, ss: db.NewSnapshot()}
		defer tx.Close()
		val, found, err := tx.Get(key)
		if err != nil || found != (want != nil) || !bytes.Equal(val, want) {
			t.Fatalf("key %s = %v (found = %v, err = %v), want %v", key, val, found, err, want)
		}
	}
	encode := func(n uint64) []byte { return binary.LittleEndian.AppendUint64(nil, n) }
	seqKey := []byte("seq")
	countKey := []byte("count")
	badSequenceKey := []byte("bad-sequence")
	badCounterKey := []byte("bad-counter")
	badValue := []byte{3}
	seed := newWriteTx(t)
	seed.Set(seqKey, encode(12))
	seed.Set(countKey, encode(4))
	seed.Set(badSequenceKey, badValue)
	seed.Set(badCounterKey, badValue)
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}
	seed.Close()

	var published int
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%t", commit), func(t *testing.T) {
			tx := newWriteTx(t)
			for _, want := range []uint64{13, 14} {
				if got, err := tx.NextSequence(seqKey); err != nil || got != want {
					t.Fatalf("next sequence = %d, err = %v, want %d", got, err, want)
				}
				if err := tx.AddInt64(countKey, 1); err != nil {
					t.Fatal(err)
				}
			}
			tx.SegmentPostCommitState(func() (any, func()) { return nil, func() { published++ } })
			assertValue(t, seqKey, encode(12))
			assertValue(t, countKey, encode(4))
			if commit {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			if published != 0 {
				t.Fatal("published before close")
			}
			tx.Close()
			if commit {
				assertValue(t, seqKey, encode(14))
				assertValue(t, countKey, encode(6))
				if published != 1 {
					t.Fatalf("published %d batches, want 1", published)
				}
			} else {
				assertValue(t, seqKey, encode(12))
				assertValue(t, countKey, encode(4))
				if published != 0 {
					t.Fatal("published rolled-back counters")
				}
			}
		})
	}
	t.Run("invalid sequence leaves bytes unchanged", func(t *testing.T) {
		tx := newWriteTx(t)
		if n, err := tx.NextSequence(badSequenceKey); n != 0 || err == nil || !strings.Contains(err.Error(), "sequence key") {
			t.Fatalf("invalid sequence: next = %d, err = %v", n, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		tx.Close()
		assertValue(t, badSequenceKey, badValue)
	})
	t.Run("invalid counter prevents commit", func(t *testing.T) {
		tx := newWriteTx(t)
		next, err := tx.NextSequence(seqKey)
		if err != nil || next != 15 {
			t.Fatalf("next key after commit = %d, error = %v", next, err)
		}
		rowKey := []byte("new-row")
		tx.Set(rowKey, []byte("staged"))
		tx.SegmentPostCommitState(func() (any, func()) { return nil, func() { t.Error("published with an invalid counter") } })
		countErr := tx.AddInt64(badCounterKey, 1)
		if countErr == nil || !strings.Contains(countErr.Error(), "counter key") {
			t.Fatalf("invalid counter error = %v", countErr)
		}
		if err := tx.Commit(); !errors.Is(err, countErr) {
			t.Fatalf("commit error = %v, want %v", err, countErr)
		}
		tx.Close()
		assertValue(t, rowKey, nil)
		assertValue(t, seqKey, encode(14))
		assertValue(t, badCounterKey, badValue)
	})
}

func TestSegmentPostCommitAfterUnlock(t *testing.T) {
	db, err := pebbledb.Open(t.TempDir(), &pebbledb.Options{Logger: newQuietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, tc := range []struct {
		name    string
		commit  bool
		failure error
	}{
		{name: "commit", commit: true},
		{name: "rollback"},
		{name: "commit error", commit: true, failure: errors.New("failed batch write")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lock := make(chan struct{}, 1)
			base := &KVBase{dataPrefix: []byte("base/"), wtxLock: TimeoutLock{lock: lock, timeout: time.Second}}
			// The held lock and indexed batch are the resources owned by newWTX.
			tx := &WTX{base: base, tx: db.NewIndexedBatch()}
			defer tx.Close()
			tx.Set([]byte("test/chunk"), []byte("pending"))
			values, err := tx.GetSnapshotPrefixValues([][]byte{[]byte("test/")})
			if err != nil || len(values) != 1 || len(values[0]) != 1 || string(values[0][0]) != "pending" {
				t.Fatalf("snapshot did not see indexed batch: %v, %v", values, err)
			}
			calls := 0
			const state = "pending state"
			init := func() (any, func()) {
				return state, func() {
					calls++
					select {
					case <-lock:
						lock <- struct{}{}
					default:
						t.Error("published while write lock was held")
					}
				}
			}
			if got := tx.SegmentPostCommitState(init); got != state {
				t.Fatalf("state = %v", got)
			}
			if got := tx.SegmentPostCommitState(func() (any, func()) {
				t.Fatal("initialized the same physical segment twice")
				return nil, nil
			}); got != state {
				t.Fatalf("state = %v", got)
			}
			tx.err = tc.failure
			if tc.commit {
				if err := tx.Commit(); !errors.Is(err, tc.failure) {
					t.Fatalf("commit error = %v, want %v", err, tc.failure)
				}
			}
			if calls != 0 {
				t.Fatal("published before close")
			}
			tx.Close()
			tx.Close()
			want := 0
			if tc.commit && tc.failure == nil {
				want = 1
			}
			if calls != want {
				t.Fatalf("published %d times, want %d", calls, want)
			}
		})
	}
}
