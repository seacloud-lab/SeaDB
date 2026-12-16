package sqltxn

import (
	"errors"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/dgraph-io/ristretto/z"
	"github.com/stretchr/testify/assert"
)

type fakeTx struct {
	commit    bool
	closed    bool
	commitErr error
}

func (f *fakeTx) Close() {
	f.closed = true
}

func (f *fakeTx) Commit() error {
	f.commit = true
	return f.commitErr
}

func (f *fakeTx) CommitIfNeeded(int) error {
	return nil
}

func (f *fakeTx) Get([]byte) ([]byte, bool, error) {
	return nil, false, nil
}

func (f *fakeTx) GetValues([][]byte) ([][]byte, error) {
	return nil, nil
}

func (f *fakeTx) GetPrefixValues([][]byte) ([][][]byte, error) {
	return nil, nil
}

func (f *fakeTx) Scan([]byte, []byte, bool) utils.Iter2[[]byte, []byte] {
	return nil
}

func (f *fakeTx) EstimateSize([]byte) (int64, error) {
	return 0, nil
}

func replaceManager(t *testing.T, m *txnManager) {
	t.Helper()
	prev := manager
	manager = m
	t.Cleanup(func() { manager = prev })
}

func TestCleanTransaction(t *testing.T) {
	replaceManager(t, &txnManager{
		txnPool:       make(map[string]*TxnWrap),
		timeout:       1 * time.Minute,
		closer:        z.NewCloser(1),
		cleanInterval: time.Second * 1,
	})
	fakeBase := &basemanager.Base{ID: "baseId"}
	manager.txnPool["tx1"] = &TxnWrap{
		id:      "tx1",
		aTime:   time.Now().Add(-2 * time.Minute),
		txn:     &fakeTx{},
		kvBase:  fakeBase,
		release: func() {},
	}
	manager.txnPool["tx2"] = &TxnWrap{
		id:      "tx2",
		aTime:   time.Now(),
		txn:     &fakeTx{},
		kvBase:  fakeBase,
		release: func() {},
	}
	manager.execClean()

	_, ok := manager.txnPool["tx1"]
	assert.False(t, ok)
	_, ok = manager.txnPool["tx2"]
	assert.True(t, ok)
}

func TestCommit(t *testing.T) {
	replaceManager(t, &txnManager{
		txnPool: make(map[string]*TxnWrap),
	})
	fakeBase := &basemanager.Base{ID: "baseId"}
	fakeTxn := &fakeTx{}
	releases := 0
	manager.txnPool["tx1"] = &TxnWrap{
		txn:       fakeTxn,
		kvBase:    fakeBase,
		id:        "tx1",
		tableName: map[string]struct{}{"1": {}, "2": {}},
		release:   func() { releases++ },
	}

	tables, err := Commit("tx1", "", false)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(tables))

	assert.True(t, fakeTxn.commit)
	assert.True(t, fakeTxn.closed)
	assert.Equal(t, 1, releases)

	assert.Equal(t, 0, len(manager.txnPool))
}

func TestRollback(t *testing.T) {
	replaceManager(t, &txnManager{
		txnPool: make(map[string]*TxnWrap),
	})
	fakeBase := &basemanager.Base{ID: "baseId"}
	fakeTxn := &fakeTx{}
	releases := 0
	manager.txnPool["tx1"] = &TxnWrap{
		txn:     fakeTxn,
		kvBase:  fakeBase,
		id:      "tx1",
		release: func() { releases++ },
	}

	err := Rollback("tx1", "", false)
	assert.Nil(t, err)
	assert.False(t, fakeTxn.commit)
	assert.True(t, fakeTxn.closed)
	assert.Equal(t, 1, releases)

	assert.Equal(t, 0, len(manager.txnPool))
}

func TestTxnOwner(t *testing.T) {
	replaceManager(t, &txnManager{
		txnPool: make(map[string]*TxnWrap),
	})
	started := time.Now().Add(-time.Minute)
	releases := 0
	tx := &fakeTx{}
	wrap := &TxnWrap{
		id:       "tx1",
		aTime:    started,
		userName: "owner",
		txn:      tx,
		kvBase:   &basemanager.Base{ID: "base"},
		release:  func() { releases++ },
	}
	manager.txnPool["tx1"] = wrap

	baseID, err := GetTxnBaseID("tx1", "owner", false)
	assert.Nil(t, err)
	assert.Equal(t, "base", baseID)
	assert.True(t, wrap.aTime.Equal(started))

	_, err = GetTxnBaseID("tx1", "other", false)
	assert.ErrorIs(t, err, ErrTxnPermissionDenied)
	assert.True(t, wrap.aTime.Equal(started))

	_, err = GetTxnBaseID("tx1", "owner", true)
	assert.ErrorIs(t, err, ErrTxnPermissionDenied)
	assert.True(t, wrap.aTime.Equal(started))

	_, err = GetTxnBaseID("missing", "other", true)
	assert.ErrorIs(t, err, ErrTxnNotFound)

	got, err := StartExec("tx1", "owner", false)
	if !assert.NoError(t, err) {
		return
	}
	assert.Same(t, wrap, got)
	assert.True(t, got.aTime.After(started))
	got.FinishExec(nil)

	err = Rollback("tx1", "other", false)
	assert.ErrorIs(t, err, ErrTxnPermissionDenied)
	_, err = Commit("tx1", "owner", true)
	assert.ErrorIs(t, err, ErrTxnPermissionDenied)
	assert.False(t, tx.closed)
	assert.False(t, tx.commit)
	assert.Equal(t, 0, releases)
	_, ok := manager.txnPool["tx1"]
	assert.True(t, ok)

	err = Rollback("missing", "owner", false)
	assert.ErrorIs(t, err, ErrTxnNotFound)
	_, err = Commit("missing", "owner", false)
	assert.ErrorIs(t, err, ErrTxnNotFound)
}

func TestReleaseBase(t *testing.T) {
	newManager := func() *txnManager {
		return &txnManager{txnPool: make(map[string]*TxnWrap)}
	}
	put := func(m *txnManager, id string, tx kv.Txn, release func()) {
		m.txnPool[id] = &TxnWrap{
			id:      id,
			aTime:   time.Now(),
			txn:     tx,
			kvBase:  &basemanager.Base{ID: "base"},
			release: release,
		}
	}

	t.Run("commit failure", func(t *testing.T) {
		replaceManager(t, newManager())
		releases := 0
		tx := &fakeTx{commitErr: errors.New("commit failed")}
		put(manager, "tx1", tx, func() { releases++ })
		_, err := Commit("tx1", "", false)
		assert.EqualError(t, err, "commit failed")
		assert.Equal(t, 1, releases)
		assert.True(t, tx.closed)
		assert.True(t, tx.commit)
		assert.Equal(t, 0, len(manager.txnPool))
	})

	t.Run("expiry", func(t *testing.T) {
		replaceManager(t, &txnManager{
			txnPool: make(map[string]*TxnWrap),
			timeout: time.Minute,
		})
		expiredReleases := 0
		freshReleases := 0
		expiredTx := &fakeTx{}
		freshTx := &fakeTx{}
		manager.txnPool["old"] = &TxnWrap{
			id:      "old",
			aTime:   time.Now().Add(-2 * time.Minute),
			txn:     expiredTx,
			kvBase:  &basemanager.Base{ID: "base"},
			release: func() { expiredReleases++ },
		}
		manager.txnPool["new"] = &TxnWrap{
			id:      "new",
			aTime:   time.Now(),
			txn:     freshTx,
			kvBase:  &basemanager.Base{ID: "base"},
			release: func() { freshReleases++ },
		}
		manager.execClean()
		assert.Equal(t, 1, expiredReleases)
		assert.Equal(t, 0, freshReleases)
		assert.True(t, expiredTx.closed)
		assert.False(t, freshTx.closed)
	})

	t.Run("shutdown", func(t *testing.T) {
		closer := z.NewCloser(1)
		replaceManager(t, &txnManager{
			txnPool: make(map[string]*TxnWrap),
			closer:  closer,
		})
		go func() {
			<-closer.HasBeenClosed()
			closer.Done()
		}()
		releases := 0
		tx := &fakeTx{}
		put(manager, "tx1", tx, func() { releases++ })
		Shutdown()
		assert.Equal(t, 1, releases)
		assert.True(t, tx.closed)
	})
}

func putOwnerTxn(m *txnManager, id string, tx kv.Txn, release func()) *TxnWrap {
	wrap := &TxnWrap{
		id:       id,
		userName: "owner",
		aTime:    time.Now(),
		txn:      tx,
		kvBase:   &basemanager.Base{ID: "base"},
		release:  release,
	}
	m.txnPool[id] = wrap
	return wrap
}

func TestFinishExecKeepsOrAborts(t *testing.T) {
	replaceManager(t, &txnManager{txnPool: make(map[string]*TxnWrap)})
	releases := 0
	tx := &fakeTx{}
	putOwnerTxn(manager, "tx1", tx, func() { releases++ })

	got, err := StartExec("tx1", "owner", false)
	assert.Nil(t, err)
	got.FinishExec(nil)
	assert.False(t, tx.closed)
	assert.False(t, tx.commit)
	assert.Equal(t, 0, releases)
	_, ok := manager.txnPool["tx1"]
	assert.True(t, ok)

	got, err = StartExec("tx1", "owner", false)
	assert.Nil(t, err)
	got.FinishExec(errors.New("unique index"))
	assert.True(t, tx.closed)
	assert.False(t, tx.commit)
	assert.Equal(t, 1, releases)
	_, ok = manager.txnPool["tx1"]
	assert.False(t, ok)

	_, err = StartExec("tx1", "owner", false)
	assert.ErrorIs(t, err, ErrTxnNotFound)
	_, err = Commit("tx1", "owner", false)
	assert.ErrorIs(t, err, ErrTxnNotFound)
	err = Rollback("tx1", "owner", false)
	assert.ErrorIs(t, err, ErrTxnNotFound)
}

func TestStartExecAndCommitBusy(t *testing.T) {
	replaceManager(t, &txnManager{txnPool: make(map[string]*TxnWrap)})
	releases := 0
	tx := &fakeTx{}
	putOwnerTxn(manager, "tx1", tx, func() { releases++ })

	got, err := StartExec("tx1", "owner", false)
	assert.Nil(t, err)
	_, err = StartExec("tx1", "owner", false)
	assert.ErrorIs(t, err, ErrTxnBusy)
	_, err = Commit("tx1", "owner", false)
	assert.ErrorIs(t, err, ErrTxnBusy)
	assert.False(t, tx.closed)
	assert.False(t, tx.commit)
	assert.Equal(t, 0, releases)
	_, ok := manager.txnPool["tx1"]
	assert.True(t, ok)
	got.FinishExec(nil)
}

func TestRollbackWaitsForExec(t *testing.T) {
	waitForRollback := func(t *testing.T) <-chan error {
		t.Helper()
		returned := make(chan error, 1)
		go func() {
			returned <- Rollback("tx1", "owner", false)
		}()
		select {
		case err := <-returned:
			t.Fatalf("rollback returned before FinishExec: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		manager.lock.RLock()
		_, ok := manager.txnPool["tx1"]
		manager.lock.RUnlock()
		assert.True(t, ok)
		return returned
	}

	t.Run("finish nil rolls back", func(t *testing.T) {
		replaceManager(t, &txnManager{txnPool: make(map[string]*TxnWrap)})
		releases := 0
		tx := &fakeTx{}
		putOwnerTxn(manager, "tx1", tx, func() { releases++ })
		got, err := StartExec("tx1", "owner", false)
		assert.Nil(t, err)

		returned := waitForRollback(t)
		got.FinishExec(nil)
		assert.Nil(t, <-returned)
		assert.Equal(t, 1, releases)
		assert.True(t, tx.closed)
		assert.False(t, tx.commit)
		_, ok := manager.txnPool["tx1"]
		assert.False(t, ok)
	})

	t.Run("finish err leaves rollback not found", func(t *testing.T) {
		replaceManager(t, &txnManager{txnPool: make(map[string]*TxnWrap)})
		releases := 0
		tx := &fakeTx{}
		putOwnerTxn(manager, "tx1", tx, func() { releases++ })
		got, err := StartExec("tx1", "owner", false)
		assert.Nil(t, err)

		returned := waitForRollback(t)
		got.FinishExec(errors.New("unique index"))
		assert.ErrorIs(t, <-returned, ErrTxnNotFound)
		assert.Equal(t, 1, releases)
		assert.True(t, tx.closed)
		assert.False(t, tx.commit)
	})
}

func TestExecCleanSkipsBusy(t *testing.T) {
	replaceManager(t, &txnManager{
		txnPool: make(map[string]*TxnWrap),
		timeout: time.Minute,
	})
	releases := 0
	tx := &fakeTx{}
	putOwnerTxn(manager, "tx1", tx, func() { releases++ })

	got, err := StartExec("tx1", "owner", false)
	assert.Nil(t, err)
	got.lock.Lock()
	got.aTime = time.Now().Add(-2 * time.Minute)
	got.lock.Unlock()

	manager.execClean()
	_, ok := manager.txnPool["tx1"]
	assert.True(t, ok)
	assert.False(t, tx.closed)
	assert.Equal(t, 0, releases)

	got.FinishExec(nil)
	manager.execClean()
	_, ok = manager.txnPool["tx1"]
	assert.False(t, ok)
	assert.True(t, tx.closed)
	assert.Equal(t, 1, releases)
}

func TestBeginTxnRequiresFDB(t *testing.T) {
	prev := option.Storage.Backend
	option.Storage.Backend = "pebble"
	t.Cleanup(func() { option.Storage.Backend = prev })

	id, err := BeginTxn(nil, "owner")
	assert.Empty(t, id)
	assert.ErrorIs(t, err, ErrTxnNotSupported)
}
