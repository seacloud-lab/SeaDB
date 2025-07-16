package sqltxn

import (
	"testing"
	"time"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/ristretto/z"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/stretchr/testify/assert"
)

type fakeTx struct {
	commit  bool
	discard bool
}

func (f *fakeTx) Get(_ []byte) (db.Item, error) {
	return nil, nil
}

func (f *fakeTx) Set(_, _ []byte) error {
	return nil
}

func (f *fakeTx) Delete(_ []byte) error {
	return nil
}

func (f *fakeTx) Commit() error {
	f.commit = true
	return nil
}

func (f *fakeTx) Discard() {
	f.discard = true
}

func (f *fakeTx) NewIterator(_ badger.IteratorOptions) db.Iterator {
	return nil
}

func (f *fakeTx) ReadTs() uint64 {
	return 0
}

func TestCleanTransaction(t *testing.T) {
	manager = &txnManager{
		txnPool:       make(map[string]*TxnWrap),
		timeout:       1 * time.Minute,
		closer:        z.NewCloser(1),
		cleanInterval: time.Second * 1,
	}
	fakeBase := &basemanager.Base{ID: "baseId"}
	manager.txnPool["tx1"] = &TxnWrap{
		id:     "tx1",
		aTime:  time.Now().Add(-2 * time.Minute),
		txn:    &fakeTx{},
		kvBase: fakeBase,
	}
	manager.txnPool["tx2"] = &TxnWrap{
		id:     "tx2",
		aTime:  time.Now(),
		txn:    &fakeTx{},
		kvBase: fakeBase,
	}
	manager.execClean()

	_, ok := manager.txnPool["tx1"]
	assert.False(t, ok)
	_, ok = manager.txnPool["tx2"]
	assert.True(t, ok)
}

func TestCommit(t *testing.T) {
	manager = &txnManager{
		txnPool: make(map[string]*TxnWrap),
	}
	fakeBase := &basemanager.Base{ID: "baseId"}
	fakeTxn := &fakeTx{}
	manager.txnPool["tx1"] = &TxnWrap{
		txn:       fakeTxn,
		kvBase:    fakeBase,
		id:        "tx1",
		tableName: map[string]struct{}{"1": {}, "2": {}},
	}

	tables, err := Commit("tx1")
	assert.Nil(t, err)
	assert.Equal(t, 2, len(tables))

	assert.True(t, fakeTxn.commit)
	assert.False(t, fakeTxn.discard)

	assert.Equal(t, 0, len(manager.txnPool))
}

func TestRollback(t *testing.T) {
	manager = &txnManager{
		txnPool: make(map[string]*TxnWrap),
	}
	fakeBase := &basemanager.Base{ID: "baseId"}
	fakeTxn := &fakeTx{}
	manager.txnPool["tx1"] = &TxnWrap{
		txn:    fakeTxn,
		kvBase: fakeBase,
		id:     "tx1",
	}

	Rollback("tx1")
	assert.False(t, fakeTxn.commit)
	assert.True(t, fakeTxn.discard)

	assert.Equal(t, 0, len(manager.txnPool))
}
