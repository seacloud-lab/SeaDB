package sqltxn

import (
	"testing"
	"time"

	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/dgraph-io/ristretto/z"
	"github.com/stretchr/testify/assert"
)

type fakeTx struct {
	commit bool
	closed bool
}

func (f *fakeTx) Close() {
	f.closed = true
}

func (f *fakeTx) Commit() error {
	f.commit = true
	return nil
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
	assert.False(t, fakeTxn.closed)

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
	assert.True(t, fakeTxn.closed)

	assert.Equal(t, 0, len(manager.txnPool))
}
