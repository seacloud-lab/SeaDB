package sqltxn

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/dgraph-io/ristretto/z"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeTx struct {
	commit    bool
	closed    bool
	onClose   func()
	commitErr error
}

func (f *fakeTx) Close() {
	f.closed = true
	if f.onClose != nil {
		f.onClose()
	}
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

func TestCleanTransaction(t *testing.T) {
	m, expired := newTestTxnManager(&fakeTx{})
	expired.aTime = time.Now().Add(-2 * m.timeout)
	active := &TxnWrap{id: "tx2", aTime: time.Now(), txn: &fakeTx{}, kvBase: expired.kvBase}
	m.txnPool[active.id] = active
	m.execClean()

	assert.Nil(t, m.lookup(expired.id))
	assert.Same(t, active, m.lookup(active.id))
}

func TestCommit(t *testing.T) {
	fakeTxn := &fakeTx{}
	m, txn := newTestTxnManager(fakeTxn)
	txn.SetTable("1")
	txn.SetTable("2")

	tables, err := m.end(txn.id, true)
	require.NoError(t, err)
	assert.Equal(t, map[string]struct{}{"1": {}, "2": {}}, tables)

	assert.True(t, fakeTxn.commit)
	assert.True(t, fakeTxn.closed)
	assert.Nil(t, m.lookup(txn.id))
}

func TestRollback(t *testing.T) {
	fakeTxn := &fakeTx{}
	m, txn := newTestTxnManager(fakeTxn)
	_, err := m.end(txn.id, false)
	require.NoError(t, err)
	assert.False(t, fakeTxn.commit)
	assert.True(t, fakeTxn.closed)
	assert.Nil(t, m.lookup(txn.id))
}

func newTestTxnManager(tx kv.Txn) (*txnManager, *TxnWrap) {
	txn := &TxnWrap{id: "tx1", txn: tx, kvBase: &basemanager.Base{ID: "baseId"}, aTime: time.Now()}
	return &txnManager{txnPool: map[string]*TxnWrap{txn.id: txn}, timeout: time.Minute}, txn
}

func TestLookupTxnDoesNotRefreshActivity(t *testing.T) {
	m, txn := newTestTxnManager(&fakeTx{})
	lastActivity := time.Now().Add(-m.timeout / 2)
	txn.aTime = lastActivity

	handle, err := m.lookupActive(txn.id)
	require.NoError(t, err)
	require.Same(t, txn, handle)
	require.Equal(t, lastActivity, txn.aTime)

	require.NoError(t, handle.WithTxn(func(_ *basemanager.Base, _ kv.Txn) error { return nil }))
	require.True(t, txn.aTime.After(lastActivity))
}

func TestTxnEndWaitsForExecution(t *testing.T) {
	for _, tc := range []struct {
		name   string
		commit bool
	}{
		{name: "commit", commit: true},
		{name: "rollback"},
		{name: "shutdown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			closeStarted := make(chan struct{})
			tx := &fakeTx{onClose: func() { close(closeStarted) }}
			m, txn := newTestTxnManager(tx)
			m.closer = z.NewCloser(0)

			executing, continueExec := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(continueExec) })
			defer release()
			execDone := make(chan error, 1)
			go func() {
				execDone <- txn.WithTxn(func(_ *basemanager.Base, _ kv.Txn) error {
					close(executing)
					<-continueExec
					txn.SetTable("updated")
					return nil
				})
			}()
			<-executing

			ending := make(chan struct{})
			type endResult struct {
				tables map[string]struct{}
				err    error
			}
			ended := make(chan endResult, 1)
			go func() {
				close(ending)
				if tc.name == "shutdown" {
					m.shutdown()
					ended <- endResult{}
					return
				}
				tables, err := m.end(txn.id, tc.commit)
				ended <- endResult{tables, err}
			}()
			<-ending
			select {
			case <-closeStarted:
				t.Fatal("transaction closed while execution was blocked")
			case <-time.After(20 * time.Millisecond):
			}
			release()
			require.NoError(t, <-execDone)
			result := <-ended
			require.NoError(t, result.err)
			if tc.commit {
				require.Contains(t, result.tables, "updated")
			}
			require.Equal(t, tc.commit, tx.commit)
			require.True(t, tx.closed)
			require.Nil(t, m.lookup(txn.id))
		})
	}
}

func TestTxnExecutionWaitsForCloseThenRejectsEnded(t *testing.T) {
	closing, continueClose := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(continueClose) })
	defer release()
	commitErr := errors.New("commit result unknown")
	tx := &fakeTx{
		commitErr: commitErr,
		onClose: func() {
			close(closing)
			<-continueClose
		},
	}
	m, txn := newTestTxnManager(tx)
	baseClosed := false
	txn.closeBase = func() { baseClosed = true }
	reservationReleased := make(chan struct{})
	txn.releaseExplicitTxn = func() { close(reservationReleased) }
	commitDone := make(chan error, 1)
	go func() {
		_, err := m.end(txn.id, true)
		commitDone <- err
	}()
	<-closing

	executing := make(chan struct{})
	execDone := make(chan error, 1)
	go func() {
		close(executing)
		execDone <- txn.WithTxn(func(_ *basemanager.Base, _ kv.Txn) error {
			return errors.New("ended transaction was executed")
		})
	}()
	<-executing
	select {
	case err := <-execDone:
		t.Fatalf("execution returned before Close finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.Same(t, txn, m.lookup(txn.id))
	require.Nil(t, txn.GetTxn())
	select {
	case <-reservationReleased:
		t.Fatal("released the explicit reservation before Close finished")
	default:
	}
	release()
	require.ErrorIs(t, <-commitDone, commitErr)
	select {
	case <-reservationReleased:
	default:
		t.Fatal("did not release the explicit reservation after Close")
	}
	require.ErrorIs(t, <-execDone, ErrTxnNotFound)
	_, err := m.end(txn.id, false)
	require.ErrorIs(t, err, ErrTxnNotFound)
	require.True(t, baseClosed)
	require.Nil(t, m.lookup(txn.id))
}

func TestTxnTimeoutSkipsExecutionAndRechecksActivity(t *testing.T) {
	tx := new(fakeTx)
	m, txn := newTestTxnManager(tx)
	makeExpired := func() {
		txn.lock.Lock()
		txn.aTime = time.Now().Add(-2 * m.timeout)
		txn.lock.Unlock()
	}

	require.NoError(t, txn.WithTxn(func(_ *basemanager.Base, _ kv.Txn) error {
		makeExpired()
		m.execClean()
		require.Same(t, txn, m.lookup(txn.id))
		require.False(t, tx.closed)
		return nil
	}))
	m.execClean()
	require.Same(t, txn, m.lookup(txn.id))
	require.False(t, tx.closed)

	makeExpired()
	m.execClean()
	require.Nil(t, m.lookup(txn.id))
	require.True(t, tx.closed)
	require.ErrorIs(t, txn.WithTxn(func(_ *basemanager.Base, _ kv.Txn) error {
		return errors.New("expired transaction was executed")
	}), ErrTxnNotFound)
}
