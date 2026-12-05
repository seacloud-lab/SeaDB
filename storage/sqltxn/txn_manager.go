package sqltxn

import (
	"errors"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/dgraph-io/ristretto/z"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

var ErrTxnNotFound = errors.New("the transaction not found, it may have expired")

var manager *txnManager

type txnManager struct {
	lock          sync.RWMutex
	txnPool       map[string]*TxnWrap // txn-id -> txn
	timeout       time.Duration
	cleanInterval time.Duration
	closer        *z.Closer
	stopping      bool
	shutdownOnce  sync.Once
}

func Init() {
	manager = &txnManager{
		txnPool:       make(map[string]*TxnWrap),
		timeout:       time.Duration(option.General.TransactionTimeout) * time.Second,
		closer:        z.NewCloser(1),
		cleanInterval: time.Second * 10,
	}
	go manager.cleanTxn()
}

func Shutdown() {
	manager.shutdown()
}

func (m *txnManager) shutdown() {
	m.shutdownOnce.Do(func() {
		m.lock.Lock()
		m.stopping = true
		m.lock.Unlock()

		m.closer.SignalAndWait()
		for _, txn := range m.snapshot() {
			txn.execLock.Lock()
			m.finish(txn, false, time.Time{})
			txn.execLock.Unlock()
		}
	})
}

type TxnWrap struct {
	id                 string
	txn                kv.Txn
	kvBase             *basemanager.Base
	closeBase          func()
	releaseExplicitTxn func()
	execLock           sync.Mutex

	lock      sync.RWMutex // guards activity, ended and tableName
	aTime     time.Time
	ended     bool
	tableName map[string]struct{} // record updated tables for updating metadata
}

func (t *TxnWrap) SetTable(tableName string) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.ended {
		return
	}
	if t.tableName == nil {
		t.tableName = make(map[string]struct{})
	}
	t.tableName[tableName] = struct{}{}
}

// GetTxn returns the legacy unguarded handle, or nil after the transaction ends.
func (t *TxnWrap) GetTxn() kv.Txn {
	t.lock.RLock()
	defer t.lock.RUnlock()
	if t.ended {
		return nil
	}
	return t.txn
}

func (t *TxnWrap) GetBase() *basemanager.Base {
	return t.kvBase
}

// WithTxn serializes run with other WithTxn calls and transaction termination.
func (t *TxnWrap) WithTxn(run func(*basemanager.Base, kv.Txn) error) error {
	t.execLock.Lock()
	defer t.execLock.Unlock()
	if !t.touch() {
		return ErrTxnNotFound
	}
	defer t.touch()
	return run(t.kvBase, t.txn)
}

func (t *TxnWrap) touch() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.ended {
		return false
	}
	t.aTime = time.Now()
	return true
}

// BeginTxn takes ownership of base on success.
func BeginTxn(base *basemanager.Base) (string, error) {
	id, err := uuid.NewUUID()
	if err != nil {
		return "", err
	}

	releaseExplicitTxn, err := base.ReserveExplicitTxn()
	if err != nil {
		return "", err
	}
	txn, err := base.NewWriteTx()
	if err != nil {
		releaseExplicitTxn()
		return "", err
	}
	// An explicit SQL transaction must not commit FoundationDB segments before COMMIT.
	if explicit, ok := txn.(kv.ExplicitTransaction); ok {
		explicit.DisableSegmentCommit()
	}

	strId := id.String()
	m := manager
	m.lock.Lock()
	if m.stopping {
		m.lock.Unlock()
		txn.Close()
		releaseExplicitTxn()
		return "", ErrTxnNotFound
	}
	m.txnPool[strId] = &TxnWrap{
		id:                 strId,
		aTime:              time.Now(),
		txn:                txn,
		kvBase:             base,
		closeBase:          base.Close,
		releaseExplicitTxn: releaseExplicitTxn,
	}
	m.lock.Unlock()
	return strId, nil
}

func Commit(txnId string) (map[string]struct{}, error) {
	return manager.end(txnId, true)
}

func Rollback(txnId string) {
	manager.end(txnId, false)
}

func GetTxn(txnId string) (*TxnWrap, error) {
	txn := manager.lookup(txnId)
	if txn == nil || !txn.touch() {
		return nil, ErrTxnNotFound
	}
	return txn, nil
}

// LookupTxn returns a live handle without refreshing its activity.
func LookupTxn(txnId string) (*TxnWrap, error) {
	return manager.lookupActive(txnId)
}

func (m *txnManager) lookupActive(id string) (*TxnWrap, error) {
	txn := m.lookup(id)
	if txn == nil {
		return nil, ErrTxnNotFound
	}
	txn.lock.RLock()
	defer txn.lock.RUnlock()
	if txn.ended {
		return nil, ErrTxnNotFound
	}
	return txn, nil
}

func (m *txnManager) lookup(id string) *TxnWrap {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.txnPool[id]
}

func (m *txnManager) snapshot() []*TxnWrap {
	m.lock.RLock()
	defer m.lock.RUnlock()
	txns := make([]*TxnWrap, 0, len(m.txnPool))
	for _, txn := range m.txnPool {
		txns = append(txns, txn)
	}
	return txns
}

func (m *txnManager) end(id string, commit bool) (map[string]struct{}, error) {
	txn := m.lookup(id)
	if txn == nil {
		return nil, ErrTxnNotFound
	}
	txn.execLock.Lock()
	defer txn.execLock.Unlock()
	return m.finish(txn, commit, time.Time{})
}

// finish requires execLock. Keep the pool entry until Close returns so Shutdown
// can wait for resource release even when another operation ended the transaction.
func (m *txnManager) finish(txn *TxnWrap, commit bool, expiryCheck time.Time) (map[string]struct{}, error) {
	txn.lock.Lock()
	if txn.ended || (!expiryCheck.IsZero() && expiryCheck.Sub(txn.aTime) <= m.timeout) || m.lookup(txn.id) != txn {
		txn.lock.Unlock()
		return nil, ErrTxnNotFound
	}
	txn.ended = true
	tables := txn.tableName
	txn.lock.Unlock()

	defer func() {
		m.lock.Lock()
		delete(m.txnPool, txn.id)
		m.lock.Unlock()
	}()
	if txn.closeBase != nil {
		defer txn.closeBase()
	}
	if txn.releaseExplicitTxn != nil {
		defer txn.releaseExplicitTxn()
	}
	defer txn.txn.Close()

	if commit {
		return tables, txn.txn.Commit()
	}
	return nil, nil
}

func (m *txnManager) cleanTxn() {
	defer m.closer.Done()
	ticker := time.NewTicker(m.cleanInterval)

	for {
		select {
		case <-m.closer.HasBeenClosed():
			ticker.Stop()
			return
		case <-ticker.C:
			m.execClean()
		}
	}
}

func (m *txnManager) execClean() {
	for _, txn := range m.snapshot() {
		if !txn.execLock.TryLock() {
			continue
		}
		_, err := m.finish(txn, false, time.Now())
		txn.execLock.Unlock()
		if err == nil {
			log.Infof("clean expired transaction: %s, baseId: %s", txn.id, txn.kvBase.ID)
		}
	}
}
