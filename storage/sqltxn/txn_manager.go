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

var (
	ErrTxnNotFound         = errors.New("the transaction not found, it may have expired")
	ErrTxnPermissionDenied = errors.New("permission denied")
	ErrTxnBusy             = errors.New("transaction is busy")
	ErrTxnNotSupported     = errors.New("transactions require the FoundationDB storage backend")
)

var manager *txnManager

type txnManager struct {
	lock          sync.RWMutex
	txnPool       map[string]*TxnWrap // txn-id -> txn
	timeout       time.Duration
	cleanInterval time.Duration
	closer        *z.Closer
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
	manager.closer.SignalAndWait()
	for _, txn := range manager.txnPool {
		txn.execLock.Lock()
		txn.discard()
		txn.execLock.Unlock()
	}
}

type TxnWrap struct {
	id        string
	txn       kv.Txn
	aTime     time.Time
	userName  string
	tableName map[string]struct{} // record updated tables for updating metadata
	kvBase    *basemanager.Base
	release   func()
	lock      sync.RWMutex // sync for read/write txn info like aTime and tableName
	// execLock serializes use of this transaction. Removal, done, close, and
	// base release happen only while it is held.
	execLock sync.Mutex
	done     bool
}

// discard closes the transaction and releases its base. The caller must hold execLock.
func (t *TxnWrap) discard() {
	t.done = true
	t.txn.Close()
	t.release()
}

func (t *TxnWrap) checkUser(userName string, isJWT bool) error {
	if isJWT || userName != t.userName {
		return ErrTxnPermissionDenied
	}
	return nil
}

func (t *TxnWrap) SetTable(tableName string) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.tableName == nil {
		t.tableName = make(map[string]struct{})
	}
	t.tableName[tableName] = struct{}{}
}

func (t *TxnWrap) GetTxn() kv.Txn {
	return t.txn
}

func (t *TxnWrap) GetBase() *basemanager.Base {
	return t.kvBase
}

func BeginTxn(base *basemanager.Base, userName string) (string, error) {
	if option.Storage.Backend != "fdb" {
		return "", ErrTxnNotSupported
	}

	id, err := uuid.NewUUID()
	if err != nil {
		return "", err
	}

	txn, err := base.NewExplicitWriteTx()
	if err != nil {
		return "", err
	}

	manager.lock.Lock()
	defer manager.lock.Unlock()

	strId := id.String()
	manager.txnPool[strId] = &TxnWrap{
		id:       strId,
		aTime:    time.Now(),
		userName: userName,
		txn:      txn,
		kvBase:   base,
		release:  base.Close,
	}

	return strId, nil
}

func Commit(txnId, userName string, isJWT bool) (map[string]struct{}, error) {
	manager.lock.Lock()
	txnWrap, ok := manager.txnPool[txnId]
	if !ok {
		manager.lock.Unlock()
		return nil, ErrTxnNotFound
	}
	if err := txnWrap.checkUser(userName, isJWT); err != nil {
		manager.lock.Unlock()
		return nil, err
	}
	if !txnWrap.execLock.TryLock() {
		manager.lock.Unlock()
		return nil, ErrTxnBusy
	}
	delete(manager.txnPool, txnId)
	manager.lock.Unlock()
	defer func() {
		txnWrap.discard()
		txnWrap.execLock.Unlock()
	}()

	// lock for txnWrap.tableName memory visible
	txnWrap.lock.RLock()
	// remove reference
	defer func() {
		txnWrap.lock.RUnlock()
	}()
	return txnWrap.tableName, txnWrap.txn.Commit()
}

func Rollback(txnId, userName string, isJWT bool) error {
	manager.lock.Lock()
	txnWrap, ok := manager.txnPool[txnId]
	if !ok {
		manager.lock.Unlock()
		return ErrTxnNotFound
	}
	if err := txnWrap.checkUser(userName, isJWT); err != nil {
		manager.lock.Unlock()
		return err
	}
	manager.lock.Unlock()

	txnWrap.execLock.Lock()
	if txnWrap.done {
		txnWrap.execLock.Unlock()
		return ErrTxnNotFound
	}
	manager.lock.Lock()
	delete(manager.txnPool, txnWrap.id)
	manager.lock.Unlock()
	txnWrap.discard()
	txnWrap.execLock.Unlock()
	return nil
}

func StartExec(txnId, userName string, isJWT bool) (*TxnWrap, error) {
	manager.lock.RLock()
	txn, ok := manager.txnPool[txnId]
	if !ok {
		manager.lock.RUnlock()
		return nil, ErrTxnNotFound
	}
	if err := txn.checkUser(userName, isJWT); err != nil {
		manager.lock.RUnlock()
		return nil, err
	}
	if !txn.execLock.TryLock() {
		manager.lock.RUnlock()
		return nil, ErrTxnBusy
	}
	manager.lock.RUnlock()
	txn.lock.Lock()
	txn.aTime = time.Now()
	txn.lock.Unlock()
	return txn, nil
}

func (t *TxnWrap) FinishExec(err error) {
	if err == nil {
		t.execLock.Unlock()
		return
	}
	manager.lock.Lock()
	delete(manager.txnPool, t.id)
	manager.lock.Unlock()
	t.discard()
	t.execLock.Unlock()
}

// GetTxnBaseID looks up the base for authorization without refreshing the transaction.
func GetTxnBaseID(txnId, userName string, isJWT bool) (string, error) {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	txn, ok := manager.txnPool[txnId]
	if !ok {
		return "", ErrTxnNotFound
	}
	if err := txn.checkUser(userName, isJWT); err != nil {
		return "", err
	}
	return txn.kvBase.ID, nil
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
	now := time.Now()
	removeList := make([]*TxnWrap, 0)

	m.lock.RLock()
	for _, txn := range m.txnPool {
		txn.lock.RLock()
		if now.Sub(txn.aTime) > m.timeout {
			removeList = append(removeList, txn)
		}
		txn.lock.RUnlock()
	}
	m.lock.RUnlock()

	if len(removeList) == 0 {
		return
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	for _, txn := range removeList {
		if !txn.execLock.TryLock() {
			continue
		}
		if txn.done {
			txn.execLock.Unlock()
			continue
		}
		// StartExec can refresh aTime after this transaction was selected.
		txn.lock.RLock()
		fresh := now.Sub(txn.aTime) <= m.timeout
		txn.lock.RUnlock()
		if fresh {
			txn.execLock.Unlock()
			continue
		}
		delete(m.txnPool, txn.id)
		txn.discard()
		log.Infof("clean expired transaction: %s, baseId: %s", txn.id, txn.kvBase.ID)
		txn.execLock.Unlock()
	}
}
