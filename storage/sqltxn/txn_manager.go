package sqltxn

import (
	"errors"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"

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
		txn.txn.Discard()
		txn.kvBase.Close(false)
	}
}

type TxnWrap struct {
	id        string
	txn       db.Txn
	aTime     time.Time
	tableName map[string]struct{} // record updated tables for updating metadata
	kvBase    *basemanager.Base
	lock      sync.RWMutex // sync for read/write txn info like aTime and tableName
}

func (t *TxnWrap) SetTable(tableName string) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.tableName == nil {
		t.tableName = make(map[string]struct{})
	}
	t.tableName[tableName] = struct{}{}
}

func (t *TxnWrap) GetTxn() db.Txn {
	return t.txn
}

func (t *TxnWrap) GetBase() *basemanager.Base {
	return t.kvBase
}

func BeginTxn(base *basemanager.Base) (string, error) {
	id, err := uuid.NewUUID()
	if err != nil {
		return "", err
	}

	txn, err := base.NewWriteTx()
	if err != nil {
		return "", err
	}

	manager.lock.Lock()
	defer manager.lock.Unlock()

	strId := id.String()
	manager.txnPool[strId] = &TxnWrap{
		id:     strId,
		aTime:  time.Now(),
		txn:    txn,
		kvBase: base,
	}

	return strId, nil
}

func Commit(txnId string) (map[string]struct{}, error) {
	var txnWrap *TxnWrap
	var ok bool
	manager.lock.Lock()
	if txnWrap, ok = manager.txnPool[txnId]; ok {
		delete(manager.txnPool, txnId)
		manager.lock.Unlock()
	} else {
		manager.lock.Unlock()
		return nil, ErrTxnNotFound
	}

	// lock for txnWrap.tableName memory visible
	txnWrap.lock.RLock()
	// remove reference
	defer func() {
		txnWrap.lock.RUnlock()
		txnWrap.kvBase.Close(false)
	}()
	return txnWrap.tableName, txnWrap.txn.Commit()
}

func Rollback(txnId string) {
	manager.lock.Lock()
	if txnWrap, ok := manager.txnPool[txnId]; ok {
		delete(manager.txnPool, txnId)
		manager.lock.Unlock()
		txnWrap.txn.Discard()
		txnWrap.kvBase.Close(false)
	} else {
		manager.lock.Unlock()
	}
}

func GetTxn(txnId string) (*TxnWrap, error) {
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	if txn, ok := manager.txnPool[txnId]; ok {
		txn.lock.Lock()
		txn.aTime = time.Now()
		txn.lock.Unlock()
		return txn, nil
	}
	return nil, ErrTxnNotFound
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
		txn.txn.Discard()
		txn.kvBase.Close(false)
		log.Infof("clean expired transaction: %s, baseId: %s", txn.id, txn.kvBase.ID)
		delete(m.txnPool, txn.id)
	}
}
