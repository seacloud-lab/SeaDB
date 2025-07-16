package kvstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	backgroundCacheGCCloser = z.NewCloser(1)

	ErrKvStoreNotExist = fmt.Errorf("KvStore not exist")

	// storeCache provides a cache for all opened stores
	storeCache      = make(map[string]*KvStore)
	storeCacheMutex = sync.Mutex{}

	// This is a design to improve concurrency and avoid all stores sharing a lock
	// if there is a goroutine that is opening/closing the same KvStore, this map will contain a channel
	// to notify other goroutine the operation was finished.
	storeReady = make(map[string]chan struct{})

	storageDir string
)

const (
	DefaultBadgerOption = 0
	RaftBadgerOption    = 1
	ValueLogFileSize    = 1<<30 - 1
	ValueThreshold      = 1024 * 1
	MemTableSize        = 1024 * 1024 * 1
)

// KvStore is a simple wrapper around badger.DB instance.
// It prevents opening a badger.DB instance twice and prevents concurrent opening/closing of an instance.
type KvStore struct {
	db          *badger.DB
	ID          string
	lastVisited time.Time
	refCount    int
}

// Init KvStore should be Init before any data operations.
func Init(dir string) {
	storageDir = dir
	err := os.MkdirAll(storageDir, os.ModePerm)
	if err != nil && os.IsNotExist(err) {
		log.Fatalf("could not create data dir %v", err)
	}
	backgroundCacheGCCloser = z.NewCloser(1)

	go backgroundCacheGC()

}

// Shutdown closes all opened bases to prevent data loss. It is not safe to
// keep accessing a base while closing, thus we should stop all goroutines that
// would access the base before calling this function.
func Shutdown() {

	backgroundCacheGCCloser.SignalAndWait()

	for _, store := range storeCache {
		// balance the refCount before closing
		storeCacheMutex.Lock()
		store.refCount++
		storeCacheMutex.Unlock()
		store.Close(true)
	}

}

func (s *KvStore) Stream(readTs uint64) *badger.Stream {

	s.lastVisited = time.Now()

	return s.db.NewStreamAt(readTs)
}

func (s *KvStore) StreamWriter() *badger.StreamWriter {
	s.lastVisited = time.Now()
	return s.db.NewStreamWriter()
}

func (s *KvStore) NewStream() *badger.Stream {
	return s.db.NewStream()
}

func (s *KvStore) NewManagedWriteBatch() *badger.WriteBatch {
	s.lastVisited = time.Now()

	return s.db.NewManagedWriteBatch()
}

func (s *KvStore) NewWriteTxnAt(ts uint64) *badger.Txn {
	return s.db.NewTransactionAt(ts, true)
}

func (s *KvStore) NewReadTxnAt(ts uint64) *badger.Txn {
	return s.db.NewTransactionAt(ts, false)
}

func (s *KvStore) SetDiscardTs(ts uint64) {
	s.db.SetDiscardTs(ts)
}

func (s *KvStore) Backup(w io.Writer, since uint64) (uint64, error) {
	return s.db.Backup(w, since)
}

func withRaftOption(id string) (*badger.DB, error) {
	opts := badger.DefaultOptions(path.Join(storageDir, id))

	opts = opts.WithLoggingLevel(badger.ERROR)

	// reduce memory consumption by using fewer and smaller memtables
	opts = opts.WithMemTableSize(MemTableSize)

	opts = opts.WithValueThreshold(ValueThreshold)

	opts = opts.WithNumMemtables(1)

	// use one goroutine to reduce the memory consumption of streams
	opts = opts.WithNumGoroutines(1)

	// improve reliability by flushing every transaction to the disk
	opts = opts.WithSyncWrites(true)

	opts = opts.WithDetectConflicts(false)

	return badger.OpenManaged(opts)
}

func withDefaultOption(id string) (*badger.DB, error) {

	opts := badger.DefaultOptions(path.Join(storageDir, id))

	opts = opts.WithLoggingLevel(badger.ERROR)

	// reduce memory consumption by using fewer and smaller memtables
	opts = opts.WithMemTableSize(MemTableSize)

	opts = opts.WithValueThreshold(ValueThreshold)

	opts = opts.WithNumMemtables(1)

	// use one goroutine to reduce the memory consumption of streams
	opts = opts.WithNumGoroutines(1)

	// improve reliability by flushing every transaction to the disk
	opts = opts.WithSyncWrites(true)

	return badger.Open(opts)
}

// GetKvStore return the kvStore instance.
func GetKvStore(id string, create bool, opt int) (*KvStore, error) {
	id = strings.ToLower(id)

	if !create {
		if !CheckExists(id) {
			return nil, ErrKvStoreNotExist
		}
	}

	for {
		storeCacheMutex.Lock()
		if store, ok := storeCache[id]; ok {
			store.refCount++
			store.lastVisited = time.Now()
			storeCacheMutex.Unlock()
			return store, nil
		}

		// another goroutine is doing loading, we just wait.
		if ready, ok := storeReady[id]; ok {
			storeCacheMutex.Unlock()
			<-ready
			continue
		}

		ready := make(chan struct{})
		storeReady[id] = ready
		storeCacheMutex.Unlock()

		store := &KvStore{ID: id}
		var err error
		if opt == DefaultBadgerOption {
			store.db, err = withDefaultOption(id)
		} else if opt == RaftBadgerOption {
			store.db, err = withRaftOption(id)
		} else {
			return nil, fmt.Errorf("invalid badger option")
		}
		if err != nil {
			storeCacheMutex.Lock()
			close(ready) // wakes all goroutines waiting on the channel
			delete(storeReady, id)
			storeCacheMutex.Unlock()
			return nil, fmt.Errorf("failed to open db %v: %w", id, err)
		}

		store.refCount = 1
		store.lastVisited = time.Now()

		storeCacheMutex.Lock()
		close(ready) // wakes all goroutines waiting on the channel
		storeCache[id] = store
		delete(storeReady, id)
		storeCacheMutex.Unlock()
		return store, nil
	}
}

// Close closes a store, it is safe to close a Base multiple times.
func (s *KvStore) Close(waitForClose bool) {

	storeCacheMutex.Lock()
	s.refCount--
	storeCacheMutex.Unlock()

	if !waitForClose {
		log.Debugf("[%v] close kv store %v without waiting", utils.GoID(), s.ID)
		return
	}

	last := time.Now().Unix()
	onlyOnce := true

	// when waitForClose is true, we should close database when the reference count of base is 0.
	for {
		storeCacheMutex.Lock()
		if s.refCount <= 0 {
			if _, ok := storeReady[s.ID]; ok {
				storeCacheMutex.Unlock()
				log.Debugf("[%v] skip closing kvstore %v", utils.GoID(), s.ID)
				return
			}
			// Prevent other threads from opening it, as we need to release the base cache lock when closing db.
			ready := make(chan struct{})
			storeReady[s.ID] = ready
			delete(storeCache, s.ID)
			storeCacheMutex.Unlock()

			log.Debugf("[%v] closing kvstore %v", utils.GoID(), s.ID)

			err := s.db.Close()
			if err != nil {
				log.Errorf("failed to close database of kvsore %s: %v", s.ID, err)
			}

			log.Debugf("[%v] closed kvstore %v", utils.GoID(), s.ID)

			storeCacheMutex.Lock()
			close(ready) // wakes all goroutines waiting on the channel
			delete(storeReady, s.ID)
			storeCacheMutex.Unlock()
			return
		}

		storeCacheMutex.Unlock()
		log.Debugf("[%v] waiting kvstore %s until refcount is zero", utils.GoID(), s.ID)

		if onlyOnce && time.Now().Unix()-last > 10 {
			onlyOnce = false
			log.Errorf("can't close db of kvstore %s, because the refcount of kvstore is %d", s.ID, s.refCount)
		}
		time.Sleep(time.Second)
	}
}

func (s *KvStore) MaxVersion() uint64 {
	return s.db.MaxVersion()
}

func (s *KvStore) Flatten() error {
	return s.db.Flatten(1)
}

func (s *KvStore) RunVLogGC() error {
	for {
		err := s.db.RunValueLogGC(0.01)
		if errors.Is(err, badger.ErrNoRewrite) {
			break
		} else if err != nil {
			return fmt.Errorf("failed to run value log gc: %w", err)
		}
	}
	return nil
}

func backgroundCacheGC() {

	defer backgroundCacheGCCloser.Done()

	var err error
	var previousFound bool
	timer := time.NewTimer(time.Hour)

	for {
		select {
		case <-timer.C:
		case <-backgroundCacheGCCloser.HasBeenClosed():
			timer.Stop()
			return
		}

		if previousFound, err = kvStoreCacheGC(); err != nil {
			log.Errorf("background basecache gc error: %v", err)
		}

		if previousFound {
			timer.Reset(time.Minute)
		} else {
			timer.Reset(time.Hour)
		}
	}
}

func kvStoreCacheGC() (bool, error) {
	log.Debugf("start kv store gc")

	storeCacheMutex.Lock()

	var expired *KvStore

	for _, store := range storeCache {
		// skip clean up metabase.
		if store.ID == utils.MetabaseUUID {
			continue
		}
		if store.refCount == 0 && time.Since(store.lastVisited) > time.Hour {
			expired = store
			break
		}
	}

	if expired == nil {
		storeCacheMutex.Unlock()
		log.Debugf("end kv store gc, no expired store")
		return false, nil
	}

	// If another thread is opening the db again, that means it's been closed by backup.
	// We no longer need to close it again.
	if _, ok := storeReady[expired.ID]; ok {
		storeCacheMutex.Unlock()
		log.Debugf("end kv store gc, store %v is opening/closing", expired.ID)
		return true, nil
	}

	delete(storeCache, expired.ID)
	ready := make(chan struct{})
	storeReady[expired.ID] = ready
	storeCacheMutex.Unlock()

	log.Debugf("kv store gc is closing store %v", expired.ID)
	err := expired.db.Close()
	log.Debugf("kv store gc closed store %v", expired.ID)

	storeCacheMutex.Lock()
	close(ready) // wakes all goroutines waiting on the channel
	delete(storeReady, expired.ID)
	storeCacheMutex.Unlock()
	return true, err
}

// RemoveKvStore deletes all data of the base
func RemoveKvStore(uuid string) error {
	var kv *KvStore
	var err error
	if option.Raft.EnableReplica {
		kv, err = GetKvStore(uuid, false, RaftBadgerOption)

	} else {
		kv, err = GetKvStore(uuid, false, DefaultBadgerOption)
	}

	if err != nil && !errors.Is(err, ErrKvStoreNotExist) {
		return fmt.Errorf("failed to get kvstore %s: %w", uuid, err)
	} else if errors.Is(err, ErrKvStoreNotExist) {
		return nil
	} else if err == nil {
		kv.Close(true)
	}

	err = os.RemoveAll(path.Join(option.Storage.DataDir, uuid))
	if err != nil {
		return fmt.Errorf("failed to remove base %s: %w", uuid, err)
	}

	return nil
}

func CheckExists(uuid string) bool {
	_, err := os.Stat(path.Join(storageDir, uuid))
	return !os.IsNotExist(err)
}
