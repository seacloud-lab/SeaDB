package basemanager

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/seafileltd/dtable-db/storage/kvstore"
	"github.com/seafileltd/dtable-db/storage/rkv"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/ristretto/z"
	genuuid "github.com/google/uuid"
	log "github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
)

const (
	CurrentDBFormatVersion int = 1
	MaxCleanupTime             = time.Hour * 24 * 30

	tableKeyFlag       byte = '\x00'
	rowKeyFlag         byte = '\x01'
	indexKeyFlag       byte = '\x01'
	rowSeqKeyFlag      byte = '\x02'
	colStatsKeyFlag    byte = '\x03'
	linkKeyFlag        byte = '\x04'
	linkStatsKeyFlag   byte = '\x05'
	rowExistsIndexFlag byte = '\x06'
)

var (
	ErrBaseNotExist       = fmt.Errorf("base not exist")
	ErrNeedRedirectLeader = fmt.Errorf("the request should process by leader")
	tmpDir                string

	globalLimiter *rate.Limiter

	BackupQueue = make(chan BackupTask, 100)

	baseCache      = make(map[string]*Base)
	baseCacheMutex sync.Mutex

	// This is a design to improve concurrency and avoid all stores sharing a lock
	// if there is a goroutine that is opening/closing the same base, this map will contain a channel
	// to notify other goroutine the operation was finished.
	baseReady = make(map[string]chan struct{})

	backgroundBackupCloser *z.Closer

	backgroundBaseCacheGCCloser *z.Closer

	isBackingUp    bool
	isCleaningBase atomic.Bool

	indexAddingCount int64

	// record backup base task status for create backup API.
	backupTaskRecords     = make(map[string]*backupTaskStatus)
	backupTaskStatusMutex sync.RWMutex
	asyncBackupBases      = make(map[string]struct{})
)

// Init initialize basemanager.
// dir is the storage path for key-value databases.
func Init(testing bool, opLogDB *sql.DB) error {
	tmpDir = filepath.Join(option.Storage.DataDir, "tmp")
	os.MkdirAll(tmpDir, 0777)

	backgroundBaseCacheGCCloser = z.NewCloser(1)
	go backgroundBaseCacheGC()

	if option.Backup.DtableStorageServerUrl != "" {
		backgroundBackupCloser = z.NewCloser(1)
		go backgroundBackup()
		go cleanBackupTask()
	}

	limit := option.General.GlobalRowUpdateLimit
	if limit <= 0 {
		globalLimiter = rate.NewLimiter(rate.Inf, 0)
	} else {
		globalLimiter = rate.NewLimiter(rate.Limit(limit), limit)
	}
	InitLogCollector(opLogDB)

	return nil
}

// Shutdown closes all opened bases to prevent data loss. It is not safe to
// keep accessing a base while closing, thus we should stop all goroutines that
// would access the base before calling this function.
func Shutdown() {
	backgroundBaseCacheGCCloser.SignalAndWait()
	if backgroundBackupCloser != nil {
		backgroundBackupCloser.SignalAndWait()
	}
	ShutdownLogCollector()

	// we need to ensure that there are no goroutines trying to acquire base at this time
	// and all bases have been closed.
	for _, base := range baseCache {
		// balance the refCount before closing
		baseCacheMutex.Lock()
		base.refCount++
		baseCacheMutex.Unlock()

		base.Close(true)
	}
}

type BaseValue struct {
	Version       int          `json:"version"`
	FormatVersion int          `json:"format_version"`
	Tables        []TableValue `json:"tables"`
}

type TableValue struct {
	ID      string             `json:"_id"`
	Name    string             `json:"name"`
	Columns []*sqltypes.Column `json:"columns"`
	Rows    []sqltypes.Row     `json:"rows"`
}

// Base is a database object for a given dtable.
type Base struct {
	// db is a reference to the low-level kv db storage. It's either a local kv store or a replicated kv store.
	db               db.DB
	ID               string
	rowUpdateLimiter *rate.Limiter
	// tableCahe caches table metadata in memory.
	// As table metadata is rarely changed, this cache can effectively reduce the access time to table metadata from key-value storage.
	// Return value types for link-formula columns are also calculated and cached in the table struct, to avoid duplicated calculation for return types.
	// Because return value types for link-formula columns may change after its referred tables' column types change,
	// we have to remove all tables from cache if any table's column types change in a base.
	// If columns are added to or removed from a table, we only have to remove cache for that table.
	tableCacheByName map[string]*Table
	// The table in the cache cannot be modified directly.
	// If you need to modify it, you need to obtain an independent copy through function GetTableByID
	// and then replace it with the cache
	tableCacheByID map[string]*Table
	// The tableCacheMutex is to sync up the read and write access to the table cache (table structure in memory).
	// The reason why two locks (tableCacheMutex and UpdateMDMutex) are required is that when updating base metadata,
	// it may involve the addition and deletion of table and index data, which will be time-consuming,
	// and updating the table metadata in memory is very fast.
	// tableCacheMutex allows one goroutine to read the table cache while updating the base metadata, improving concurrency
	tableCacheMutex sync.Mutex

	// updateMDMutex is used to allow only one goroutine to update base metadata (tables, columns, index, etc.)
	// Any goroutines that want to update base metadata need to acquire this mutex first.
	// The update procedure may then also acquire tableCacheMutex to update tables in cache.
	updateMDMutex sync.Mutex

	refCount    uint64
	lastVisited time.Time
}

// GetBase returns a new Base object.
// If create is true, underlying files will be created for absent Base.
// If create is false and the Base has not been created, a ClientErr of
// ErrBaseNotExist will be returned.
// Base must be closed to flush all pending updates.
func GetBase(dtable_uuid string, create bool) (*Base, error) {
	exists := kvstore.CheckExists(dtable_uuid)
	if !create && !exists {
		return nil, ErrBaseNotExist
	}

	var err error
	var base *Base

	base, _, err = getBase(dtable_uuid, create)
	if err != nil {
		return nil, err
	}

	return base, nil
}

// GetCachedBase is similar to GetBase, it opens the base only when the base is
// cached.
func GetCachedBase(baseID string) (*Base, bool) {
	baseCacheMutex.Lock()
	defer baseCacheMutex.Unlock()

	base, ok := baseCache[baseID]
	if !ok {
		return nil, false
	}

	base.refCount++
	base.lastVisited = time.Now()
	log.Debugf("[%v] get kv Base %v from cache", utils.GoID(), baseID)

	return base, true
}

// getBase should be invoked by GetBase(). It prevents concurrent calls of
// badger.Open(). An opened base will be returned, as well as a boolean value
// which indicates whether the base is retrieved from baseCache.
func getBase(uuid string, create bool) (*Base, bool, error) {
	for {
		baseCacheMutex.Lock()

		if base, ok := baseCache[uuid]; ok {
			base.refCount++
			base.lastVisited = time.Now()
			baseCacheMutex.Unlock()
			log.Debugf("[%v] get kv Base %v from cache", utils.GoID(), uuid)
			return base, true, nil
		}

		if ready, ok := baseReady[uuid]; ok {
			baseCacheMutex.Unlock()
			log.Debugf("[%v] wait kv Base %v to be ready", utils.GoID(), uuid)
			// another goroutine is opening/closing this base, waiting...
			<-ready
			continue
		}

		ready := make(chan struct{})
		baseReady[uuid] = ready
		baseCacheMutex.Unlock()

		log.Debugf("[%v] opening kv Base %v", utils.GoID(), uuid)

		var err error
		base := &Base{ID: uuid}
		base.tableCacheByName = make(map[string]*Table)
		base.tableCacheByID = make(map[string]*Table)

		if option.Raft.EnableReplica {
			if create {
				// ensure kv store exists.
				var store *kvstore.KvStore
				store, err = kvstore.GetKvStore(uuid, true, kvstore.RaftBadgerOption)
				if err == nil {
					store.Close(false)
				}
			}
			base.db, err = rkv.NewDB(uuid)
		} else {
			base.db, err = kvstore.GetKvStore(uuid, create, kvstore.DefaultBadgerOption)
		}

		if err != nil {
			baseCacheMutex.Lock()
			close(ready) // wakes all goroutines waiting on the channel
			delete(baseReady, uuid)
			baseCacheMutex.Unlock()

			if errors.Is(err, kvstore.ErrKvStoreNotExist) {
				return nil, false, ErrBaseNotExist
			}
			return nil, false, fmt.Errorf("failed to open base %v: %w", uuid, err)
		}

		base.refCount = 1
		base.lastVisited = time.Now()

		// limit is a value that units in tokens per second. A zero value means
		// no limit.
		limit := option.General.RowUpdateLimit
		if limit <= 0 {
			base.rowUpdateLimiter = rate.NewLimiter(rate.Inf, 0)
		} else {
			base.rowUpdateLimiter = rate.NewLimiter(rate.Limit(limit), limit)
		}

		log.Debugf("[%v] opened kv Base %v", utils.GoID(), uuid)

		baseCacheMutex.Lock()
		close(ready) // wakes all goroutines waiting on the channel
		baseCache[uuid] = base
		delete(baseReady, uuid)
		baseCacheMutex.Unlock()
		return base, false, nil
	}
}

func (base *Base) MaxVersion() uint64 {
	return base.db.MaxVersion()
}

func (base *Base) Flatten() error {
	return base.db.Flatten()
}

func (base *Base) RunVLogGC() error {
	return base.db.RunVLogGC()
}

// Size returns the on-disk storage usage of the base.
func (base *Base) Size() (totalSize int64) {
	baseDir := path.Join(option.Storage.DataDir, base.ID)
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		log.Errorf("failed to read dir %s: %v", baseDir, err)
		return
	}

	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ext := path.Ext(e.Name())
		switch ext {
		case ".sst":
			var stat syscall.Stat_t
			file := path.Join(baseDir, e.Name())
			syscall.Stat(file, &stat)
			// Number of 512B blocks allocated
			totalSize += stat.Blocks * 512
		case ".vlog":
			var stat syscall.Stat_t
			file := path.Join(baseDir, e.Name())
			syscall.Stat(file, &stat)
			// Number of 512B blocks allocated
			totalSize += stat.Blocks * 512
		}
	}

	return
}

// Close closes a Base, it is safe to close a Base multiple times.
func (base *Base) Close(waitForClose bool) {
	baseCacheMutex.Lock()
	base.refCount--
	baseCacheMutex.Unlock()

	if !waitForClose {
		log.Debugf("[%v] close bm base %v without waiting", utils.GoID(), base.ID)
		// DB should only be closed when base lifetime end, so we just return.
		return
	}

	last := time.Now().Unix()
	onlyOnce := true
	// when waitForClose is true, we should close database when the reference count of base is 0.
	for {
		baseCacheMutex.Lock()
		if base.refCount <= 0 {
			// If another thread is opening the db again, that means it's been closed by base cache GC.
			// (Otherwise GetBase should return the base directly from base cache.)
			// We no longer need to close it again.
			if _, ok := baseReady[base.ID]; ok {
				baseCacheMutex.Unlock()
				log.Debugf("[%v] skip closing bm base %v", utils.GoID(), base.ID)
				return
			}
			// Prevent other threads from opening it, as we need to release the base cache lock when closing db.
			ready := make(chan struct{})
			baseReady[base.ID] = ready
			delete(baseCache, base.ID)
			baseCacheMutex.Unlock()

			log.Debugf("[%v] closing bm base %v", utils.GoID(), base.ID)
			for _, table := range base.tableCacheByName {
				table.pkCloser.SignalAndWait()
			}

			base.db.Close(true)
			log.Debugf("[%v] closed bm base %v", utils.GoID(), base.ID)

			baseCacheMutex.Lock()
			close(ready) // wakes all goroutines waiting on the channel
			delete(baseReady, base.ID)
			baseCacheMutex.Unlock()

			return
		}
		baseCacheMutex.Unlock()
		log.Debugf("[%v] waiting bm base %s until refcount is zero", utils.GoID(), base.ID)
		if onlyOnce && time.Now().Unix()-last > 10 {
			onlyOnce = false
			log.Warnf("can't close db of base %s, because the refcount of base is %d", base.ID, base.refCount)
		}
		time.Sleep(time.Second)
	}
}

// ConvertValue convert row values to fitting the format of basemanager.
func ConvertValue(col *sqltypes.Column, val interface{}, convertOptions bool) (interface{}, error) {
	if sqltypes.IsNullValue(val, col.Kind, col.Type) {
		return nil, nil
	}

	switch col.Kind {
	case sqltypes.KindTime:
		s, ok := val.(string)
		if !ok {
			return val, fmt.Errorf("invalid value")
		}
		t, err := utils.ParseTime(s)
		if err != nil {
			return val, fmt.Errorf("invalid value")
		}
		val = t
	case sqltypes.KindSlice:
		// Values of KindSlice columns from the importing task will be
		// []interface{} type. We will convert the type from []interface{} to
		// []string for string slice values.
		x, ok := val.([]interface{})
		if !ok || len(x) == 0 {
			break
		}
		_, ok = x[0].(string)
		if !ok {
			break
		}
		y := make([]string, len(x))
		for i := range x {
			y[i], _ = x[i].(string)
		}
		if col.Type == "multiple-select" {
			sort.Strings(y)
		}
		for i := range y {
			x[i] = y[i]
		}
	}

	var err error
	switch col.Type {
	case "long-text":
		v, ok := val.(map[string]interface{})
		if ok {
			val, _ = v["text"].(string)
		}
	case "single-select":
		if !convertOptions {
			break
		}
		v, ok := val.(string)
		if !ok {
			return val, fmt.Errorf("invalid value")
		}
		v, err = col.OptionNameToID(v)
		if err != nil {
			return val, fmt.Errorf("invalid value")
		}
		val = v
	case "multiple-select":
		if !convertOptions {
			break
		}
		if v, ok := val.([]interface{}); ok {
			s := make([]string, len(v))
			for i := range v {
				s[i], _ = v[i].(string)
			}
			val = s
		}
		v, ok := val.([]string)
		if !ok {
			return val, fmt.Errorf("invalid value")
		}
		for i := range v {
			v[i], err = col.OptionNameToID(v[i])
			if err != nil {
				return val, fmt.Errorf("invalid value")
			}
		}
		val = v
	}

	return val, nil
}

func backgroundBaseCacheGC() {
	defer backgroundBaseCacheGCCloser.Done()
	var err error
	var previousFound bool
	timer := time.NewTimer(time.Hour)
	for {
		select {
		case <-timer.C:
		case <-backgroundBaseCacheGCCloser.HasBeenClosed():
			timer.Stop()
			return
		}

		if previousFound, err = baseCacheGC(); err != nil {
			log.Errorf("background basecache gc error: %v", err)
		}

		if previousFound {
			timer.Reset(time.Minute)
		} else {
			timer.Reset(time.Hour)
		}
	}
}

func baseCacheGC() (bool, error) {
	log.Debugf("start bm base gc")

	baseCacheMutex.Lock()

	var expired *Base
	for _, base := range baseCache {
		// skip clean up metabase.
		if base.ID == utils.MetabaseUUID {
			continue
		}
		if base.refCount == 0 && time.Since(base.lastVisited) > time.Hour {
			expired = base
			break
		}
	}
	if expired == nil {
		baseCacheMutex.Unlock()
		log.Debugf("end bm base gc, no expired base")
		return false, nil
	}
	// If another thread is opening the db again, that means it's been closed by backup.
	// We no longer need to close it again.
	if _, ok := baseReady[expired.ID]; ok {
		baseCacheMutex.Unlock()
		log.Debugf("end bm base gc, base %v is opening/closing", expired.ID)
		return true, nil
	}

	delete(baseCache, expired.ID)
	ready := make(chan struct{})
	baseReady[expired.ID] = ready
	baseCacheMutex.Unlock()

	log.Debugf("bm base gc is closing base %v", expired.ID)
	expired.db.Close(true)
	log.Debugf("bm base gc closed base %v", expired.ID)

	for _, table := range expired.tableCacheByName {
		table.pkCloser.SignalAndWait()
	}

	baseCacheMutex.Lock()
	close(ready) // wakes all goroutines waiting on the channel
	delete(baseReady, expired.ID)
	baseCacheMutex.Unlock()

	return true, nil
}

// GetBaseList returns all base ids except the metabase.
func GetBaseList() ([]string, error) {
	entries, err := os.ReadDir(option.Storage.DataDir)
	if err != nil {
		return nil, err
	}

	var ids []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if entry.Name() == utils.MetabaseUUID {
			continue
		}
		_, err := genuuid.Parse(entry.Name())
		if err != nil {
			continue
		}
		ids = append(ids, entry.Name())
	}
	return ids, nil
}

func GetOpenedBaseCount() int {
	count := len(baseCache)
	return count
}

func GetIndexAddingCount() int64 {
	return indexAddingCount
}

func IsCleaningBase() bool {
	return isCleaningBase.Load()
}

// CleanupBase cleans up trash objects in the base.
// It will modify the table metadata after cleaning up, so it allows to be
// interrupted and resumed.
func CleanupBase(base *Base) error {
	isCleaningBase.Store(true)
	defer isCleaningBase.Store(false)

	log.Debugf("start cleanup base %s", base.ID)

	objs, err := base.gatherTrashObjects()
	if err != nil {
		return fmt.Errorf("failed to gather trash objects: %w", err)
	} else if len(objs.tableIDs)+len(objs.indexIDs)+len(objs.linkIDs) == 0 {
		log.Debugf("skip cleanup base %s", base.ID)
		return nil
	}

	for _, tableID := range objs.tableIDs {
		prefix := append([]byte{rowKeyFlag}, tableID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
		prefix = append([]byte{colStatsKeyFlag}, tableID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
	}
	for _, indexID := range objs.indexIDs {
		prefix := append([]byte{indexKeyFlag}, indexID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
	}
	for _, linkID := range objs.linkIDs {
		prefix := append([]byte{linkKeyFlag}, linkID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
		prefix = append([]byte{linkStatsKeyFlag}, linkID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
	}

	err = base.removeTrashObjects(objs)
	if err != nil {
		return fmt.Errorf("failed to remove trash objects: %w", err)
	}

	log.Debugf("end cleanup base %s", base.ID)

	return nil
}

type TrashObjects struct {
	tableIDs []string
	indexIDs []string
	linkIDs  []string
}

// gatherTrashObjects gathers the objects that need to be deleted.
// Objects returned by this function should not be undeleted.
func (base *Base) gatherTrashObjects() (*TrashObjects, error) {
	tables, err := base.GetTables(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get tables: %w", err)
	}

	var (
		objects TrashObjects

		// The cleanup time is slightly extended to avoid race conditions.
		cleanupTime = MaxCleanupTime + 24*time.Hour
	)
	for _, table := range tables {
		if table.IsDeleted && time.Since(table.DeletedTime) > cleanupTime {
			objects.tableIDs = append(objects.tableIDs, table.Id)
			log.Debugf("deleting table %s from base %s", table.Id, base.ID)
			for _, index := range table.Indexes {
				objects.indexIDs = append(objects.indexIDs, index.Id)
				log.Debugf("deleting index %s from base %s", index.Id, base.ID)
			}
			for _, indexID := range table.DeletedIndexes {
				objects.indexIDs = append(objects.indexIDs, indexID)
				log.Debugf("deleting index %s from base %s", indexID, base.ID)
			}
			continue
		}

		for _, indexID := range table.DeletedIndexes {
			objects.indexIDs = append(objects.indexIDs, indexID)
			log.Debugf("deleting index %s from base %s", indexID, base.ID)
		}
	}

	return &objects, nil
}

func (base *Base) deleteByPrefix(prefix []byte) error {
	rtx, err := base.NewReadTx()
	if err != nil {
		return fmt.Errorf("failed to create read tx: %w", err)
	}
	defer rtx.Discard()
	wtx, err := base.NewWriteTx()
	if err != nil {
		return fmt.Errorf("failed to create write tx: %w", err)
	}
	defer wtx.Discard()

	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := rtx.NewIterator(opts)
	defer it.Close()

	for it.Seek(nil); it.Valid(); it.Next() {
		err := wtx.Delete(it.Item().Key())
		if err != nil {
			return fmt.Errorf("failed to delete: %w", err)
		}
	}

	err = wtx.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

func (base *Base) removeTrashObjects(objs *TrashObjects) error {
	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	tables, err := base.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get tables: %w", err)
	}
	wtx, err := base.NewWriteTx()
	if err != nil {
		return fmt.Errorf("failed to create write tx: %w", err)
	}
	defer wtx.Discard()

	for _, table := range tables {
		if contains(objs.tableIDs, table.Id) {
			prefix := append([]byte{tableKeyFlag}, table.Name...)
			if err := wtx.Delete(prefix); err != nil {
				return fmt.Errorf("failed to delete: %w", err)
			}
			prefix = append([]byte{rowSeqKeyFlag}, table.Id...)
			if err := wtx.Delete(prefix); err != nil {
				return fmt.Errorf("failed to delete: %w", err)
			}
			continue
		}

		var indexes []string
		for _, indexID := range table.DeletedIndexes {
			if !contains(objs.indexIDs, indexID) {
				indexes = append(indexes, indexID)
			}
		}
		table.DeletedIndexes = indexes

		err = table.SaveMetadata()
		if err != nil {
			return fmt.Errorf("failed to save metadata for table %s: %w", table.Name, err)
		}
	}

	err = wtx.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

func contains(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}

type FixRowInfo struct {
	CurrentTotalRowCount            int64 `json:"current_total_row_count"`
	CurrentTotalRowExistsIndexCount int64 `json:"current_total_row_exists_index_count"`
	CurrentTotalIdIndexCount        int64 `json:"current_total_id_index_count"`
	WillRemoveDupRowCount           int64 `json:"will_remove_dup_row_count"`
}

// Remove duplicate rows and rebuild row_id_exists_index and _id index.
// If justCheck is true, we only calculate FixRowInfo.
func FixRowsAndIDIndex(ctx context.Context, tb *Table, justCheck bool) (*FixRowInfo, error) {
	var res = &FixRowInfo{}
	var err error

	// check and clear old id index
	res.CurrentTotalIdIndexCount, err = clearAndCheckIdIndex(tb, justCheck)
	if err != nil {
		return res, fmt.Errorf("failed to scan id index: %w", err)
	}

	// the table cache is updated so we reload the table.
	tb, err = tb.Base.getTableByID(tb.Id, true, nil)
	if err != nil {
		return res, fmt.Errorf("failed to reload table %s: %w", tb.Id, err)
	}

	// process dup row
	res.CurrentTotalRowCount, res.WillRemoveDupRowCount, err = delDuplicateRows(ctx, tb, justCheck)
	if err != nil {
		return nil, fmt.Errorf("process duplicate rows err: %w", err)
	}
	if !justCheck {
		err = rebuildIndex(ctx, tb)
	}
	return res, err
}

type tempRowItem struct {
	key   uint64
	mtime time.Time
}

func clearAndCheckIdIndex(tb *Table, justCheck bool) (int64, error) {
	oldIdIndex, err := tb.GetIndexMatch(false, "_id")
	if err != nil {
		// _id index not exists
		return 0, nil
	}

	rtx, err := tb.Base.NewReadTx()
	if err != nil {
		return 0, fmt.Errorf("failed to create read tx: %w", err)
	}
	it, err := oldIdIndex.NewIterator(nil, false, rtx)
	if err != nil {
		return 0, fmt.Errorf("failed to create iterator: %w", err)
	}
	defer it.Close()

	count := int64(0)
	for it.Seek([]interface{}{nil}); it.Valid(); it.Next() {
		count++
	}

	// delete old _id index
	if !justCheck {
		err := tb.DeleteIndex(oldIdIndex.Id)
		if err != nil {
			return 0, fmt.Errorf("failed to delete old _id index")
		}
	}

	return count, nil
}

func delDuplicateRows(ctx context.Context, tb *Table, justCheck bool) (int64, int64, error) {
	rtx, err := tb.Base.NewReadTx()
	if err != nil {
		return 0, 0, err
	}
	defer rtx.Discard()

	iter := tb.NewIterator(false, rtx)
	defer iter.Close()

	var mp = make(map[string]*tempRowItem)
	var delKeys = make([]uint64, 0)

	totalRowCount := int64(0)
	for iter.Seek(0); iter.Valid(); iter.Next() {
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		default:
		}
		totalRowCount++

		item, err := iter.Item()
		if err != nil {
			return 0, 0, fmt.Errorf("iter table item err: %w", err)
		}
		id, _ := item.Value.Get("_id").(string)
		mtime, _ := item.Value.Get("_mtime").(time.Time)
		if old, ok := mp[id]; ok {
			if old.mtime.After(mtime) {
				// current is newer
				delKeys = append(delKeys, item.Key)
			} else {
				delKeys = append(delKeys, old.key)
				old.key = item.Key
				old.mtime = mtime
			}
		} else {
			mp[id] = &tempRowItem{
				key:   item.Key,
				mtime: mtime,
			}
		}
	}

	if justCheck {
		return totalRowCount, int64(len(delKeys)), nil
	}

	// we don't delete link-record
	err = tb.Delete(ctx, delKeys, false, nil, false)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to delete duplicate rows: %w", err)
	}
	return totalRowCount, int64(len(delKeys)), nil
}

func rebuildIndex(ctx context.Context, tb *Table) error {
	var err error
	// rebuild _id index
	err = tb.CreateIndex(ctx, []string{"_id"})
	if err != nil {
		return fmt.Errorf("failed to build _id index: %w", err)
	}

	// reload table after rebuild index
	tb, err = tb.Base.getTableByID(tb.Id, false, nil)
	if err != nil {
		return fmt.Errorf("failed to reload table %s: %w", tb.Id, err)
	}

	return nil
}

// Init base with json data.
func SetBase(uuid string, jsonData []byte) error {
	base, err := GetBase(uuid, true)
	if err != nil {
		return err
	}
	defer base.Close(true)

	var db BaseValue
	if err := json.Unmarshal(jsonData, &db); err != nil {
		return fmt.Errorf("failed to import from dtable: %w", err)
	}

	for i := range db.Tables {
		dt := db.Tables[i]
		tableId, err := CreateTable(uuid, dt.Name)
		if err != nil {
			return fmt.Errorf("failed to create table %s: %w", dt.Name, err)
		}
		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", tableId, err)
		}
		err = table.AddColumns(dt.Columns)
		if err != nil {
			return fmt.Errorf("failed to add columns: %w", err)
		}
		err = table.SaveMetadata()
		if err != nil {
			return err
		}

		rows, err := convertRows(table, dt.Rows, true)
		if err != nil {
			return fmt.Errorf("failed to convert rows: %w", err)
		}
		err = table.Insert(context.Background(), rows, uuid, nil)
		if err != nil {
			return fmt.Errorf("failed to insert rows: %w", err)
		}
	}

	return nil
}

func convertRows(table *Table, rows []sqltypes.Row, useColumnKey bool) ([]sqltypes.Row, error) {
	var newRows []sqltypes.Row

	for _, row := range rows {
		newRow := make(sqltypes.Row)
		var ok bool
		var col *sqltypes.Column
		for key, val := range row {
			if useColumnKey {
				col, ok = table.ColumnsByKey[key]
				if !ok {
					continue
				}
			} else {
				col, ok = table.ColumnsByName[key]
				if !ok {
					continue
				}
			}
			newVal, err := ConvertValue(col, val, false)
			if err != nil {
				err := fmt.Errorf("row %v in column %s: %v", val, col.Name, err)
				return nil, err
			}
			newRow[col.Key] = newVal
		}

		newRows = append(newRows, newRow)
	}
	return newRows, nil
}
