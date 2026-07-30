package basemanager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/dgraph-io/ristretto/z"
	genuuid "github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

const (
	CurrentDBFormatVersion int = 1
	MaxCleanupTime             = time.Hour * 24
	MaxTextValueLimit          = 100000

	tableKeyFlag     byte = '\x00'
	rowKeyFlag       byte = '\x01'
	indexKeyFlag     byte = '\x02'
	rowSeqKeyFlag    byte = '\x03'
	colStatsKeyFlag  byte = '\x04'
	rowSchemaFlag    byte = '\x05'
	rowCountKeyFlag  byte = '\x06'
	tableLockKeyFlag byte = '\x07'
	statsKeyFlag     byte = '\x08'
	chunkKeyFlag     byte = '\x09'
	templateKeyFlag  byte = '\x0a'
)

var (
	ErrBaseNotExist       = fmt.Errorf("base not exist")
	ErrNeedRedirectLeader = fmt.Errorf("the request should process by leader")
	tmpDir                string

	BackupQueue = make(chan BackupTask, 100)

	baseMetaMgr   = make(map[string]*BaseMeta)
	baseMetaMutex sync.Mutex

	backgroundBackupCloser *z.Closer

	isBackingUp    bool
	isCleaningBase atomic.Bool

	indexAddingCount int64

	openedBaseCount int64

	// record backup base task status for create backup API.
	backupTaskRecords     = make(map[string]*backupTaskStatus)
	backupTaskStatusMutex sync.RWMutex
	asyncBackupBases      = make(map[string]struct{})
)

// Init initialize basemanager.
// dir is the storage path for key-value databases.
func Init(testing bool) error {
	tmpDir = filepath.Join(option.Storage.DataDir, "tmp")
	os.MkdirAll(tmpDir, 0777)

	if option.Backup.DtableStorageServerUrl != "" {
		backgroundBackupCloser = z.NewCloser(1)
		go backgroundBackup()
		go cleanBackupTask()
	}

	return nil
}

// Shutdown closes all opened bases to prevent data loss. It is not safe to
// keep accessing a base while closing, thus we should stop all goroutines that
// would access the base before calling this function.
func Shutdown() {
	if backgroundBackupCloser != nil {
		backgroundBackupCloser.SignalAndWait()
	}

	baseMetaMutex.Lock()
	for _, meta := range baseMetaMgr {
		for _, pkCache := range meta.pkCacheById {
			pkCache.pkCloser.SignalAndWait()
		}
	}
	baseMetaMutex.Unlock()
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

type BaseMeta struct {
	// this mutex is used to allow only one goroutine to update base metadata (tables, columns, index, etc.)
	// Any goroutines that want to update base metadata need to acquire this mutex first.
	sync.Mutex

	// pkCacheByID caches a pkCache in memory by tableId.
	pkCacheById  map[string]*PKCache
	pkCacheMutex sync.Mutex

	dmlLogByTableId map[string]*DMLLog
	dmlLogMutex     sync.Mutex

	indexNameAdding  map[string]struct{}
	indexIDAdding    map[string]struct{}
	indexAddingMutex sync.Mutex

	ccCache      map[string]*ConcurrencyController
	ccCacheMutex sync.Mutex
}

func (meta *BaseMeta) GetDMLLog(tableId string) *DMLLog {
	meta.dmlLogMutex.Lock()
	defer meta.dmlLogMutex.Unlock()

	dmlLog := meta.dmlLogByTableId[tableId]
	if dmlLog == nil {
		dmlLog = newDMLLog()
		meta.dmlLogByTableId[tableId] = dmlLog
	}

	return dmlLog
}

func (meta *BaseMeta) GetCC(tableID string) *ConcurrencyController {
	meta.ccCacheMutex.Lock()
	defer meta.ccCacheMutex.Unlock()

	cc, ok := meta.ccCache[tableID]
	if !ok {
		cc = newConcurrencyController()
		meta.ccCache[tableID] = cc
	}

	return cc
}

// Base is a database object for a given dtable.
type Base struct {
	kv *fkv.FKV

	ID string

	// When a base uses a template, TemplateBase is set to the template's base.
	TemplateBase *Base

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

	meta *BaseMeta
}

func (base *Base) GetDMLLog(tableId string) *DMLLog {
	return base.meta.GetDMLLog(tableId)
}

// GetBase returns a new Base object.
// If create is true, underlying files will be created for absent Base.
// If create is false and the Base has not been created, a ClientErr of
// ErrBaseNotExist will be returned.
// Base must be closed to flush all pending updates.
func GetBase(dtable_uuid string, create bool) (*Base, error) {
	base, err := getBase(dtable_uuid, create)
	if errors.Is(err, fkv.ErrBaseNotFound) {
		return nil, ErrBaseNotExist
	} else if err != nil {
		return nil, err
	}
	if err := base.loadTemplateBase(); err != nil {
		base.Close()
		return nil, err
	}
	return base, nil
}

// getBase gets a base from key-value directly.
func getBase(uuid string, create bool) (*Base, error) {
	log.Debugf("[%v] opening kv Base %v", utils.GoID(), uuid)

	var err error
	base := &Base{ID: uuid}
	base.tableCacheByName = make(map[string]*Table)
	base.tableCacheByID = make(map[string]*Table)

	base.kv, err = fkv.Open(uuid, create)
	if err != nil {
		if errors.Is(err, fkv.ErrBaseNotFound) {
			return nil, ErrBaseNotExist
		}
		return nil, fmt.Errorf("failed to open base %v: %w", uuid, err)
	}

	log.Debugf("[%v] opened kv Base %v", utils.GoID(), uuid)

	atomic.AddInt64(&openedBaseCount, 1)

	baseMetaMutex.Lock()
	defer baseMetaMutex.Unlock()

	meta, ok := baseMetaMgr[uuid]
	if !ok {
		meta = new(BaseMeta)
		meta.pkCacheById = make(map[string]*PKCache)
		meta.dmlLogByTableId = make(map[string]*DMLLog)
		meta.indexNameAdding = make(map[string]struct{})
		meta.indexIDAdding = make(map[string]struct{})
		meta.ccCache = make(map[string]*ConcurrencyController)
		baseMetaMgr[uuid] = meta
	}
	base.meta = meta

	return base, nil
}

func (base *Base) Close() {
	log.Debugf("[%v] closing bm base %v", utils.GoID(), base.ID)

	if base.TemplateBase != nil {
		base.TemplateBase.Close()
	}

	base.kv.Close()

	atomic.AddInt64(&openedBaseCount, -1)

	log.Debugf("[%v] closed bm base %v", utils.GoID(), base.ID)
}

func (base *Base) metadataBase() *Base {
	if base.TemplateBase != nil {
		return base.TemplateBase
	}
	return base
}

func (base *Base) Size() (int64, error) {
	return base.kv.Size()
}

// CreateBase creates a base with template info.
func CreateBase(ctx context.Context, baseID string, tplInfo *fkv.TemplateInfo) (*Base, error) {
	if tplInfo == nil {
		return GetBase(baseID, true)
	}

	kv, err := fkv.CreateBase(baseID, tplInfo)
	if err != nil {
		return nil, err
	}
	kv.Close()

	base, err := GetBase(baseID, false)
	if err != nil {
		return nil, err
	}

	err = base.initBaseFromTemplate(ctx)
	if err != nil {
		// Template initialization is retryable. The regular template upgrade
		// process will recreate table records and reconcile indexes later.
		log.Errorf("failed to init base %s from template: %v", baseID, err.Error())
	}

	return base, nil
}

// ConvertValue convert row values to fitting the format of basemanager.
func ConvertValue(col *sqltypes.Column, val interface{}, convertOptions bool) (interface{}, error) {
	if sqltypes.IsNullValue(val, col.Kind, col.Type) {
		return nil, nil
	}

	var err error
	val, err = convertValue(col.Type, col.Kind, col.ElmtKind, val)
	if err != nil {
		return val, err
	}

	switch col.Type {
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
		v, ok := val.(*sqltypes.SQLSlice)
		if !ok {
			return val, fmt.Errorf("invalid value")
		}

		for i := range v.Elements {
			optionName, _ := v.Elements[i].(string)
			v.Elements[i], err = col.OptionNameToID(optionName)
			if err != nil {
				return val, fmt.Errorf("invalid value")
			}
		}
	}

	return val, nil
}

func convertValue(columnType string, columnKind, elmtKind sqltypes.Kind, val any) (any, error) {
	switch columnKind {
	case sqltypes.KindFloat64:
		v, ok := sqltypes.ToFloat64(val)
		if !ok {
			return val, fmt.Errorf("invalid float64 value")
		}
		val = v
	case sqltypes.KindFloat32:
		v, ok := sqltypes.ToFloat32(val)
		if !ok {
			return val, fmt.Errorf("invalid float32 value")
		}
		val = v
	case sqltypes.KindInt:
		v, ok := sqltypes.ToInt64(val)
		if !ok {
			return val, fmt.Errorf("invalid int64 value")
		}
		val = v
	case sqltypes.KindTime:
		if _, ok := val.(time.Time); ok {
			break
		}
		s, ok := val.(string)
		if !ok {
			return val, fmt.Errorf("invalid time value")
		}
		t, err := utils.ParseTime(s)
		if err != nil {
			return val, fmt.Errorf("invalid time value")
		}
		val = t
	case sqltypes.KindSlice:
		val = toSQLSliceOfAny(columnType, elmtKind, val)
		if v, ok := val.(*sqltypes.SQLSlice); !ok || v == nil {
			return val, fmt.Errorf("invalid slice value")
		}
	case sqltypes.KindString:
		s, ok := val.(string)
		if !ok {
			return val, fmt.Errorf("invalid text value")
		}
		if len(s) > MaxTextValueLimit {
			val = s[:MaxTextValueLimit]
		}
	case sqltypes.KindBool:
		if _, ok := val.(bool); !ok {
			return val, fmt.Errorf("invalid bool value")
		}
	}

	return val, nil
}

// Values of KindSlice columns from the importing task will be
// []interface{} type. We will convert the type from []interface{} to
// []string for string slice values.
func toSQLSliceOfAny(columnType string, elmtKind sqltypes.Kind, v any) *sqltypes.SQLSlice {
	switch x := v.(type) {
	case *sqltypes.SQLSlice:
		if columnType == "multiple-select" {
			if x.ElmtKind != sqltypes.KindString {
				return nil
			}
			sort.Slice(x.Elements, func(i, j int) bool {
				v1, _ := x.Elements[i].(string)
				v2, _ := x.Elements[j].(string)
				return v1 < v2
			})
			return x
		}
		return x
	case []any:
		if columnType == "multiple-select" {
			sort.Slice(x, func(i, j int) bool {
				v1, _ := x[i].(string)
				v2, _ := x[j].(string)
				return v1 < v2
			})
			slice := sqltypes.NewSQLSlice(sqltypes.KindString)
			slice.Elements = x
			return slice
		} else if columnType == "list" {
			switch elmtKind {
			case sqltypes.KindString:
				slice := sqltypes.NewSQLSlice(sqltypes.KindString)
				for _, e := range x {
					cv, err := convertValue("text", sqltypes.KindString, sqltypes.KindString, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			case sqltypes.KindFloat64:
				slice := sqltypes.NewSQLSlice(sqltypes.KindFloat64)
				for _, e := range x {
					cv, err := convertValue("float64", sqltypes.KindFloat64, sqltypes.KindFloat64, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			case sqltypes.KindFloat32:
				slice := sqltypes.NewSQLSlice(sqltypes.KindFloat32)
				for _, e := range x {
					cv, err := convertValue("float32", sqltypes.KindFloat32, sqltypes.KindFloat32, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			case sqltypes.KindInt:
				slice := sqltypes.NewSQLSlice(sqltypes.KindInt)
				for _, e := range x {
					cv, err := convertValue("int64", sqltypes.KindInt, sqltypes.KindInt, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			case sqltypes.KindTime:
				slice := sqltypes.NewSQLSlice(sqltypes.KindTime)
				for _, e := range x {
					cv, err := convertValue("datetime", sqltypes.KindTime, sqltypes.KindTime, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			case sqltypes.KindBool:
				slice := sqltypes.NewSQLSlice(sqltypes.KindBool)
				for _, e := range x {
					cv, err := convertValue("bool", sqltypes.KindBool, sqltypes.KindBool, e)
					if err != nil {
						return nil
					}
					slice.Elements = append(slice.Elements, cv)
				}
				return slice
			}
			return nil
		} else {
			slice := sqltypes.NewSQLSlice(sqltypes.KindString)
			slice.Elements = x
			return slice
		}
	case []string:
		if columnType == "multiple-select" {
			sort.Strings(x)
		}
		slice := sqltypes.NewSQLSlice(sqltypes.KindString)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	case []float64:
		slice := sqltypes.NewSQLSlice(sqltypes.KindFloat64)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	case []float32:
		slice := sqltypes.NewSQLSlice(sqltypes.KindFloat32)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	case []int64:
		slice := sqltypes.NewSQLSlice(sqltypes.KindInt)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	case []time.Time:
		slice := sqltypes.NewSQLSlice(sqltypes.KindTime)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	case []bool:
		slice := sqltypes.NewSQLSlice(sqltypes.KindBool)
		for _, e := range x {
			slice.Elements = append(slice.Elements, e)
		}
		return slice
	default:
		return nil
	}
}

// GetBaseList returns all base ids except the metabase.
func GetBaseList() ([]string, error) {
	baseIds, err := fkv.ListBases()
	if err != nil {
		return nil, err
	}

	var ids []string
	for _, baseId := range baseIds {
		if baseId == utils.MetabaseUUID {
			continue
		}
		_, err := genuuid.Parse(baseId)
		if err != nil {
			continue
		}
		ids = append(ids, baseId)
	}
	return ids, nil
}

func GetOpenedBaseCount() int {
	return int(openedBaseCount)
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
	} else if len(objs.tableIDs)+len(objs.indexIDs) == 0 {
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
		prefix = append([]byte{rowCountKeyFlag}, tableID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
		prefix = append([]byte{statsKeyFlag, '\x01'}, tableID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
		prefix = append([]byte{statsKeyFlag, '\x02'}, tableID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
		prefix = append([]byte{chunkKeyFlag}, tableID...)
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
	if len(prefix) == 0 {
		return fmt.Errorf("prefix should not be empty")
	}

	wtx, err := base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.DeletePrefix(prefix)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
}

func (base *Base) removeTrashObjects(objs *TrashObjects) error {
	tables, err := base.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get tables: %w", err)
	}
	bw := base.NewBatchWriter()

	for _, table := range tables {
		if slices.Contains(objs.tableIDs, table.Id) {
			prefix := append([]byte{tableKeyFlag}, table.Id...)
			bw.Delete(prefix)
			prefix = append([]byte{rowSeqKeyFlag}, table.Id...)
			bw.Delete(prefix)

			key := new(bytes.Buffer)
			key.WriteByte(rowSchemaFlag)
			key.WriteString(table.Id)
			key.WriteString("schema_next_field_number")
			bw.Delete(key.Bytes())

			key = new(bytes.Buffer)
			key.WriteByte(rowSchemaFlag)
			key.WriteString(table.Id)
			key.WriteString("schema_descriptor")
			bw.Delete(key.Bytes())
			continue
		}

		var indexes []string
		for _, indexID := range table.DeletedIndexes {
			if !slices.Contains(objs.indexIDs, indexID) {
				indexes = append(indexes, indexID)
			}
		}
		table.DeletedIndexes = indexes

		err = table.SaveMetadata(false)
		if err != nil {
			return fmt.Errorf("failed to save metadata for table %s: %w", table.Name, err)
		}
	}

	err = bw.Flush()
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

// Init base with json data.
func SetBase(uuid string, jsonData []byte) error {
	base, err := GetBase(uuid, true)
	if err != nil {
		return err
	}
	defer base.Close()

	var db BaseValue
	if err := sonic.Unmarshal(jsonData, &db); err != nil {
		return fmt.Errorf("failed to import from dtable: %w", err)
	}

	for i := range db.Tables {
		dt := db.Tables[i]
		tableId, err := base.CreateTable(dt.Name)
		if err != nil {
			return fmt.Errorf("failed to create table %s: %w", dt.Name, err)
		}
		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", tableId, err)
		}
		for _, col := range dt.Columns {
			if len(col.Key) != 4 {
				col.Key = utils.Generator4LengthId(nil)
			}
		}
		err = table.AddColumns(dt.Columns)
		if err != nil {
			return fmt.Errorf("failed to add columns: %w", err)
		}

		err = table.SaveMetadata(true)
		if err != nil {
			return err
		}

		rows, err := convertRows(table, dt.Rows, true)
		if err != nil {
			return fmt.Errorf("failed to convert rows: %w", err)
		}
		_, err = table.Insert(context.Background(), rows, nil)
		if err != nil {
			return fmt.Errorf("failed to insert rows: %w", err)
		}

		for _, col := range table.Columns {
			if col.Key == "_pk" {
				continue
			}
			if col.NeedToIndex() {
				if len(table.GetIndexes(IndexMatchExact, col.Key)) == 0 {
					unique := false
					if col.Key == "_id" {
						unique = true
					}
					err = table.CreateIndex(context.Background(), unique, []string{col.Name})
					if err != nil {
						return fmt.Errorf("failed to add index for column %s: %w", col.Key, err)
					}
				}
			}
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
