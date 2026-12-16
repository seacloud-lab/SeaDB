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
	"github.com/seafileltd/sea-db/storage/kv"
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
	autoRuleKeyFlag  byte = '\x0A'
)

var (
	ErrBaseExist          = fmt.Errorf("base exist")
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

	// An online build replays statement DML, not explicit transaction commits.
	// Keep their lifetimes disjoint without holding this mutex across storage calls.
	indexTxnMutex sync.Mutex
	indexBuilds   int
	explicitTxns  int

	ccCache      map[string]*ConcurrencyController
	ccCacheMutex sync.Mutex

	// templateUpgradeMutex serializes a template upgrade (UpgradeTableFromTemplate)
	// with a base ID update (UpdateBaseID). Both mutate the base info record and
	// must hold this mutex for their entire duration so they never overlap.
	templateUpgradeMutex sync.Mutex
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
	kv *kv.KVBase

	ID string

	// templateBases caches opened template bases referenced by bound tables in
	// this base, keyed by template base ID. Guarded by templateBasesLock.
	templateBases     map[string]*Base
	templateBasesLock sync.Mutex

	// tableCacheByName and tableCacheByID cache loaded tables keyed by name and
	// id respectively. Table metadata changes rarely, so this avoids repeated
	// reads from the key-value store. For a template-bound table the cached entry
	// holds the merged view (template columns already overlaid), so it must be
	// treated as read-only: to modify a table, fetch a fresh copy with
	// GetTableByID/GetTableByName (skipCache=true) instead of mutating the cached
	// object in place.
	// Initializing virtual columns during SQL Check is the exception:
	// the checker fills derived kinds, dependencies, parsed expressions and
	// formatting metadata on the request's cached columns.
	// Requests open fresh Base handles and initialize links serially during Check;
	// formula checking and execution reuse that initialized columns.
	// Both maps are guarded by tableCacheLock.
	tableCacheByName map[string]*Table
	tableCacheByID   map[string]*Table

	tableCacheLock sync.Mutex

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
	if errors.Is(err, kv.ErrBaseNotFound) {
		return nil, ErrBaseNotExist
	} else if err != nil {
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
	base.templateBases = make(map[string]*Base)

	if create {
		base.kv, err = kv.Create(uuid, nil)
	} else {
		base.kv, err = kv.Open(uuid)
	}
	if err != nil {
		if errors.Is(err, kv.ErrBaseNotFound) {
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

func (base *Base) getTemplateBase(templateBaseID string) (*Base, error) {
	if templateBaseID == "" {
		return nil, fmt.Errorf("template base id is empty")
	}

	base.templateBasesLock.Lock()
	defer base.templateBasesLock.Unlock()

	if tb, ok := base.templateBases[templateBaseID]; ok {
		return tb, nil
	}

	tb, err := GetBase(templateBaseID, false)
	if err != nil {
		return nil, fmt.Errorf("failed to open template base %s: %w", templateBaseID, err)
	}
	base.templateBases[templateBaseID] = tb
	return tb, nil
}

func (base *Base) Close() {
	log.Debugf("[%v] closing bm base %v", utils.GoID(), base.ID)

	base.templateBasesLock.Lock()
	for _, tb := range base.templateBases {
		if tb != nil {
			tb.Close()
		}
	}
	base.templateBasesLock.Unlock()

	base.kv.Close()

	atomic.AddInt64(&openedBaseCount, -1)

	log.Debugf("[%v] closed bm base %v", utils.GoID(), base.ID)
}

func (base *Base) Size() (int64, error) {
	return base.kv.Size()
}

// CreateBase creates a base with template info.
func CreateBase(ctx context.Context, baseID string, tplInfo *kv.TemplateInfo) (*Base, error) {
	if tplInfo == nil {
		return GetBase(baseID, true)
	}

	kv, err := kv.Create(baseID, tplInfo)
	if err != nil {
		return nil, err
	}
	kv.Close()

	base, err := GetBase(baseID, false)
	if err != nil {
		return nil, err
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
	baseIds, err := kv.List()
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
		if err := base.cleanupTableData(tableID); err != nil {
			return err
		}
	}
	for _, indexID := range objs.indexIDs {
		prefix := append([]byte{indexKeyFlag}, indexID...)
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
	}

	err = base.removeTrashMetadata(objs)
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

// cleanupTableData deletes the data namespaces shared by normal and template-bound tables.
// Table metadata is cleaned up separately because template-bound bases do not persist it.
func (base *Base) cleanupTableData(tableID string) error {
	prefixes := [][]byte{
		append([]byte{rowKeyFlag}, tableID...),
		append([]byte{rowSeqKeyFlag}, tableID...),
		append([]byte{colStatsKeyFlag}, tableID...),
		append([]byte{rowCountKeyFlag}, tableID...),
		append([]byte{statsKeyFlag, '\x01'}, tableID...),
		append([]byte{statsKeyFlag, '\x02'}, tableID...),
		append([]byte{chunkKeyFlag}, tableID...),
	}
	// Tables with IDs outside the rule key format cannot have rules.
	if prefix, err := automationRuleTablePrefix(tableID); err == nil {
		prefixes = append(prefixes, prefix)
	}
	for _, prefix := range prefixes {
		if err := base.deleteByPrefix(prefix); err != nil {
			return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
		}
	}
	return nil
}

func (base *Base) removeTrashMetadata(objs *TrashObjects) error {
	tables, err := base.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get tables: %w", err)
	}
	batch := base.NewBatch()
	defer batch.Close()

	for _, table := range tables {
		if slices.Contains(objs.tableIDs, table.Id) {
			prefix := append([]byte{tableKeyFlag}, table.Id...)
			batch.Delete(prefix)

			key := new(bytes.Buffer)
			key.WriteByte(rowSchemaFlag)
			key.WriteString(table.Id)
			key.WriteString("schema_next_field_number")
			batch.Delete(key.Bytes())

			key = new(bytes.Buffer)
			key.WriteByte(rowSchemaFlag)
			key.WriteString(table.Id)
			key.WriteString("schema_descriptor")
			batch.Delete(key.Bytes())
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

	err = batch.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

func (base *Base) UpdateBaseID(newBaseID string) error {
	oldBaseID := base.ID

	newBase, err := GetBase(newBaseID, false)
	if err == nil {
		newBase.Close()
		return ErrBaseExist
	} else if !errors.Is(err, ErrBaseNotExist) {
		return err
	}

	base.meta.templateUpgradeMutex.Lock()
	defer base.meta.templateUpgradeMutex.Unlock()

	if err := base.kv.UpdateBaseID(newBaseID); err != nil {
		return err
	}

	baseMetaMutex.Lock()
	defer baseMetaMutex.Unlock()

	meta, ok := baseMetaMgr[oldBaseID]
	if ok {
		baseMetaMgr[newBaseID] = meta
		delete(baseMetaMgr, oldBaseID)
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

	// Create all tables and stored columns before resolving cross-table auto-link
	// columns, including forward references and links in both directions.
	tables := make([]*Table, len(db.Tables))
	tableIDs := make(map[string]string, len(db.Tables))
	autoLinkColumns := make([][]*sqltypes.Column, len(db.Tables))
	for i, dt := range db.Tables {
		tableId, err := base.CreateTable(dt.Name)
		if err != nil {
			return fmt.Errorf("failed to create table %s: %w", dt.Name, err)
		}
		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", tableId, err)
		}
		tables[i] = table
		if dt.ID != "" {
			tableIDs[dt.ID] = tableId
		}
		storedColumns := make([]*sqltypes.Column, 0, len(dt.Columns))
		for _, col := range dt.Columns {
			if len(col.Key) != 4 {
				col.Key = utils.Generator4LengthId(nil)
			}
			if sqltypes.IsVirtual(col.Type) {
				autoLinkColumns[i] = append(autoLinkColumns[i], col)
			} else {
				storedColumns = append(storedColumns, col)
			}
		}
		err = table.AddColumns(storedColumns, false)
		if err != nil {
			return fmt.Errorf("failed to add columns: %w", err)
		}

		err = table.SaveMetadata(true)
		if err != nil {
			return err
		}
	}

	for i, table := range tables {
		if len(autoLinkColumns[i]) > 0 {
			for _, column := range autoLinkColumns[i] {
				if targetID, ok := tableIDs[column.DataString("other_table_id")]; ok {
					column.Data.(map[string]any)["other_table_id"] = targetID
				}
			}
			if err := table.AddColumns(autoLinkColumns[i], false); err != nil {
				return fmt.Errorf("failed to add auto-link columns: %w", err)
			}
			if err := table.SaveMetadata(false); err != nil {
				return err
			}
		}

		rows, err := convertRows(table, db.Tables[i].Rows, true)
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
