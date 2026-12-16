package basemanager

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
)

var (
	ErrTableNotExist    = fmt.Errorf("table not exist")
	ErrTableExist       = fmt.Errorf("table exist")
	ErrTableLocked      = fmt.Errorf("table is locked")
	ErrTableLockExpired = fmt.Errorf("table lock is expired")
	// RecalculateRowCountChannel
	// To avoid circular references between worker and basemanager package, we use a channel to send task to worker pool.
	RecalculateRowCountChannel = make(chan *UpdateRowCountTask, 100)

	UpdateStatisticsChannel = make(chan *UpdateStatisticsTask, 100)
)

type UpdateRowCountTask struct {
	BaseId  string
	TableId string
}

type UpdateStatisticsTask struct {
	BaseId  string
	TableId string
}

// Table is used for accessing data in a table.
// It also contains metadata for a table.
type Table struct {
	// we set RowCount as the first field for atomically access.
	DtableFormatVersion int       `json:"dtable_format_version"`
	FormatVersion       int       `json:"format_version"`
	Id                  string    `json:"id"`
	Name                string    `json:"name"`
	TemplateBaseID      string    `json:"template_base_id,omitempty"`
	TemplateTableID     string    `json:"template_table_id,omitempty"`
	TemplateVersion     int64     `json:"template_version,omitempty"`
	IsDeleted           bool      `json:"is_deleted"` // only accessed within basemanager
	DeletedTime         time.Time `json:"del_time"`   // only accessed within basemanager

	// need to retain order, persisted to key-value store
	// call initializeColumns() after the Columns structure updated
	Columns []*sqltypes.Column `json:"columns"`

	//When a table uses a template, CustomColumns stores the columns whose data has been customized.
	CustomColumns []*sqltypes.Column `json:"custom_columns,omitempty"`
	// column key -> Custom Column.
	// Only for convenience, don't need to persist to key-value store.
	CustomColumnsByKey map[string]*sqltypes.Column `json:"-"`

	// column key -> Column.
	// Only for convenience, don't need to persist to key-value store.
	ColumnsByKey map[string]*sqltypes.Column `json:"-"`
	// column name -> Column.
	// Only for convenience, don't need to persist to key-value store.
	ColumnsByName map[string]*sqltypes.Column `json:"-"`

	// index id -> Index
	Indexes map[string]*Index `json:"indexes"`
	// ids of deleted indexes
	DeletedIndexes []string `json:"deleted_indexes"` // only accessed within basemanager

	Base *Base `json:"-"`

	// Hash is used to detect whether the table metadata has been changed. It
	// is calculated by hashing the JSON representation of the table metadata.
	Hash string `json:"-"`
	// templateHash is the raw metadata fingerprint behind a bound table's overlay.
	templateHash string

	CC *ConcurrencyController `json:"-"`

	rowSchema *RowSchema

	pkCache *PKCache

	rowMeta *sqltypes.KVRowMeta
}

// IsBoundTable returns true if this table references a template table.
func (table *Table) IsBoundTable() bool {
	return table.TemplateBaseID != "" && table.TemplateTableID != ""
}

type PKCache struct {
	tableId  string
	atomic   bool
	pkCh     chan *pkRequest
	pkCloser *z.Closer
}

type pkRequest struct {
	res chan *pkResponse
}

type pkResponse struct {
	pk  uint64
	err error
}

func newPKCache(tableId string, atomic bool) *PKCache {
	pkCache := new(PKCache)
	pkCache.tableId = tableId
	pkCache.atomic = atomic
	pkCache.pkCh = make(chan *pkRequest, 10)
	pkCache.pkCloser = z.NewCloser(1)

	return pkCache
}

func (base *Base) genPrimaryKey(pkCache *PKCache) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("gen primary key crashed: %v\n%s", err, debug.Stack())
		}
		pkCache.pkCloser.Done()
	}()

	var seq driver.Sequence
	var err error

	for {
		select {
		case req, ok := <-pkCache.pkCh:
			if !ok {
				return
			}
			if req == nil {
				continue
			}
			if seq == nil {
				key := makeRowSequenceKey(pkCache.tableId)
				seq, err = base.kv.NewSequence(key)
				if err != nil {
					rsp := &pkResponse{0, err}
					req.res <- rsp
					continue
				}
			}
			pk, err := seq.Next()
			rsp := &pkResponse{pk, err}
			req.res <- rsp
		case <-pkCache.pkCloser.HasBeenClosed():
			return
		}
	}
}

func makeRowSequenceKey(tableID string) []byte {
	return append([]byte{rowSeqKeyFlag}, tableID...)
}

func (table *Table) nextPrimaryKey(counters kv.TxnCounters) (uint64, error) {
	if counters != nil {
		return counters.NextSequence(makeRowSequenceKey(table.Id))
	}
	return table.pkCache.getPrimaryKey()
}

// getPrimaryKey() returns the next primary key for this table.
func (pkCache *PKCache) getPrimaryKey() (uint64, error) {
	res := make(chan *pkResponse)

	req := &pkRequest{res}
	select {
	case pkCache.pkCh <- req:
	case <-pkCache.pkCloser.HasBeenClosed():
		return 0, context.Canceled
	}

	rsp := <-res
	close(res)
	if rsp != nil {
		return rsp.pk, rsp.err
	}
	return 0, nil
}

// CreateTable creates a new table named tableName in base.
func (base *Base) CreateTable(tableName string) (string, error) {
	return base.CreateTableWithColumns(tableName, nil, nil)
}

// CreateTableFromTemplate creates a local table whose shared column metadata
// is sourced from a table in the specified template base.
func (base *Base) CreateTableFromTemplate(ctx context.Context, tableName, templateBaseID, templateTableName string) (string, error) {
	if templateBaseID == "" || templateTableName == "" {
		return "", ErrTemplateTableNotAvailable
	}
	templateBase, err := base.getTemplateBase(templateBaseID)
	if err != nil {
		return "", fmt.Errorf("failed to open template base %s: %w", templateBaseID, err)
	}

	templateTable, err := templateBase.GetTableByName(templateTableName, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return "", ErrTemplateTableNotAvailable
		}
		return "", err
	}

	// Keep explicit transactions out between persisting the table and building its initial indexes.
	for _, idx := range templateTable.Indexes {
		if !idx.IsPrimaryKey() {
			if err := base.meta.reserveIndexBuild(); err != nil {
				return "", err
			}
			defer base.meta.releaseIndexBuild()
			break
		}
	}

	tableID, err := base.CreateTableWithColumns(tableName, templateTable, nil)
	if err != nil {
		return "", err
	}

	_, err = base.upgradeTableFromTemplate(ctx, tableID, templateTable.TemplateVersion, templateTable)
	if err != nil {
		log.Errorf("failed to upgrade table %s in base %s", tableName, base.ID)
	}

	return tableID, nil
}

// CreateTableWithColumns creates a table and its initial columns atomically.
// Empty columns create a table with only built-in columns.
func (base *Base) CreateTableWithColumns(tableName string, templateTable *Table, columns []*sqltypes.Column) (string, error) {
	return base.createTableWithColumns(tableName, "", templateTable, columns, false)
}

// ImportTableWithColumns preserves exported identifiers for tables.
func (base *Base) ImportTableWithColumns(tableName, tableID string, columns []*sqltypes.Column) (string, error) {
	return base.createTableWithColumns(tableName, tableID, nil, columns, true)
}

func (base *Base) createTableWithColumns(tableName, tableID string, templateTable *Table, columns []*sqltypes.Column, preserveKeys bool) (string, error) {
	_, err := base.GetTableByName(tableName, false, nil)
	if err == nil {
		return "", ErrTableExist
	} else if err != ErrTableNotExist {
		return "", err
	}

	for _, col := range columns {
		if sqltypes.IsVirtual(col.Type) && base.IsTemplate() {
			return "", ErrColumnInTemplate
		}
		if col.Name == "" {
			return "", fmt.Errorf("column name is empty")
		}
		if !sqltypes.VerifyColumnType(col.Type) {
			return "", fmt.Errorf("column %s has unsupported type %s", col.Name, col.Type)
		}
	}

	tableIds, err := getExistTableIds(base)
	if err != nil {
		return "", err
	}

	if !preserveKeys || tableID == "" {
		tableID = utils.Generator4LengthIdWithMap(tableIds)
	} else if len(tableID) != 4 {
		return "", fmt.Errorf("invalid table id %s: expected 4 bytes", tableID)
	} else if _, exists := tableIds[tableID]; exists {
		return "", fmt.Errorf("table id %s already exists: %w", tableID, ErrTableExist)
	}

	table, err := base.NewTable(tableID, tableName, 0)
	if err != nil {
		return "", err
	}

	if templateTable != nil {
		table.TemplateBaseID = templateTable.Base.ID
		table.TemplateTableID = templateTable.Id
	}

	// Assign a unique key to each column and reject duplicate names before
	// anything is persisted.
	columnIds := map[string]struct{}{}
	for _, col := range table.Columns {
		columnIds[col.Key] = struct{}{}
	}
	seen := map[string]struct{}{}
	for _, col := range columns {
		if _, ok := table.ColumnsByName[col.Name]; ok {
			return "", fmt.Errorf("column %s already exist in table %s", col.Name, tableName)
		}
		if _, dup := seen[col.Name]; dup {
			return "", fmt.Errorf("column %s already exist in table %s", col.Name, tableName)
		}
		seen[col.Name] = struct{}{}
		if !preserveKeys || col.Key == "" {
			col.Key = utils.Generator4LengthIdWithMap(columnIds)
		} else if _, exists := columnIds[col.Key]; exists {
			return "", fmt.Errorf("column key %s already exists in table %s", col.Key, tableName)
		}
		columnIds[col.Key] = struct{}{}
	}

	base.meta.Lock()
	defer base.meta.Unlock()

	if err := table.NewRowSchema(); err != nil {
		return "", err
	}

	if len(columns) > 0 {
		if err := table.addColumns(columns, true); err != nil {
			return "", err
		}
	}

	if err := table.SaveMetadata(true); err != nil {
		return "", err
	}
	table.UpdateStats(true)

	return tableID, nil
}

func getExistTableIds(base *Base) (map[string]struct{}, error) {
	tables, err := base.GetTables(nil)
	if err != nil {
		return nil, err
	}

	tableIds := map[string]struct{}{}

	for _, table := range tables {
		tableIds[table.Id] = struct{}{}
	}

	return tableIds, nil
}

// DeleteTable deletes an existing table in the already-open base.
func (base *Base) DeleteTable(tableId, tableName string) error {
	if base.IsTemplate() {
		return ErrTemplateBaseTableCannotBeDeleted
	}
	table, err := base.getTableByIdOrName(tableId, tableName, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	base.meta.Lock()
	defer base.meta.Unlock()

	table.IsDeleted = true
	table.DeletedTime = time.Now()

	err = table.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

// UpdateTable renames an existing table in the already-open base.
func (base *Base) UpdateTable(tableId, tableName, newTableName string) error {
	_, err := base.GetTableByName(newTableName, true, nil)
	if err == nil {
		return ErrTableExist
	} else if err != ErrTableNotExist {
		return err
	}

	table, err := base.getTableByIdOrName(tableId, tableName, nil)
	if err != nil {
		return err
	}

	base.meta.Lock()
	defer base.meta.Unlock()

	table.Name = newTableName

	err = table.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

// NewTable creates a new in-memory table object. It doesn't save the table metadata on-disk or add it to table cache of the base.
// You have to call SaveMetadata() to save this new table.
func (base *Base) NewTable(tableID, tableName string, dtableFormatVersion int) (*Table, error) {
	table := Table{
		DtableFormatVersion: dtableFormatVersion,
		Id:                  tableID,
		Name:                tableName,
		FormatVersion:       CurrentDBFormatVersion,
		Indexes:             make(map[string]*Index),
		Base:                base,
	}
	if err := table.initializeColumns(); err != nil {
		return nil, err
	}
	if err := table.NewRowSchema(); err != nil {
		return nil, err
	}
	return &table, nil
}

func (table *Table) SaveMetadata(saveRowSchema bool) error {
	batch := table.Base.NewBatch()
	defer batch.Close()

	if table.Base.IsTemplate() {
		// Metadata changes on a template table must increment its version.
		table.TemplateVersion++
	}

	key := append([]byte{tableKeyFlag}, []byte(table.Id)...)

	value, err := sonic.Marshal(table)
	if err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}
	batch.Set(key, value)

	if !table.IsBoundTable() && saveRowSchema {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, table.rowSchema.NextFieldNumber)
		key := new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_next_field_number")
		batch.Set(key.Bytes(), buf)

		fileDescProto := protodesc.ToFileDescriptorProto(table.rowSchema)
		// The first MessageType stores the metadata of the row schema.
		// The following fields are custom shared message types, which will be populated when the row schema is loaded.
		// Therefore, only the first MessageType needs to be saved.
		fileDescProto.MessageType = fileDescProto.MessageType[:1]
		data, err := proto.Marshal(fileDescProto)
		if err != nil {
			return fmt.Errorf("failed to marshal file descriptor proto: %w", err)
		}
		key = new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_descriptor")
		batch.Set(key.Bytes(), data)
	}

	if err := batch.Commit(); err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}

	return nil
}

func (base *Base) getTableByIdOrName(tableId, tableName string, tx kv.Txn) (*Table, error) {
	if tableId != "" {
		return base.GetTableByID(tableId, true, tx)
	} else if tableName != "" {
		return base.GetTableByName(tableName, true, tx)
	}
	return nil, fmt.Errorf("invalid table_id and table_name")
}

// GetTableByName looks up a table by its name.
// The skipCache parameter should be true if the table is going to be modified.
// If a table is not found, ErrTableNotExist is returned.
func (base *Base) GetTableByName(name string, skipCache bool, tx kv.Txn) (*Table, error) {
	table, err := base.getTableByName(name, skipCache, tx)
	if err != nil {
		return nil, err
	} else if table.IsDeleted {
		return nil, ErrTableNotExist
	}

	return table, nil
}

// getTableByName is the internal function for GetTableByName.
// It doesn't check whether the table is marked as deleted.
func (base *Base) getTableByName(name string, skipCache bool, tx kv.Txn) (*Table, error) {
	var table *Table
	var err error

	if skipCache {
		table, err = base.readTableByName(name, tx)
		if err != nil {
			return nil, err
		}
	} else {
		var ok bool
		base.tableCacheLock.Lock()
		table, ok = base.tableCacheByName[name]
		base.tableCacheLock.Unlock()
		if ok {
			return table, nil
		}

		table, err = base.readTableByName(name, tx)
		if err != nil {
			return nil, err
		}
	}

	tableId := table.Id
	base.meta.pkCacheMutex.Lock()
	pkCache := base.meta.pkCacheById[tableId]
	if pkCache == nil {
		pkCache = newPKCache(tableId, true)
		base.meta.pkCacheById[tableId] = pkCache
		go base.genPrimaryKey(pkCache)
	}
	base.meta.pkCacheMutex.Unlock()
	table.pkCache = pkCache

	table, err = base.applyTemplateMetadata(table, skipCache, true)
	if err != nil {
		return nil, err
	}

	base.tableCacheLock.Lock()
	base.tableCacheByName[name] = table
	base.tableCacheByID[tableId] = table
	base.tableCacheLock.Unlock()

	return table, nil
}

func (base *Base) readTableByName(name string, tx kv.Txn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	prefix := []byte{tableKeyFlag}
	it := tx.Scan(prefix, nil, false)
	for _, val := range it.Range() {
		var table Table
		err := sonic.Unmarshal(val, &table)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal json: %w", err)
		}
		// When getting a table by name, because the name is not unique, it is necessary to skip tables with the same name that have been deleted.
		if !table.IsDeleted && table.Name == name {
			err := initializeTable(base, &table, val, tx)
			if err != nil {
				return nil, err
			}
			return &table, nil
		}
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan: %w", it.Error())
	}

	return nil, ErrTableNotExist
}

// GetTableByID looks up a table by its id.
// The skipCache parameter should be true if the table is going to be modified.
// If a table is not found, ErrTableNotExist is returned.
func (base *Base) GetTableByID(id string, skipCache bool, tx kv.Txn) (*Table, error) {
	table, err := base.getTableByID(id, skipCache, tx)
	if err != nil {
		return nil, err
	} else if table.IsDeleted {
		return nil, ErrTableNotExist
	}

	return table, nil
}

// getTableByID is the internal function for GetTableByID.
// It doesn't check whether the table is marked as deleted.
func (base *Base) getTableByID(id string, skipCache bool, tx kv.Txn) (*Table, error) {
	var table *Table
	var err error

	if skipCache {
		table, err = base.readTableByID(id, tx)
		if err != nil {
			return nil, err
		}
	} else {
		var ok bool
		base.tableCacheLock.Lock()
		table, ok = base.tableCacheByID[id]
		base.tableCacheLock.Unlock()
		if ok {
			return table, nil
		}

		table, err = base.readTableByID(id, tx)
		if err != nil {
			return nil, err
		}
	}

	base.meta.pkCacheMutex.Lock()
	pkCache := base.meta.pkCacheById[id]
	if pkCache == nil {
		pkCache = newPKCache(id, true)
		base.meta.pkCacheById[id] = pkCache
		go base.genPrimaryKey(pkCache)
	}
	base.meta.pkCacheMutex.Unlock()
	table.pkCache = pkCache

	table, err = base.applyTemplateMetadata(table, skipCache, true)
	if err != nil {
		return nil, err
	}

	base.tableCacheLock.Lock()
	base.tableCacheByName[table.Name] = table
	base.tableCacheByID[id] = table
	base.tableCacheLock.Unlock()

	return table, nil
}

func (base *Base) readTableByID(id string, tx kv.Txn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}
	value, found, err := tx.Get(
		append([]byte{tableKeyFlag}, []byte(id)...),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	} else if !found {
		return nil, ErrTableNotExist
	}
	var table Table
	err = sonic.Unmarshal(value, &table)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal json: %w", err)
	}
	err = initializeTable(base, &table, value, tx)
	if err != nil {
		return nil, err
	}
	return &table, nil
}

func tableMetadataHash(data []byte) string {
	hash := sha1.Sum(data)
	return hex.EncodeToString(hash[:])
}

func initializeTable(base *Base, table *Table, data []byte, tx kv.Txn) error {
	if table.Indexes == nil {
		table.Indexes = make(map[string]*Index)
	}

	table.Base = base
	table.Hash = tableMetadataHash(data)

	// We keep the deleted index out of the table.Indexes map because it's not
	// a real index.
	table.initializeDeletedIndex()

	err := table.initializeColumns()
	if err != nil {
		return fmt.Errorf("failed to initialize columns for table %s in base %s: %w", table.Id, base.ID, err)
	}

	table.initializePrimaryKeyIndex()

	if !table.IsBoundTable() {
		err = table.loadRowSchema(tx)
		if err != nil {
			return fmt.Errorf("failed to load table %s row schema: %w", table.Id, err)
		}
		table.rowMeta = table.NewKVRowMeta(nil, BuildChunkedColumnIndex(table.Columns))
	}

	table.CC = base.meta.GetCC(table.Id)

	return nil
}

// AddColumns adds new columns to a table. If some columns already exist, it returns an error.
// Callers must set the skipCache parameter to true when getting the table by GetTable or GetTableById, ....
func (table *Table) AddColumns(added []*sqltypes.Column, strict bool) error {
	return table.addColumns(added, strict)
}

// addColumns appends columns and registers schema-indexable columns in the row
// schema. Strict mode keeps table creation atomic.
func (table *Table) addColumns(added []*sqltypes.Column, strict bool) error {
	for _, column := range added {
		if (column.Type == "auto-link" || column.Type == "link-formula") && table.Base.IsTemplate() {
			return ErrColumnInTemplate
		}
	}
	// addColumns may add an auto-link column and the column it references at the same time, so we need to know all the columns in the table in advance.
	tmpTable := *table
	tmpTable.ColumnsByKey = make(map[string]*sqltypes.Column, len(table.ColumnsByKey)+len(added))
	for key, col := range table.ColumnsByKey {
		tmpTable.ColumnsByKey[key] = col
	}
	for _, col := range added {
		col.Kind = sqltypes.SeaTableTypeToKind(col.Type)
		col.FillColumnKind(nil)
		tmpTable.ColumnsByKey[col.Key] = col
	}
	for _, col := range added {
		if col.Type == "auto-link" {
			if _, err := tmpTable.ResolveAutoLink(col); err != nil {
				return err
			}
		} else if col.Type == "link-formula" {
			if _, _, err := tmpTable.ResolveLinkFormula(col); err != nil {
				return err
			}
		}
	}

	for _, column := range added {
		if _, ok := table.ColumnsByKey[column.Key]; ok {
			return fmt.Errorf("columns %s already exist in table %s", column.Name, table.Name)
		}

		table.Columns = append(table.Columns, column)

		if column.Key == "_pk" {
			continue
		}
		if err := table.rowSchema.addColumn(column); err != nil {
			if strict {
				return err
			}
			continue
		}
	}
	table.ColumnsByKey = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	table.ColumnsByName = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)
	return nil
}

func (table *Table) initializeDeletedIndex() {
	for key, index := range table.Indexes {
		if index.IsDeleted {
			delete(table.Indexes, key)
			table.DeletedIndexes = append(table.DeletedIndexes, key)
			continue
		}
		if index.isObsoletePKIndex() {
			delete(table.Indexes, key)
			table.DeletedIndexes = append(table.DeletedIndexes, key)
		}
	}
}

func (table *Table) initializePrimaryKeyIndex() {
	if index, ok := table.Indexes["_pk"]; ok {
		index.isPrimaryKey = true
		index.table = table
		return
	}
	column := table.ColumnsByKey["_pk"]
	index := &Index{
		Id:           "_pk",
		ColumnKeys:   []string{"_pk"},
		ColumnKinds:  []sqltypes.Kind{column.Kind},
		columns:      []*sqltypes.Column{column},
		Unique:       true,
		isPrimaryKey: true,
		table:        table,
	}
	table.Indexes["_pk"] = index
}

// initializeColumns initialize data structures in a column.
func (table *Table) initializeColumns() error {
	for _, col := range table.Columns {
		col.Kind = sqltypes.SeaTableTypeToKind(col.Type)
		col.FillColumnKind(nil)
	}
	table.ColumnsByKey = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	table.ColumnsByName = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)
	table.CustomColumnsByKey = sliceToMap(table.CustomColumns,
		func(col *sqltypes.Column) string { return col.Key },
	)

	// add builtin primary key column
	pkColumn := table.ColumnsByKey["_pk"]
	if pkColumn == nil {
		pkColumn = &sqltypes.Column{
			Key:  "_pk",
			Name: "_pk",
			Type: "float64",
		}
		table.AddColumns([]*sqltypes.Column{pkColumn}, false)
	}

	if !table.IsBoundTable() {
		for _, index := range table.Indexes {
			index.columns = nil
			for _, key := range index.ColumnKeys {
				if col, ok := table.ColumnsByKey[key]; ok {
					index.columns = append(index.columns, col)
				} else {
					return fmt.Errorf("failed to find column: %v", key)
				}
			}
		}
	}

	if table.Id == "" {
		return nil
	}

	return nil
}

func (table *Table) rowCountKey() []byte {
	key := append([]byte{rowCountKeyFlag}, table.Id...)
	return append(key, "row_count"...)
}

func (table *Table) updateRowCount(rowCount int) {
	table.Base.kv.Add(table.rowCountKey(), int64(rowCount))

	if err := table.checkAndUpdateStatistics(); err != nil {
		log.Errorf("failed to check and update statistics for base %s table %s: %v", table.Base.ID, table.Id, err)
	}
}

func (table *Table) addTxnRowCount(counters kv.TxnCounters, delta int64) error {
	if err := counters.AddInt64(table.rowCountKey(), delta); err != nil {
		return fmt.Errorf("failed to update row count: %w", err)
	}
	return nil
}

func countsRowsInTxn(wtx kv.WTX) bool {
	if _, ok := wtx.(kv.TxnCounters); ok {
		return true
	}
	_, ok := wtx.(kv.InTxnAdder)
	return ok
}

func (table *Table) addInTxnRowCount(wtx kv.WTX, delta int64) error {
	if counters, ok := wtx.(kv.TxnCounters); ok {
		return table.addTxnRowCount(counters, delta)
	}
	if err := wtx.(kv.InTxnAdder).AddInt64(table.rowCountKey(), delta); err != nil {
		return fmt.Errorf("failed to update row count: %w", err)
	}
	if after, ok := wtx.(kv.AfterCommitter); ok {
		after.AfterCommit(table.Id, func() {
			if err := table.checkAndUpdateStatistics(); err != nil {
				log.Errorf("failed to check and update statistics for base %s table %s: %v", table.Base.ID, table.Id, err)
			}
		})
	}
	return nil
}

func abortMutatedWrite(wtx kv.WTX, err error) {
	if aborter, ok := wtx.(kv.TxnAborter); ok {
		aborter.Abort(err)
	}
}

func (table *Table) checkAndUpdateStatistics() error {
	currentRows, err := table.RowCount()
	if err != nil {
		return err
	}
	stats, _ := table.GetColumnStats("_pk")

	if stats == nil || stats.RowCount == 0 {
		go func() {
			UpdateStatisticsChannel <- &UpdateStatisticsTask{BaseId: table.Base.ID, TableId: table.Id}
		}()
		return nil
	}

	changes := math.Abs(float64(currentRows-int64(stats.RowCount))) / float64(stats.RowCount)
	if changes >= StatisticRefreshThreshold {
		go func() {
			UpdateStatisticsChannel <- &UpdateStatisticsTask{BaseId: table.Base.ID, TableId: table.Id}
		}()
		return nil
	}

	return nil
}

func (table *Table) RowCount() (int64, error) {
	value, found, err := table.Base.kv.Get(table.rowCountKey())
	if err != nil {
		return 0, err
	} else if !found {
		return 0, nil
	}

	if len(value) == 0 {
		return 0, nil
	}

	return int64(binary.LittleEndian.Uint64(value)), nil
}

// ScanAndUpdateRowCount
// get row count by scan the table and update rowCount
func (table *Table) ScanAndUpdateRowCount() error {
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return err
	}
	defer rtx.Close()

	var count int

	rowMeta := table.NewKVRowMeta(nil, nil)
	it := table.ScanKVRows(rowMeta, rtx)
	for range it.Range() {
		count++
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan rows in table %v: %w", table.Id, it.Error())
	}

	rowCount, err := table.RowCount()
	if err != nil {
		return err
	}
	table.updateRowCount(count - int(rowCount))
	return nil
}

func (table *Table) NewKVRowMeta(reusedColumnIndex, chunkedColumnIndex map[string]int) *sqltypes.KVRowMeta {
	descriptor := table.rowSchema.Messages().ByName("Row")
	keys := slices.Collect(maps.Keys(table.ColumnsByKey))

	meta := sqltypes.NewKVRowMeta(descriptor, keys, reusedColumnIndex, chunkedColumnIndex)
	return meta
}

func BuildChunkedColumnIndex(columns []*sqltypes.Column) map[string]int {
	chunkedColumnIndex := make(map[string]int)
	columnIndex := 0
	for _, column := range columns {
		if column.NeedChunk() {
			chunkedColumnIndex[column.Key] = columnIndex
			columnIndex++
		}
	}
	return chunkedColumnIndex
}

// ReadRow reads a row by its primary key
// If tx is nil, a new transaction will be created.
func (table *Table) ReadRow(key uint64, meta *sqltypes.KVRowMeta, tx kv.Txn) (*sqltypes.KVRow, bool, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, false, err
		}
		defer tx.Close()
	}
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	value, found, err := tx.Get(append(
		append([]byte{rowKeyFlag}, []byte(table.Id)...), buf...,
	))
	if err != nil {
		return nil, false, fmt.Errorf("failed to get db item: %w", err)
	} else if !found {
		return nil, false, nil
	}
	row := sqltypes.NewKVRow(key, value, meta)
	err = table.ReadRowsChunksWithTxn([]*sqltypes.KVRow{row}, meta.ChunkedColumnIndex, tx)
	if err != nil {
		return nil, false, fmt.Errorf("failed to get chunks: %w", err)
	}
	return row, true, nil
}

func (table *Table) ReadRows(pkeys []uint64, meta *sqltypes.KVRowMeta, tx kv.Txn) ([]*sqltypes.KVRow, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	var colKeys [][]byte
	for _, pkey := range pkeys {
		var key []byte
		key = append(key, rowKeyFlag)
		key = append(key, table.Id...)
		key = binary.BigEndian.AppendUint64(key, pkey)
		colKeys = append(colKeys, key)
	}
	vals, err := tx.GetValues(colKeys)
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}

	var rows []*sqltypes.KVRow
	for i, val := range vals {
		if val == nil {
			rows = append(rows, nil)
			continue
		}
		row := sqltypes.NewKVRow(pkeys[i], val, meta)
		rows = append(rows, row)
	}

	err = table.ReadRowsChunksWithTxn(rows, meta.ChunkedColumnIndex, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to get chunks: %w", err)
	}

	return rows, nil
}

func (table *Table) ScanKVRows(meta *sqltypes.KVRowMeta, tx kv.Txn) utils.Iter[*sqltypes.KVRow] {
	return utils.NewIter(func(yield func(*sqltypes.KVRow) bool) error {
		prefix := append([]byte{rowKeyFlag}, table.Id...)

		loadChunks, closeChunks, err := table.scanChunkLoader(meta, 0, false, tx)
		if err != nil {
			return fmt.Errorf("failed to scan column chunks: %w", err)
		}
		defer closeChunks()

		rows := make([]*sqltypes.KVRow, 0, vectorizedFetchRows)
		it := tx.Scan(prefix, nil, false)
		for key, val := range it.Range() {
			pkey := binary.BigEndian.Uint64(key[5:])
			kvRow := sqltypes.NewKVRow(pkey, val, meta)
			rows = append(rows, kvRow)
			if len(rows) >= vectorizedFetchRows {
				err := loadChunks(rows)
				if err != nil {
					return fmt.Errorf("failed to load chunks: %w", err)
				}
				for _, row := range rows {
					if !yield(row) {
						return nil
					}
				}
				rows = rows[:0]
			}
		}
		if len(rows) > 0 {
			err := loadChunks(rows)
			if err != nil {
				return fmt.Errorf("failed to load chunks: %w", err)
			}
			for _, row := range rows {
				if !yield(row) {
					return nil
				}
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan: %w", it.Error())
		}
		return nil
	})
}

// GetTables gets all tables of the base.
// If tx is nil, a new transaction will be created.
func (base *Base) GetTables(tx kv.Txn) ([]*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	var tables []*Table
	prefix := []byte{tableKeyFlag}
	it := tx.Scan(prefix, nil, false)
	for _, val := range it.Range() {
		var table Table
		err := sonic.Unmarshal(val, &table)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal json: %w", err)
		}
		err = initializeTable(base, &table, val, tx)
		if err != nil {
			return nil, err
		}
		if table.IsDeleted {
			tables = append(tables, &table)
			continue
		}
		boundTable, err := base.applyTemplateMetadata(&table, false, true)
		if err != nil {
			if errors.Is(err, ErrTemplateTableNotAvailable) {
				tables = append(tables, &table)
				continue
			} else {
				return nil, err
			}
		}
		tables = append(tables, boundTable)
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan: %w", it.Error())
	}

	return tables, nil
}

// GetTableWithInvalidIndexByID looks up a table by its id and retains indexes
// whose columns were deleted from the template table (invalid indexes), unlike
// the normal load paths which drop them. It is used by the template upgrade and
// index deletion flows, which need those indexes still present so they can be
// moved to DeletedIndexes.
// If a table is not found, ErrTableNotExist is returned.
func (base *Base) GetTableWithInvalidIndexByID(id string) (*Table, error) {
	var table *Table
	var err error

	table, err = base.readTableByID(id, nil)
	if err != nil {
		return nil, err
	}
	if table.IsDeleted {
		return nil, ErrTableNotExist
	}

	base.meta.pkCacheMutex.Lock()
	pkCache := base.meta.pkCacheById[id]
	if pkCache == nil {
		pkCache = newPKCache(id, true)
		base.meta.pkCacheById[id] = pkCache
		go base.genPrimaryKey(pkCache)
	}
	base.meta.pkCacheMutex.Unlock()
	table.pkCache = pkCache

	table, err = base.applyTemplateMetadata(table, true, false)
	if err != nil {
		return nil, err
	}

	return table, nil
}

// applyTemplateMetadata overlays a bound table's shared metadata while
// retaining its local identity, data, indexes, and column data overrides.
func (base *Base) applyTemplateMetadata(table *Table, skipCache, skipInvalidIndex bool) (*Table, error) {
	if !table.IsBoundTable() {
		return table, nil
	}
	templateBase, err := base.getTemplateBase(table.TemplateBaseID)
	if err != nil {
		return nil, ErrTemplateTableNotAvailable
	}

	templateTable, err := templateBase.GetTableByID(table.TemplateTableID, skipCache, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil, ErrTemplateTableNotAvailable
		}
		return nil, err
	}
	table.templateHash = templateTable.Hash

	customColumns := table.CustomColumnsByKey
	table.Columns = make([]*sqltypes.Column, len(templateTable.Columns))
	for i, templateColumn := range templateTable.Columns {
		column := *templateColumn
		columnData, ok := templateColumn.Data.(map[string]any)
		if ok {
			column.Data = maps.Clone(columnData)
		}
		if customColumn, ok := customColumns[templateColumn.Key]; ok && customColumn.Data != nil {
			columnData, ok := customColumn.Data.(map[string]any)
			if ok {
				column.Data = maps.Clone(columnData)
			}
		}
		table.Columns[i] = &column
	}
	if err := table.initializeColumns(); err != nil {
		return nil, err
	}
	table.rowSchema = templateTable.rowSchema
	table.rowMeta = table.NewKVRowMeta(nil, BuildChunkedColumnIndex(table.Columns))

	for indexId, index := range table.Indexes {
		index.columns = nil
		for _, key := range index.ColumnKeys {
			column, ok := table.ColumnsByKey[key]
			if !ok {
				index.columns = nil
				if skipInvalidIndex {
					delete(table.Indexes, indexId)
				}
				break
			}
			index.columns = append(index.columns, column)
		}
	}

	return table, nil
}

// Insert inserts a row in table with an operation log.
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
func (table *Table) Insert(ctx context.Context, inputRows []sqltypes.Row, wtx kv.WTX) (_ []uint64, err error) {
	if len(inputRows) == 0 {
		return nil, nil
	}

	counters, _ := wtx.(kv.TxnCounters)
	inTxnCount := countsRowsInTxn(wtx)
	var count int
	if !inTxnCount {
		defer func() {
			if count != 0 {
				table.updateRowCount(count)
			}
		}()
	}

	meta := table.Base.meta
	pkCache := table.pkCache
	dmlLog := meta.GetDMLLog(table.Id)
	observer := automationRowObserver(ctx)

	if wtx != nil {
		pks := make([]uint64, 0, len(inputRows))
		items := make([]sqltypes.SQLRow, 0, len(inputRows))
		var allocatedInTxn bool
		defer func() {
			if err != nil && (allocatedInTxn || len(items) > 0) {
				abortMutatedWrite(wtx, err)
			}
		}()

		for _, row := range inputRows {
			primaryKey, err := table.nextPrimaryKey(counters)
			if err != nil {
				return nil, fmt.Errorf("failed to get next sequence: %w", err)
			}
			allocatedInTxn = counters != nil
			pks = append(pks, primaryKey)
			item, err := table.insertObservedRow(primaryKey, row, wtx, observer)
			if err != nil {
				return nil, fmt.Errorf("failed to insert row: %w", err)
			}
			items = append(items, item)
			if !inTxnCount {
				count++
			} else if err := table.addInTxnRowCount(wtx, 1); err != nil {
				return nil, err
			}

			select {
			case <-ctx.Done():
				return nil, context.Canceled
			default:
			}
		}

		if dmlLog.HasIndexTask() {
			op := newDMLOperation(opTypeInsert, items, nil)
			dmlLog.Record(op)
		}

		return pks, nil
	}

	bw := table.NewBatchWriterWithUniqueIndex(dmlLog)
	bw.observer = observer
	bw.trackInsertCommits = true
	committedPKs := make([]uint64, 0, len(inputRows))
	collectCommitted := func() {
		if !bw.isFlushed() {
			return
		}
		committedPKs = append(committedPKs, bw.committedPKs...)
		count += bw.getRowCountDelta()
		for _, op := range bw.dmlOps() {
			dmlLog.Record(op)
		}
		bw.resetFlushed()
	}

	for _, row := range inputRows {
		primaryKey, err := pkCache.getPrimaryKey()
		if err != nil {
			return committedPKs, fmt.Errorf("failed to get next sequence: %w", err)
		}
		bw.insertRow(primaryKey, row)
		collectCommitted()
		if err := bw.Error(); err != nil {
			return committedPKs, fmt.Errorf("failed to write rows: %w", err)
		}

		select {
		case <-ctx.Done():
			return committedPKs, context.Canceled
		default:
		}
	}

	err = bw.Flush()
	collectCommitted()
	if err != nil {
		return committedPKs, fmt.Errorf("failed to commit rows: %w", err)
	}
	return committedPKs, nil
}

func (table *Table) insertRow(primaryKey uint64, row sqltypes.Row, wtx kv.WTX) (sqltypes.SQLRow, error) {
	return table.insertObservedRow(primaryKey, row, wtx, nil)
}

func (table *Table) insertObservedRow(primaryKey uint64, row sqltypes.Row, wtx kv.WTX, observer *AutomationRowObserver) (item sqltypes.SQLRow, err error) {
	key := makeRowKey(table.Id, primaryKey)

	var mutated bool
	defer func() {
		if err != nil && mutated {
			abortMutatedWrite(wtx, err)
		}
	}()

	val, group, err := table.marshalRow(row, primaryKey)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal protobuf: %w", err)
	}

	// The size of indexes is not included in the ordinary INSERT estimate.
	// As long as the total size of the indexes does not exceed 2 MB, it will generally not cause the transaction to exceed the size limit.
	// So we do not check the size of the indexes.
	err = wtx.CommitIfNeeded(len(val) + group.Size)
	if err != nil {
		return nil, fmt.Errorf("failed to commit rows: %w", err)
	}

	mutated = true
	table.writeChunks(group, nil, wtx)
	wtx.Set(key, val)

	row.Set("_pk", float64(primaryKey))
	for _, index := range table.Indexes {
		if err = index.insertWithPK(row, primaryKey, wtx); err != nil {
			return nil, fmt.Errorf("failed to insert index item: %w", err)
		}
	}

	table.observeAutomationRow(wtx, observer, "insert", primaryKey, val, group, nil)
	return indexedWriteRow{Row: row, pk: primaryKey}, nil
}

func makeRowKey(tableID string, primaryKey uint64) []byte {
	key := append([]byte{rowKeyFlag}, []byte(tableID)...)
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, primaryKey)
	key = append(key, buf...)

	return key
}

type UpdatedRow struct {
	PKey uint64
	// UpdatedValues contains only the new values to set.
	UpdatedValues sqltypes.Row
	// OldRow optionally supplies the complete stored row, without expression
	// results. The caller must hold the row lock from reading it until Update
	// returns. All chunked columns must have been loaded.
	OldRow *sqltypes.KVRow
}

// Update with an operation log
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
func (table *Table) Update(ctx context.Context, rows []UpdatedRow, wtx kv.WTX) (err error) {
	meta := table.Base.meta
	dmlLog := meta.GetDMLLog(table.Id)
	observer := automationRowObserver(ctx)

	if wtx != nil {
		oldItems := make([]sqltypes.SQLRow, 0, len(rows))
		newItems := make([]sqltypes.SQLRow, 0, len(rows))
		defer func() {
			if err != nil && len(oldItems) > 0 {
				abortMutatedWrite(wtx, err)
			}
		}()

		for _, row := range rows {
			oldItem, newItem, err := table.updatePreparedRow(row, wtx, observer)
			if err != nil {
				return fmt.Errorf("failed to update row: %w", err)
			}
			if oldItem != nil {
				oldItems = append(oldItems, oldItem)
				newItems = append(newItems, newItem)
			}

			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}
		if dmlLog.HasIndexTask() {
			op := newDMLOperation(opTypeUpdate, oldItems, newItems)
			dmlLog.Record(op)
		}

		return nil
	}

	bw := table.NewBatchWriterWithUniqueIndex(dmlLog)
	bw.observer = observer
	collectCommitted := func() {
		if !bw.isFlushed() {
			return
		}
		for _, op := range bw.dmlOps() {
			dmlLog.Record(op)
		}
		bw.resetFlushed()
	}

	for _, row := range rows {
		bw.updateRow(row)
		collectCommitted()
		if err := bw.Error(); err != nil {
			return fmt.Errorf("failed to write rows: %w", err)
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	err = bw.Flush()
	collectCommitted()
	if err != nil {
		return fmt.Errorf("failed to commit rows: %w", err)
	}
	return nil
}

func (table *Table) updatePreparedRow(update UpdatedRow, wtx kv.WTX, observer *AutomationRowObserver) (sqltypes.SQLRow, sqltypes.SQLRow, error) {
	if update.OldRow != nil {
		if update.OldRow.PKey != update.PKey {
			return nil, nil, fmt.Errorf("old row primary key %d does not match update key %d", update.OldRow.PKey, update.PKey)
		}
		return table.updateRowFromOld(update.OldRow, update.UpdatedValues, wtx, observer)
	}
	return table.updateRow(update.PKey, update.UpdatedValues, wtx, observer)
}

func (table *Table) updateRow(pk uint64, updatedRow sqltypes.Row, wtx kv.WTX, observer *AutomationRowObserver) (sqltypes.SQLRow, sqltypes.SQLRow, error) {
	row, found, err := table.ReadRow(pk, table.rowMeta, wtx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read row %d from table %s: %w", pk, table.Id, err)
	} else if !found {
		return nil, nil, nil
	}
	return table.updateRowFromOld(row, updatedRow, wtx, observer)
}

func (table *Table) mergeRowValues(row *sqltypes.KVRow, updatedValues sqltypes.Row) sqltypes.Row {
	newRow := make(sqltypes.Row)
	for columnKey, column := range table.ColumnsByKey {
		if !sqltypes.IsVirtual(column.Type) {
			newRow.Set(columnKey, row.Get(columnKey))
		}
	}
	maps.Copy(newRow, updatedValues)
	return newRow
}

func (table *Table) updateRowFromOld(row *sqltypes.KVRow, updatedRow sqltypes.Row, wtx kv.WTX, observer *AutomationRowObserver) (oldItem sqltypes.SQLRow, newItem sqltypes.SQLRow, err error) {
	pk := row.PKey
	newRow := table.mergeRowValues(row, updatedRow)
	chunkedColumns := make(map[string]struct{})
	for k := range updatedRow {
		column := table.ColumnsByKey[k]
		if column != nil && column.NeedChunk() {
			chunkedColumns[column.Key] = struct{}{}
		}
	}

	var mutated bool
	defer func() {
		if err != nil && mutated {
			abortMutatedWrite(wtx, err)
		}
	}()

	rowVal, group, err := table.marshalRow(newRow, pk)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal protobuf: %w", err)
	}

	err = wtx.CommitIfNeeded(len(rowVal) + group.Size)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to commit rows: %w", err)
	}

	keys := slices.Collect(maps.Keys(updatedRow))
	indexes := table.GetIndexes(IndexMatchContains, keys...)
	mutated = true
	for _, index := range indexes {
		err = index.delete(row, wtx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to delete index item: %w", err)
		}
	}

	for columnKey := range chunkedColumns {
		prefix := makeChunkPrefixKey(table.Id, columnKey, pk)
		wtx.DeletePrefix(prefix)
	}

	if len(chunkedColumns) > 0 {
		table.writeChunks(group, chunkedColumns, wtx)
	}
	wtx.Set(makeRowKey(table.Id, pk), rowVal)

	newRow.Set("_pk", float64(pk))
	for _, index := range indexes {
		err = index.insertWithPK(newRow, pk, wtx)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to insert index item: %w", err)
		}
	}

	table.observeAutomationRow(wtx, observer, "update", pk, rowVal, group, chunkedColumns)
	return row, indexedWriteRow{Row: newRow, pk: pk}, nil
}

type DeletedRow struct {
	PKey uint64
	// OldRow optionally supplies the complete stored row, without expression
	// results. The caller must hold the row lock from reading it until DeleteRows
	// returns. All chunked columns must have been loaded.
	OldRow *sqltypes.KVRow
}

// Delete
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
// if record is true, it will create an operation log.
func (table *Table) Delete(ctx context.Context, primaryKeys []uint64, wtx kv.WTX) error {
	rows := make([]DeletedRow, len(primaryKeys))
	for i, key := range primaryKeys {
		rows[i].PKey = key
	}
	return table.DeleteRows(ctx, rows, wtx)
}

// DeleteRows deletes rows, reusing supplied locked old rows when available.
// Like Delete, a non-nil wtx is committed by the caller.
func (table *Table) DeleteRows(ctx context.Context, rows []DeletedRow, wtx kv.WTX) (err error) {
	if len(rows) == 0 {
		return nil
	}

	inTxnCount := countsRowsInTxn(wtx)
	var count int
	if !inTxnCount {
		defer func() {
			tableCount, err := table.RowCount()
			if err != nil {
				log.Errorf("failed to get base %s table %s row count: %v", table.Base.ID, table.Id, err)
				return
			}
			// if the table row count is already less than zero, we don't update statistic info.
			if tableCount > 0 {
				table.updateRowCount(-count)
			}
			recalculate := tableCount < int64(count)
			if recalculate {
				RecalculateRowCountChannel <- &UpdateRowCountTask{BaseId: table.Base.ID, TableId: table.Id}
				log.Infof("recalculate base %s table %s row count, current count is: %d, delete count is %d", table.Base.ID, table.Id, tableCount, count)
			}
		}()
	}

	meta := table.Base.meta
	dmlLog := meta.GetDMLLog(table.Id)

	if wtx != nil {
		items := make([]sqltypes.SQLRow, 0, len(rows))
		defer func() {
			if err != nil && len(items) > 0 {
				abortMutatedWrite(wtx, err)
			}
		}()

		for _, row := range rows {
			item, err := table.deletePreparedRow(row, wtx)
			if err != nil {
				return fmt.Errorf("failed to delete row: %w", err)
			}
			if item != nil {
				items = append(items, item)
				if !inTxnCount {
					count++
				} else if err := table.addInTxnRowCount(wtx, -1); err != nil {
					return err
				}
			}

			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}

		if dmlLog.HasIndexTask() {
			op := newDMLOperation(opTypeDelete, items, nil)
			dmlLog.Record(op)
		}

		return nil
	}

	bw := table.NewBatchWriterWithUniqueIndex(dmlLog)

	for _, row := range rows {
		bw.deleteRow(row)

		if bw.isFlushed() {
			count += bw.getRowCountDelta()
			for _, op := range bw.dmlOps() {
				dmlLog.Record(op)
			}
			bw.resetFlushed()
		}
		err := bw.Error()
		if err != nil {
			return fmt.Errorf("failed to write rows: %w", err)
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit rows: %w", err)
	}
	count += bw.getRowCountDelta()
	for _, op := range bw.dmlOps() {
		dmlLog.Record(op)
	}

	return nil
}

func (table *Table) deletePreparedRow(deletion DeletedRow, wtx kv.WTX) (sqltypes.SQLRow, error) {
	if deletion.OldRow != nil {
		if deletion.OldRow.PKey != deletion.PKey {
			return nil, fmt.Errorf("old row primary key %d does not match delete key %d", deletion.OldRow.PKey, deletion.PKey)
		}
		return table.deleteRowFromOld(deletion.OldRow, wtx)
	}
	return table.deleteRow(deletion.PKey, wtx)
}

func (table *Table) deleteRow(primaryKey uint64, wtx kv.WTX) (sqltypes.SQLRow, error) {
	row, found, err := table.ReadRow(primaryKey, table.rowMeta, wtx)
	if err != nil {
		return nil, err
	} else if !found {
		return nil, nil
	}
	return table.deleteRowFromOld(row, wtx)
}

func (table *Table) deleteRowFromOld(row *sqltypes.KVRow, wtx kv.WTX) (item sqltypes.SQLRow, err error) {
	primaryKey := row.PKey
	key := makeRowKey(table.Id, primaryKey)

	var mutated bool
	defer func() {
		if err != nil && mutated {
			abortMutatedWrite(wtx, err)
		}
	}()

	mutated = true
	wtx.Delete(key)

	// Delete all chunks referenced by the deleted row.
	for columnKey := range table.rowMeta.ChunkedColumnIndex {
		prefix := makeChunkPrefixKey(table.Id, columnKey, primaryKey)
		wtx.DeletePrefix(prefix)
	}

	for _, index := range table.Indexes {
		if err = index.delete(row, wtx); err != nil {
			return nil, fmt.Errorf("failed to delete index: %w", err)
		}
	}

	return row, nil
}

// Replace inserts a row or updates a row in table.
func (table *Table) Replace(ctx context.Context, inputRows []sqltypes.Row, wtx kv.WTX) (_ []uint64, err error) {
	if len(inputRows) == 0 {
		return nil, nil
	}

	counters, _ := wtx.(kv.TxnCounters)
	inTxnCount := countsRowsInTxn(wtx)
	var count int
	if !inTxnCount {
		defer func() {
			if count != 0 {
				table.updateRowCount(count)
			}
		}()
	}

	meta := table.Base.meta
	pkCache := table.pkCache

	dmlLog := meta.GetDMLLog(table.Id)
	observer := automationRowObserver(ctx)

	if wtx != nil {
		pks := make([]uint64, 0, len(inputRows))
		oldItems := make([]sqltypes.SQLRow, 0, len(inputRows))
		newItems := make([]sqltypes.SQLRow, 0, len(inputRows))
		var allocatedInTxn bool
		defer func() {
			if err != nil && (allocatedInTxn || len(newItems) > 0) {
				abortMutatedWrite(wtx, err)
			}
		}()

		for _, row := range inputRows {
			primaryKey, err := table.nextPrimaryKey(counters)
			if err != nil {
				return nil, fmt.Errorf("failed to get next sequence: %w", err)
			}
			allocatedInTxn = counters != nil
			pks = append(pks, primaryKey)
			oldItem, newItem, err := table.replaceRow(primaryKey, row, wtx, observer)
			if err != nil {
				return nil, fmt.Errorf("failed to replace row: %w", err)
			}
			oldItems = append(oldItems, oldItem)
			newItems = append(newItems, newItem)
			if oldItem == nil {
				if !inTxnCount {
					count++
				} else if err := table.addInTxnRowCount(wtx, 1); err != nil {
					return nil, err
				}
			}

			select {
			case <-ctx.Done():
				return nil, context.Canceled
			default:
			}
		}

		if dmlLog.HasIndexTask() {
			op := newDMLOperation(opTypeReplace, oldItems, newItems)
			dmlLog.Record(op)
		}

		return pks, nil
	}

	bw := table.NewBatchWriterWithUniqueIndex(dmlLog)
	bw.observer = observer
	committedPKs := make([]uint64, 0, len(inputRows))
	collectCommitted := func() {
		if !bw.isFlushed() {
			return
		}
		committedPKs = append(committedPKs, bw.committedPKs...)
		count += bw.getRowCountDelta()
		for _, op := range bw.dmlOps() {
			dmlLog.Record(op)
		}
		bw.resetFlushed()
	}

	for _, row := range inputRows {
		primaryKey, err := pkCache.getPrimaryKey()
		if err != nil {
			return committedPKs, fmt.Errorf("failed to get next sequence: %w", err)
		}
		bw.replaceRow(primaryKey, row)
		collectCommitted()
		if err := bw.Error(); err != nil {
			return committedPKs, fmt.Errorf("failed to write rows: %w", err)
		}

		select {
		case <-ctx.Done():
			return committedPKs, context.Canceled
		default:
		}
	}

	err = bw.Flush()
	collectCommitted()
	if err != nil {
		return committedPKs, fmt.Errorf("failed to commit rows: %w", err)
	}
	return committedPKs, nil
}

func (table *Table) replaceRow(newPK uint64, input sqltypes.Row, wtx kv.WTX, observer *AutomationRowObserver) (sqltypes.SQLRow, sqltypes.SQLRow, error) {
	preparer, _ := wtx.(kv.SegmentCommitPreparer)
	allowSplit := true
	for {
		write, err := table.prepareReplaceRow(newPK, input, wtx)
		if err != nil {
			return nil, nil, err
		}
		if preparer != nil {
			split, err := preparer.PrepareSegment(write.size, allowSplit)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to prepare replace transaction: %w", err)
			}
			if split {
				// Unique lookups and preserved values from the previous segment
				// no longer have conflict protection.
				allowSplit = false
				continue
			}
		}
		return table.writeReplacement(newPK, write, wtx, observer)
	}
}

type replaceRowWrite struct {
	oldRow      *sqltypes.KVRow
	newRow      sqltypes.Row
	oldKey      []byte
	newKey      []byte
	rowVal      []byte
	chunks      *ChunkGroup
	clearChunks [][]byte
	deleteIndex [][]byte
	insertIndex [][]byte
	uniqueKeys  [][]byte
	size        int
}

func (table *Table) findReplacementTarget(input sqltypes.Row, wtx kv.WTX) (*sqltypes.KVRow, error) {
	for _, index := range table.Indexes {
		if !index.Unique || index.isObsoletePKIndex() || !index.isKindMatched() {
			continue
		}
		values := make([]any, 0, len(index.ColumnKeys))
		for _, key := range index.ColumnKeys {
			values = append(values, input[key])
		}
		item, err := index.ScanUniqueKey(values, wtx)
		if err != nil {
			return nil, fmt.Errorf("failed to scan unique index %s: %w", index.Id, err)
		}
		if item == nil || item.Key == 0 {
			continue
		}
		row, found, err := table.ReadRow(item.Key, table.rowMeta, wtx)
		if err != nil {
			return nil, fmt.Errorf("failed to read replace target %d: %w", item.Key, err)
		}
		if !found {
			return nil, fmt.Errorf("failed to get updated row by primary key: %v", item.Key)
		}
		return row, nil
	}
	return nil, nil
}

func (table *Table) prepareReplaceRow(newPK uint64, input sqltypes.Row, wtx kv.WTX) (*replaceRowWrite, error) {
	oldRow, err := table.findReplacementTarget(input, wtx)
	if err != nil {
		return nil, err
	}
	write := &replaceRowWrite{oldRow: oldRow, newRow: input, newKey: makeRowKey(table.Id, newPK)}
	if oldRow != nil {
		write.newRow = table.mergeRowValues(oldRow, input)
		write.oldKey = makeRowKey(table.Id, oldRow.PKey)
		write.size += len(write.oldKey)
		for columnKey := range table.rowMeta.ChunkedColumnIndex {
			prefix := makeChunkPrefixKey(table.Id, columnKey, oldRow.PKey)
			write.clearChunks = append(write.clearChunks, prefix)
			write.size += len(prefix)
		}
	}
	write.rowVal, write.chunks, err = table.marshalRow(write.newRow, newPK)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal protobuf: %w", err)
	}
	write.size += len(write.newKey) + len(write.rowVal) + write.chunks.Size
	for _, chunk := range write.chunks.Chunks {
		write.size += 1 + len(table.Id) + len(chunk.ColumnKey) + 16
	}

	for _, index := range table.Indexes {
		if index.isObsoletePKIndex() {
			continue
		}
		if oldRow != nil {
			if err := index.visitRowKeys(oldRow, oldRow.PKey, func(key []byte, _ []any) error {
				write.deleteIndex = append(write.deleteIndex, key)
				write.size += len(key)
				return nil
			}); err != nil {
				return nil, fmt.Errorf("failed to encode old index item: %w", err)
			}
		}
		if err := index.visitRowKeys(write.newRow, newPK, func(key []byte, _ []any) error {
			write.insertIndex = append(write.insertIndex, key)
			write.size += len(key)
			if index.Unique {
				prefix := key[:len(key)-8]
				write.uniqueKeys = append(write.uniqueKeys, prefix)
				write.size += len(prefix)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("failed to encode new index item: %w", err)
		}
	}
	return write, nil
}

func (table *Table) writeReplacement(newPK uint64, write *replaceRowWrite, wtx kv.WTX, observer *AutomationRowObserver) (sqltypes.SQLRow, sqltypes.SQLRow, error) {
	for _, prefix := range write.uniqueKeys {
		key, found, err := wtx.ScanUniqueKey(prefix)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to check replacement unique index: %w", err)
		}
		if found && (write.oldRow == nil || !slices.ContainsFunc(write.deleteIndex, func(oldKey []byte) bool {
			return bytes.Equal(oldKey, key)
		})) {
			return nil, nil, fmt.Errorf("failed to insert replacement index item: %w", ErrIndexEntryDuplicated)
		}
	}

	event := "insert"
	if write.oldRow != nil {
		event = "update"
		wtx.Delete(write.oldKey)
		for _, key := range write.deleteIndex {
			wtx.Delete(key)
		}
		for _, prefix := range write.clearChunks {
			wtx.DeletePrefix(prefix)
		}
	}
	table.writeChunks(write.chunks, nil, wtx)
	wtx.Set(write.newKey, write.rowVal)
	for _, key := range write.insertIndex {
		wtx.Set(key, nil)
	}
	table.observeAutomationRow(wtx, observer, event, newPK, write.rowVal, write.chunks, nil)
	write.newRow.Set("_pk", float64(newPK))
	item := indexedWriteRow{Row: write.newRow, pk: newPK}
	if write.oldRow == nil {
		return nil, item, nil
	}
	return write.oldRow, item, nil
}

func (table *Table) SetTemplateVersion(version int64) error {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	t.TemplateVersion = version

	err = t.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

/*
const (
	tableLockUpdateTTL  = 300
	tableLockExpireTime = 600
)

func (table *Table) lock() (int64, error) {
	key := new(bytes.Buffer)
	key.WriteByte(tableLockKeyFlag)
	key.WriteString(table.Id)

	now := time.Now().Unix()
	leaseExpire := now + tableLockExpireTime
	value := make([]byte, 8)
	binary.LittleEndian.PutUint64(value, uint64(leaseExpire))

	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return 0, err
	}
	defer wtx.Close()

	// By getting the table’s lock key within a write transaction, FoundationDB can detect conflicts upon commit when concurrent updates occur.
	lockValue, err := wtx.Get(key.Bytes())
	if err == nil {
		lockExpire := int64(binary.LittleEndian.Uint64(lockValue))
		if now <= lockExpire {
			return 0, ErrTableLocked
		}
	} else if err != nil && !errors.Is(err, kv.ErrKeyNotFound) {
		return 0, err
	}

	// Set the expiration time for the table lock.
	wtx.Set(key.Bytes(), value)

	err = wtx.Commit()
	if kv.IsTxConflict(err) {
		return 0, ErrTableLocked
	} else if err != nil {
		return 0, err
	}

	return leaseExpire, nil
}

func (table *Table) checkAndUpdateLock(leaseExpire int64) (int64, error) {
	now := time.Now().Unix()
	if now > leaseExpire {
		return leaseExpire, ErrTableLockExpired
	}

	if now < leaseExpire-tableLockUpdateTTL {
		return leaseExpire, nil
	}

	leaseExpire = now + tableLockExpireTime
	value := make([]byte, 8)
	binary.LittleEndian.PutUint64(value, uint64(leaseExpire))

	key := new(bytes.Buffer)
	key.WriteByte(tableLockKeyFlag)
	key.WriteString(table.Id)

	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return leaseExpire, err
	}
	defer wtx.Close()

	// Set the expiration time for the table lock.
	wtx.Set(key.Bytes(), value)

	err = wtx.Commit()
	if err != nil {
		return leaseExpire, err
	}

	return leaseExpire, nil
}

func (table *Table) unlock() error {
	key := new(bytes.Buffer)
	key.WriteByte(tableLockKeyFlag)
	key.WriteString(table.Id)

	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.Delete(key.Bytes())

	err = wtx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func (table *Table) isLocked() (bool, error) {
	key := new(bytes.Buffer)
	key.WriteByte(tableLockKeyFlag)
	key.WriteString(table.Id)

	value, err := table.Base.kv.Get(key.Bytes())
	if errors.Is(err, kv.ErrKeyNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}

	now := time.Now().Unix()
	leaseExpire := int64(binary.LittleEndian.Uint64(value))
	if now > leaseExpire {
		table.unlock()
		return true, nil
	}

	return true, nil
}
*/
