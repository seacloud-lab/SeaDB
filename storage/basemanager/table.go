package basemanager

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"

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

const (
	tableLockUpdateTTL  = 300
	tableLockExpireTime = 600
)

type UpdateRowCountTask struct {
	BaseId  string
	TableId string
}

type UpdateStatisticsTask struct {
	BaseId   string
	TableId  string
	RowCount int64
}

// Table is used for accessing data in a table.
// It also contains metadata for a table.
type Table struct {
	// we set RowCount as the first field for atomically access.
	DtableFormatVersion int       `json:"dtable_format_version"`
	FormatVersion       int       `json:"format_version"`
	Id                  string    `json:"id"`
	Name                string    `json:"name"`
	IsDeleted           bool      `json:"is_deleted"` // only accessed within basemanager
	DeletedTime         time.Time `json:"del_time"`   // only accessed within basemanager

	// need to retain order, persisted to key-value store
	// call initializeColumns() after the Columns structure updated
	Columns []*sqltypes.Column `json:"columns"`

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

	// a channel for requesting the next primary key.
	pkCh chan *pkRequest

	// pkCloser closes and waits the gen primary key goroutine.
	pkCloser *z.Closer

	Base *Base `json:"-"`

	rowSchema *RowSchema
}

type pkRequest struct {
	res chan *pkResponse
}

type pkResponse struct {
	pk  uint64
	err error
}

func (table *Table) genPrimaryKey() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("gen primary key crashed: %v\n%s", err, debug.Stack())
		}
		table.pkCloser.Done()
	}()

	var seq *fkv.Sequence
	var err error

	for {
		select {
		case req, ok := <-table.pkCh:
			if !ok {
				return
			}
			if req == nil {
				continue
			}
			if seq == nil {
				key := append([]byte{rowSeqKeyFlag}, []byte(table.Id)...)
				seq, err = table.Base.kv.NewSequence(key)
				if err != nil {
					rsp := &pkResponse{0, err}
					req.res <- rsp
					continue
				}
			}
			pk, err := seq.Next()
			rsp := &pkResponse{pk, err}
			req.res <- rsp
		case <-table.pkCloser.HasBeenClosed():
			if seq != nil {
				seq.Release()
			}
			return
		}
	}
}

// getPrimaryKey() returns the next primary key for this table.
func (table *Table) getPrimaryKey() (uint64, error) {
	res := make(chan *pkResponse)

	req := &pkRequest{res}
	select {
	case table.pkCh <- req:
	case <-table.pkCloser.HasBeenClosed():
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
func CreateTable(baseID, tableName string) (string, error) {
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close()

	_, err = base.GetTableByName(tableName, false, nil)
	if err == nil {
		return "", ErrTableExist
	} else if err != ErrTableNotExist {
		return "", err
	}

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	tableIds, err := getExistTableIds(base)
	if err != nil {
		return "", err
	}

	tableId := utils.Generator4LengthIdWithMap(tableIds)

	table, err := base.NewTable(tableId, tableName, 0)
	if err != nil {
		return "", err
	}

	err = table.NewRowSchema()
	if err != nil {
		return "", err
	}

	err = table.SaveMetadata(true)
	if err != nil {
		return "", err
	}

	return tableId, nil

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

// DeleteTable deletes an existing table in base.
func DeleteTable(baseID, tableId string) error {
	base, err := GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close()

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	table.IsDeleted = true
	table.DeletedTime = time.Now()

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
	err := table.initializeColumns()
	return &table, err
}

func (table *Table) SaveMetadata(saveRowSchema bool) error {
	bw := table.Base.NewBatchWriter()

	key := append([]byte{tableKeyFlag}, []byte(table.Id)...)

	value, err := json.Marshal(table)
	if err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}
	bw.Set(key, value)

	if saveRowSchema {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, table.rowSchema.NextFieldNumber)
		key := new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_next_field_number")
		bw.Set(key.Bytes(), buf)

		fileDescProto := protodesc.ToFileDescriptorProto(table.rowSchema)
		data, err := proto.Marshal(fileDescProto)
		if err != nil {
			return fmt.Errorf("failed to marshal file descriptor proto: %w", err)
		}
		key = new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_descriptor")
		bw.Set(key.Bytes(), data)
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}

	table.Base.tableCacheMutex.Lock()
	if oldTable, ok := table.Base.tableCacheByName[table.Name]; ok {
		table.pkCh = oldTable.pkCh
		table.pkCloser = oldTable.pkCloser
	} else {
		table.pkCh = make(chan *pkRequest, 10)
		table.pkCloser = z.NewCloser(1)
		go table.genPrimaryKey()
	}
	table.Base.tableCacheByName[table.Name] = table
	table.Base.tableCacheByID[table.Id] = table
	table.Base.tableCacheMutex.Unlock()
	return nil
}

// GetTableByName looks up a table by its name.
// The skipCache parameter should be true if the table is going to be modified.
// If a table is not found, ErrTableNotExist is returned.
func (base *Base) GetTableByName(name string, skipCache bool, tx fkv.Txn) (*Table, error) {
	table, err := base.getTableByName(name, skipCache, nil)
	if err != nil {
		return nil, err
	} else if table.IsDeleted {
		return nil, ErrTableNotExist
	}
	return table, nil
}

// getTableByName is the internal function for GetTableByName.
// It doesn't check whether the table is marked as deleted.
func (base *Base) getTableByName(name string, skipCache bool, tx fkv.Txn) (*Table, error) {
	if skipCache {
		return base.readTableByName(name, tx)
	}

	base.tableCacheMutex.Lock()
	defer base.tableCacheMutex.Unlock()

	table, ok := base.tableCacheByName[name]
	if ok {
		return table, nil
	}
	table, err := base.readTableByName(name, tx)
	if err != nil {
		return nil, err
	}

	table.pkCh = make(chan *pkRequest, 10)
	table.pkCloser = z.NewCloser(1)
	go table.genPrimaryKey()
	base.tableCacheByName[name] = table
	base.tableCacheByID[table.Id] = table

	return table, nil
}

func (base *Base) readTableByName(name string, tx fkv.Txn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}
	prefix := []byte{tableKeyFlag}
	it, err := tx.NewIterator(false)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		value, err := it.Item().ValueCopy(nil)
		if err != nil {
			return nil, fmt.Errorf("failed to copy value: %w", err)
		}
		var table Table
		err = json.Unmarshal(value, &table)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal json: %w", err)
		}
		if table.Name == name {
			err := initializeTable(base, &table, tx)
			if err != nil {
				return nil, err
			}
			return &table, nil
		}
	}
	return nil, ErrTableNotExist
}

// GetTableByID looks up a table by its id.
// The skipCache parameter should be true if the table is going to be modified.
// If a table is not found, ErrTableNotExist is returned.
func (base *Base) GetTableByID(id string, skipCache bool, tx fkv.Txn) (*Table, error) {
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
func (base *Base) getTableByID(id string, skipCache bool, tx fkv.Txn) (*Table, error) {
	if skipCache {
		return base.readTableByID(id, tx)
	}

	base.tableCacheMutex.Lock()
	defer base.tableCacheMutex.Unlock()

	table, ok := base.tableCacheByID[id]
	if ok {
		return table, nil
	}
	table, err := base.readTableByID(id, tx)
	if err != nil {
		return nil, err
	}

	table.pkCh = make(chan *pkRequest, 10)
	table.pkCloser = z.NewCloser(1)
	go table.genPrimaryKey()
	base.tableCacheByID[id] = table
	base.tableCacheByName[table.Name] = table

	return table, nil
}

func (base *Base) readTableByID(id string, tx fkv.Txn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}
	value, err := tx.Get(
		append([]byte{tableKeyFlag}, []byte(id)...),
	)
	if errors.Is(err, fkv.ErrKeyNotFound) {
		return nil, ErrTableNotExist
	} else if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	var table Table
	err = json.Unmarshal(value, &table)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal json: %w", err)
	}
	err = initializeTable(base, &table, tx)
	if err != nil {
		return nil, err
	}
	return &table, nil
}

func initializeIndexKinds(table *Table) error {
	needSaveColumnKinds := false
	for _, index := range table.Indexes {
		// checking for compatibility with old data and preventing other errors
		if len(index.ColumnKinds) != len(index.ColumnKeys) {
			index.ColumnKinds = make([]sqltypes.Kind, len(index.ColumnKeys))
			needSaveColumnKinds = true
		}
		for i, key := range index.ColumnKeys {
			if col, ok := table.ColumnsByKey[key]; ok {
				if index.ColumnKinds[i] == 0 {
					index.ColumnKinds[i] = col.Kind
					needSaveColumnKinds = true
				}
			} else {
				return fmt.Errorf("failed to find column: %v", key)
			}
		}
	}
	if needSaveColumnKinds {
		value, err := json.Marshal(table)
		if err != nil {
			return fmt.Errorf("failed to marshal json: %w", err)
		}

		key := append([]byte{tableKeyFlag}, []byte(table.Id)...)
		if err := table.Base.kv.Set(key, value); err != nil {
			return fmt.Errorf("failed to set pairs: %w", err)
		}
	}

	return nil
}

func initializeTable(base *Base, table *Table, tx fkv.Txn) error {
	if table.Indexes == nil {
		table.Indexes = make(map[string]*Index)
	}
	// We keep the deleted index out of the table.Indexes map because it's not
	// a real index.
	table.initializeDeletedIndex()

	table.Base = base

	err := table.initializeColumns()
	if err != nil {
		return fmt.Errorf("failed to initialize columns for table %s in base %s: %w", table.Id, base.ID, err)
	}

	err = initializeIndexKinds(table)
	if err != nil {
		return fmt.Errorf("failed to initialize index column kinds for table %s in base %s: %w", table.Id, base.ID, err)
	}

	err = table.loadRowSchema(tx)
	if err != nil {
		return fmt.Errorf("failed to load row schema: %w", err)
	}

	return nil
}

// AddColumns adds new columns to a table. If some columns already exist, it returns an error.
// Callers must set the skipCache parameter to true when getting the table by GetTable or GetTableById, ....
func (table *Table) AddColumns(added []*sqltypes.Column) error {
	for _, column := range added {
		column.Kind = sqltypes.SeaTableTypeToKind(column.Type)
		column.FillColumnKind()

		if _, ok := table.ColumnsByKey[column.Key]; ok {
			return fmt.Errorf("columns %s already exist in table %s", column.Name, table.Name)
		}

		table.Columns = append(table.Columns, column)

		if column.Key == "_pk" {
			continue
		}
		// AddColumns is only used for adding columns internally. If the column kind is not supported, the schema addition will be skipped.
		err := table.rowSchema.addColumn(column)
		if err != nil {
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
		}
	}
}

// initializeColumns initialize data structures in a column.
func (table *Table) initializeColumns() error {
	for _, col := range table.Columns {
		col.Kind = sqltypes.SeaTableTypeToKind(col.Type)
		col.FillColumnKind()
	}
	table.ColumnsByKey = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	table.ColumnsByName = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)

	// add builtin primary key column
	pkColumn := table.ColumnsByKey["_pk"]
	if pkColumn == nil {
		pkColumn = &sqltypes.Column{
			Key:  "_pk",
			Name: "_pk",
			Type: "float64",
		}
		table.AddColumns([]*sqltypes.Column{pkColumn})
	}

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

	if table.Id == "" {
		return nil
	}

	return nil
}

func (table *Table) updateRowCount(rowCount int) {
	key := new(bytes.Buffer)
	key.WriteByte(rowCountKeyFlag)
	key.WriteString(table.Id)
	key.WriteString("row_count")

	table.updateRowCountWithKey(key.Bytes(), rowCount)

	if err := table.checkAndUpdateStatistics(); err != nil {
		log.Errorf("failed to check and update statistics for base %s table %s: %v", table.Base.ID, table.Id, err)
	}
}

func (table *Table) updateRowCountWithKey(key []byte, rowCount int) {
	value := make([]byte, 8)
	binary.LittleEndian.PutUint64(value, uint64(rowCount))

	table.Base.kv.Add(key, value)
}

func (table *Table) checkAndUpdateStatistics() error {
	currentRows, err := table.RowCount()
	if err != nil {
		return err
	}
	lastRows, err := table.LastRowCount()
	if err != nil {
		return err
	}

	if lastRows == 0 {
		go func() {
			UpdateStatisticsChannel <- &UpdateStatisticsTask{BaseId: table.Base.ID, TableId: table.Id, RowCount: currentRows}
		}()
		return nil
	}

	changes := math.Abs(float64(currentRows-int64(lastRows))) / float64(lastRows)
	if changes >= StatisticRefreshThreshold {
		go func() {
			UpdateStatisticsChannel <- &UpdateStatisticsTask{BaseId: table.Base.ID, TableId: table.Id, RowCount: currentRows}
		}()
		return nil
	}

	return nil
}

func (table *Table) RowCount() (int64, error) {
	key := new(bytes.Buffer)
	key.WriteByte(rowCountKeyFlag)
	key.WriteString(table.Id)
	key.WriteString("row_count")

	value, err := table.Base.kv.Get(key.Bytes())
	if errors.Is(err, fkv.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(value) == 0 {
		return 0, nil
	}

	return int64(binary.LittleEndian.Uint64(value)), nil
}

func (table *Table) updateLastRowCount(rowCount int) {
	key := new(bytes.Buffer)
	key.WriteByte(rowCountKeyFlag)
	key.WriteString(table.Id)
	key.WriteString("last_row_count")

	table.updateRowCountWithKey(key.Bytes(), rowCount)
}

func (table *Table) LastRowCount() (int64, error) {
	key := new(bytes.Buffer)
	key.WriteByte(rowCountKeyFlag)
	key.WriteString(table.Id)
	key.WriteString("last_row_count")

	value, err := table.Base.kv.Get(key.Bytes())
	if errors.Is(err, fkv.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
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
	it, err := table.NewIterator(false, rtx)
	if err != nil {
		return err
	}
	defer it.Close()

	count := 0
	for it.Seek(0); it.Valid(); it.Next() {
		count++
	}

	rowCount, err := table.RowCount()
	if err != nil {
		return err
	}
	table.updateRowCount(count - int(rowCount))
	return nil
}

// Item is for internal use only
type Item struct {
	key uint64
	row sqltypes.Row
}

// ReadRow reads a row by its primary key
// If tx is nil, a new transaction will be created.
func (table *Table) ReadRow(key uint64, forJoin bool, tx fkv.Txn) (*sqltypes.KVRow, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	value, err := tx.Get(append(
		append([]byte{rowKeyFlag}, []byte(table.Id)...), buf...,
	))
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	descriptor := table.rowSchema.Messages().ByName("Row")
	row := sqltypes.NewKVRow(descriptor, key, value, forJoin)
	return row, nil
}

func (table *Table) readRow(key uint64, tx fkv.Txn) (sqltypes.Row, error) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	value, err := tx.Get(append(
		append([]byte{rowKeyFlag}, []byte(table.Id)...), buf...,
	))
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	row, err := table.unmarshalRow(value)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal protobuf: %w", err)
	}
	// convert values from BSON types to Go types
	for key, val := range row {
		if t, ok := val.(time.Time); ok {
			row[key] = t.Local()
		}
	}
	return row, nil
}

type TableIter struct {
	iterator
	table   *Table
	forJoin bool
}

type TableItem struct {
	Key   uint64
	Value *sqltypes.KVRow
}

// NewIterator creates a new table iterator, it is essential to call Close() before end of tx.
func (table *Table) NewIterator(forJoin bool, tx fkv.Txn) (*TableIter, error) {
	var iter TableIter
	it, err := tx.NewIterator(false)
	if err != nil {
		return nil, fmt.Errorf("failed to create iterator: %w", err)
	}
	iter.iter = it
	iter.prefix = append([]byte{rowKeyFlag}, []byte(table.Id)...)
	iter.table = table
	iter.forJoin = forJoin
	return &iter, nil
}

// Item returns current key-value pair, or returns nil if iterator is invalid.
func (iter *TableIter) Item() (*TableItem, error) {
	if !iter.Valid() {
		return nil, nil
	}
	value, err := iter.iter.Item().ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to copy value: %w", err)
	}
	key := binary.BigEndian.Uint64(iter.iter.Item().Key()[5:])
	descriptor := iter.table.rowSchema.Messages().ByName("Row")
	item := &TableItem{Key: key, Value: sqltypes.NewKVRow(descriptor, key, value, iter.forJoin)}
	return item, nil
}

func (iter *TableIter) item() (*Item, error) {
	if !iter.Valid() {
		return nil, nil
	}
	var item Item
	item.key = binary.BigEndian.Uint64(iter.iter.Item().Key()[5:])
	value, err := iter.iter.Item().ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to copy value: %w", err)
	}
	row, err := iter.table.unmarshalRow(value)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal protobuf: %w", err)
	}
	// convert values from BSON types to Go types
	for key, val := range row {
		if t, ok := val.(time.Time); ok {
			row[key] = t.Local()
		}
	}
	item.row = row
	return &item, nil
}

// Seek would seek to the provided key if present. If absent, it would seek to the next
// smallest key greater than the provided key.
func (iter *TableIter) Seek(key uint64) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	iter.iter.Seek(append(append([]byte{}, iter.prefix...), buf...))
}

// GetTables gets a table by its name
// If tx is nil, a new transaction will be created.
func (base *Base) GetTables(tx fkv.Txn) ([]*Table, error) {
	var tables []*Table
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}
	prefix := []byte{tableKeyFlag}
	it, err := tx.NewIterator(false)
	if err != nil {
		return nil, fmt.Errorf("failed to create iterator: %w", err)
	}
	defer it.Close()
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		value, err := it.Item().ValueCopy(nil)
		if err != nil {
			return nil, fmt.Errorf("failed to copy value: %w", err)
		}
		var table Table
		err = json.Unmarshal(value, &table)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal json: %w", err)
		}
		err = initializeTable(base, &table, tx)
		if err != nil {
			return nil, err
		}
		tables = append(tables, &table)
	}
	return tables, nil
}

// Insert inserts a row in table with an operation log.
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
func (table *Table) Insert(ctx context.Context, inputRows []sqltypes.Row, uid string, mod fkv.Modifier) error {
	locked, err := table.isLocked()
	if err != nil {
		return err
	}
	if locked {
		return ErrTableLocked
	}

	if len(inputRows) == 0 {
		return nil
	}

	var shouldCommit bool
	if mod == nil {
		shouldCommit = true
		mod = table.Base.NewBatchWriter()
	}

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	rows := make([]sqltypes.Row, 0, len(inputRows))
	for _, row := range inputRows {
		// we ignore already exists rows
		if !table.canInsert(row) {
			continue
		}
		rows = append(rows, row)
	}

	var count int
	defer func() {
		table.updateRowCount(count)
	}()

	items := make([]*Item, 0, len(rows))
	var pending int
	for _, row := range rows {
		primaryKey, err := table.getPrimaryKey()
		if err != nil {
			return fmt.Errorf("failed to get next sequence: %w", err)
		}
		item, err := table.insertRow(primaryKey, row, uid, mod)
		if err != nil {
			return fmt.Errorf("failed to insert row: %w", err)
		}
		items = append(items, item)
		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}

			pending++
			bw.SetSyncPoint()
			n := bw.BufferedSyncPoints()
			if pending != n {
				count += pending - n
				pending = n
			}
		}
		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	err = table.insertRowsIntoNewIndex(ctx, items, mod)
	if err != nil {
		return err
	}

	if shouldCommit {
		err := bw.Flush()
		if err != nil {
			return fmt.Errorf("failed to commit rows: %w", err)
		}
	}

	count = len(rows)

	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) insertRow(primaryKey uint64, row sqltypes.Row, uid string, mod fkv.Modifier) (*Item, error) {
	newItem := &Item{key: primaryKey, row: row}

	key := makeRowKey(table.Id, newItem.key)

	val, err := table.marshalRow(newItem.row)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal protobuf: %w", err)
	}

	mod.Set(key, val)

	for _, index := range table.Indexes {
		if err := index.insert(newItem, mod); err != nil {
			return nil, fmt.Errorf("failed to insert index item: %w", err)
		}
	}
	return newItem, nil
}

func (table *Table) canInsert(row sqltypes.Row) bool {
	return true
}

func makeRowKey(tableID string, primaryKey uint64) []byte {
	key := append([]byte{rowKeyFlag}, []byte(tableID)...)
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, primaryKey)
	key = append(key, buf...)

	return key
}

func (table *Table) insertRowsIntoNewIndex(ctx context.Context, items []*Item, mod fkv.Modifier) error {
	// The index may be created during the process of insert rows, so the table should be re-fetched to check for any newly created indexes.
	t, err := table.Base.getTableByID(table.Id, false, nil)
	if err != nil {
		return err
	}

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	for _, index := range t.Indexes {
		// Check if the index is newly created and and the items to the newly created index.
		if _, ok := table.Indexes[index.Id]; ok {
			continue
		}
		for _, item := range items {
			if err := index.insert(item, mod); err != nil {
				return fmt.Errorf("failed to insert index item: %w", err)
			}
			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}
		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}
		}
	}

	return nil
}

type UpdatedRow struct {
	PKey uint64
	Data sqltypes.Row
}

// Update with an operation log
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
func (table *Table) Update(ctx context.Context, rows []UpdatedRow, uid string, tx fkv.Txn, mod fkv.Modifier) error {
	locked, err := table.isLocked()
	if err != nil {
		return err
	}
	if locked {
		return ErrTableLocked
	}

	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return err
		}
		defer tx.Close()
	}

	var shouldCommit bool
	if mod == nil {
		shouldCommit = true
		mod = table.Base.NewBatchWriter()
	}

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	var oldRow sqltypes.Row
	if len(rows) == 1 {
		oldRow = make(sqltypes.Row, len(rows[0].Data))
		row, err := table.readRow(rows[0].PKey, tx)
		if errors.Is(err, fkv.ErrKeyNotFound) {
			return nil
		} else if err != nil {
			return fmt.Errorf("failed to read row %d from table %s: %w", rows[0].PKey, table.Id, err)
		}
		for k := range rows[0].Data {
			// we only record updating columns
			oldRow[k] = row[k]
		}
		// we always set name (key is 0000) for title display.
		if !rows[0].Data.Exist("0000") {
			rows[0].Data.Set("0000", row["0000"])
		}
	}

	items := make([]*Item, 0, len(rows))

	for _, row := range rows {
		item, err := table.updateRow(row.PKey, row.Data, uid, tx, mod)
		if err != nil {
			return fmt.Errorf("failed to update row: %w", err)
		}
		if item == nil {
			continue
		}
		items = append(items, item)

		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}
			bw.SetSyncPoint()
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	err = table.updateRowsInNewIndex(ctx, rows, items, mod)
	if err != nil {
		return err
	}

	if shouldCommit {
		err := bw.Flush()
		if err != nil {
			return fmt.Errorf("failed to commit rows: %w", err)
		}
	}

	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) updateRow(primaryKey uint64, updatedRow sqltypes.Row, uid string, tx fkv.Txn, mod fkv.Modifier) (*Item, error) {
	row, err := table.readRow(primaryKey, tx)
	if errors.Is(err, fkv.ErrKeyNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to read row %d from table %s: %w", primaryKey, table.Id, err)
	}
	item := Item{key: primaryKey, row: row}

	for key := range updatedRow {
		for _, index := range table.GetIndexContains(key) {
			err = index.delete(&item, mod)
			if err != nil {
				return nil, fmt.Errorf("failed to delete index item: %w", err)
			}
		}
	}

	// prepare for updating row
	for k, v := range updatedRow {
		if v == nil {
			row.Delete(k)
		}
		row.Set(k, v)
	}

	rowKey := makeRowKey(table.Id, primaryKey)
	rowVal, err := table.marshalRow(row)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal protobuf: %w", err)
	}
	mod.Set(rowKey, rowVal)

	for key := range updatedRow {
		for _, index := range table.GetIndexContains(key) {
			err = index.insert(&item, mod)
			if err != nil {
				return nil, fmt.Errorf("failed to insert index item: %w", err)
			}
		}
	}

	return &item, nil
}

func (table *Table) updateRowsInNewIndex(ctx context.Context, rows []UpdatedRow, items []*Item, mod fkv.Modifier) error {
	// The index may be created during the process of update rows, so the table should be re-fetched to check for any newly created indexes.
	t, err := table.Base.getTableByID(table.Id, false, nil)
	if err != nil {
		return err
	}

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	for i, row := range rows {
		updatedRow := row.Data
		item := items[i]
		// Check if the index is newly created and update the items in the newly created index.
		for key := range updatedRow {
			for _, index := range t.GetIndexContains(key) {
				if _, ok := table.Indexes[index.Id]; ok {
					continue
				}
				err = index.delete(item, mod)
				if err != nil {
					return fmt.Errorf("failed to delete index item: %w", err)
				}
				err = index.insert(item, mod)
				if err != nil {
					return fmt.Errorf("failed to insert index item: %w", err)
				}
				select {
				case <-ctx.Done():
					return context.Canceled
				default:
				}
			}
		}
		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}
		}
	}

	return nil
}

// Delete
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
// if record is true, it will create an operation log.
func (table *Table) Delete(ctx context.Context, primaryKeys []uint64, deleteLinks bool, txn fkv.Txn, mod fkv.Modifier, recordLogs bool) error {
	locked, err := table.isLocked()
	if err != nil {
		return err
	}
	if locked {
		return ErrTableLocked
	}

	if txn == nil {
		var err error
		txn, err = table.Base.NewReadTx()
		if err != nil {
			return err
		}
		defer txn.Close()
	}

	var shouldCommit bool
	var bw *fkv.BatchWriter
	if mod == nil {
		shouldCommit = true
		bw = table.Base.NewBatchWriter()
		mod = bw
	}

	err = table.delete(ctx, primaryKeys, deleteLinks, txn, mod, recordLogs)
	if err != nil {
		return err
	}

	if shouldCommit {
		err = bw.Flush()
		if err != nil {
			return err
		}
	}

	return nil
}

func (table *Table) delete(ctx context.Context, primaryKeys []uint64, deleteLinks bool, txn fkv.Txn, mod fkv.Modifier, record bool) error {
	var count int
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

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	var pending int
	items := make([]*Item, 0, len(primaryKeys))
	for _, key := range primaryKeys {
		item, err := table.deleteRow(key, deleteLinks, txn, mod)
		if err != nil {
			return fmt.Errorf("failed to delete row: %w", err)
		}
		if item != nil {
			items = append(items, item)
		}

		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}

			pending++
			bw.SetSyncPoint()
			n := bw.BufferedSyncPoints()
			if pending != n {
				count += pending - n
				pending = n
			}
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	err := table.deleteRowsFromNewIndex(ctx, items, mod)
	if err != nil {
		return err
	}

	count = len(primaryKeys)

	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) deleteRow(primaryKey uint64, deleteLinks bool, txn fkv.Txn, mod fkv.Modifier) (*Item, error) {
	row, err := table.readRow(primaryKey, txn)
	if errors.Is(err, fkv.ErrKeyNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	newItem := &Item{key: primaryKey, row: row}

	key := makeRowKey(table.Id, newItem.key)

	mod.Delete(key)

	for _, index := range table.Indexes {
		if err := index.delete(newItem, mod); err != nil {
			return nil, fmt.Errorf("failed to delete index: %w", err)
		}
	}

	return newItem, nil
}

func (table *Table) deleteRowsFromNewIndex(ctx context.Context, items []*Item, mod fkv.Modifier) error {
	// The index may be created during the process of delete rows, so the table should be re-fetched to check for any newly created indexes.
	t, err := table.Base.getTableByID(table.Id, false, nil)
	if err != nil {
		return err
	}

	var bw *fkv.BatchWriter
	if x, ok := mod.(*fkv.BatchWriter); ok {
		bw = x
	}

	for _, index := range t.Indexes {
		// Check if the index is newly created and remove the items from the newly created index.
		if _, ok := table.Indexes[index.Id]; ok {
			continue
		}
		for _, item := range items {
			if err := index.delete(item, mod); err != nil {
				return fmt.Errorf("failed to delete index item: %w", err)
			}
			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}
		if bw != nil {
			err = bw.Error()
			if err != nil {
				return fmt.Errorf("failed to write rows: %w", err)
			}
		}
	}

	return nil
}

func (table *Table) GetRowPKs(ids []string, tx fkv.Txn) ([]uint64, []string, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, nil, err
		}
		defer tx.Close()
	}

	index, err := table.GetIndexMatch(true, "_id")
	if index == nil {
		if err != nil {
			return nil, nil, fmt.Errorf("failed to find _id index from table %s in base %s : %w", table.Id, table.Base.ID, err)
		}
		return nil, nil, fmt.Errorf("failed to find _id index from table %s in base %s", table.Id, table.Base.ID)
	}
	it, err := index.NewIterator(nil, false, tx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create index iter from table %s in base %s: %w", table.Id, table.Base.ID, err)
	}
	defer it.Close()

	var (
		rowPKs    []uint64
		absentIDs []string
	)
	for _, id := range ids {
		err = it.Seek([]interface{}{id})
		if err != nil {
			return nil, nil, fmt.Errorf("failed to seek index in base %s: %w", table.Base.ID, err)
		}
		if !it.Valid() {
			absentIDs = append(absentIDs, id)
			continue
		}
		item, err := it.Item()
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get index item in base %s: %w", table.Base.ID, err)
		}
		if item.Value["_id"] != id {
			absentIDs = append(absentIDs, id)
			continue
		}
		rowPKs = append(rowPKs, item.Key)
	}

	return rowPKs, absentIDs, nil
}

func (table *Table) ReadRows(pks []uint64, tx fkv.Txn) ([]sqltypes.Row, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	it, err := table.NewIterator(false, tx)
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var rows []sqltypes.Row
	for _, pk := range pks {
		it.Seek(pk)
		if !it.Valid() {
			continue
		}
		item, err := it.item()
		if err != nil {
			return nil, fmt.Errorf("failed to get table item in base %s: %w", table.Base.ID, err)
		}
		rows = append(rows, item.row)
	}

	return rows, nil
}

func (table *Table) lock() (int64, error) {
	key := new(bytes.Buffer)
	key.WriteByte(tableLockKeyFlag)
	key.WriteString(table.Id)

	locked, err := table.isLocked()
	if err != nil {
		return 0, err
	}

	if locked {
		return 0, ErrTableLocked
	}

	leaseExpire := time.Now().Unix() + 600
	value := make([]byte, 8)
	binary.LittleEndian.PutUint64(value, uint64(leaseExpire))

	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return 0, err
	}

	// Set the expiration time for the table lock.
	wtx.Set(key.Bytes(), value)

	err = wtx.Commit()
	if err != nil {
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
	if errors.Is(err, fkv.ErrKeyNotFound) {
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
