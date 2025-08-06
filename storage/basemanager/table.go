package basemanager

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/db"
	"github.com/seafileltd/sea-db/utils"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
)

var (
	ErrTableNotExist = fmt.Errorf("table not exist")
	ErrTableExist    = fmt.Errorf("table exist")
	// RecalculateRowCountChannel
	// To avoid circular references between worker and basemanager package, we use a channel to send task to worker pool.
	RecalculateRowCountChannel = make(chan *UpdateRowCountTask, 100)
)

type UpdateRowCountTask struct {
	BaseId  string
	TableId string
}

// Table is used for accessing data in a table.
// It also contains metadata for a table.
type Table struct {
	// we set RowCount as the first field for atomically access.
	RowCount            int64     `json:"row_count"`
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

	rowCountMutex sync.Mutex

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

	var seq *db.Sequence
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
				seq, err = db.GetSequence(table.Base.db, key, 1000)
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
	defer base.Close(false)

	table, err := base.GetTableByName(tableName, false, nil)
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

	table, err = base.NewTable(tableId, tableName, 0)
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
	defer base.Close(false)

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
	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	key := append([]byte{tableKeyFlag}, []byte(table.Id)...)

	value, err := json.Marshal(table)
	if err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}
	if err := tx.Set(key, value); err != nil {
		return fmt.Errorf("failed to update table: %w", err)
	}

	if saveRowSchema {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, table.rowSchema.NextFieldNumber)
		key := new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_next_field_number")
		err = tx.Set(key.Bytes(), buf)
		if err != nil {
			return fmt.Errorf("failed to set next field number: %w", err)
		}

		fileDescProto := protodesc.ToFileDescriptorProto(table.rowSchema)
		data, err := proto.Marshal(fileDescProto)
		if err != nil {
			return fmt.Errorf("failed to marshal file descriptor proto: %w", err)
		}
		key = new(bytes.Buffer)
		key.WriteByte(rowSchemaFlag)
		key.WriteString(table.Id)
		key.WriteString("schema_descriptor")
		err = tx.Set(key.Bytes(), data)
		if err != nil {
			return fmt.Errorf("failed to set file descriptor proto: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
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
func (base *Base) GetTableByName(name string, skipCache bool, tx db.ReadTxn) (*Table, error) {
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
func (base *Base) getTableByName(name string, skipCache bool, tx db.ReadTxn) (*Table, error) {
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

func (base *Base) readTableByName(name string, tx db.ReadTxn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}
	prefix := []byte{tableKeyFlag}
	it := tx.NewIterator(badger.DefaultIteratorOptions)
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
func (base *Base) GetTableByID(id string, skipCache bool, tx db.ReadTxn) (*Table, error) {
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
func (base *Base) getTableByID(id string, skipCache bool, tx db.ReadTxn) (*Table, error) {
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

func (base *Base) readTableByID(id string, tx db.ReadTxn) (*Table, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}
	item, err := tx.Get(
		append([]byte{tableKeyFlag}, []byte(id)...),
	)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrTableNotExist
	} else if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	value, err := item.ValueCopy(nil)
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
		tx, err := table.Base.NewWriteTx()
		if err != nil {
			return err
		}
		defer tx.Discard()
		value, err := json.Marshal(table)
		if err != nil {
			return fmt.Errorf("failed to marshal json: %w", err)
		}

		key := append([]byte{tableKeyFlag}, []byte(table.Id)...)
		if err := tx.Set(key, value); err != nil {
			return fmt.Errorf("failed to set pairs: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit: %w", err)
		}
	}

	return nil
}

func initializeTable(base *Base, table *Table, tx db.ReadTxn) error {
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
		return err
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
			Type: "number",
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

func (table *Table) updateRowCount(rowCount int) error {
	table.rowCountMutex.Lock()
	defer table.rowCountMutex.Unlock()
	atomic.AddInt64(&table.RowCount, int64(rowCount))
	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	key := append([]byte{tableKeyFlag}, []byte(table.Id)...)
	val, err := json.Marshal(table)
	if err != nil {
		return err
	}

	if err := tx.Set(key, val); err != nil {
		return err
	}

	return tx.Commit()
}

// ScanAndUpdateRowCount
// get row count by scan the table and update rowCount
func (table *Table) ScanAndUpdateRowCount() error {
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return err
	}
	defer rtx.Discard()
	it := table.NewIterator(false, rtx)
	defer it.Close()

	count := 0
	for it.Seek(0); it.Valid(); it.Next() {
		count++
	}

	return table.updateRowCount(count - int(table.RowCount))
}

// Item is for internal use only
type Item struct {
	key uint64
	row sqltypes.Row
}

// ReadRow reads a row by its primary key
// If tx is nil, a new transaction will be created.
func (table *Table) ReadRow(key uint64, forJoin bool, tx db.ReadTxn) (*sqltypes.KVRow, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	item, err := tx.Get(append(
		append([]byte{rowKeyFlag}, []byte(table.Id)...), buf...,
	))
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	value, err := item.ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to copy item: %w", err)
	}
	descriptor := table.rowSchema.Messages().ByName("Row")
	row := sqltypes.NewKVRow(descriptor, key, value, forJoin)
	return row, nil
}

func (table *Table) readRow(key uint64, tx db.ReadTxn) (sqltypes.Row, error) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, key)
	item, err := tx.Get(append(
		append([]byte{rowKeyFlag}, []byte(table.Id)...), buf...,
	))
	if err != nil {
		return nil, fmt.Errorf("failed to get db item: %w", err)
	}
	value, err := item.ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to copy value: %w", err)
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
func (table *Table) NewIterator(forJoin bool, tx db.ReadTxn) *TableIter {
	var iter TableIter
	iter.iter = tx.NewIterator(badger.DefaultIteratorOptions)
	iter.prefix = append([]byte{rowKeyFlag}, []byte(table.Id)...)
	iter.table = table
	iter.forJoin = forJoin
	return &iter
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
func (base *Base) GetTables(tx db.ReadTxn) ([]*Table, error) {
	var tables []*Table
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}
	prefix := []byte{tableKeyFlag}
	it := tx.NewIterator(badger.DefaultIteratorOptions)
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
func (table *Table) Insert(ctx context.Context, inputRows []sqltypes.Row, uid string, tx db.WriteTxn) error {
	if len(inputRows) == 0 {
		return nil
	}

	shouldCommit := false
	if tx == nil {
		shouldCommit = true
		var err error
		tx, err = table.Base.NewWriteTx()
		if err != nil {
			return err
		}
		defer tx.Discard()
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
		_ = table.updateRowCount(count)
	}()

	var pending int
	for _, row := range rows {
		err := globalLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on global row update limiter: %w", err)
		}
		err = table.Base.rowUpdateLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on row update limiter: %w", err)
		}
		primaryKey, err := table.getPrimaryKey()
		if err != nil {
			return fmt.Errorf("failed to get next sequence: %w", err)
		}
		err = table.insertRow(primaryKey, row, uid, tx)
		if err != nil {
			return fmt.Errorf("failed to insert row: %w", err)
		}
		if tx.SavePoint == 0 {
			count += pending
			pending = 0
		}
		pending++
		err = tx.MarkSavepoint()
		if err != nil {
			return fmt.Errorf("failed to mark tx save point: %w", err)
		}
		if tx.SavePoint == 0 {
			count += pending
			pending = 0
		}
		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	if shouldCommit {
		err := tx.Commit()
		if err != nil {
			return fmt.Errorf("failed to commit rows: %w", err)
		}
	}

	count = len(rows)
	if count > 0 {
		LogAddRows(table.Base.ID, table.Id, uid, rows)
	}
	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) insertRow(primaryKey uint64, row sqltypes.Row, uid string, tx db.WriteTxn) error {
	newItem := &Item{key: primaryKey, row: row}

	key := makeRowKey(table.Id, newItem.key)

	val, err := table.marshalRow(newItem.row)
	if err != nil {
		return fmt.Errorf("failed to marshal protobuf: %w", err)
	}

	err = tx.Set(key, val)
	if err != nil {
		return fmt.Errorf("failed to set pairs: %w", err)
	}

	for _, index := range table.Indexes {
		if err := index.insert(newItem, tx); err != nil {
			return fmt.Errorf("failed to insert index item: %w", err)
		}
	}
	return nil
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

type UpdatedRow struct {
	PKey uint64
	Data sqltypes.Row
}

// Update with an operation log
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
func (table *Table) Update(ctx context.Context, rows []UpdatedRow, uid string, tx db.WriteTxn) error {
	shouldCommit := false
	if tx == nil {
		shouldCommit = true
		var err error
		tx, err = table.Base.NewWriteTx()
		if err != nil {
			return err
		}
		defer tx.Discard()
	}

	var oldRow sqltypes.Row
	var keys []string
	if len(rows) == 1 {
		oldRow = make(sqltypes.Row, len(rows[0].Data))
		row, err := table.readRow(rows[0].PKey, tx)
		if err != nil {
			return fmt.Errorf("failed to read row %d from table %s: %w", rows[0].PKey, table.Id, err)
		}
		for k := range rows[0].Data {
			// we only record updating columns
			oldRow[k] = row[k]
			keys = append(keys, k)
		}
		// we always set name (key is 0000) for title display.
		if !rows[0].Data.Exist("0000") {
			rows[0].Data.Set("0000", row["0000"])
		}
	}
	for _, row := range rows {
		err := globalLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on global row update limiter: %w", err)
		}
		err = table.Base.rowUpdateLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on row update limiter: %w", err)
		}
		err = table.updateRow(row.PKey, row.Data, uid, tx)
		if err != nil {
			return fmt.Errorf("failed to update row: %w", err)
		}

		err = tx.MarkSavepoint()
		if err != nil {
			return fmt.Errorf("failed to mark tx save point: %w", err)
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}
	if shouldCommit {
		err := tx.Commit()
		if err != nil {
			return fmt.Errorf("failed to commit rows: %w", err)
		}
	}

	if len(rows) > 0 {
		LogUpdateRows(table.Base.ID, table.Id, uid, keys, rows, "", oldRow)
	}
	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) updateRow(primaryKey uint64, updatedRow sqltypes.Row, uid string, tx db.WriteTxn) error {
	row, err := table.readRow(primaryKey, tx)
	if err != nil {
		return fmt.Errorf("failed to read row %d from table %s: %w", primaryKey, table.Id, err)
	}
	item := Item{key: primaryKey, row: row}

	for key := range updatedRow {
		for _, index := range table.GetIndexContains(key) {
			err = index.delete(&item, tx)
			if err != nil {
				return fmt.Errorf("failed to delete index item: %w", err)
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
		return fmt.Errorf("failed to marshal protobuf: %w", err)
	}
	if err := tx.Set(rowKey, rowVal); err != nil {
		return fmt.Errorf("failed to set pairs: %w", err)
	}

	for key := range updatedRow {
		for _, index := range table.GetIndexContains(key) {
			err = index.insert(&item, tx)
			if err != nil {
				return fmt.Errorf("failed to insert index item: %w", err)
			}
		}
	}

	return nil
}

// Delete
// If the given tx is not nil, it won't commit immediately. This is only the case when this method is called in a SQL transaction.
// if record is true, it will create an operation log.
func (table *Table) Delete(ctx context.Context, primaryKeys []uint64, deleteLinks bool, wtx db.WriteTxn, recordLogs bool) error {
	if wtx == nil {
		var err error
		wtx, err = table.Base.NewWriteTx()
		if err != nil {
			return err
		}
		defer wtx.Discard()
		rtx, err := table.Base.NewReadTx()
		if err != nil {
			return err
		}
		defer rtx.Discard()
		err = table.delete(ctx, primaryKeys, deleteLinks, rtx, wtx, recordLogs)
		if err != nil {
			return err
		}
		err = wtx.Commit()
		if err != nil {
			return fmt.Errorf("failed to commit rows: %w", err)
		}
	} else {
		err := table.delete(ctx, primaryKeys, deleteLinks, wtx, wtx, recordLogs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (table *Table) delete(ctx context.Context, primaryKeys []uint64, deleteLinks bool, rtx db.Txn, wtx db.WriteTxn, record bool) error {
	var count int
	defer func() {
		tableCount := atomic.LoadInt64(&table.RowCount)
		// if the table row count is already less than zero, we don't update statistic info.
		if tableCount > 0 {
			_ = table.updateRowCount(-count)
		}
		recalculate := tableCount < int64(count)
		if recalculate {
			RecalculateRowCountChannel <- &UpdateRowCountTask{BaseId: table.Base.ID, TableId: table.Id}
			log.Infof("recalculate base %s table %s row count, current count is: %d, delete count is %d", table.Base.ID, table.Id, tableCount, count)
		}
	}()

	uid := utils.GetUserIdFromContext(ctx)
	var deletedRows []sqltypes.Row
	if record && len(primaryKeys) <= option.General.OpLogDeleteRestoreThreshold {
		deletedRows = make([]sqltypes.Row, 0, len(primaryKeys))
		for _, pk := range primaryKeys {
			deletedRow, err := table.readRow(pk, rtx)
			if err != nil {
				return err
			}
			deletedRows = append(deletedRows, deletedRow)
		}
	}

	var pending int
	for _, key := range primaryKeys {
		err := globalLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on global row update limiter: %w", err)
		}
		err = table.Base.rowUpdateLimiter.Wait(ctx)
		if err != nil {
			return fmt.Errorf("failed to wait on row update limiter: %w", err)
		}
		err = table.deleteRow(key, deleteLinks, rtx, wtx)
		if err != nil {
			return fmt.Errorf("failed to delete row: %w", err)
		}
		if wtx.SavePoint == 0 {
			count += pending
			pending = 0
		}
		pending++
		err = wtx.MarkSavepoint()
		if err != nil {
			return fmt.Errorf("failed to mark tx save point: %w", err)
		}
		if wtx.SavePoint == 0 {
			count += pending
			pending = 0
		}
		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	count = len(primaryKeys)
	if record && count > 0 {
		LogDeleteRows(table.Base.ID, table.Id, uid, primaryKeys, deletedRows)
	}
	select {
	case <-ctx.Done():
		return context.Canceled
	default:
		return nil
	}
}

func (table *Table) deleteRow(primaryKey uint64, deleteLinks bool, rtx db.ReadTxn, wtx db.WriteTxn) error {
	row, err := table.readRow(primaryKey, rtx)
	if err != nil {
		return err
	}

	newItem := &Item{key: primaryKey, row: row}

	key := makeRowKey(table.Id, newItem.key)

	if err := wtx.Delete(key); err != nil {
		return fmt.Errorf("failed to delete: %v", err)
	}

	for _, index := range table.Indexes {
		if err := index.delete(newItem, wtx); err != nil {
			return fmt.Errorf("failed to delete index: %w", err)
		}
	}

	return nil
}

func (table *Table) ReadRowByID(rowID string, tx db.ReadTxn) (sqltypes.SQLRow, error) {
	if table.RowCount == 0 {
		return nil, fmt.Errorf("row %s doesn't exist in table %s", rowID, table.Id)
	}

	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}

	index, err := table.GetIndexMatch(true, "_id")
	if index == nil {
		if err != nil {
			return nil, fmt.Errorf("failed to get _id index from table %s : %w", table.Id, err)
		}
		return nil, fmt.Errorf("failed to get _id index from table %s", table.Id)
	}
	indexIter, err := index.NewIterator(nil, false, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to create index iter: %w", err)
	}
	defer indexIter.Close()

	err = indexIter.Seek([]interface{}{rowID})
	if err != nil {
		return nil, fmt.Errorf("failed to seek index iter: %w", err)
	}
	if !indexIter.Valid() {
		return nil, fmt.Errorf("failed to get primary key for row %v from table %v", rowID, table.Id)
	}
	item, err := indexIter.Item()
	if err != nil {
		return nil, fmt.Errorf("failed to get index item: %w", err)
	} else if item.Value["_id"] != rowID {
		return nil, fmt.Errorf("failed to find row %v from table %v", rowID, table.Id)
	}

	row, err := table.ReadRow(item.Key, false, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to read row %v from table %v: %w", rowID, table.Id, err)
	}

	return row, nil
}

func (table *Table) GetRowPKs(ids []string, tx db.ReadTxn) ([]uint64, []string, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, nil, err
		}
		defer tx.Discard()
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

func (table *Table) ReadRows(pks []uint64, tx db.ReadTxn) ([]sqltypes.Row, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Discard()
	}

	it := table.NewIterator(false, tx)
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
