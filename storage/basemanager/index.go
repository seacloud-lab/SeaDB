package basemanager

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

const (
	IndexMatchExact IndexMatchMode = iota
	IndexMatchPrefix
	IndexMatchContains

	MaxIndexedBytes = 512
)

var (
	ErrIndexDuplicated      = fmt.Errorf("duplicated index")
	ErrIndexEntryDuplicated = fmt.Errorf("duplicated index entry")
	ErrIndexNotExist        = fmt.Errorf("index does not exist")
	ErrIndexNameDuplicated  = fmt.Errorf("duplicated index name")
)

// Index contains metadata for a index
type Index struct {
	Id   string `json:"id"`
	Name string `json:"name"`
	// ColumnKeys are indexed columns in indexed order
	ColumnKeys []string `json:"columns"`
	// ColumnKinds is Kind slice of ColumnKeys
	ColumnKinds []sqltypes.Kind    `json:"kinds"`
	columns     []*sqltypes.Column `json:"-"`

	// IsDeleted is deprecated, use table.DeletedIndexes instead.
	// It is kept for backward compatibility of old table metadata.
	IsDeleted bool `json:"is_deleted"` // only accessed within basemanager

	Unique bool `json:"unique"`

	isPrimaryKey bool
	table        *Table
}

type IndexMatchMode int

func (table *Table) GetIndexes(mode IndexMatchMode, columnKeys ...string) []*Index {
	var indexes []*Index
	for _, index := range table.Indexes {
		if index.isObsoletePKIndex() {
			continue
		}
		if index.Match(mode, columnKeys...) {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

// CreateIndex creates an index on the given columns.
// If the index already exists, it returns an error.
func (table *Table) CreateIndex(ctx context.Context, unique bool, columnNames []string) error {
	return table.CreateIndexWithName(ctx, unique, columnNames, "")
}

// CreateIndexWithName creates an index on the given columns with an optional
// user-defined name. When name is empty the index is unnamed.
func (table *Table) CreateIndexWithName(ctx context.Context, unique bool, columnNames []string, name string) error {
	if table.IsBoundTable() {
		return ErrMetadataManagedByTemplate
	}

	return table.createIndexInternal(ctx, unique, columnNames, name)
}

// CreateIndexForUpgrade creates an index without checking metadata writability.
// It is used during template upgrade where the base is managed by a template.
func (table *Table) CreateIndexForUpgrade(ctx context.Context, unique bool, columnNames []string) error {
	return table.createIndexInternal(ctx, unique, columnNames, "")
}

func (table *Table) createIndexInternal(ctx context.Context, unique bool, columnNames []string, name string) error {
	columns := make([]*sqltypes.Column, len(columnNames))
	for i, columnName := range columnNames {
		var ok bool
		if columns[i], ok = table.ColumnsByName[columnName]; !ok {
			return fmt.Errorf("failed to create index: undefined column: %q", columnName)
		}
		if columns[i].Kind == sqltypes.KindSlice && unique {
			return fmt.Errorf("cannot create unique index for list types")
		}
		if sqltypes.IsVirtual(columns[i].Type) {
			return fmt.Errorf("cannot create index for %s column", columns[i].Type)
		}
	}

	if len(columnNames) == 1 && columnNames[0] == "_pk" {
		return fmt.Errorf("don't need to create index for _pk")
	}

	if name == "_pk" {
		return fmt.Errorf("can't create index named _pk")
	}

	// In order not to create duplicated indexe when the kind of columns changes, there is no need to check kinds when creating an index.
	if len(table.GetIndexes(IndexMatchExact, toColumnKeys(columns)...)) > 0 {
		return ErrIndexDuplicated
	}

	atomic.AddInt64(&indexAddingCount, 1)
	defer func() {
		atomic.AddInt64(&indexAddingCount, -1)
	}()

	meta := table.Base.meta
	dmlLog := meta.GetDMLLog(table.Id)

	index, rtx, err := table.prepareBuildIndex(dmlLog, unique, name, columns...)
	if err != nil {
		return fmt.Errorf("failed to prepare index: %w", err)
	}
	defer table.Base.releaseIndex(name, index.Id)
	defer rtx.Close()

	err = table.buildIndex(ctx, index, rtx)
	if err != nil {
		dmlLog.Lock()
		delete(dmlLog.taskById, index.Id)
		dmlLog.Unlock()
		return fmt.Errorf("failed to build index: %w", err)
	}

	// When creating an index concurrently with DML operations, if the index is unique, it is possible that after the DML operations complete,
	// some values are found to violate the unique constraint. In this case, the index creation operation will fail.
	err = table.finishBuildIndex(ctx, index, dmlLog)
	if err != nil {
		return fmt.Errorf("failed to finish index: %w", err)
	}

	return nil
}

func (table *Table) DeleteIndex(indexID string) error {
	if table.IsBoundTable() {
		return ErrMetadataManagedByTemplate
	}
	return table.deleteIndexInternal(indexID)
}

// DeleteIndexForUpgrade deletes an index without checking metadata writability.
func (table *Table) DeleteIndexForUpgrade(indexID string) error {
	return table.deleteIndexInternal(indexID)
}

func (table *Table) deleteIndexInternal(indexID string) error {
	if indexID == "_pk" {
		return fmt.Errorf("can't delete index for _pk")
	}

	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableWithInvalidIndexByID(table.Id)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	if _, ok := t.Indexes[indexID]; !ok {
		return nil
	}

	delete(t.Indexes, indexID)
	t.DeletedIndexes = append(t.DeletedIndexes, indexID)

	err = t.SaveMetadata(false)
	if err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	return nil
}

// IndexNameExists reports whether a non-obsolete index has the given name.
func (base *Base) IndexNameExists(name string, tx kv.Txn) (bool, error) {
	tables, err := base.GetTables(tx)
	if err != nil {
		return false, fmt.Errorf("failed to load tables: %w", err)
	}
	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		for _, index := range table.Indexes {
			if index.isObsoletePKIndex() {
				continue
			}
			if index.Name != "" && index.Name == name {
				return true, nil
			}
		}
	}
	return false, nil
}

func (base *Base) reserveIndex(tx kv.Txn, name string) (string, error) {
	meta := base.meta
	meta.indexAddingMutex.Lock()
	defer meta.indexAddingMutex.Unlock()

	if name != "" {
		if _, ok := meta.indexNameAdding[name]; ok {
			return "", ErrIndexNameDuplicated
		}
		exists, err := base.IndexNameExists(name, tx)
		if err != nil {
			return "", err
		}
		if exists {
			return "", ErrIndexNameDuplicated
		}
	}

	id, err := generateIndexId(tx, meta.indexIDAdding)
	if err != nil {
		return "", err
	}
	if name != "" {
		meta.indexNameAdding[name] = struct{}{}
	}
	meta.indexIDAdding[id] = struct{}{}
	return id, nil
}

func (base *Base) releaseIndex(name, id string) {
	meta := base.meta
	meta.indexAddingMutex.Lock()
	if name != "" {
		delete(meta.indexNameAdding, name)
	}
	delete(meta.indexIDAdding, id)
	meta.indexAddingMutex.Unlock()
}

// FindIndexByNameOrID searches every non-deleted table in the base for an index
// matching nameOrID by Name first, then by Id when no name matches.
func (base *Base) FindIndexByNameOrID(nameOrID string) (owner *Table, indexID string, matches int, err error) {
	tables, err := base.GetTables(nil)
	if err != nil {
		return nil, "", 0, fmt.Errorf("failed to load tables: %w", err)
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		for _, index := range table.Indexes {
			if index.isObsoletePKIndex() {
				continue
			}
			if index.Name != "" && index.Name == nameOrID {
				matches++
				owner = table
				indexID = index.Id
			}
		}
	}
	if matches > 0 {
		return owner, indexID, matches, nil
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		for _, index := range table.Indexes {
			if index.isObsoletePKIndex() {
				continue
			}
			if index.Id == nameOrID {
				matches++
				owner = table
				indexID = index.Id
			}
		}
	}
	return owner, indexID, matches, nil
}

func (table *Table) prepareBuildIndex(dmlLog *DMLLog, unique bool, name string, columns ...*sqltypes.Column) (*Index, kv.Txn, error) {
	// Acquire the write lock of the DMLLog, this operation will block until no DML operations are being executed.
	dmlLog.Lock()
	defer dmlLog.Unlock()

	for _, task := range dmlLog.taskById {
		if slices.Compare(task.index.ColumnKeys, toColumnKeys(columns)) == 0 {
			return nil, nil, ErrIndexDuplicated
		}
	}

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, nil, err
	}

	id, err := table.Base.reserveIndex(rtx, name)
	if err != nil {
		rtx.Close()
		return nil, nil, err
	}

	index := Index{Id: id, Name: name, columns: columns}
	index.ColumnKeys = make([]string, len(columns))
	index.ColumnKinds = make([]sqltypes.Kind, len(columns))
	index.Unique = unique
	for i, col := range columns {
		index.ColumnKeys[i] = col.Key
		index.ColumnKinds[i] = col.Kind
	}

	dmlLog.taskById[index.Id] = newIndexTask(&index)

	return &index, rtx, nil
}

func (table *Table) buildIndex(ctx context.Context, index *Index, rtx kv.Txn) error {
	bw := table.NewBatchWriterWithUniqueIndex(nil)

	chunkedColumnIndex := BuildChunkedColumnIndex(index.columns)
	rowMeta := table.NewKVRowMeta(nil, chunkedColumnIndex)
	it := table.ScanKVRows(rowMeta, rtx)
	for kvRow := range it.Range() {
		bw.insertIndex(index, kvRow)

		err := bw.Error()
		if err != nil {
			return fmt.Errorf("failed to write index: %w", err)
		}
		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to range row items for table %v: %w", table.Id, it.Error())
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit WriteTx : %w", err)
	}

	return nil
}

func (table *Table) finishBuildIndex(ctx context.Context, index *Index, dmlLog *DMLLog) error {
	// Acquire the write lock of the DMLLog, this operation will block until no DML operations are being executed.
	dmlLog.Lock()
	task := dmlLog.taskById[index.Id]
	defer func() {
		delete(dmlLog.taskById, index.Id)
		dmlLog.Unlock()
	}()

	// Recorded ops are not replayed: their order may differ from commit order,
	// the build scan may already include them, and ops from failed commits may
	// hold stale values. Remove the entries of both the recorded values and the
	// current rows, then reindex the current rows.
	bw := table.NewBatchWriterWithUniqueIndex(nil)
	touched := make(map[uint64]struct{})
	for _, op := range task.ops.items {
		for _, pk := range op.RowPKs {
			if _, ok := touched[pk]; ok {
				continue
			}
			touched[pk] = struct{}{}
			if pk < 1<<53 {
				continue
			}
			// Deleting an index entry can remove another row's entry
			// if they share the same rounded primary key suffix.
			roundedPK := float64(pk)
			for candidate := pk; candidate > 0 && float64(candidate-1) == roundedPK; candidate-- {
				touched[candidate-1] = struct{}{}
			}
			for candidate := pk; candidate < math.MaxUint64 && float64(candidate+1) == roundedPK; candidate++ {
				touched[candidate+1] = struct{}{}
			}
		}
		for _, items := range [][]sqltypes.SQLRow{op.Items, op.NewItems} {
			for _, item := range items {
				if item == nil {
					continue
				}
				bw.deleteIndex(index, item)
				select {
				case <-ctx.Done():
					return context.Canceled
				default:
				}
			}
		}
		err := bw.Error()
		if err != nil {
			return fmt.Errorf("failed to write index: %w", err)
		}
	}

	rowMeta := table.NewKVRowMeta(nil, BuildChunkedColumnIndex(index.columns))
	var currentRows []*sqltypes.KVRow
	for chunk := range slices.Chunk(slices.Sorted(maps.Keys(touched)), vectorizedFetchRows) {
		rows, err := table.ReadRows(chunk, rowMeta, nil)
		if err != nil {
			return fmt.Errorf("failed to read rows: %w", err)
		}
		for _, row := range rows {
			if row == nil {
				continue
			}
			currentRows = append(currentRows, row)
			bw.deleteIndex(index, row)
			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}
		err = bw.Error()
		if err != nil {
			return fmt.Errorf("failed to write index: %w", err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit WriteTx: %w", err)
	}

	bw = table.NewBatchWriterWithUniqueIndex(nil)
	for _, row := range currentRows {
		bw.insertIndex(index, row)
		if err := bw.Error(); err != nil {
			return fmt.Errorf("failed to write index: %w", err)
		}
		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit WriteTx: %w", err)
	}

	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	// If a column is deleted during index creation, record the index in the list of deleted indexes.
	isDeleted := false
	for _, columnKey := range index.ColumnKeys {
		if _, ok := t.ColumnsByKey[columnKey]; !ok {
			isDeleted = true
			break
		}
	}

	if isDeleted {
		t.DeletedIndexes = append(t.DeletedIndexes, index.Id)
	} else {
		t.Indexes[index.Id] = index
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	t.UpdateStats(true)

	return nil
}

// generateIndexId excludes IDs reserved by in-progress builds before checking stored index keys.
func generateIndexId(tx kv.Txn, indexIDAdding map[string]struct{}) (string, error) {
	for i := 0; i < 20; i++ {
		num, err := rand.Int(rand.Reader, big.NewInt(14776336)) // 62 ** 4
		if err != nil {
			return "", fmt.Errorf("failed to get randoms: %w", err)
		}
		indexId := fmt.Sprintf("%04s", num.Text(62))
		if _, ok := indexIDAdding[indexId]; ok {
			continue
		}

		prefix := append([]byte{indexKeyFlag}, []byte(indexId)...)

		var exist bool
		it := tx.Scan(prefix, nil, false)
		for range it.Range() {
			exist = true
			break
		}
		if it.Error() != nil {
			return "", fmt.Errorf("failed to scan: %w", it.Error())
		}
		if !exist {
			return indexId, nil
		}
	}
	return "", fmt.Errorf("too many collisions")
}

// IndexModification is for internal use only
type IndexModification int

const (
	addIndex IndexModification = 0
	delIndex IndexModification = 1
)

// Since the _pk itself is ordered, there is no need to create a separate index for it.
// Instead, it can be used as a special type of index, so the old index was removed.
func (index *Index) isObsoletePKIndex() bool {
	return len(index.ColumnKeys) == 1 && index.ColumnKeys[0] == "_pk" && index.Id != "_pk"
}

func (index *Index) Match(mode IndexMatchMode, columnKeys ...string) bool {
	switch mode {
	case IndexMatchExact:
		if slices.Compare(index.ColumnKeys, columnKeys) == 0 {
			return true
		}
	case IndexMatchPrefix:
		n := min(len(index.ColumnKeys), len(columnKeys))
		keys := index.ColumnKeys[:n]
		if slices.Compare(keys, columnKeys) == 0 {
			return true
		}
	case IndexMatchContains:
		for _, key := range columnKeys {
			if slices.Contains(index.ColumnKeys, key) {
				return true
			}
		}
	}

	return false
}

func (index *Index) IsPrimaryKey() bool {
	return index.isPrimaryKey
}

func (index *Index) isKindMatched() bool {
	if len(index.ColumnKinds) != len(index.columns) {
		return false
	}
	for i, col := range index.columns {
		if col.Kind != index.ColumnKinds[i] {
			return false
		}
	}
	return true
}

// insert will take values from item according to index columns and write to tx.
// Each slice column will expand recursively.
func (index *Index) insert(row sqltypes.SQLRow, wtx kv.WTX) error {
	if index.isKindMatched() {
		return index.updateExpanded(row, nil, wtx, addIndex)
	}
	return nil
}

func (index *Index) delete(row sqltypes.SQLRow, wtx kv.WTX) error {
	if index.isKindMatched() {
		return index.updateExpanded(row, nil, wtx, delIndex)
	}
	return nil
}

func (index *Index) updateExpanded(row sqltypes.SQLRow, values []interface{}, wtx kv.WTX, im IndexModification) error {
	if index.IsPrimaryKey() {
		return nil
	}
	if len(values) < len(index.columns) {
		col := index.columns[len(values)]
		if col.Key == "_pk" {
			pk, _ := row.Get(col.Key).(float64)
			return index.updateExpanded(row, append(values, pk), wtx, im)
		}
		if col.Kind != sqltypes.KindSlice || row.Get(col.Key) == nil {
			return index.updateExpanded(row, append(values, row.Get(col.Key)), wtx, im)
		}
		list, _ := row.Get(col.Key).(*sqltypes.SQLSlice)
		if list == nil || len(list.Elements) == 0 {
			return index.updateExpanded(row, append(values, nil), wtx, im)
		}
		for _, val := range list.Elements {
			if err := index.updateExpanded(row, append(values, val), wtx, im); err != nil {
				return err
			}
		}
		return nil
	}
	indexKey := new(bytes.Buffer)
	indexKey.WriteByte(indexKeyFlag)
	indexKey.WriteString(index.Id)
	err := encodeIndexValues(indexKey, index.columns, values, false)
	if err != nil {
		return fmt.Errorf("failed to encode index values: %w", err)
	}
	buf := make([]byte, 8)
	// no need bit flipping, the row primary key is non-negative and mem-comparable naturally.
	pk, _ := row.Get("_pk").(float64)
	binary.BigEndian.PutUint64(buf, uint64(pk))
	indexKey.Write(buf)

	if im == addIndex && index.Unique {
		item, err := index.ScanUniqueKey(values, wtx)
		if err != nil {
			return err
		}
		if item != nil {
			return fmt.Errorf("duplicate value %v: %w", values, ErrIndexEntryDuplicated)
		}
	}

	if im == addIndex {
		wtx.Set(indexKey.Bytes(), nil)
	} else if im == delIndex {
		wtx.Delete(indexKey.Bytes())
	}
	return nil
}

func (index *Index) compareValues(item *IndexItem, values []any) int {
	for i, value := range values {
		key := index.ColumnKeys[i]
		c := sqltypes.CompareAscNF(item.Value[key], value)
		if c != 0 {
			return c
		}
	}
	return 0
}

func encodeIndexValues(buf *bytes.Buffer, columns []*sqltypes.Column, values []interface{}, forSeek bool) error {
	if len(columns) != len(values) {
		return fmt.Errorf("slice length mismatch")
	}
	for i, col := range columns {
		if values[i] == nil {
			buf.WriteByte('\x00')
			continue
		}
		kind := col.Kind
		if kind == sqltypes.KindSlice {
			kind = col.ElmtKind
		}
		err := encodeIndexValueByKind(buf, kind, values[i], forSeek, i == len(columns)-1)
		if err != nil {
			return err
		}
	}
	return nil
}

func encodeIndexValueByKind(buf *bytes.Buffer, kind sqltypes.Kind, value any, forSeek, lastColumn bool) error {
	switch kind {
	case sqltypes.KindFloat64, sqltypes.KindFloat32:
		// When comparing int64 with float64, the value needs to be converted to the corresponding column type before encoding.
		if x, ok := sqltypes.ToFloat64(value); ok {
			buf.WriteByte('\x01')
			encodeFloatValue(buf, x)
		} else {
			buf.WriteByte('\x00')
		}
	case sqltypes.KindInt:
		if x, ok := sqltypes.ToInt64(value); ok {
			buf.WriteByte('\x01')
			encodeIntValue(buf, x)
		} else {
			buf.WriteByte('\x00')
		}
	case sqltypes.KindBool:
		if x, ok := value.(bool); ok {
			buf.WriteByte('\x01')
			encodeBoolValue(buf, x)
		} else {
			buf.WriteByte('\x00')
		}
	case sqltypes.KindString:
		if x, ok := value.(string); ok {
			buf.WriteByte('\x01')
			if len(x) > MaxIndexedBytes {
				x = x[:MaxIndexedBytes]
			}
			if lastColumn {
				encodeStringValue(buf, x, forSeek)
			} else {
				encodeStringValue(buf, x, false)
			}
		} else {
			buf.WriteByte('\x00')
		}
	case sqltypes.KindTime:
		if x, ok := value.(time.Time); ok {
			buf.WriteByte('\x01')
			encodeTimeValue(buf, x)
		} else {
			buf.WriteByte('\x00')
		}
	default:
		return fmt.Errorf("unsupported index column kind: %v", kind)
	}

	return nil
}

func (index *Index) decodeIndexKey(indexKey *bytes.Reader) (*IndexItem, error) {
	buf := make([]byte, 5)
	if n, _ := indexKey.Read(buf); n != len(buf) {
		return nil, fmt.Errorf("index id corrupted")
	}
	if decodedID := string(buf[1:]); decodedID != index.Id {
		return nil, fmt.Errorf("index id mismatch")
	}
	item := IndexItem{}
	item.Value = make(map[string]interface{})
	for _, col := range index.columns {
		if nullFlag, err := indexKey.ReadByte(); err != nil {
			return nil, fmt.Errorf("null flag index corrupted")
		} else if nullFlag == '\x00' {
			continue
		} else if nullFlag != '\x01' {
			return nil, fmt.Errorf("null flag index corrupted")
		}
		kind := col.Kind
		if kind == sqltypes.KindSlice {
			kind = col.ElmtKind
		}
		err := index.decodeIndexKeyByKind(indexKey, kind, col.Key, &item)
		if err != nil {
			return nil, fmt.Errorf("failed to decode index value: %w", err)
		}
	}
	buf = make([]byte, 8)
	if n, _ := indexKey.Read(buf); n != len(buf) || indexKey.Len() != 0 {
		return nil, fmt.Errorf("row id index corrupted")
	}
	item.Key = binary.BigEndian.Uint64(buf)
	return &item, nil
}

func (index *Index) decodeIndexKeyByKind(indexKey *bytes.Reader, kind sqltypes.Kind, colKey string, item *IndexItem) error {
	var err error
	switch kind {
	case sqltypes.KindFloat64:
		item.Value[colKey], err = decodeFloatValue(indexKey)
	case sqltypes.KindFloat32:
		var n float64
		n, err = decodeFloatValue(indexKey)
		if err == nil {
			item.Value[colKey] = float32(n)
		}
	case sqltypes.KindInt:
		item.Value[colKey], err = decodeIntValue(indexKey)
	case sqltypes.KindBool:
		item.Value[colKey], err = decodeBoolValue(indexKey)
	case sqltypes.KindString, sqltypes.KindSlice:
		item.Value[colKey], err = decodeStringValue(indexKey)
	case sqltypes.KindTime:
		var t time.Time
		t, err = decodeTimeValue(indexKey)
		item.Value[colKey] = t.Local()
	default:
		return fmt.Errorf("unsupported index column kind %v", kind)
	}
	return err
}

type IndexItem struct {
	// Key is the primary key for the row in the data table.
	Key uint64
	// Value is a map from indexed column name to the value
	Value map[string]any
}

// Scan returns an iterator that scans the index data incrementally.
// For example, the index with following keys:
//
//	null -> 1
//	"a" -> 2
//	"ab" -> 3
//	"b" -> 4
//
// Scan(nil, false) yields: [(null, 1), ("a", 2), ("ab", 3), ("b", 4)]
// Scan(nil, true) yields: [("b", 4), ("ab", 3), ("a", 2), (null, 1)]
// Scan(["a"], false) yields: [("a", 2), ("ab", 3), ("b", 4)]
// Scan(["a"], true) yields: [("ab", 3), ("a", 2), (null, 1)]
func (index *Index) Scan(startValues []any, reverse bool, tx kv.Txn) utils.Iter[*IndexItem] {
	return utils.NewIter(func(yield func(*IndexItem) bool) error {
		prefix := append([]byte{indexKeyFlag}, index.Id...)

		var start []byte
		if len(startValues) > 0 {
			var buf bytes.Buffer
			buf.WriteByte(indexKeyFlag)
			buf.WriteString(index.Id)
			err := encodeIndexValues(&buf, index.columns[:len(startValues)], startValues, true)
			if err != nil {
				return fmt.Errorf("failed to encode index values: %w", err)
			}
			start = bytes.Clone(buf.Bytes())
		}

		it := tx.Scan(prefix, start, reverse)
		for key := range it.Range() {
			reader := bytes.NewReader(key)
			item, err := index.decodeIndexKey(reader)
			if err != nil {
				return fmt.Errorf("failed to decode index key: %w", err)
			}
			if !yield(item) {
				return nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan: %w", it.Error())
		}

		return nil
	})
}

// ScanPrimaryKey returns an iterator that scans the rows incrementally.
// Since the primary key itself is ordered, the row can be retrieved directly based on the primary key during scanning.
func (index *Index) ScanPrimaryKey(meta *sqltypes.KVRowMeta, startValues []any, reverse bool, tx kv.Txn) utils.Iter[*sqltypes.KVRow] {
	return utils.NewIter(func(yield func(*sqltypes.KVRow) bool) error {
		if !index.IsPrimaryKey() {
			return fmt.Errorf("index is not primary key index")
		}
		table := index.table
		valueDesc := table.rowSchema.Messages().ByName("Value")
		prefix := append([]byte{rowKeyFlag}, table.Id...)

		var startPK uint64
		var start []byte
		if len(startValues) == 1 {
			buf := make([]byte, 8)
			pk, ok := sqltypes.ToInt64(startValues[0])
			if ok {
				startPK = uint64(pk)
				binary.BigEndian.PutUint64(buf, startPK)
				start = append(prefix, buf...)
			}
		}

		chunkItersByKey, err := table.CreateChunkIters(meta.ChunkedColumnIndex, startPK, reverse, tx)
		if err != nil {
			return fmt.Errorf("failed to scan column chunks: %w", err)
		}
		defer func() {
			for _, chunkIter := range chunkItersByKey {
				chunkIter.Close()
			}
		}()

		rows := make([]*sqltypes.KVRow, 0, vectorizedFetchRows)
		it := tx.Scan(prefix, start, reverse)
		for key, val := range it.Range() {
			pkey := binary.BigEndian.Uint64(key[5:])
			kvRow := sqltypes.NewKVRow(pkey, val, meta)
			rows = append(rows, kvRow)
			if len(rows) >= vectorizedFetchRows {
				err := table.ScanRowsColumnChunks(valueDesc, rows, chunkItersByKey)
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
			err := table.ScanRowsColumnChunks(valueDesc, rows, chunkItersByKey)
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

// ScanUniqueKey is used to query the unique key for a given prefix, rather than scanning the range of keys with that prefix.
func (index *Index) ScanUniqueKey(startValues []any, wtx kv.WTX) (*IndexItem, error) {
	if index.IsPrimaryKey() {
		return index.scanUniquePrimaryKey(startValues, wtx)
	}
	var buf bytes.Buffer
	buf.WriteByte(indexKeyFlag)
	buf.WriteString(index.Id)

	if len(startValues) > 0 {
		err := encodeIndexValues(&buf, index.columns[:len(startValues)], startValues, false)
		if err != nil {
			return nil, fmt.Errorf("failed to encode index values: %w", err)
		}
	}

	key, found, err := wtx.ScanUniqueKey(buf.Bytes())
	if err != nil {
		return nil, err
	} else if !found {
		return nil, nil
	}

	reader := bytes.NewReader(key)
	item, err := index.decodeIndexKey(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to decode index key: %w", err)
	}

	return item, nil
}

func (index *Index) scanUniquePrimaryKey(startValues []any, wtx kv.WTX) (*IndexItem, error) {
	if len(startValues) != 1 {
		return nil, nil
	}
	var buf bytes.Buffer
	pk, ok := sqltypes.ToInt64(startValues[0])
	if !ok {
		return nil, nil
	}
	buf.WriteByte(rowKeyFlag)
	buf.WriteString(index.table.Id)
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(pk))
	buf.Write(b)
	_, found, err := wtx.Get(buf.Bytes())
	if err != nil {
		return nil, err
	} else if !found {
		return nil, nil
	}
	item := IndexItem{}
	item.Value = make(map[string]interface{})
	item.Key = uint64(pk)
	return &item, nil
}
