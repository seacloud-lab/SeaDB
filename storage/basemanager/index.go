package basemanager

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math/big"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
	log "github.com/sirupsen/logrus"
)

// Index contains metadata for a index
type Index struct {
	Id string `json:"id"`
	// ColumnKeys are indexed columns in indexed order
	ColumnKeys []string `json:"columns"`
	// ColumnKinds is Kind slice of ColumnKeys
	ColumnKinds []sqltypes.Kind    `json:"kinds"`
	columns     []*sqltypes.Column `json:"-"`

	// IsDeleted is deprecated, use table.DeletedIndexes instead.
	// It is kept for backward compatibility of old table metadata.
	IsDeleted bool `json:"is_deleted"` // only accessed within basemanager
}

// GetIndexMatch returns the index which matches the columnKeys, it
// returns nil if not found
func (table *Table) GetIndexMatch(checkKinds bool, columnKeys ...string) (*Index, error) {
	kinds := make([]sqltypes.Kind, len(columnKeys))
	for i, key := range columnKeys {
		if column, ok := table.ColumnsByKey[key]; ok {
			kinds[i] = column.Kind
		} else {
			return nil, fmt.Errorf("base %s table %s GetIndexMatch error: undefined column %v", table.Base.ID, table.Id, key)
		}
	}
	for _, index := range table.Indexes {
		if checkKinds {
			if reflect.DeepEqual(index.ColumnKeys, columnKeys) && reflect.DeepEqual(index.ColumnKinds, kinds) {
				return index, nil
			}
		} else {
			if reflect.DeepEqual(index.ColumnKeys, columnKeys) {
				return index, nil
			}
		}
	}
	return nil, nil
}

// GetIndexContains returns a list of index which include columnKey
// in their indexed columns
func (table *Table) GetIndexContains(columnKey string) []*Index {
	var indexes []*Index
	for _, index := range table.Indexes {
		for _, key := range index.ColumnKeys {
			if key == columnKey {
				indexes = append(indexes, index)
				break
			}
		}
	}
	return indexes
}

// CreateIndex creates an index on the given columns.
// If the index already exists, it returns an error.
func (table *Table) CreateIndex(ctx context.Context, columnNames []string) error {
	columns := make([]*sqltypes.Column, len(columnNames))
	for i, name := range columnNames {
		var ok bool
		if columns[i], ok = table.ColumnsByName[name]; !ok {
			return fmt.Errorf("failed to create index: undefined column: %q", name)
		}
	}

	// In order not to create duplicated indexe when the kind of columns changes, there is no need to check kinds when creating an index.
	if index, _ := table.GetIndexMatch(false, toColumnKeys(columns)...); index != nil {
		return fmt.Errorf("failed to create index: duplicated index")
	}

	leaseExpire, err := table.lock()
	if err != nil {
		return fmt.Errorf("failed to lock table: %w", err)
	}
	defer func() {
		if err := table.unlock(); err != nil {
			log.Errorf("failed to unlock table: %v", err)
		}
	}()

	index, err := table.buildIndex(ctx, leaseExpire, columns...)
	if err != nil {
		return fmt.Errorf("failed to build index: %w", err)
	}

	table.Base.updateMDMutex.Lock()
	defer table.Base.updateMDMutex.Unlock()

	t, err := table.Base.getTableByID(table.Id, true, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	t.Indexes[index.Id] = index

	err = t.SaveMetadata(false)
	if err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	return nil
}

func (table *Table) DeleteIndex(indexID string) error {
	if _, err := table.lock(); err != nil {
		return fmt.Errorf("failed to lock table: %w", err)
	}
	defer func() {
		if err := table.unlock(); err != nil {
			log.Errorf("failed to unlock table: %v", err)
		}
	}()

	table.Base.updateMDMutex.Lock()
	defer table.Base.updateMDMutex.Unlock()

	t, err := table.Base.getTableByID(table.Id, true, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	delete(t.Indexes, indexID)
	t.DeletedIndexes = append(table.DeletedIndexes, indexID)

	err = t.SaveMetadata(false)
	if err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	return nil
}

func (table *Table) buildIndex(ctx context.Context, leaseExpire int64, columns ...*sqltypes.Column) (*Index, error) {
	atomic.AddInt64(&indexAddingCount, 1)
	defer func() {
		atomic.AddInt64(&indexAddingCount, -1)
	}()
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	id, err := generateIndexId(rtx)
	if err != nil {
		return nil, fmt.Errorf("failed to generate index id: %w", err)
	}

	bw := table.Base.NewBatchWriter()

	index := Index{Id: id, columns: columns}
	index.ColumnKeys = make([]string, len(columns))
	index.ColumnKinds = make([]sqltypes.Kind, len(columns))
	for i, col := range columns {
		index.ColumnKeys[i] = col.Key
		index.ColumnKinds[i] = col.Kind
	}
	if table.Id == "" {
		return &index, nil
	}

	it, err := table.NewIterator(false, rtx)
	if err != nil {
		return nil, fmt.Errorf("failed to create table iterator: %w", err)
	}
	defer it.Close()

	for it.Seek(0); it.Valid(); it.Next() {
		item, err := it.item()
		if err != nil {
			return nil, fmt.Errorf("failed to get table item: %w", err)
		}
		err = index.insert(item, bw)
		if err != nil {
			return nil, fmt.Errorf("failed to update index: %w", err)
		}
		err = bw.Error()
		if err != nil {
			return nil, fmt.Errorf("failed to write index: %w", err)
		}
		leaseExpire, err = table.checkAndUpdateLock(leaseExpire)
		if err != nil {
			return nil, fmt.Errorf("failed to update table lock: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, context.Canceled
		default:
		}
	}

	if err := bw.Flush(); err != nil {
		return nil, fmt.Errorf("failed to commit WriteTx : %w", err)
	}

	return &index, nil
}

func generateIndexId(tx fkv.Txn) (string, error) {
	it, err := tx.NewIterator(false)
	if err != nil {
		return "", fmt.Errorf("failed to create iterator: %w", err)
	}
	defer it.Close()
	for i := 0; i < 20; i++ {
		num, err := rand.Int(rand.Reader, big.NewInt(14776336)) // 62 ** 4
		if err != nil {
			return "", fmt.Errorf("failed to get randoms: %w", err)
		}
		indexId := fmt.Sprintf("%04s", num.Text(62))
		prefix := append([]byte{indexKeyFlag}, []byte(indexId)...)

		it.Seek(prefix)
		if !it.ValidForPrefix(prefix) {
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
func (index *Index) insert(item *Item, mod fkv.Modifier) error {
	if index.isKindMatched() {
		return index.updateExpanded(item, nil, mod, addIndex)
	}
	return nil
}

func (index *Index) delete(item *Item, mod fkv.Modifier) error {
	if index.isKindMatched() {
		return index.updateExpanded(item, nil, mod, delIndex)
	}
	return nil
}

func (index *Index) updateExpanded(item *Item, values []interface{}, mod fkv.Modifier, im IndexModification) error {
	if len(values) < len(index.columns) {
		col := index.columns[len(values)]
		if col.Kind != sqltypes.KindSlice || item.row[col.Key] == nil {
			return index.updateExpanded(item, append(values, item.row[col.Key]), mod, im)
		}
		list, _ := item.row[col.Key].([]interface{})
		if len(list) == 0 {
			return index.updateExpanded(item, append(values, nil), mod, im)
		}
		for _, val := range list {
			if err := index.updateExpanded(item, append(values, val), mod, im); err != nil {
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
	binary.BigEndian.PutUint64(buf, item.key)
	indexKey.Write(buf)
	if im == addIndex {
		mod.Set(indexKey.Bytes(), nil)
	} else if im == delIndex {
		mod.Delete(indexKey.Bytes())
	}
	return nil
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
		switch col.Kind {
		case sqltypes.KindFloat:
			// When comparing int64 with float64, the value needs to be converted to the corresponding column type before encoding.
			if x, ok := sqltypes.ToFloat64(values[i]); ok {
				buf.WriteByte('\x01')
				encodeFloatValue(buf, x)
			} else {
				buf.WriteByte('\x00')
			}
		case sqltypes.KindInt:
			if x, ok := sqltypes.ToInt64(values[i]); ok {
				buf.WriteByte('\x01')
				encodeIntValue(buf, x)
			} else {
				buf.WriteByte('\x00')
			}
		case sqltypes.KindBool:
			if x, ok := values[i].(bool); ok {
				buf.WriteByte('\x01')
				encodeBoolValue(buf, x)
			} else {
				buf.WriteByte('\x00')
			}
		case sqltypes.KindString, sqltypes.KindSlice:
			if x, ok := values[i].(string); ok {
				buf.WriteByte('\x01')
				encodeStringValue(buf, x, forSeek)
			} else {
				buf.WriteByte('\x00')
			}
		case sqltypes.KindTime:
			if x, ok := values[i].(time.Time); ok {
				buf.WriteByte('\x01')
				encodeTimeValue(buf, x)
			} else {
				buf.WriteByte('\x00')
			}
		default:
			return fmt.Errorf("unsupported index column kind: %v", col.Kind)
		}
	}
	return nil
}

func (index *Index) decodeIndexKey(indexKey *bytes.Reader) (*IndexItem, error) {
	buf := make([]byte, 5)
	if n, _ := indexKey.Read(buf); n != len(buf) {
		return nil, fmt.Errorf("index id corrupted")
	}
	index.Id = string(buf[1:])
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
		var err error
		switch col.Kind {
		case sqltypes.KindFloat:
			item.Value[col.Key], err = decodeFloatValue(indexKey)
		case sqltypes.KindInt:
			item.Value[col.Key], err = decodeIntValue(indexKey)
		case sqltypes.KindBool:
			item.Value[col.Key], err = decodeBoolValue(indexKey)
		case sqltypes.KindString, sqltypes.KindSlice:
			item.Value[col.Key], err = decodeStringValue(indexKey)
		case sqltypes.KindTime:
			var t time.Time
			t, err = decodeTimeValue(indexKey)
			item.Value[col.Key] = t.Local()
		default:
			return nil, fmt.Errorf("unsupported index column kind %v", col.Kind)
		}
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

type IndexIter struct {
	iterator
	reverse bool
	pclen   int
	index   *Index
}

type IndexItem struct {
	// Key is the primary key for the row in the data table.
	Key uint64
	// Value is a map from indexed column name to the value
	Value map[string]interface{}
}

// NewIterator creates a new table iterator, it is essential to call Close() before the end of tx.
// If prefixColumns is not nil, the iterator would only iterate keys with given prefixes.
// To match the prefix of a string, the string prefix should be the last one in columns parameter of Seek().
// The input columns should form a prefix to the indexed columns.
func (index *Index) NewIterator(prefixColumns []interface{}, reverse bool, tx fkv.Txn) (*IndexIter, error) {
	buf := new(bytes.Buffer)
	buf.WriteByte(indexKeyFlag)
	buf.WriteString(index.Id)
	err := encodeIndexValues(buf, index.columns[:len(prefixColumns)], prefixColumns, false)
	if err != nil {
		return nil, fmt.Errorf("failed to encode index values: %w", err)
	}
	var iter IndexIter
	iter.iter, err = tx.NewIterator(reverse)
	if err != nil {
		return nil, fmt.Errorf("failed to create iterator: %w", err)
	}
	iter.reverse = reverse
	iter.prefix = buf.Bytes()
	iter.pclen = len(prefixColumns)
	iter.index = index
	return &iter, nil
}

// Item returns current key-value pair, or returns nil if iterator is invalid.
func (iter *IndexIter) Item() (*IndexItem, error) {
	if !iter.Valid() {
		return nil, nil
	}
	indexKey := bytes.NewReader(iter.iter.Item().Key())
	item, err := iter.index.decodeIndexKey(indexKey)
	if err != nil {
		return nil, fmt.Errorf("failed to decode index key: %w", err)
	}
	return item, nil
}

// Seek would seek to the key `prefix + columns` if it presents. Otherwise,
//
//   - If reverse is false, it would seek to the smallest key greater than
//     `prefix + columns`. If there are some keys with `prefix + columns` as
//     prefix, it would be the smallest one of those keys.
//
//   - If reverse is true, it would seek to the largest key with `prefix + columns`
//     as prefix. Or if there are no such keys, the largest key smaller than
//     `prefix + columns`.
func (iter *IndexIter) Seek(columns []interface{}) error {
	buf := new(bytes.Buffer)
	buf.Write(iter.prefix)

	i, j := iter.pclen, iter.pclen+len(columns)
	err := encodeIndexValues(buf, iter.index.columns[i:j], columns, true)
	if err != nil {
		return fmt.Errorf("failed to encode index values: %w", err)
	}

	b := buf.Bytes()
	if iter.reverse {
		// If this is a reverse iterating, we need to first seek to a key that
		// slightly greater than the provided key, and then traverse backward.
		// This is because the Seek() method will locate the largest key
		// smaller than the given key, when the key doesn't exist in reverse
		// mode. However, we want to start traversing from the largest key with
		// the given key as prefix.
		//
		// For example:
		// [0x02]  <-  the provided key
		// [0x02 0x07]
		// [0x02 0x08]
		// [0x02 0x08 0x05]
		// [0x03]  <-  the key passed to Seek()
		//
		// Therefore the provided key is increased by one.
		for i := len(b) - 1; i >= 0; i-- {
			if b[i] != '\xff' {
				b[i]++
				break
			}
			b[i] = '\x00'
		}
	}

	iter.iter.Seek(b)
	if iter.reverse {
		// Iterating back a little to skipping the wrong prefix range.
		for ; iter.iter.Valid(); iter.iter.Next() {
			if !bytes.HasPrefix(iter.iter.Item().Key(), b) {
				break
			}
		}
	}
	return nil
}
