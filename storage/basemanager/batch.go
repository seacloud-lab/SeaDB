package basemanager

import (
	"bytes"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
)

const (
	batchSize     int         = 50
	batchOpInsert batchOpType = iota
	batchOpDelete
	batchOpInsertRow
	batchOpReplaceRow
	batchOpInsertIndex
	batchOpInsertUniqueIndex
)

type batchOpType int

type BatchModifier struct {
	mod *BatchReadWriter
	wtx *fkv.WTX
}

func (mod BatchModifier) Set(key, val []byte, op batchOpType) {
	if mod.wtx != nil {
		mod.wtx.Set(key, val)
	} else {
		mod.mod.Set(key, val, op)
	}
}

func (mod BatchModifier) Delete(key []byte) {
	if mod.wtx != nil {
		mod.wtx.Delete(key)
	} else {
		mod.mod.Delete(key)
	}
}

// BatchReadWriter allows to set or delete unlimited number of keys. It
// automatically flushes the changes to the database when the number of keys
// reaches a certain threshold (batchSize) or when Flush() is called.
type BatchReadWriter struct {
	table *Table
	keys  [][]byte
	vals  []*BatchOpValue
	sync  []int

	err error
}

type BatchOpValue struct {
	op      batchOpType
	val     []byte
	rowInfo *ReplaceRowInfo
}

type ReplaceRowInfo struct {
	infos   []*uniqueIndexInfo
	pkCache *PKCache
	dmlLog  *DMLLog
	row     sqltypes.Row
	val     []byte

	pk       *uint64
	rowCount *int
}

func (table *Table) NewBatchReadWriter() *BatchReadWriter {
	bw := &BatchReadWriter{
		table: table,
	}
	return bw
}

func (bw *BatchReadWriter) Set(key, val []byte, op batchOpType) {
	if val == nil {
		val = []byte{}
	}
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, &BatchOpValue{op: op, val: val})
	bw.err = bw.flush(false)
}

func (bw *BatchReadWriter) Replace(rowInfo *ReplaceRowInfo) {
	bw.keys = append(bw.keys, nil)
	bw.vals = append(bw.vals, &BatchOpValue{op: batchOpReplaceRow, rowInfo: rowInfo})
	bw.err = bw.flush(false)
}

func (bw *BatchReadWriter) Delete(key []byte) {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, &BatchOpValue{op: batchOpDelete})
	bw.err = bw.flush(false)
}

// SetSyncPoint marks a point in the batch where the changes can be flushed
// independently. This is useful for large batches where you want to ensure
// that some changes are persisted atomically, even if the batch is not fully
// flushed.
func (bw *BatchReadWriter) SetSyncPoint() {
	bw.sync = append(bw.sync, len(bw.keys))
}

func (bw *BatchReadWriter) BufferedSyncPoints() int {
	return len(bw.sync)
}

func (bw *BatchReadWriter) Error() error {
	return bw.err
}

func (bw *BatchReadWriter) Flush() error {
	return bw.flush(true)
}

func (bw *BatchReadWriter) flush(force bool) error {
	if !force && len(bw.keys) < batchSize {
		return bw.err
	}
	if bw.err != nil {
		return bw.err
	}

	n := len(bw.keys)
	if !force && len(bw.sync) != 0 {
		n = bw.sync[len(bw.sync)-1]
	}

	wtx, err := bw.table.Base.kv.NewWTX()
	if err != nil {
		bw.err = err
		return err
	}
	defer wtx.Close()

	for i, key := range bw.keys[:n] {
		val := bw.vals[i]
		switch val.op {
		case batchOpInsert, batchOpInsertRow:
			wtx.Set(key, val.val)
		case batchOpDelete:
			wtx.Delete(key)
		case batchOpReplaceRow:
			err := bw.table.checkAndUpdateReplacedItems(val.rowInfo, wtx)
			if err != nil {
				bw.err = err
				return err
			}
		case batchOpInsertIndex:
			wtx.Set(key, val.val)
		case batchOpInsertUniqueIndex:
			exists, err := wtx.PrefixExists(key[:len(key)-8])
			if err != nil {
				bw.err = err
				return err
			}
			if exists {
				return ErrIndexEntryDuplicated
			}
			wtx.Set(key, val.val)
		}
	}

	err = wtx.Commit()
	if err != nil {
		bw.err = err
		return err
	}

	bw.keys = bw.keys[n:]
	bw.vals = bw.vals[n:]
	bw.sync = nil

	return nil
}

func (table *Table) checkAndUpdateReplacedItems(rowInfo *ReplaceRowInfo, wtx *fkv.WTX) error {
	var oldItem *Item
	var newItem *Item
	var oldPrimaryKey uint64
	indexDuplicated := false

	// Check whether there are duplicate rows in the unique index.
	for _, info := range rowInfo.infos {
		index := info.index
		for _, prefix := range info.indexPrefixKeys {
			exists, err := wtx.PrefixExists(prefix)
			if err != nil {
				return fmt.Errorf("failed to check if prefix is exists: %w", err)
			}
			if exists {
				oldPrimaryKey, err = table.getUpdatedPrimaryKey(index, prefix, wtx)
				if err != nil {
					return fmt.Errorf("failed to get replaced item by prefix: %w", err)
				}
				indexDuplicated = true
				break
			}
		}
	}

	if indexDuplicated {
		item, err := table.updateRow(oldPrimaryKey, rowInfo.row, wtx, &BatchModifier{wtx: wtx})
		if err != nil {
			return err
		}
		if item == nil {
			return fmt.Errorf("failed to get updated row by primary key: %v", oldPrimaryKey)
		}
		*rowInfo.pk = item.key
		oldItem = item
		newItem = &Item{key: item.key, row: rowInfo.row}
	} else {
		primaryKey, err := rowInfo.pkCache.getPrimaryKey()
		if err != nil {
			return fmt.Errorf("failed to get next sequence: %w", err)
		}
		newItem = &Item{key: primaryKey, row: rowInfo.row}
		key := makeRowKey(table.Id, newItem.key)
		wtx.Set(key, rowInfo.val)
		for _, index := range table.Indexes {
			if err := index.insert(newItem, &BatchModifier{wtx: wtx}); err != nil {
				return fmt.Errorf("failed to insert index item: %w", err)
			}
		}
		*rowInfo.pk = primaryKey
	}

	op := newOperation(opTypeReplace, []*Item{oldItem}, newItem)
	rowInfo.dmlLog.Record(op)

	if oldItem == nil {
		*rowInfo.rowCount = 1
	}
	return nil
}

func (table *Table) getUpdatedPrimaryKey(index *Index, prefix []byte, wtx *fkv.WTX) (uint64, error) {
	it := wtx.Scan(prefix, nil, false)
	for key := range it.Range() {
		reader := bytes.NewReader(key)
		item, err := index.decodeIndexKey(reader)
		if err != nil {
			return 0, fmt.Errorf("failed to decode index key: %w", err)
		}

		return item.Key, nil
	}

	return 0, fmt.Errorf("primary key not found")
}
