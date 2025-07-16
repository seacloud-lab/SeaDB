package linkutils

import (
	"fmt"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"
)

// RowCache caches rows referenced by formulas.
// Every Calculator has its only RowCache.
type RowCache struct {
	UUID   string
	KvBase *bm.Base

	// References are cached to avoid repeated lookups.
	tx         db.Txn
	tables     map[string]*bm.Table
	indexIters map[string]*bm.IndexIter

	// A simple ring buffer for caching rows.
	end   int            // index of the next slot to be filled
	ring  []slot         // ring buffer
	index map[string]int // index of the slot for a cached row
}

type slot struct {
	key string
	row sqltypes.SQLRow
}

// NewRowCache creates a new RowCache. Close() must be called when the RowCache
// is no longer needed.
func NewRowCache(uuid string, kvBase *bm.Base) (*RowCache, error) {
	cache := new(RowCache)
	cache.UUID = uuid
	cache.KvBase = kvBase

	if kvBase != nil {
		var err error
		cache.tx, err = kvBase.NewReadTx()
		if err != nil {
			return nil, fmt.Errorf("failed to start read tx: %w", err)
		}
		cache.tables = make(map[string]*bm.Table)
		cache.indexIters = make(map[string]*bm.IndexIter)
	}

	cache.ring = make([]slot, 1000)
	cache.index = make(map[string]int)

	return cache, nil
}

// Close releases resources associated with the RowCache.
func (cache *RowCache) Close() {
	if cache.tx == nil {
		return
	}

	for _, it := range cache.indexIters {
		it.Close()
	}
	cache.tx.Discard()
}

func (cache *RowCache) ReadRow(tblID, rowID string) (sqltypes.SQLRow, error) {
	key := tblID + "." + rowID
	i, ok := cache.index[key]
	if ok {
		return cache.ring[i].row, nil
	}

	if cache.KvBase == nil {
		return nil, fmt.Errorf("row not found")
	}

	var err error
	kvTable, ok := cache.tables[tblID]
	if !ok {
		kvTable, err = cache.KvBase.GetTableByID(tblID, false, cache.tx)
		if err != nil {
			return nil, err
		}
		cache.tables[tblID] = kvTable
	}

	it, ok := cache.indexIters[tblID]
	if !ok {
		index, err := kvTable.GetIndexMatch(true, "_id")
		if err != nil {
			return nil, err
		}
		it, err = index.NewIterator(nil, false, cache.tx)
		if err != nil {
			return nil, err
		}
		cache.indexIters[tblID] = it
	}

	err = it.Seek([]interface{}{rowID})
	if err != nil {
		return nil, err
	} else if !it.Valid() {
		return nil, fmt.Errorf("invalid iter")
	}
	item, err := it.Item()
	if err != nil {
		return nil, err
	} else if item.Value["_id"] != rowID {
		return nil, fmt.Errorf("row not found")
	}

	kvRow, err := kvTable.ReadRow(item.Key, false, cache.tx)
	if err != nil {
		return nil, err
	}

	cache.store(tblID+"."+rowID, kvRow)
	return kvRow, nil
}

func (cache *RowCache) store(key string, row sqltypes.SQLRow) {
	if old := cache.ring[cache.end]; old.row != nil {
		delete(cache.index, old.key)
	}

	cache.ring[cache.end] = slot{key: key, row: row}
	cache.index[key] = cache.end

	cache.end++
	if cache.end == len(cache.ring) {
		cache.end = 0
	}
}
