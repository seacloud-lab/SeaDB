package basemanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/db"

	"github.com/dgraph-io/badger/v3"
)

func (table *Table) UpdateStatistics() error {
	colKeys := make(map[string]struct{})
	for _, index := range table.Indexes {
		// only single column indexes should be used to create statistics
		if len(index.ColumnKeys) == 1 {
			colKeys[index.ColumnKeys[0]] = struct{}{}
		}
	}

	// delete statistics without corresponding indexes
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return err
	}
	defer rtx.Discard()
	it := rtx.NewIterator(badger.IteratorOptions{})
	defer it.Close()
	wtx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer wtx.Discard()
	prefix := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		key := it.Item().KeyCopy(nil)
		if _, ok := colKeys[string(key[len(prefix):])]; !ok {
			if err := wtx.Delete(key); err != nil {
				return fmt.Errorf("failed to delete: %w", err)
			}
		}
	}
	if err := wtx.Commit(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	// rebuild statistics from indexes
	for _, index := range table.Indexes {
		if len(index.columns) == 1 {
			if err := table.buildHistogram(index, 100); err != nil {
				return fmt.Errorf("failed to build histogram: %w", err)
			}
		}
	}

	return nil
}

func (table *Table) buildHistogram(index *Index, bucketNum int) error {
	var err error
	var ht *sqltypes.Histogram
	col := index.columns[0]
	if sqltypes.HistogramType(col.Type) == "singleton" {
		ht, err = table.buildSingletonHistogramFromIndex(index)
	} else if sqltypes.HistogramType(col.Type) == "equi-height" {
		ht, err = table.buildEquiHeightHistogramFromIndex(index, bucketNum)
	} else {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to build histogram from index: %w", err)
	}

	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()
	key := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	key = append(key, []byte(col.Key)...)
	val, err := json.Marshal(ht)
	if err != nil {
		return fmt.Errorf("failed to marshal json: %w", err)
	}
	if err := tx.Set(key, val); err != nil {
		return fmt.Errorf("failed to set pairs: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

func (table *Table) buildSingletonHistogramFromIndex(index *Index) (*sqltypes.Histogram, error) {
	tx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer tx.Discard()
	it, err := index.NewIterator(nil, false, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to create index iterator: %w", err)
	}
	defer it.Close()

	var buckets []sqltypes.Bucket
	var prevValue, currValue interface{}
	var nullCount, valueCount, totalCount int
	key := index.columns[0].Key

	for it.Seek(nil); it.Valid(); it.Next() {
		item, err := it.Item()
		if err != nil {
			return nil, err
		}
		prevValue, currValue = currValue, item.Value[key]

		totalCount++

		if currValue == nil {
			nullCount++
			continue
		}

		valueCount++

		if !reflect.DeepEqual(prevValue, currValue) && prevValue != nil {
			buckets = append(buckets, sqltypes.Bucket{prevValue, valueCount})
			valueCount = 0
		}
	}
	if valueCount != 0 {
		buckets = append(buckets, sqltypes.Bucket{prevValue, valueCount})
	}

	for _, bucket := range buckets {
		bucket[sqltypes.BucketSFreq] = float64(bucket[sqltypes.BucketSFreq].(int)) / float64(totalCount)
	}

	ht := new(sqltypes.Histogram)
	ht.Buckets = buckets
	if totalCount != 0 {
		ht.NullValues = float64(nullCount) / float64(totalCount)
	}
	ht.LastUpdated = time.Now().UTC()
	ht.SamplingRate = 1
	ht.Type = "singleton"
	ht.LastRowCount = totalCount

	return ht, nil
}

func (table *Table) buildEquiHeightHistogramFromIndex(index *Index, bucketNum int) (*sqltypes.Histogram, error) {
	tx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer tx.Discard()
	it, err := index.NewIterator(nil, false, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to create index iterator: %w", err)
	}
	defer it.Close()

	var bucket sqltypes.Bucket
	var buckets []sqltypes.Bucket
	var prevValue, currValue interface{}
	var nullCount, distinctCount, totalCount int
	key := index.columns[0].Key

	var rowCount int
	for it.Seek(nil); it.Valid(); it.Next() {
		rowCount++
	}

	passed, least, size := 0, rowCount/bucketNum, bucketNum-1
	for it.Seek(nil); it.Valid(); it.Next() {
		item, err := it.Item()
		if err != nil {
			return nil, err
		}
		prevValue, currValue = currValue, item.Value[key]

		totalCount++

		if currValue == nil {
			nullCount++
			continue
		}

		// The first entry.
		if len(bucket) == 0 {
			bucket = sqltypes.Bucket{currValue}
			distinctCount++
			passed++
			continue
		}

		equal := reflect.DeepEqual(prevValue, currValue)
		if passed >= least && !equal {
			// Previous bucket is closing.
			// Add previous bucket and open next bucket
			bucket = append(bucket, prevValue)
			bucket = append(bucket, passed)
			bucket = append(bucket, distinctCount)
			buckets = append(buckets, bucket)
			bucket = sqltypes.Bucket{currValue}
			distinctCount = 1

			least = passed + (rowCount-passed)/size
			size--
		} else if !equal {
			distinctCount++
		}

		passed++
	}

	// Add last bucket
	if len(bucket) != 0 {
		bucket = append(bucket, currValue)
		bucket = append(bucket, passed)
		bucket = append(bucket, distinctCount)
		buckets = append(buckets, bucket)
	}

	for _, bucket := range buckets {
		bucket[2] = float64(bucket[2].(int)) / float64(passed)
	}

	ht := new(sqltypes.Histogram)
	ht.Buckets = buckets
	if totalCount != 0 {
		ht.NullValues = float64(nullCount) / float64(totalCount)
	}
	ht.LastUpdated = time.Now().UTC()
	ht.SamplingRate = 1
	ht.Type = "equi-height"
	ht.LastRowCount = totalCount

	return ht, nil
}

func (table *Table) GetStats(columnKey string, tx db.ReadTxn) (*sqltypes.Histogram, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, fmt.Errorf("failed to start read tx: %w", err)
		}
		defer tx.Discard()
	}
	key := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	key = append(key, []byte(columnKey)...)
	item, err := tx.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to get stats: %w", err)
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to copy value: %w", err)
	}
	var ht sqltypes.Histogram
	if err := json.Unmarshal(val, &ht); err != nil {
		return nil, fmt.Errorf("failed to unmarshal json: %w", err)
	}
	col := table.ColumnsByKey[columnKey]
	if col != nil && col.Kind == sqltypes.KindTime {
		for _, b := range ht.Buckets {
			s, _ := b[0].(string)
			b[0], _ = time.Parse(time.RFC3339Nano, s)
			s, _ = b[1].(string)
			b[1], _ = time.Parse(time.RFC3339Nano, s)
		}
	}
	return &ht, nil
}
