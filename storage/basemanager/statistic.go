package basemanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
)

const (
	// StatisticRefreshThreshold the threshold of (changes of row count) /
	// (previous row count), before the statistic being refreshed.
	StatisticRefreshThreshold float64 = 0.1
)

func (table *Table) UpdateStatistics() error {
	colKeys := make(map[string]struct{})
	for _, index := range table.Indexes {
		// only single column indexes should be used to create statistics
		if len(index.ColumnKeys) == 1 {
			colKeys[index.ColumnKeys[0]] = struct{}{}
		}
	}

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return err
	}
	defer rtx.Close()

	// delete statistics without corresponding indexes
	it, err := rtx.NewIterator(false)
	if err != nil {
		return fmt.Errorf("failed to create iterator: %w", err)
	}
	defer it.Close()
	bw := table.Base.NewBatchWriter()
	prefix := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		key := it.Item().KeyCopy(nil)
		if _, ok := colKeys[string(key[len(prefix):])]; !ok {
			bw.Delete(key)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	// rebuild statistics from indexes
	for _, index := range table.Indexes {
		if len(index.columns) == 1 {
			if _, err := table.buildHistogram(index, 100); err != nil {
				return fmt.Errorf("failed to build histogram: %w", err)
			}
		}
	}

	return nil
}

func (table *Table) buildHistogram(index *Index, bucketNum int) (*sqltypes.Histogram, error) {
	var err error
	var ht *sqltypes.Histogram
	col := index.columns[0]
	if sqltypes.HistogramType(col.Type) == "singleton" {
		ht, err = table.buildSingletonHistogramFromIndex(index)
	} else if sqltypes.HistogramType(col.Type) == "equi-height" {
		ht, err = table.buildEquiHeightHistogramFromIndex(index, bucketNum)
	} else {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to build histogram from index: %w", err)
	}

	key := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	key = append(key, []byte(col.Key)...)
	val, err := json.Marshal(ht)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal json: %w", err)
	}
	err = table.Base.kv.Set(key, val)
	if err != nil {
		return nil, fmt.Errorf("failed to set pairs: %w", err)
	}

	return ht, nil
}

func (table *Table) buildSingletonHistogramFromIndex(index *Index) (*sqltypes.Histogram, error) {
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()
	it, err := index.NewIterator(nil, false, rtx)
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
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()
	it, err := index.NewIterator(nil, false, rtx)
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
			bucket = append(bucket, float64(distinctCount))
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
		bucket = append(bucket, float64(distinctCount))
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

func (table *Table) GetStats(columnKey string, tx fkv.Txn) (*sqltypes.Histogram, error) {
	if tx == nil {
		var err error
		tx, err = table.Base.NewReadTx()
		if err != nil {
			return nil, fmt.Errorf("failed to start read tx: %w", err)
		}
		defer tx.Close()
	}
	col := table.ColumnsByKey[columnKey]
	key := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	key = append(key, []byte(columnKey)...)
	val, err := tx.Get(key)
	if errors.Is(err, fkv.ErrKeyNotFound) {
		index, err := table.GetIndexMatch(true, columnKey)
		if err != nil {
			return nil, nil
		}
		ht, err := table.buildHistogram(index, 100)
		if err != nil {
			return nil, err
		}
		if col != nil && col.Kind == sqltypes.KindTime {
			for _, b := range ht.Buckets {
				s, _ := b[0].(string)
				b[0], _ = time.Parse(time.RFC3339Nano, s)
				s, _ = b[1].(string)
				b[1], _ = time.Parse(time.RFC3339Nano, s)
			}
		}
		return ht, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to get stats: %w", err)
	}
	var ht *sqltypes.Histogram
	if err := json.Unmarshal(val, &ht); err != nil {
		return nil, fmt.Errorf("failed to unmarshal json: %w", err)
	}

	if table.needToUpdate(ht) {
		index, err := table.GetIndexMatch(true, columnKey)
		if err != nil {
			return nil, err
		}
		ht, err = table.buildHistogram(index, 100)
		if err != nil {
			return nil, err
		}
	}
	if col != nil && col.Kind == sqltypes.KindTime {
		for _, b := range ht.Buckets {
			s, _ := b[0].(string)
			b[0], _ = time.Parse(time.RFC3339Nano, s)
			s, _ = b[1].(string)
			b[1], _ = time.Parse(time.RFC3339Nano, s)
		}
	}
	return ht, nil
}

func (table *Table) needToUpdate(ht *sqltypes.Histogram) bool {
	currentRows := table.RowCount()
	rows := ht.LastRowCount

	if rows == 0 {
		return true
	}

	changes := math.Abs(float64(currentRows-int64(rows))) / float64(rows)
	return changes >= StatisticRefreshThreshold
}
