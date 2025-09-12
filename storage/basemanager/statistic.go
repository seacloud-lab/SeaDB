package basemanager

import (
	"encoding/json"
	"errors"
	"fmt"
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

func (table *Table) UpdateStatistics(rowCount int64) error {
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

	prefix := append([]byte{colStatsKeyFlag}, []byte(table.Id)...)
	it := rtx.Scan(prefix, nil, false)
	bw := table.Base.NewBatchWriter()
	// delete statistics without corresponding indexes
	for key := range it.Range() {
		if _, ok := colKeys[string(key[len(prefix):])]; !ok {
			bw.Delete(key)
		}
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan: %w", it.Error())
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	// rebuild statistics from indexes
	for _, index := range table.Indexes {
		if len(index.columns) == 1 {
			if _, err := table.buildHistogram(index, 100, rowCount); err != nil {
				return fmt.Errorf("failed to build histogram: %w", err)
			}
		}
	}

	return nil
}

func (table *Table) buildHistogram(index *Index, bucketNum int, rowCount int64) (*sqltypes.Histogram, error) {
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

	lastRowCount, err := table.LastRowCount()
	if err != nil {
		return nil, fmt.Errorf("failed to get last row count: %w", err)
	}

	table.updateLastRowCount(int(rowCount - lastRowCount))

	return ht, nil
}

func (table *Table) buildSingletonHistogramFromIndex(index *Index) (*sqltypes.Histogram, error) {
	var buckets []sqltypes.Bucket
	var prevValue, currValue interface{}
	var nullCount, valueCount, totalCount int
	key := index.columns[0].Key

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	it := index.Scan(nil, nil, false, rtx)
	for item := range it.Range() {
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
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan index: %w", it.Error())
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
	var bucket sqltypes.Bucket
	var buckets []sqltypes.Bucket
	var prevValue, currValue interface{}
	var nullCount, distinctCount, totalCount int
	key := index.columns[0].Key

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	it := index.Scan(nil, nil, false, rtx)

	var rowCount int
	for range it.Range() {
		rowCount++
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan index: %w", it.Error())
	}

	passed, least, size := 0, rowCount/bucketNum, bucketNum-1
	for item := range it.Range() {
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

		// The RTX snapshot can become inconsistent once it exceeds the
		// underlying transaction TTL, so row counts may change during the
		// second loop (the size can become zero). We therefore perform an
		// additional check on size.
		if size == 0 {
			break
		}
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan index: %w", it.Error())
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
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to get stats: %w", err)
	}
	var ht *sqltypes.Histogram
	if err := json.Unmarshal(val, &ht); err != nil {
		return nil, fmt.Errorf("failed to unmarshal json: %w", err)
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
