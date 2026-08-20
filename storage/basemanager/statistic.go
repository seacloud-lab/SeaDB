package basemanager

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/bytedance/sonic"
)

const (
	// StatisticRefreshThreshold the threshold of (changes of row count) /
	// (previous row count), before the statistic being refreshed.
	StatisticRefreshThreshold float64 = 0.1

	SampleRowCount int = 30000

	SampleStringLimit int = 100
	SampleSliceLimit  int = SampleRowCount * 10
)

// UpdateStats updates the table and column statistics.
// If skipColumnStats is true, only table statistics will be updated.
func (table *Table) UpdateStats(skipColumnStats bool) error {
	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return fmt.Errorf("failed to start read tx: %w", err)
	}
	defer rtx.Close()

	count, rows, err := table.getSampleRows(rtx, SampleRowCount)
	if err != nil {
		return fmt.Errorf("failed to get sample rows: %w", err)
	}
	err = table.updateTableStats(rtx, count)
	if err != nil {
		return fmt.Errorf("failed to update table stats: %w", err)
	}

	if skipColumnStats {
		return nil
	}

	err = table.updateColumnStats(rtx, count, rows)
	if err != nil {
		return fmt.Errorf("failed to update column stats: %w", err)
	}

	return nil
}

func (table *Table) getSampleRows(tx kv.Txn, size int) (int64, []*sqltypes.KVRow, error) {
	var (
		count int64
		rows  []*sqltypes.KVRow
	)

	rowMeta := table.NewKVRowMeta(nil, BuildChunkedColumnIndex(table.Columns))
	it := table.ScanKVRows(rowMeta, tx)
	for row := range it.Range() {
		count++

		if len(rows) < size {
			rows = append(rows, row)
			continue
		}

		i := rand.IntN(int(count))
		if i < len(rows) {
			rows[i] = row
		}
	}
	if it.Error() != nil {
		return 0, nil, fmt.Errorf("failed to scan table rows: %w", it.Error())
	}

	return count, rows, nil
}

func (table *Table) updateTableStats(tx kv.Txn, count int64) error {
	var stats sqltypes.TableStats
	stats.CreatedAt = time.Now().Unix()
	stats.RowCount = count
	stats.IndexSize = make(map[string]int64)

	if count > 0 {
		prefix := append([]byte{rowKeyFlag}, table.Id...)
		size, err := tx.EstimateSize(prefix)
		if err != nil {
			return fmt.Errorf("failed to estimate size: %w", err)
		}
		stats.TableSize = size

		for _, index := range table.Indexes {
			prefix = append([]byte{indexKeyFlag}, index.Id...)
			size, err := tx.EstimateSize(prefix)
			if err != nil {
				return fmt.Errorf("failed to estimate size: %w", err)
			}
			stats.IndexSize[index.Id] = size
		}
	}

	data, err := sonic.Marshal(stats)
	if err != nil {
		return fmt.Errorf("failed to marshal: %w", err)
	}
	key := table.makeTableStatsKey()
	err = table.Base.kv.Set(key, data)
	if err != nil {
		return fmt.Errorf("failed to set: %w", err)
	}

	return nil
}

func (table *Table) updateColumnStats(tx kv.Txn, count int64, rows []*sqltypes.KVRow) error {
	it := tx.Scan(table.makeColumnStatsKey(""), nil, false)
	for key := range it.Range() {
		colKey := table.parseColumnStatsKey(key)
		_, ok := table.ColumnsByKey[colKey]
		if ok {
			continue
		}
		err := table.Base.kv.Delete(key)
		if err != nil {
			return fmt.Errorf("failed to delete key %#v: %w", string(key), err)
		}
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan column stats keys: %w", it.Error())
	}

	for _, col := range table.Columns {
		if col.Kind == sqltypes.KindOther {
			continue
		}

		var stats sqltypes.ColumnStats
		stats.CreatedAt = time.Now().Unix()
		stats.RowCount = count

		if count > 0 {
			stats.NullFreq, stats.ElementsCount, stats.Buckets = table.generateHistogram(col, rows)
		}

		data, err := sonic.Marshal(stats)
		if err != nil {
			return fmt.Errorf("failed to marshal: %w", err)
		}
		key := table.makeColumnStatsKey(col.Key)
		err = table.Base.kv.Set(key, data)
		if err != nil {
			return fmt.Errorf("failed to set: %w", err)
		}
	}
	return nil
}

func (table *Table) generateHistogram(col *sqltypes.Column, rows []*sqltypes.KVRow) (float64, float64, []sqltypes.Bucket) {
	var elementsCountPerRow float64 = 1
	var values []any
	if col.Key == "_pk" {
		values = make([]any, len(rows))
		for i, row := range rows {
			values[i] = int64(row.PKey)
		}
	} else if col.Kind == sqltypes.KindSlice {
		elementsCountPerRow = 0
		totalElementsCount := 0
		rowCount := 0
		for _, row := range rows {
			rowCount++
			slice, _ := row.GetWithoutCache(col.Key).(*sqltypes.SQLSlice)
			if slice != nil {
				totalElementsCount += len(slice.Elements)
				values = append(values, slice.Elements...)
			} else {
				values = append(values, nil)
			}
			if len(values) > SampleSliceLimit {
				break
			}
		}
		if rowCount > 0 {
			elementsCountPerRow = float64(totalElementsCount) / float64(rowCount)
		}
	} else {
		values = make([]any, len(rows))
		for i, row := range rows {
			value := row.GetWithoutCache(col.Key)
			if s, ok := value.(string); ok && len(s) > SampleStringLimit {
				values[i] = s[:SampleStringLimit]
			} else {
				values[i] = value
			}
		}
	}

	slices.SortFunc(values, sqltypes.CompareAscNF)

	type Unique struct {
		value any
		count int64
	}
	var (
		nullCount int64
		uniques   []Unique
	)
	for i, value := range values {
		if value == nil {
			nullCount++
			continue
		}
		if i == 0 || sqltypes.CompareAscNF(values[i-1], value) != 0 {
			uniques = append(uniques, Unique{value: value, count: 1})
		} else {
			uniques[len(uniques)-1].count++
		}
	}
	nullFreq := float64(nullCount) / float64(len(values))

	var (
		size    = max((len(uniques)+99)/100, 1)
		passed  int64
		buckets []sqltypes.Bucket
	)
	for chunk := range slices.Chunk(uniques, size) {
		for _, unique := range chunk {
			passed += unique.count
		}

		var bucket sqltypes.Bucket
		bucket.Begin = chunk[0].value
		bucket.End = chunk[len(chunk)-1].value
		bucket.Freq = float64(passed) / float64(int64(len(values))-nullCount)
		bucket.Dist = int64(len(chunk))
		buckets = append(buckets, bucket)
	}

	return nullFreq, elementsCountPerRow, buckets
}

func (table *Table) GetTableStats() (*sqltypes.TableStats, error) {
	key := table.makeTableStatsKey()
	data, found, err := table.Base.kv.Get(key)
	if err != nil {
		return nil, fmt.Errorf("failed to read key %#v: %w", string(key), err)
	} else if !found {
		return nil, fmt.Errorf("failed to read key %#v: key not found", string(key))
	}
	var stats sqltypes.TableStats
	err = sonic.Unmarshal(data, &stats)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal: %w", err)
	}
	return &stats, nil
}

func (table *Table) GetColumnStats(colKey string) (*sqltypes.ColumnStats, error) {
	key := table.makeColumnStatsKey(colKey)
	data, found, err := table.Base.kv.Get(key)
	if err != nil {
		return nil, fmt.Errorf("failed to read key %#v: %w", string(key), err)
	} else if !found {
		return nil, fmt.Errorf("key %#v not found", string(key))
	}
	var stats sqltypes.ColumnStats
	err = sonic.Unmarshal(data, &stats)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal: %w", err)
	}

	if col := table.ColumnsByKey[colKey]; col != nil {
		switch col.Kind {
		case sqltypes.KindInt:
			for i, bucket := range stats.Buckets {
				if n, ok := bucket.Begin.(float64); ok {
					stats.Buckets[i].Begin = int64(n)
				}
				if n, ok := bucket.End.(float64); ok {
					stats.Buckets[i].End = int64(n)
				}
			}
		case sqltypes.KindTime:
			for i, bucket := range stats.Buckets {
				if s, ok := bucket.Begin.(string); ok {
					stats.Buckets[i].Begin, _ = time.Parse(time.RFC3339, s)
				}
				if s, ok := bucket.End.(string); ok {
					stats.Buckets[i].End, _ = time.Parse(time.RFC3339, s)
				}
			}
		}
	}

	return &stats, nil
}
