package basemanager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestIndexBuildAndExplicitTxnReservations(t *testing.T) {
	meta := new(BaseMeta)
	base := &Base{meta: meta}
	otherHandle := &Base{meta: meta}

	require.NoError(t, meta.reserveIndexBuild())
	require.NoError(t, meta.reserveIndexBuild())
	_, err := otherHandle.ReserveExplicitTxn()
	require.ErrorIs(t, err, ErrIndexBuildInProgress)
	meta.releaseIndexBuild()
	_, err = base.ReserveExplicitTxn()
	require.ErrorIs(t, err, ErrIndexBuildInProgress)

	otherBase := &Base{meta: new(BaseMeta)}
	releaseOther, err := otherBase.ReserveExplicitTxn()
	require.NoError(t, err)
	defer releaseOther()

	meta.releaseIndexBuild()
	releaseFirst, err := base.ReserveExplicitTxn()
	require.NoError(t, err)
	releaseSecond, err := otherHandle.ReserveExplicitTxn()
	require.NoError(t, err)
	require.ErrorIs(t, meta.reserveIndexBuild(), ErrExplicitTxnInProgress)
	releaseFirst()
	require.ErrorIs(t, meta.reserveIndexBuild(), ErrExplicitTxnInProgress)
	releaseSecond()
	require.NoError(t, meta.reserveIndexBuild())
	meta.releaseIndexBuild()
}

func TestIndexReplayIncludesOnlyCommittedReplaceSegments(t *testing.T) {
	testIndexReplayIncludesOnlyCommittedSegments(t, "replace_replay", true)
}

func TestIndexReplayIncludesOnlyCommittedInsertSegments(t *testing.T) {
	testIndexReplayIncludesOnlyCommittedSegments(t, "insert_replay", false)
}

func testIndexReplayIncludesOnlyCommittedSegments(t *testing.T, name string, replace bool) {
	t.Helper()
	baseID := uuid.NewString()
	defer kv.Drop(baseID)
	base, err := GetBase(baseID, true)
	require.NoError(t, err)
	defer base.Close()

	columns := []*sqltypes.Column{
		{Name: "phase", Type: "text"}, {Name: "first_key", Type: "text"}, {Name: "second_key", Type: "text"},
	}
	var payloadColumns []string
	for i := range 48 {
		name := fmt.Sprintf("payload_%d", i)
		columns = append(columns, &sqltypes.Column{Name: name, Type: "text"})
		payloadColumns = append(payloadColumns, name)
	}
	table := mustCreateTableWithColumns(t, base, name, columns)
	ctx := t.Context()
	for _, name := range []string{"first_key", "second_key"} {
		require.NoError(t, table.CreateIndex(ctx, true, []string{name}))
	}
	table, err = base.GetTableByID(table.Id, true, nil)
	require.NoError(t, err)
	const initialPK = uint64(1 << 53)
	require.NoError(t, table.UpdatePrimaryKeySequence(initialPK))
	table, err = base.GetTableByID(table.Id, true, nil)
	require.NoError(t, err)
	phase := table.ColumnsByName["phase"]
	firstKey, secondKey := table.ColumnsByName["first_key"].Key, table.ColumnsByName["second_key"].Key
	seededPKs, err := table.Insert(ctx, []sqltypes.Row{
		{phase.Key: "seed-a", firstKey: "a", secondKey: "x"},
		{phase.Key: "seed-b", firstKey: "b", secondKey: "y"},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{initialPK + 1, initialPK + 2}, seededPKs)

	dmlLog := base.GetDMLLog(table.Id)
	index, rtx, err := table.prepareBuildIndex(dmlLog, false, "", phase)
	require.NoError(t, err)
	defer rtx.Close()
	defer base.releaseIndex("", index.Id)
	require.NoError(t, table.buildIndex(ctx, index, rtx))

	committed := sqltypes.Row{phase.Key: "committed", firstKey: "c", secondKey: "z"}
	pending := sqltypes.Row{phase.Key: "pending", firstKey: "d", secondKey: "w"}
	payload := strings.Repeat("x", 98_000)
	for _, name := range payloadColumns {
		key := table.ColumnsByName[name].Key
		committed[key], pending[key] = payload, payload
	}
	// Staging the second row rotates the first segment, but the third row prevents a final commit.
	rows := []sqltypes.Row{committed, pending, {phase.Key: "conflict", firstKey: "a", secondKey: "y"}}
	write := table.Replace
	if !replace {
		// Exercise the automatic flush rather than the explicit final flush.
		rows = append(rows, make([]sqltypes.Row, batchSize-len(rows))...)
		write = table.Insert
	}
	dmlLog.RLock()
	pks, err := write(ctx, rows, nil)
	dmlLog.RUnlock()
	require.ErrorIs(t, err, ErrIndexEntryDuplicated)
	require.Equal(t, []uint64{initialPK + 3}, pks)
	count, err := table.RowCount()
	require.NoError(t, err)
	require.EqualValues(t, 3, count)
	require.NoError(t, table.finishBuildIndex(ctx, index, dmlLog))

	read, err := base.NewReadTx()
	require.NoError(t, err)
	defer read.Close()
	items := index.Scan(nil, false, read)
	entries := make(map[any]uint64)
	for item := range items.Range() {
		value := item.Value[phase.Key]
		require.NotContains(t, entries, value)
		entries[value] = item.Key
	}
	require.NoError(t, items.Error())
	require.Equal(t, map[any]uint64{"seed-a": seededPKs[0], "seed-b": seededPKs[1], "committed": pks[0]}, entries)
}

func TestIndexReplayIncludesOnlyCommittedUpdateSegments(t *testing.T) {
	for _, tc := range []struct {
		name      string
		autoFlush bool
		errPrefix string
	}{
		{name: "final_flush_failure", errPrefix: "failed to commit rows:"},
		{name: "automatic_flush_failure", autoFlush: true, errPrefix: "failed to write rows:"},
		{name: "two_committed_segments", autoFlush: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseID := uuid.NewString()
			defer kv.Drop(baseID)
			base, err := GetBase(baseID, true)
			require.NoError(t, err)
			defer base.Close()

			columns := []*sqltypes.Column{{Name: "phase", Type: "text"}, {Name: "guard", Type: "text"}}
			for i := range 48 {
				columns = append(columns, &sqltypes.Column{Name: fmt.Sprintf("payload_%d", i), Type: "text"})
			}
			table := mustCreateTableWithColumns(t, base, "update_replay", columns)
			ctx := t.Context()
			require.NoError(t, table.CreateIndex(ctx, true, []string{"guard"}))
			require.NoError(t, table.UpdatePrimaryKeySequence(1<<53))
			table, err = base.GetTableByID(table.Id, true, nil)
			require.NoError(t, err)
			phase, guard := table.ColumnsByName["phase"], table.ColumnsByName["guard"]
			activeIndexes := table.GetIndexes(IndexMatchExact, guard.Key)
			require.Len(t, activeIndexes, 1)

			var seeds []sqltypes.Row
			var updates []UpdatedRow
			payload := strings.Repeat("x", 98_000)
			// The first two rows fill about 4.7 MB. The third rotates the segment,
			// but the small fourth row fits in the segment with the third.
			for i, count := range []int{24, 24, 48, 0} {
				seeds = append(seeds, sqltypes.Row{phase.Key: fmt.Sprintf("old-%d", i), guard.Key: fmt.Sprintf("old-key-%d", i)})
				values := sqltypes.Row{phase.Key: fmt.Sprintf("new-%d", i), guard.Key: fmt.Sprintf("new-key-%d", i)}
				for j := range count {
					column := table.ColumnsByName[fmt.Sprintf("payload_%d", j)]
					values[column.Key] = payload
				}
				updates = append(updates, UpdatedRow{UpdatedValues: values})
			}
			pks, err := table.Insert(ctx, seeds, nil)
			require.NoError(t, err)
			const firstPK uint64 = 1<<53 + 1
			require.Equal(t, []uint64{firstPK, firstPK + 1, firstPK + 2, firstPK + 3}, pks)
			for i, pk := range pks {
				updates[i].PKey = pk
			}

			dmlLog := base.GetDMLLog(table.Id)
			index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", phase)
			require.NoError(t, err)
			defer rtx.Close()
			defer base.releaseIndex("", index.Id)
			require.NoError(t, table.buildIndex(ctx, index, rtx))

			segmentSizes := []int{2, 2}
			if tc.errPrefix != "" {
				updates[3].UpdatedValues[guard.Key] = updates[0].UpdatedValues[guard.Key]
				segmentSizes = segmentSizes[:1]
			}
			if tc.autoFlush {
				updates = append(updates, make([]UpdatedRow, batchSize-len(updates))...)
			}
			dmlLog.RLock()
			err = table.Update(ctx, updates, nil)
			dmlLog.RUnlock()
			if tc.errPrefix == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrIndexEntryDuplicated)
				require.True(t, strings.HasPrefix(err.Error(), tc.errPrefix), "unexpected error: %v", err)
			}

			ops := dmlLog.taskById[index.Id].ops.items
			require.Len(t, ops, len(segmentSizes))
			committed := 0
			for i, size := range segmentSizes {
				op := ops[i]
				require.Equal(t, opTypeUpdate, op.OpType)
				require.Len(t, op.Items, size)
				require.Len(t, op.NewItems, size)
				for j := range size {
					require.Equal(t, pks[committed], indexRowPK(op.Items[j]))
					require.Equal(t, pks[committed], indexRowPK(op.NewItems[j]))
					require.Equal(t, seeds[committed][phase.Key], op.Items[j].Get(phase.Key))
					require.Equal(t, updates[committed].UpdatedValues[phase.Key], op.NewItems[j].Get(phase.Key))
					committed++
				}
			}
			require.NoError(t, table.finishBuildIndex(ctx, index, dmlLog))

			read, err := base.NewReadTx()
			require.NoError(t, err)
			defer read.Close()
			rowMeta := table.NewKVRowMeta(nil, nil)
			want := map[string]map[any]uint64{phase.Key: {}, guard.Key: {}}
			for i, pk := range pks {
				expected := seeds[i]
				if i < committed {
					expected = updates[i].UpdatedValues
				}
				row, found, err := table.ReadRow(pk, rowMeta, read)
				require.NoError(t, err)
				require.True(t, found)
				for key, entries := range want {
					require.Equal(t, expected[key], row.Get(key))
					entries[expected[key]] = pk
				}
			}
			for _, idx := range []*Index{activeIndexes[0], index} {
				key := idx.ColumnKeys[0]
				items := idx.Scan(nil, false, read)
				entries := make(map[any]uint64)
				for item := range items.Range() {
					value := item.Value[key]
					require.NotContains(t, entries, value)
					entries[value] = item.Key
				}
				require.NoError(t, items.Error())
				require.Equal(t, want[key], entries)
			}
		})
	}
}

func TestRowsOperations(t *testing.T) {
	baseID := uuid.NewString()
	defer kv.Drop(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Errorf("failed to create base: %v", err)
	}
	defer base.Close()

	tableId, err := prepareTable(base, "Table1")
	if err != nil {
		t.Errorf("failed to create table: %v", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	ctx := context.Background()
	err = table.CreateIndex(ctx, false, []string{"text"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"text", "int64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"float64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"float64", "bool"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	insertedRows := buildTestInsertRows(table.ColumnsByName, 0)

	pks, err := table.Insert(ctx, insertedRows, nil)
	if err != nil {
		t.Errorf("failed to insert rows: %v", err)
	}

	if err := checkIndexExists(table, insertedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
	}

	updatedRows := buildTestUpdateRows(table.ColumnsByName, insertedRows, pks)
	err = table.Update(ctx, updatedRows, nil)
	if err != nil {
		t.Errorf("failed to update rows: %v", err)
	}

	var checkedRows []sqltypes.Row
	for _, updateRow := range updatedRows {
		checkedRows = append(checkedRows, updateRow.UpdatedValues)
	}

	if err := checkIndexExists(table, checkedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
	}

	deletedPKs := pks[:2]
	err = table.Delete(ctx, deletedPKs, nil)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	if err := checkIndexNotExists(table, checkedRows[:2]); err != nil {
		t.Errorf("failed to check index: %v", err)
	}

	replacedRows := buildTestReplaceRows(table.ColumnsByName, 0)
	pks, err = table.Replace(ctx, replacedRows, nil)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	if err := checkIndexExists(table, replacedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
	}
}

func TestRowsOperationsWithUniqueIndex(t *testing.T) {
	baseID := uuid.NewString()
	defer kv.Drop(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Errorf("failed to create base: %v", err)
	}
	defer base.Close()

	tableId, err := prepareTable(base, "Table1")
	if err != nil {
		t.Errorf("failed to create table: %v", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	ctx := context.Background()
	err = table.CreateIndex(ctx, true, []string{"text"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, true, []string{"text", "int64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, true, []string{"float64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, true, []string{"float64", "bool"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	insertedRows := buildTestInsertRows(table.ColumnsByName, 0)

	pks, err := table.Insert(ctx, insertedRows, nil)
	if err != nil {
		t.Errorf("failed to insert rows: %v", err)
	}

	if err := checkIndexExists(table, insertedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
		return
	}

	_, err = table.Insert(ctx, insertedRows, nil)
	if !errors.Is(err, ErrIndexEntryDuplicated) {
		t.Errorf("insert duplicated rows")
	}

	updatedRows := buildTestUpdateRows(table.ColumnsByName, insertedRows, pks)
	err = table.Update(ctx, updatedRows, nil)
	if err != nil {
		t.Errorf("failed to update rows: %v", err)
	}

	var checkedRows []sqltypes.Row
	for _, updateRow := range updatedRows {
		checkedRows = append(checkedRows, updateRow.UpdatedValues)
	}

	if err := checkIndexExists(table, checkedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
		return
	}

	dupUpdatedRows := buildTestUpdateUniqueRows(table.ColumnsByName)
	for _, updatedRow := range dupUpdatedRows {
		err = table.Update(ctx, []UpdatedRow{updatedRow}, nil)
		if !errors.Is(err, ErrIndexEntryDuplicated) {
			t.Errorf("update duplicated rows: %v", err)
		}
	}

	deletedPKs := pks[:2]
	err = table.Delete(ctx, deletedPKs, nil)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	if err := checkIndexNotExists(table, checkedRows[:2]); err != nil {
		t.Errorf("failed to check index: %v", err)
		return
	}

	replacedRows := buildTestReplaceRows(table.ColumnsByName, 0)
	pks, err = table.Replace(ctx, replacedRows, nil)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	if err := checkIndexExists(table, replacedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
		return
	}

	replacedRows = buildTestReplaceRows(table.ColumnsByName, 0)
	pks, err = table.Replace(ctx, replacedRows, nil)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	if err := checkIndexExists(table, replacedRows, pks); err != nil {
		t.Errorf("failed to check index: %v", err)
		return
	}
}

func TestConcurrentRowsOperations(t *testing.T) {
	baseID := uuid.NewString()
	defer kv.Drop(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Errorf("failed to create base: %v", err)
	}
	defer base.Close()

	tableId, err := prepareTable(base, "Table1")
	if err != nil {
		t.Errorf("failed to create table: %v", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	ctx := context.Background()
	err = table.CreateIndex(ctx, false, []string{"text"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"text", "int64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"float64"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}
	err = table.CreateIndex(ctx, false, []string{"float64", "bool"})
	if err != nil {
		t.Errorf("failed to create index: %v", err)
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
	}

	rows, pks, err := testInsertRows(table)
	if err != nil {
		t.Errorf("failed to insert rows: %v", err)
	}

	rows, pks, err = testUpdateRows(table, rows, pks)
	if err != nil {
		t.Errorf("failed to update rows: %v", err)
	}

	err = testDeleteRows(table, rows, pks)
	if err != nil {
		t.Errorf("failed to delete rows: %v", err)
	}

	_, _, err = testReplaceRows(table)
	if err != nil {
		t.Errorf("failed to replace rows: %v", err)
	}
}

type ResultRow struct {
	rows []sqltypes.Row
	pks  []uint64
	err  error
}

func testInsertRows(table *Table) ([]sqltypes.Row, []uint64, error) {
	ctx := context.Background()
	var wg sync.WaitGroup

	ch := make(chan *ResultRow, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			insertedRows := buildTestInsertRows(table.ColumnsByName, i)
			pks, err := table.Insert(ctx, insertedRows, nil)
			ch <- &ResultRow{rows: insertedRows, pks: pks, err: err}
			wg.Done()
		}()
	}
	wg.Wait()

	rows := make([]sqltypes.Row, 0, 40)
	pks := make([]uint64, 0, 40)
	close(ch)
	for result := range ch {
		if result.err != nil {
			return nil, nil, fmt.Errorf("failed to insert row: %w", result.err)
		}

		rows = append(rows, result.rows...)
		pks = append(pks, result.pks...)
	}

	if err := checkIndexExists(table, rows, pks); err != nil {
		return nil, nil, fmt.Errorf("failed to check index: %w", err)
	}

	return rows, pks, nil
}

func testUpdateRows(table *Table, insertedRows []sqltypes.Row, insertedPKs []uint64) ([]sqltypes.Row, []uint64, error) {
	ctx := context.Background()
	var wg sync.WaitGroup

	ch := make(chan *ResultRow, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			updatedPKs := insertedPKs[i*4 : (i+1)*4]
			updatedRows := buildTestUpdateRows(table.ColumnsByName, insertedRows[i*4:(i+1)*4], updatedPKs)
			err := table.Update(ctx, updatedRows, nil)
			var checkedRows []sqltypes.Row
			for _, updateRow := range updatedRows {
				checkedRows = append(checkedRows, updateRow.UpdatedValues)
			}
			ch <- &ResultRow{rows: checkedRows, pks: updatedPKs, err: err}
			wg.Done()
		}()
	}
	wg.Wait()

	rows := make([]sqltypes.Row, 0, 40)
	pks := make([]uint64, 0, 40)
	close(ch)
	for result := range ch {
		if result.err != nil {
			return nil, nil, fmt.Errorf("failed to update row: %w", result.err)
		}

		rows = append(rows, result.rows...)
		pks = append(pks, result.pks...)
	}

	if err := checkIndexExists(table, rows, pks); err != nil {
		return nil, nil, fmt.Errorf("failed to check index: %w", err)
	}

	return rows, pks, nil
}

func testDeleteRows(table *Table, rows []sqltypes.Row, pks []uint64) error {
	ctx := context.Background()
	var wg sync.WaitGroup

	ch := make(chan *ResultRow, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			deletedRows := rows[i*4 : i*4+2]
			deletedPKs := pks[i*4 : i*4+2]
			err := table.Delete(ctx, deletedPKs, nil)
			ch <- &ResultRow{rows: deletedRows, pks: deletedPKs, err: err}
			wg.Done()
		}()
	}
	wg.Wait()

	deletedRows := make([]sqltypes.Row, 0, 40)
	close(ch)
	for result := range ch {
		if result.err != nil {
			return fmt.Errorf("failed to delete row: %w", result.err)
		}

		deletedRows = append(deletedRows, result.rows...)
	}

	if err := checkIndexNotExists(table, deletedRows); err != nil {
		return fmt.Errorf("failed to check index: %w", err)
	}

	return nil
}

func testReplaceRows(table *Table) ([]sqltypes.Row, []uint64, error) {
	ctx := context.Background()
	var wg sync.WaitGroup

	ch := make(chan *ResultRow, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			replacedRows := buildTestReplaceRows(table.ColumnsByName, i)
			pks, err := table.Replace(ctx, replacedRows, nil)
			ch <- &ResultRow{rows: replacedRows, pks: pks, err: err}
			wg.Done()
		}()
	}
	wg.Wait()

	rows := make([]sqltypes.Row, 0, 40)
	pks := make([]uint64, 0, 40)
	close(ch)
	for result := range ch {
		if result.err != nil {
			return nil, nil, fmt.Errorf("failed to insert row: %w", result.err)
		}

		rows = append(rows, result.rows...)
		pks = append(pks, result.pks...)
	}

	if err := checkIndexExists(table, rows, pks); err != nil {
		return nil, nil, fmt.Errorf("failed to check index: %w", err)
	}

	return rows, pks, nil
}

func prepareTable(base *Base, tableName string) (string, error) {
	tableId, err := base.CreateTable(tableName)
	if err != nil {
		return "", fmt.Errorf("failed to create table: %w", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		return "", fmt.Errorf("failed to get table: %w", err)
	}

	for _, column := range columns {
		columnData := map[string]any{}
		if column.Type == "list" {
			switch column.Name {
			case "list_text":
				columnData["list_type"] = "text"
			case "list_float":
				columnData["list_type"] = "float64"
			case "list_int":
				columnData["list_type"] = "int64"
			case "list_time":
				columnData["list_type"] = "datetime"
			case "list_bool":
				columnData["list_type"] = "bool"
			}
		}
		_, err := table.CreateColumn(column.Name, column.Type, columnData)
		if err != nil {
			return "", fmt.Errorf("failed to create column %s: %w", column.Name, err)
		}
	}

	return tableId, nil
}

func checkIndexExists(table *Table, rows []sqltypes.Row, wantedPKs []uint64) error {
	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	for _, index := range table.Indexes {
		if index.ColumnKeys[0] == "_pk" {
			continue
		}
		itemsByPK := make(map[uint64]*IndexItem)

		for _, row := range rows {
			var startValues []any
			for _, columnKey := range index.ColumnKeys {
				value := row[columnKey]
				startValues = append(startValues, value)
			}
			it := index.Scan(startValues, false, wtx)
			for item := range it.Range() {
				if index.compareValues(item, startValues) != 0 {
					break
				}
				itemsByPK[item.Key] = item
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index %s: %w", index.Id, it.Error())
			}
		}

		if len(itemsByPK) != len(wantedPKs) {
			return fmt.Errorf("want %d primary keys, but got %d", len(wantedPKs), len(itemsByPK))
		}

		for _, pk := range wantedPKs {
			if _, ok := itemsByPK[pk]; !ok {
				return fmt.Errorf("primary key %d is not found in index", pk)
			}
		}
	}

	return nil
}

func checkIndexNotExists(table *Table, rows []sqltypes.Row) error {
	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	for _, index := range table.Indexes {
		if index.ColumnKeys[0] == "_pk" {
			continue
		}
		itemsByPK := make(map[uint64]*IndexItem)

		for _, row := range rows {
			var startValues []any
			for _, columnKey := range index.ColumnKeys {
				value := row[columnKey]
				startValues = append(startValues, value)
			}
			it := index.Scan(startValues, false, wtx)
			for item := range it.Range() {
				if index.compareValues(item, startValues) != 0 {
					break
				}
				itemsByPK[item.Key] = item
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index %s: %w", index.Id, it.Error())
			}
		}

		if len(itemsByPK) != 0 {
			return fmt.Errorf("index exists: %v", itemsByPK)
		}
	}

	return nil
}

func buildTestInsertRows(columnsByName map[string]*sqltypes.Column, n int) []sqltypes.Row {
	rows := make([]sqltypes.Row, 4)

	for i := range rows {
		row := make(sqltypes.Row)
		row[columnsByName["text"].Key] = fmt.Sprintf("test data %d", i+n*4)
		row[columnsByName["float64"].Key] = float64(i + n*4)
		row[columnsByName["bool"].Key] = ((i+n*4)/2 == 0)
		row[columnsByName["datetime"].Key] = time.Now().Add(time.Duration(i+n*4) * time.Minute)
		row[columnsByName["int64"].Key] = int64(i + n*4)
		rows[i] = row
	}

	return rows
}

func buildTestUpdateRows(columnsByName map[string]*sqltypes.Column, rows []sqltypes.Row, pks []uint64) []UpdatedRow {
	updateRows := make([]UpdatedRow, 0, len(rows))

	for i, pk := range pks {
		updateRow := UpdatedRow{PKey: pk}
		row := make(sqltypes.Row)
		for k, v := range rows[i] {
			row[k] = v
		}
		row[columnsByName["text"].Key] = fmt.Sprintf("test update data %d", i)
		row[columnsByName["float64"].Key] = float64(i + 40)
		row[columnsByName["bool"].Key] = (i/2 != 0)
		row[columnsByName["datetime"].Key] = time.Now().Add(time.Duration(i) * time.Hour)
		row[columnsByName["int64"].Key] = int64(i + 100)
		updateRow.UpdatedValues = row
		updateRows = append(updateRows, updateRow)
	}

	return updateRows
}

func buildTestUpdateUniqueRows(columnsByName map[string]*sqltypes.Column) []UpdatedRow {
	updatedRows := make([]UpdatedRow, 0, 4)

	updatedRow := UpdatedRow{PKey: 1}
	row := make(sqltypes.Row)
	row[columnsByName["text"].Key] = fmt.Sprintf("test update data %d", 1)
	updatedRow.UpdatedValues = row
	updatedRows = append(updatedRows, updatedRow)

	updatedRow = UpdatedRow{PKey: 2}
	row = make(sqltypes.Row)
	row[columnsByName["text"].Key] = fmt.Sprintf("test update data %d", 2)
	row[columnsByName["int64"].Key] = int64(2 + 100)
	updatedRow.UpdatedValues = row
	updatedRows = append(updatedRows, updatedRow)

	updatedRow = UpdatedRow{PKey: 3}
	row = make(sqltypes.Row)
	row[columnsByName["float64"].Key] = float64(43)
	updatedRow.UpdatedValues = row
	updatedRows = append(updatedRows, updatedRow)

	updatedRow = UpdatedRow{PKey: 4}
	row = make(sqltypes.Row)
	row[columnsByName["float64"].Key] = float64(40)
	row[columnsByName["bool"].Key] = false
	updatedRow.UpdatedValues = row
	updatedRows = append(updatedRows, updatedRow)

	return updatedRows
}

func buildTestReplaceRows(columnsByName map[string]*sqltypes.Column, n int) []sqltypes.Row {
	rows := make([]sqltypes.Row, 4)

	for i := range rows {
		row := make(sqltypes.Row)
		row[columnsByName["text"].Key] = fmt.Sprintf("test replace data %d", i+n)
		row[columnsByName["float64"].Key] = float64(i + n)
		row[columnsByName["bool"].Key] = ((i+n)/2 == 0)
		row[columnsByName["datetime"].Key] = time.Now().Add(time.Duration(i+n) * time.Minute)
		row[columnsByName["int64"].Key] = int64(i + n)
		rows[i] = row
	}

	return rows
}
