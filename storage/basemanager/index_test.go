package basemanager

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/google/uuid"
)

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

func TestExplicitTxnIndexBuild(t *testing.T) {
	t.Run("rollback is not indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		wtx, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "dup"}}, wtx); err != nil {
			wtx.Close()
			t.Fatal(err)
		}
		wtx.Close()

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "dup"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "dup"}}, pks); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failed commit is not indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "old"}}, nil)
		if err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		txA, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer txA.Close()
		txB, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer txB.Close()
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "a"},
		}}, txA); err != nil {
			t.Fatal(err)
		}
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "b"},
		}}, txB); err != nil {
			t.Fatal(err)
		}
		if err := txA.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := txB.Commit(); !kv.IsTxConflict(err) {
			t.Fatalf("second commit err = %v, want conflict", err)
		}

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "a"}}, pks); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexNotExists(table, []sqltypes.Row{{col.Key: "b"}, {col.Key: "old"}}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("commit after index snapshot is indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		wtx, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer wtx.Close()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "late"}}, wtx)
		if err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		if err := wtx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "late"}}, pks); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("ops recorded out of commit order", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		fillers := make([]sqltypes.Row, batchSize-1)
		for i := range fillers {
			fillers[i] = sqltypes.Row{col.Key: fmt.Sprintf("f%d", i)}
		}
		fillerPKs, err := table.Insert(ctx, fillers, nil)
		if err != nil {
			t.Fatal(err)
		}
		wtx, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, wtx)
		if err != nil {
			wtx.Close()
			t.Fatal(err)
		}
		if err := wtx.Commit(); err != nil {
			wtx.Close()
			t.Fatal(err)
		}
		wtx.Close()
		if err := table.DeleteRows(ctx, []DeletedRow{{PKey: pks[0]}}, nil); err != nil {
			t.Fatal(err)
		}
		ops := dmlLog.taskById[index.Id].ops.items
		if len(ops) < 2 {
			t.Fatalf("ops = %d, want at least 2", len(ops))
		}
		// Simulate a writer recording between another transaction's commit and its Record.
		ops[len(ops)-2], ops[len(ops)-1] = ops[len(ops)-1], ops[len(ops)-2]

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexNotExists(table, []sqltypes.Row{{col.Key: "x"}}); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexExists(table, fillers, fillerPKs); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("unknown commit result is indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		inner, err := base.kv.NewWTX()
		if err != nil {
			t.Fatal(err)
		}
		wtx := &explicitWTX{WTX: &commitUnknownWTX{WTX: inner}}
		defer wtx.Close()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, wtx)
		if err != nil {
			t.Fatal(err)
		}
		if err := wtx.Commit(); !errors.Is(err, errCommitUnknown) {
			t.Fatalf("commit err = %v, want unknown commit result", err)
		}

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "x"}}, pks); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("renewed scan and replay index a row once", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		wtx, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer wtx.Close()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "late"}}, wtx)
		if err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()
		if err := wtx.Commit(); err != nil {
			t.Fatal(err)
		}

		scanTx, err := base.NewReadTx()
		if err != nil {
			t.Fatal(err)
		}
		defer scanTx.Close()
		if err := table.buildIndex(ctx, index, scanTx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "late"}}, pks); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("repeated updates of one row", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "a"}}, nil)
		if err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		tx1, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer tx1.Close()
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "b"},
		}}, tx1); err != nil {
			t.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatal(err)
		}
		tx2, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer tx2.Close()
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "a"},
		}}, tx2); err != nil {
			t.Fatal(err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatal(err)
		}

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "a"}}, pks); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexNotExists(table, []sqltypes.Row{{col.Key: "b"}}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("duplicates written during the build fail it", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, nil); err != nil {
			t.Fatal(err)
		}
		wtx, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer wtx.Close()
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, wtx); err != nil {
			t.Fatal(err)
		}
		if err := wtx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); !errors.Is(err, ErrIndexEntryDuplicated) {
			t.Fatalf("finish err = %v, want duplicated index entry", err)
		}
		reloaded, err := base.GetTableByID(table.Id, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		if reloaded.Indexes[index.Id] != nil {
			t.Fatal("index was published")
		}
	})

	t.Run("stale failed commit does not fail the build", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "old"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		txB, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer txB.Close()
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "b"},
		}}, txB); err != nil {
			t.Fatal(err)
		}
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          pks[0],
			UpdatedValues: sqltypes.Row{col.Key: "new"},
		}}, nil); err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()
		if err := txB.Commit(); !kv.IsTxConflict(err) {
			t.Fatalf("commit err = %v, want conflict", err)
		}

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "new"}}, pks); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexNotExists(table, []sqltypes.Row{{col.Key: "b"}, {col.Key: "old"}}); err != nil {
			t.Fatal(err)
		}
	})

	const exactPK uint64 = 1 << 53
	for _, tc := range []struct {
		name          string
		oldPK, latePK uint64
		deleteLate    bool
	}{
		{
			name:   "duplicate index values with colliding float64 primary keys fail the build",
			oldPK:  exactPK,
			latePK: exactPK + 1,
		},
		{
			name:   "duplicate index values with an exact late primary key fail the build",
			oldPK:  exactPK + 1,
			latePK: exactPK,
		},
		{
			name:   "duplicate index values without the rounded primary key fail the build",
			oldPK:  exactPK + 3,
			latePK: exactPK + 5,
		},
		{
			name:       "deleting the late colliding row preserves the old index entry",
			oldPK:      exactPK,
			latePK:     exactPK + 1,
			deleteLate: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseID := uuid.NewString()
			defer kv.Drop(baseID)
			base, table, col := mustUncompressedTextTable(t, baseID)
			defer base.Close()

			ctx := context.Background()
			if err := table.InsertRowsWithPK(ctx, []uint64{tc.oldPK}, []sqltypes.Row{{col.Key: "x"}}, nil); err != nil {
				t.Fatal(err)
			}

			dmlLog := base.GetDMLLog(table.Id)
			index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
			if err != nil {
				t.Fatal(err)
			}
			defer table.Base.releaseIndex("", index.Id)
			defer rtx.Close()
			if err := table.buildIndex(ctx, index, rtx); err != nil {
				t.Fatal(err)
			}

			if err := table.InsertRowsWithPK(ctx, []uint64{tc.latePK}, []sqltypes.Row{{col.Key: "x"}}, nil); err != nil {
				t.Fatal(err)
			}
			if tc.deleteLate {
				if err := table.Delete(ctx, []uint64{tc.latePK}, nil); err != nil {
					t.Fatal(err)
				}
			}

			finishErr := table.finishBuildIndex(ctx, index, dmlLog)
			if tc.deleteLate {
				if finishErr != nil {
					t.Fatal(finishErr)
				}
				table = mustIndexPublished(t, base, table.Id, index.Id)
				rows := []sqltypes.Row{{col.Key: "x"}}
				if err := checkIndexExists(table, rows, []uint64{tc.oldPK}); err != nil {
					t.Fatal(err)
				}
				if _, err := table.Insert(ctx, rows, nil); !errors.Is(err, ErrIndexEntryDuplicated) {
					t.Fatalf("insert err = %v, want duplicated index entry", err)
				}
				return
			}

			reloaded, err := base.GetTableByID(table.Id, true, nil)
			if err != nil {
				t.Fatal(err)
			}
			published := reloaded.Indexes[index.Id] != nil
			if !errors.Is(finishErr, ErrIndexEntryDuplicated) {
				t.Fatalf("finish err = %v, want duplicated index entry (index published: %t)", finishErr, published)
			}
			if published {
				t.Fatal("index was published")
			}
		})
	}

	t.Run("non exact float64 primary key stays unique", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		oldPK := uint64(1) << 53
		if err := table.InsertRowsWithPK(ctx, []uint64{oldPK}, []sqltypes.Row{{col.Key: "old"}}, nil); err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()

		newPK := oldPK + 1
		if err := table.InsertRowsWithPK(ctx, []uint64{newPK}, []sqltypes.Row{{col.Key: "new"}}, nil); err != nil {
			t.Fatal(err)
		}
		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		rows, err := table.ReadRows([]uint64{newPK}, table.rowMeta, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0] == nil || rows[0].Get(col.Key) != "new" {
			t.Fatalf("read pk %d = %v, want text new", newPK, rows)
		}
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "new"}}, nil); !errors.Is(err, ErrIndexEntryDuplicated) {
			t.Fatalf("insert new err = %v, want duplicated index entry", err)
		}
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "old"}}, nil); !errors.Is(err, ErrIndexEntryDuplicated) {
			t.Fatalf("insert old err = %v, want duplicated index entry", err)
		}
		if _, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "fresh"}}, nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failed replace keeps the moved-from row indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, err := GetBase(baseID, true)
		if err != nil {
			t.Fatal(err)
		}
		defer base.Close()

		ctx := context.Background()
		table := mustCreateTableWithColumns(t, base, "ReplaceRows", []*sqltypes.Column{
			{Name: "key", Type: "text"},
			{Name: "text", Type: "text"},
		})
		if err := table.CreateIndex(ctx, true, []string{"key"}); err != nil {
			t.Fatal(err)
		}
		table, err = base.GetTableByID(table.Id, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		keyKey := table.ColumnsByName["key"].Key
		textKey := table.ColumnsByName["text"].Key

		pks, err := table.Insert(ctx, []sqltypes.Row{{keyKey: "k", textKey: "a"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		oldPK := pks[0]

		txB, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer txB.Close()
		if _, err := table.Replace(ctx, []sqltypes.Row{{keyKey: "k", textKey: "b"}}, txB); err != nil {
			t.Fatal(err)
		}
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          oldPK,
			UpdatedValues: sqltypes.Row{keyKey: "k2"},
		}}, nil); err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		textCol := table.ColumnsByName["text"]
		index, rtx, err := table.prepareBuildIndex(dmlLog, true, "", textCol)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()
		if err := txB.Commit(); !kv.IsTxConflict(err) {
			t.Fatalf("commit err = %v, want conflict", err)
		}

		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{keyKey: "k2", textKey: "a"}}, []uint64{oldPK}); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexNotExists(table, []sqltypes.Row{{keyKey: "k", textKey: "b"}}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failed insert with a colliding primary key keeps the old row indexed", func(t *testing.T) {
		baseID := uuid.NewString()
		defer kv.Drop(baseID)
		base, table, col := mustUncompressedTextTable(t, baseID)
		defer base.Close()

		ctx := context.Background()
		if err := table.InsertRowsWithPK(ctx, []uint64{1 << 53}, []sqltypes.Row{{col.Key: "x"}}, nil); err != nil {
			t.Fatal(err)
		}
		if err := table.InsertRowsWithPK(ctx, []uint64{1}, []sqltypes.Row{{col.Key: "other"}}, nil); err != nil {
			t.Fatal(err)
		}
		if err := table.UpdatePrimaryKeySequence(1 << 53); err != nil {
			t.Fatal(err)
		}
		table, err := base.GetTableByID(table.Id, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		col = table.ColumnsByName["text"]

		txB, err := base.NewExplicitWriteTx()
		if err != nil {
			t.Fatal(err)
		}
		defer txB.Close()
		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          1,
			UpdatedValues: sqltypes.Row{col.Key: "y"},
		}}, txB); err != nil {
			t.Fatal(err)
		}
		pks, err := table.Insert(ctx, []sqltypes.Row{{col.Key: "x"}}, txB)
		if err != nil {
			t.Fatal(err)
		}
		if len(pks) != 1 || pks[0] != (1<<53)+1 {
			t.Fatalf("insert pk = %v, want %d", pks, uint64(1<<53)+1)
		}

		if err := table.Update(ctx, []UpdatedRow{{
			PKey:          1,
			UpdatedValues: sqltypes.Row{col.Key: "z"},
		}}, nil); err != nil {
			t.Fatal(err)
		}

		dmlLog := base.GetDMLLog(table.Id)
		index, rtx, err := table.prepareBuildIndex(dmlLog, false, "", col)
		if err != nil {
			t.Fatal(err)
		}
		defer table.Base.releaseIndex("", index.Id)
		defer rtx.Close()
		if err := table.buildIndex(ctx, index, rtx); err != nil {
			t.Fatal(err)
		}
		if err := txB.Commit(); !kv.IsTxConflict(err) {
			t.Fatalf("commit err = %v, want conflict", err)
		}
		if err := table.finishBuildIndex(ctx, index, dmlLog); err != nil {
			t.Fatal(err)
		}
		table = mustIndexPublished(t, base, table.Id, index.Id)
		if err := checkIndexExists(table, []sqltypes.Row{{col.Key: "x"}}, []uint64{1 << 53}); err != nil {
			t.Fatal(err)
		}
		if err := checkIndexNotExists(table, []sqltypes.Row{{col.Key: "y"}}); err != nil {
			t.Fatal(err)
		}
	})
}

var errCommitUnknown = errors.New("unknown commit result")

type commitUnknownWTX struct {
	kv.WTX
}

func (w *commitUnknownWTX) Commit() error {
	if err := w.WTX.Commit(); err != nil {
		return err
	}
	return errCommitUnknown
}

func mustIndexPublished(t *testing.T, base *Base, tableID, indexID string) *Table {
	t.Helper()
	table, err := base.GetTableByID(tableID, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if table.Indexes[indexID] == nil {
		t.Fatal("index was not published")
	}
	return table
}

func mustUncompressedTextTable(t *testing.T, baseID string) (*Base, *Table, *sqltypes.Column) {
	t.Helper()
	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatal(err)
	}
	table := mustCreateTableWithColumns(t, base, "TextRows", []*sqltypes.Column{
		{Name: "text", Type: "text"},
	})
	col := table.ColumnsByName["text"]
	if col == nil {
		t.Fatal("text column missing")
	}
	return base, table, col
}
