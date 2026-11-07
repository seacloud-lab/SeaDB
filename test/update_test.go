package test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

func TestUpdateReusesLockedRows(t *testing.T) {
	testWriteReusesLockedRows(t, false)
}

func TestDeleteReusesLockedRows(t *testing.T) {
	testWriteReusesLockedRows(t, true)
}

func testWriteReusesLockedRows(t *testing.T, deletion bool) {
	for _, explicitTx := range []bool{false, true} {
		for _, referenceChunk := range []bool{false, true} {
			t.Run(fmt.Sprintf("transaction=%t/referenceChunk=%t", explicitTx, referenceChunk), func(t *testing.T) {
				baseID := uuid.NewString()
				defer kv.Drop(baseID)
				base, err := bm.GetBase(baseID, true)
				if err != nil {
					t.Fatal(err)
				}
				defer base.Close()
				tableID, err := base.CreateTable("LockedUpdates")
				if err != nil {
					t.Fatal(err)
				}
				table, err := base.GetTableByID(tableID, false, nil)
				if err != nil {
					t.Fatal(err)
				}
				for name, kind := range map[string]string{"score": "float64", "referenced": "text", "untouched": "text"} {
					if _, err := table.CreateColumn(name, kind, nil); err != nil {
						t.Fatal(err)
					}
				}
				table, err = base.GetTableByID(tableID, false, nil)
				if err != nil {
					t.Fatal(err)
				}
				scoreKey := table.ColumnsByName["score"].Key
				referencedKey := table.ColumnsByName["referenced"].Key
				untouchedKey := table.ColumnsByName["untouched"].Key
				chunk := strings.Repeat("chunk", bm.ChunkThreshold)
				rows := make([]sqltypes.Row, 105)
				for i := range rows {
					rows[i] = sqltypes.Row{scoreKey: float64(i), referencedKey: chunk, untouchedKey: chunk + "preserved"}
				}
				ctx := context.Background()
				pks, err := table.Insert(ctx, rows, nil)
				if err != nil {
					t.Fatal(err)
				}
				// Supply stale scan candidates, including duplicates and a deleted
				// row. The locked reread must use current WHERE results.
				if err := table.Update(ctx, []bm.UpdatedRow{{PKey: pks[0], UpdatedValues: sqltypes.Row{scoreKey: float64(-1)}}}, nil); err != nil {
					t.Fatal(err)
				}
				if err := table.Delete(ctx, pks[1:2], nil); err != nil {
					t.Fatal(err)
				}
				var tx kv.Txn
				if explicitTx {
					tx, err = base.NewWriteTx()
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Close()
				}
				sql := "update LockedUpdates set score=999 where score>=0"
				if deletion {
					sql = "delete from LockedUpdates where score>=0"
				}
				if referenceChunk {
					sql += " and referenced='" + chunk + "'"
				}
				node, err := parser.Parse(sql)
				if err != nil {
					t.Fatal(err)
				}
				var plan *execute.ExecPlanNode
				if deletion {
					plan, err = optimizer.OptimizeDeleteStmt(ctx, node.(*ast.DeleteStmt), nil, base, "", tx)
				} else {
					plan, err = optimizer.OptimizeUpdateStmt(ctx, node.(*ast.UpdateStmt), nil, base, "", "", tx)
				}
				if err != nil {
					t.Fatal(err)
				}
				meta := table.NewKVRowMeta(nil, nil)
				plan.Op.SetInput(0, utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
					for _, pk := range append(append([]uint64{}, pks...), pks[2]) {
						if !yield(sqltypes.NewKVRow(pk, nil, meta)) {
							break
						}
					}
					return nil
				}))
				it := plan.Op.Output()
				for range it.Range() {
				}
				if err := it.Error(); err != nil {
					t.Fatal(err)
				}
				if tx != nil {
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				}
				readMeta := table.NewKVRowMeta(nil, bm.BuildChunkedColumnIndex(table.Columns))
				for start := 0; start < len(pks); start += 50 {
					got, err := table.ReadRows(pks[start:min(start+50, len(pks))], readMeta, nil)
					if err != nil {
						t.Fatal(err)
					}
					for i, row := range got {
						position := start + i
						if deletion && position != 0 {
							if row != nil {
								t.Fatalf("candidate at position %d was not deleted", position)
							}
							continue
						}
						if position == 1 {
							if row != nil {
								t.Fatal("deleted candidate was recreated")
							}
							continue
						}
						want := float64(999)
						if position == 0 {
							want = -1
						}
						if row == nil || row.Get(scoreKey) != want || row.Get(referencedKey) != chunk || row.Get(untouchedKey) != chunk+"preserved" {
							t.Fatalf("incorrect updated row at position %d: %v", position, row)
						}
					}
				}
			})
		}
	}
}

func TestUpdateDB(t *testing.T) {
	uuid, ok := testdata["update"]
	if !ok {
		t.Fatal("update-base uuid does not existed")
	}
	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		t.Error(err)
	}

	insertStmt(kvBase, t)
	updateStmt(kvBase, t)
	deleteStmt(kvBase, t)
}

func insertStmt(kvBase *bm.Base, t *testing.T) {
	insertTableName := "InsertTable"
	nameCol := "名称" // 0000
	testCases := []struct {
		columnName string
		values     []string
	}{
		{columnName: "text_col", values: []string{"'text1'", "'text2'"}},
		{columnName: "num_col", values: []string{"99.9", "0"}},
		{columnName: "date_col", values: []string{"'2020-03-16'", "'2016-05-18'"}},
		{columnName: "single_col", values: []string{"'stag2'", "'stag1'"}},
		{columnName: "multi_col", values: []string{"('tag1','tag2')", "('tag2','tag3')"}},
		{columnName: "checkBox_col", values: []string{"true"}},
	}

	for i, c := range testCases {
		ctx := context.Background()
		values := make([]string, 0)
		rowsCount := len(c.values)
		for j, v := range c.values {
			value := fmt.Sprintf("('%s',%s,'%s')", c.columnName, v, fmt.Sprintf("%d_%d", i, j))
			values = append(values, value)
		}
		valuesStr := strings.Join(values, ",")
		sql := fmt.Sprintf("insert into %s (%s, %s, _id) values %s", insertTableName, nameCol, c.columnName, valuesStr)
		plan, err := optimizeUpdateDB(ctx, kvBase, sql)
		if err != nil {
			t.Error(err)
			continue
		}
		_, err = execute.Execute(plan)
		if err != nil {
			t.Error(err)
			continue
		}

		sql = fmt.Sprintf("select %s,%s from %s where %s = '%s'", nameCol, c.columnName, insertTableName, nameCol, c.columnName)
		rows, _, err := execOnBase("update", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Error(err)
		}
		if len(rows) != rowsCount {
			t.Fatal(c.columnName, " failed to insert row")
		}
	}

	deleteAllStmt(kvBase, insertTableName, t)
}

func updateStmt(kvBase *bm.Base, t *testing.T) {
	updateTableName := "UpdateTable"
	nameCol := "名称" // 0000
	testCases := []struct {
		columnName string
		value      string
		want       string
		null       string
	}{
		{columnName: "text_col", value: "'text update'", want: `"text update"`, null: ""},
		{columnName: "num_col", value: "99.9", want: "99.9", null: ""},
		{columnName: "date_col", value: "'2020-03-16'", want: `"2020-03-16T00:00:00Z"`, null: ""},
		{columnName: "single_col", value: "'stag2'", want: `"stag2"`, null: ""},
		{columnName: "multi_col", value: "('tag1','tag2')", want: `["tag1","tag2"]`, null: ""},
		{columnName: "checkBox_col", value: "false", want: "false", null: ""},
	}

	sql := fmt.Sprintf("select * from %s", updateTableName)
	rows, _, err := execOnBase("update", sql, nil, optimizer.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	rowsCount := len(rows)
	if rowsCount == 0 {
		t.Fatal("UpdateTable not enough rows")
	}

	for _, c := range testCases {
		sql := fmt.Sprintf("update %s set %s='%s', %s=%s", updateTableName, nameCol, c.columnName, c.columnName, c.value)
		err := updateRow(kvBase, sql)
		if err != nil {
			t.Fatal("failed to update:", err)
		}
		sql = fmt.Sprintf("select %s from %s where %s='%s'", c.columnName, updateTableName, nameCol, c.columnName)
		flags := optimizer.Flags{ConvertKeys: true}
		rows, _, err := execOnBase("update", sql, nil, flags)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != rowsCount {
			t.Fatal(c.columnName, " failed update rows")
		}
		for _, row := range rows {
			if string(row[c.columnName]) != c.want {
				msg := fmt.Sprintf("want %s but got %s", c.want, string(row[c.columnName]))
				t.Fatal(c.columnName, " failed update rows:", msg)
			}
		}

		// check set null
		sql = fmt.Sprintf("update %s set %s=%s where %s is not null", updateTableName, c.columnName, "null", c.columnName)
		err = updateRow(kvBase, sql)
		if err != nil {
			t.Fatal("failed update null:", err)
		}
		sql = fmt.Sprintf("select %s from %s where %s='%s' and %s is null", c.columnName, updateTableName, nameCol, c.columnName, c.columnName)
		rows, _, err = execOnBase("update", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != rowsCount {
			t.Fatal(c.columnName, " failed update null")
		}
		for _, row := range rows {
			if string(row[c.columnName]) != c.null {
				msg := fmt.Sprintf("want %s but got %s", c.null, string(row[c.columnName]))
				t.Fatal(c.columnName, " failed update null:", msg)
			}
		}
	}
}

func deleteStmt(kvBase *bm.Base, t *testing.T) {
	deleteTableName := "DeleteTable"
	nameCol := "名称" // 0000
	testCases := []struct {
		columnName     string
		deleteValue    string
		whereOperation string
	}{
		{columnName: "text_col", deleteValue: "'text delete'", whereOperation: "="},
		{columnName: "num_col", deleteValue: "88.88", whereOperation: "="},
		{columnName: "date_col", deleteValue: "'2022-11-15'", whereOperation: "="},
		{columnName: "single_col", deleteValue: "'stag2'", whereOperation: "="},
		{columnName: "multi_col", deleteValue: "('tag1','tag3')", whereOperation: "has all of"},
		{columnName: "checkBox_col", deleteValue: "true", whereOperation: "="},
	}

	for _, c := range testCases {
		sql := fmt.Sprintf("delete from %s where %s='%s' and %s %s %s", deleteTableName, nameCol, c.columnName, c.columnName, c.whereOperation, c.deleteValue)
		err := deleteRows(kvBase, sql)
		if err != nil {
			t.Fatal(c.columnName, " failed to delete row:", err)
		}
		sql = fmt.Sprintf("select * from %s where %s='%s' and %s %s %s ", deleteTableName, nameCol, c.columnName, c.columnName, c.whereOperation, c.deleteValue)
		rows, _, err := execOnBase("update", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatal("failed to delete row:", err)
		}

		if len(rows) != 0 {
			t.Fatal(c.columnName, " failed to delete")
		}
	}
}

func deleteAllStmt(kvBase *bm.Base, tableName string, t *testing.T) {
	sql := fmt.Sprintf("delete from %s", tableName)
	err := deleteRows(kvBase, sql)
	if err != nil {
		t.Errorf("failed to delete row: %v", err)
		t.FailNow()
	}

	sql = fmt.Sprintf("select * from %s", tableName)
	rows, _, err := execOnBase("update", sql, nil, optimizer.Flags{})
	if err != nil {
		t.Errorf("failed to delete row: %v", err)
		t.FailNow()
	}

	if len(rows) != 0 {
		t.Errorf("failed to delete row")
		t.FailNow()
	}
}

func optimizeUpdateDB(ctx context.Context, kvBase *bm.Base, sql string) (*execute.ExecPlanNode, error) {
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	insertStmt, _ := node.(*ast.InsertStmt)
	updateStmt, _ := node.(*ast.UpdateStmt)
	deleteStmt, _ := node.(*ast.DeleteStmt)

	if insertStmt != nil {
		plan, err := optimizer.OptimizeInsertStmt(ctx, insertStmt, nil, kvBase, true, "", "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	} else if updateStmt != nil {
		plan, err := optimizer.OptimizeUpdateStmt(ctx, updateStmt, nil, kvBase, "", "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	} else if deleteStmt != nil {
		plan, err := optimizer.OptimizeDeleteStmt(ctx, deleteStmt, nil, kvBase, "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	}

	return nil, fmt.Errorf("failed to assert update db statement")
}

func updateRow(kvBase *bm.Base, sql string) error {
	ctx := context.Background()

	plan, err := optimizeUpdateDB(ctx, kvBase, sql)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	return nil
}

func deleteRows(kvBase *bm.Base, sql string) error {
	ctx := context.Background()

	plan, err := optimizeUpdateDB(ctx, kvBase, sql)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	return nil
}
