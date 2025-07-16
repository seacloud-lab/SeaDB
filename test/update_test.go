package test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/seafileltd/dtable-db/engine/execute"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	"github.com/seafileltd/dtable-db/engine/parser/ast"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
)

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
		{columnName: "duration_col", values: []string{"13240", "180000"}},
		{columnName: "single_col", values: []string{"'stag2'", "'stag1'"}},
		{columnName: "multi_col", values: []string{"('tag1','tag2')", "('tag2','tag3')"}},
		{columnName: "mail_col", values: []string{"'test@qq.com'"}},
		{columnName: "url_col", values: []string{"'www.test.com'"}},
		{columnName: "checkBox_col", values: []string{"true"}},
		{columnName: "rate_col", values: []string{"4"}},
	}

	for _, c := range testCases {
		var wg sync.WaitGroup
		ctx := context.Background()
		values := make([]string, 0)
		rowsCount := len(c.values)
		for _, v := range c.values {
			value := fmt.Sprintf("('%s',%s)", c.columnName, v)
			values = append(values, value)
		}
		valuesStr := strings.Join(values, ",")
		sql := fmt.Sprintf("insert into %s (%s, %s) values %s", insertTableName, nameCol, c.columnName, valuesStr)
		plan, err := optimizeUpdateDB(ctx, &wg, kvBase, sql)
		if err != nil {
			t.Error(err)
			continue
		}
		plan.Op.Start()

		wg.Wait()
		err = execute.Error(ctx, plan)
		if err != nil {
			t.Error(err)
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
		{columnName: "duration_col", value: "13240", want: "13240", null: ""},
		{columnName: "single_col", value: "'stag2'", want: `"stag2"`, null: ""},
		{columnName: "multi_col", value: "('tag1','tag2')", want: `["tag1","tag2"]`, null: ""},
		{columnName: "mail_col", value: "'test@qq.com'", want: `"test@qq.com"`, null: ""},
		{columnName: "url_col", value: "'www.test.com'", want: `"www.test.com"`, null: ""},
		{columnName: "checkBox_col", value: "false", want: "false", null: ""},
		{columnName: "rate_col", value: "5", want: "5", null: ""},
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
		{columnName: "duration_col", deleteValue: "103019", whereOperation: "="},
		{columnName: "single_col", deleteValue: "'stag2'", whereOperation: "="},
		{columnName: "multi_col", deleteValue: "('tag1','tag3')", whereOperation: "has all of"},
		{columnName: "mail_col", deleteValue: "'test.qq.com'", whereOperation: "="},
		{columnName: "url_col", deleteValue: "'www.baidu.com'", whereOperation: "="},
		{columnName: "checkBox_col", deleteValue: "true", whereOperation: "="},
		{columnName: "rate_col", deleteValue: "4", whereOperation: "="},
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

func optimizeUpdateDB(ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, sql string) (*execute.ExecPlanNode, error) {
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	insertStmt, _ := node.(*ast.InsertStmt)
	updateStmt, _ := node.(*ast.UpdateStmt)
	deleteStmt, _ := node.(*ast.DeleteStmt)

	if insertStmt != nil {
		plan, err := optimizer.OptimizeInsertStmt(ctx, wg, insertStmt, nil, kvBase, true, "", "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	} else if updateStmt != nil {
		plan, err := optimizer.OptimizeUpdateStmt(ctx, wg, updateStmt, nil, kvBase, "", "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	} else if deleteStmt != nil {
		plan, err := optimizer.OptimizeDeleteStmt(ctx, wg, deleteStmt, nil, kvBase, "", nil)
		if err != nil {
			return nil, err
		}
		return plan, nil
	}

	return nil, fmt.Errorf("failed to assert update db statement")
}

func updateRow(kvBase *bm.Base, sql string) error {
	var wg sync.WaitGroup
	ctx := context.Background()

	plan, err := optimizeUpdateDB(ctx, &wg, kvBase, sql)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	wg.Wait()
	err = execute.Error(ctx, plan)
	if err != nil {
		return err
	}

	return nil
}

func deleteRows(kvBase *bm.Base, sql string) error {
	var wg sync.WaitGroup
	ctx := context.Background()

	plan, err := optimizeUpdateDB(ctx, &wg, kvBase, sql)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	wg.Wait()
	err = execute.Error(ctx, plan)
	if err != nil {
		return err
	}

	return nil
}
