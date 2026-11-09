package test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
)

func runWithParams(sql string, params []any) {
	rows, meta, err := execOnBase("basic", sql, params, optimizer.Flags{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for _, row := range rows {
		for i, col := range meta.Columns {
			if col.Key == "_locked" || col.Key == "_locked_by" {
				continue
			}
			if i > 0 {
				fmt.Print(" | ")
			}
			fmt.Print(string(row[col.ID]))
		}
		fmt.Print("\n")
	}
}

func Example_list_func_null_literals() {
	run("SELECT ARRAY_APPEND(NULL, 1), ARRAY_PREPEND('a', NULL), ARRAY_CAT(NULL, [1, 2]), ARRAY_CAT([1, 2], NULL), ARRAY_REMOVE(NULL, 1), ARRAY_REPLACE(NULL, 1, 2), CARDINALITY(NULL), ARRAY_POSITION(NULL, 1), ARRAY_TO_STRING(NULL, ','), ARRAY_REMOVE([1, 2], 1.5), ARRAY_REMOVE([1, 2], 1.0), ARRAY_APPEND([1], 1.5), STRING_TO_ARRAY('a,b,c', ','), STRING_TO_ARRAY('', ','), STRING_TO_ARRAY('abc', ''), STRING_TO_ARRAY('a,,b', ','), STRING_TO_ARRAY(NULL, ',') FROM tb_name WHERE name = 'd';")
	// Output:
	// [1] | ["a"] | [1,2] | [1,2] | null | null | 0 | null | null | [1,2] | [2] | [1,1] | ["a","b","c"] | null | ["abc"] | ["a","","b"] | null
}

func Example_list_func_having_position() {
	runWithParams("SELECT name FROM tb_name GROUP BY name HAVING ARRAY_POSITION(?, name) IS NOT NULL", []any{[]any{"a", "b", "c"}})
	// Unordered output:
	// "a"
	// "b"
	// "c"
}

func Example_list_func_param_string_array() {
	runWithParams("SELECT ARRAY_APPEND(?, 'x') FROM tb_name WHERE name = 'd'", []any{[]any{"a", "b"}})
	// Output:
	// ["a","b","x"]
}

func Example_list_func_param_nil_list() {
	runWithParams("SELECT ARRAY_APPEND(?, 1) FROM tb_name WHERE name = 'd'", []any{nil})
	// Output:
	// [1]
}

func Example_list_func_round() {
	runWithParams("SELECT ARRAY_APPEND(list_float, ROUND(?, 0)) FROM tb_name WHERE name = 'd'", []any{1.2})
	// Output:
	// [111.1,222.2,345.678,555,1]
}

func Example_list_func_distinct_literals() {
	run("SELECT STRING_TO_ARRAY('a, b', 'c') AS first, STRING_TO_ARRAY('a', 'b, c') AS second, ARRAY_CAT(['a b'], ['c']) AS third, ARRAY_CAT(['a', 'b'], ['c']) AS fourth FROM tb_name WHERE name = 'd'")
	// Output:
	// ["a, b"] | ["a"] | ["a b","c"] | ["a","b","c"]
}

func Example_list_func_numeric_literals() {
	run("SELECT ARRAY_APPEND([1], 1.5) AS ints, ARRAY_APPEND([1.0], 1.5) AS floats FROM tb_name WHERE name = 'd'")
	run("SELECT ARRAY_APPEND([1.0], 1.5) AS floats, ARRAY_APPEND([1], 1.5) AS ints FROM tb_name WHERE name = 'd'")
	// Output:
	// [1,1] | [1,1.5]
	// [1,1.5] | [1,1]
}

func Example_list_func_literal_duplicates() {
	run("SELECT ARRAY_REMOVE(['a', 'b', 'a'], 'a'), ARRAY_REPLACE(['a', 'b', 'a'], 'a', 'c'), ARRAY_POSITION(['b', 'a', 'a'], 'a'), ARRAY_REMOVE([1, 2, 1], 1), ARRAY_REPLACE([1, 2, 1], 1, 3), ARRAY_POSITION([2, 1, 1], 1) FROM tb_name WHERE name = 'd'")
	// Output:
	// ["b"] | ["c","b","c"] | 2 | [2] | [3,2,3] | 2
}

func assertRecent(t *testing.T, raw string) {
	t.Helper()
	last, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t.Fatalf("%q: %v", raw, err)
	}
	if d := time.Since(last); d < -time.Minute || d > time.Minute {
		t.Fatalf("%s is not current", last)
	}
}

func TestListFuncNow(t *testing.T) {
	rows, meta, err := execOnBase("basic",
		"SELECT name, ARRAY_APPEND(list_time, NOW()) FROM tb_name WHERE name = 'd' OR name = 'a' OR name = 'e'",
		nil, optimizer.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][]string{}
	for _, row := range rows {
		var name string
		if err := sonic.Unmarshal(row[meta.Columns[0].ID], &name); err != nil {
			t.Fatal(err)
		}
		var elems []string
		if err := sonic.Unmarshal(row[meta.Columns[1].ID], &elems); err != nil {
			t.Fatalf("%s: %v raw %s", name, err, row[meta.Columns[1].ID])
		}
		got[name] = elems
	}
	check := func(name string, n int, prefix ...string) {
		t.Helper()
		elems, ok := got[name]
		if !ok {
			t.Fatalf("missing %s", name)
		}
		if len(elems) != n {
			t.Fatalf("%s: got %d elements %v", name, len(elems), elems)
		}
		for i, want := range prefix {
			if elems[i] != want {
				t.Fatalf("%s[%d] = %s, want %s", name, i, elems[i], want)
			}
		}
		assertRecent(t, elems[len(elems)-1])
	}
	check("d", 3, "2023-12-07T17:46:34Z", "2025-10-07T11:00:01Z")
	check("e", 2, "2025-08-07T10:01:11Z")
	check("a", 1)
}

func TestListFuncUnaliasedColumnName(t *testing.T) {
	_, meta, err := execOnBase("basic", "SELECT ARRAY_CAT(list_text, ['a']) FROM tb_name WHERE name = 'd'", nil, optimizer.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Columns) != 1 {
		t.Fatalf("columns %d", len(meta.Columns))
	}
	const want = "ARRAY_CAT(tb_name.list_text, ['a'])"
	if meta.Columns[0].Name != want {
		t.Fatalf("name %q", meta.Columns[0].Name)
	}
}

func TestListFuncPlaceholder(t *testing.T) {
	expr := &ast.ListFuncExpr{
		Name: "CARDINALITY",
		Args: []ast.ExprNode{&ast.ColumnNameExpr{Key: "a001"}},
	}
	_, _, err := expr.Eval(sqltypes.Row{"a001": true})
	if err == nil || !strings.Contains(err.Error(), "invalid list value") {
		t.Fatalf("got %v", err)
	}
}

func TestListFuncParseNames(t *testing.T) {
	node, err := parser.Parse("SELECT cardinality FROM cardinality")
	if err != nil || node == nil {
		t.Fatalf("SELECT cardinality FROM cardinality: %v", err)
	}
	node, err = parser.Parse("SELECT array_append(list_text, 'x') FROM tb_name")
	if err != nil {
		t.Fatal(err)
	}
	sel, ok := node.(*ast.SelectStmt)
	if !ok {
		t.Fatalf("got %T", node)
	}
	fn, ok := sel.Fields.Fields[0].Expr.(*ast.ListFuncExpr)
	if !ok {
		t.Fatalf("got %T", sel.Fields.Fields[0].Expr)
	}
	if fn.Name != "ARRAY_APPEND" || fn.Text() != "ARRAY_APPEND(list_text, 'x')" {
		t.Fatalf("name %s text %s", fn.Name, fn.Text())
	}

	node, err = parser.Parse("SELECT ARRAY_REPLACE(['it''s', 'a b'], 'a', 'b, c') FROM tb_name")
	if err != nil {
		t.Fatal(err)
	}
	sel, ok = node.(*ast.SelectStmt)
	if !ok {
		t.Fatalf("got %T", node)
	}
	fn, ok = sel.Fields.Fields[0].Expr.(*ast.ListFuncExpr)
	if !ok {
		t.Fatalf("got %T", sel.Fields.Fields[0].Expr)
	}
	if fn.Text() != "ARRAY_REPLACE(['it''s', 'a b'], 'a', 'b, c')" {
		t.Fatalf("text %s", fn.Text())
	}

	if _, err := parser.Parse("INSERT INTO cardinality(a) VALUES (1)"); err == nil {
		t.Fatal("INSERT INTO cardinality(a) parsed")
	}
	if _, err := parser.Parse("INSERT INTO `cardinality`(a) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := parser.Parse("INSERT INTO cardinality (a) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
}

func TestListFuncErrors(t *testing.T) {
	cases := []struct {
		sql    string
		params []any
		want   string
	}{
		{"SELECT ARRAY_CAT(NULL, NULL) FROM tb_name", nil, "cannot determine element type"},
		{"SELECT ARRAY_CAT(?, ?) FROM tb_name", []any{nil, nil}, "cannot determine element type"},
		{"SELECT ARRAY_APPEND(NULL, NULL) FROM tb_name", nil, "cannot determine element type"},
		{"SELECT ARRAY_APPEND(list_text, 1) FROM tb_name", nil, "type mismatch"},
		{"SELECT ARRAY_APPEND(list_int) FROM tb_name", nil, "invalid argument count"},
		{"SELECT ARRAY_REPLACE(list_int, 1) FROM tb_name", nil, "invalid argument count"},
		{"SELECT ARRAY_POSITION(list_int, 1, 1) FROM tb_name", nil, "invalid argument count"},
		{"SELECT ARRAY_APPEND(ARRAY_APPEND(list_int, 1), 2) FROM tb_name", nil, "list function cannot be nested"},
		{"SELECT ARRAY_APPEND(list_int, CARDINALITY(list_int)) FROM tb_name", nil, "list function cannot be nested"},
		{"SELECT ARRAY_APPEND(list_int, MAX(sum)) FROM tb_name", nil, "aggregate function cannot be used in list function"},
		{"SELECT ARRAY_APPEND(IF(checkbox, list_int, list_int), 1) FROM tb_name", nil, "invalid list argument"},
		{"SELECT ARRAY_APPEND((list_int), 1) FROM tb_name", nil, "invalid list argument"},
		{"SELECT ARRAY_APPEND(multiple, 'x') FROM tb_name", nil, "invalid list argument"},
		{"SELECT IF(checkbox, ARRAY_APPEND(list_int, 1), list_int) FROM tb_name", nil, "unexpected"},
		{"SELECT CONCATENATE(ARRAY_TO_STRING(list_text, ',')) FROM tb_name", nil, "unexpected"},
		{"SELECT ARRAY_APPEND(('111', '222'), 'x') FROM tb_name", nil, "unexpected"},
		{"SELECT CARDINALITY() FROM tb_name", nil, "unexpected"},
		{"SELECT CARDINALITY(list_int) FROM tb_name GROUP BY CARDINALITY(list_int)", nil, "is not a column and should not appear in group by"},
		{"SELECT id FROM tb_name ORDER BY CARDINALITY(list_int)", nil, "is not a column or aggregate function,it should not appear in order by"},
		{"SELECT id, CARDINALITY(list_int) FROM tb_name GROUP BY id", nil, "columns in group by should match columns in select"},
		{"SELECT list_int FROM tb_name GROUP BY list_int HAVING ARRAY_APPEND(list_int, NULL)", nil, "NULL element"},
		{"SELECT list_int FROM tb_name GROUP BY list_int HAVING ARRAY_APPEND(list_int, ?)", []any{nil}, "NULL element"},
		{"SELECT list_time FROM tb_name GROUP BY list_time HAVING ARRAY_APPEND(list_time, 'not-a-time')", nil, "invalid time value"},
		{"SELECT list_time FROM tb_name GROUP BY list_time HAVING ARRAY_REMOVE(list_time, 'not-a-time')", nil, "invalid time string"},
	}
	for _, item := range cases {
		_, _, err := execOnBase("basic", item.sql, item.params, optimizer.Flags{})
		if err == nil || !strings.Contains(err.Error(), item.want) {
			t.Errorf("%s: want %q in error, got %v", item.sql, item.want, err)
		}
	}

	_, _, err := execOnBase("basic",
		"SELECT list_text FROM tb_name GROUP BY list_text HAVING ARRAY_TO_STRING(list_text, NULL)",
		nil, optimizer.Flags{})
	if err == nil || !strings.Contains(err.Error(), "having clause must return a boolean expression") || strings.Contains(err.Error(), "failed to evaluate having clause") {
		t.Errorf("delim NULL having: got %v", err)
	}
}

func TestListFuncFixture(t *testing.T) {
	rows, meta, err := execOnBase("basic", `
SELECT name,
  ARRAY_APPEND(list_int, 1.5) AS int_append,
  ARRAY_REMOVE(list_int, 1.5) AS int_keep,
  ARRAY_REPLACE(list_float, 555, 1.5) AS float_replace,
  ARRAY_REMOVE(list_float, 333) AS float_remove_333,
  ARRAY_POSITION(list_float, 1) AS float_pos_one,
  ARRAY_REMOVE(list_time, '2023-12-07 17:46:34') AS time_remove,
  ARRAY_TO_STRING(list_time, ',') AS time_join,
  ARRAY_TO_STRING(list_int, '') AS int_join_empty,
  ARRAY_APPEND(list_text, 'x') AS text_append,
  list_text AS text_orig,
  CARDINALITY(list_text) AS text_n,
  ARRAY_TO_STRING(list_text, NULL) AS text_delim_null
FROM tb_name WHERE name IS NOT NULL`, nil, optimizer.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]map[string]string{}
	for _, row := range rows {
		item := map[string]string{}
		for _, col := range meta.Columns {
			item[col.Name] = string(row[col.ID])
		}
		got[item["name"]] = item
	}
	want := map[string]map[string]string{
		`"d"`: {
			"int_append":       `[111,222,333,1]`,
			"int_keep":         `[111,222,333]`,
			"float_replace":    `[111.1,222.2,345.678,1.5]`,
			"float_remove_333": `[111.1,222.2,345.678,555]`,
			"float_pos_one":    `null`,
			"time_remove":      `["2025-10-07T11:00:01Z"]`,
			"time_join":        `"2023-12-07T17:46:34Z,2025-10-07T11:00:01Z"`,
			"int_join_empty":   `"111222333"`,
			"text_append":      `["111","222","x"]`,
			"text_orig":        `["111","222"]`,
			"text_n":           `2`,
			"text_delim_null":  `null`,
		},
		`"e"`: {
			"int_append":       `[333,1]`,
			"int_keep":         `[333]`,
			"float_replace":    `[333,1]`,
			"float_remove_333": `[1]`,
			"float_pos_one":    `2`,
			"time_remove":      `["2025-08-07T10:01:11Z"]`,
			"time_join":        `"2025-08-07T10:01:11Z"`,
			"int_join_empty":   `"333"`,
			"text_append":      `["333","x"]`,
			"text_orig":        `["333"]`,
			"text_n":           `1`,
			"text_delim_null":  `null`,
		},
		`"a"`: {
			"int_append":       `[111,222,1]`,
			"int_keep":         `[111,222]`,
			"float_replace":    `[111.1,222.2]`,
			"float_remove_333": `[111.1,222.2]`,
			"float_pos_one":    `null`,
			"time_remove":      `null`,
			"time_join":        `null`,
			"int_join_empty":   `"111222"`,
			"text_append":      `["x"]`,
			"text_orig":        `null`,
			"text_n":           `0`,
			"text_delim_null":  `null`,
		},
		`"b"`: {
			"int_append":       `[1]`,
			"int_keep":         `null`,
			"float_replace":    `null`,
			"float_remove_333": `null`,
			"float_pos_one":    `null`,
			"time_remove":      `null`,
			"time_join":        `null`,
			"int_join_empty":   `null`,
			"text_append":      `["111","x"]`,
			"text_orig":        `["111"]`,
			"text_n":           `1`,
			"text_delim_null":  `null`,
		},
		`"c"`: {
			"int_append":       `[1]`,
			"int_keep":         `null`,
			"float_replace":    `null`,
			"float_remove_333": `null`,
			"float_pos_one":    `null`,
			"time_remove":      `null`,
			"time_join":        `null`,
			"int_join_empty":   `null`,
			"text_append":      `["x"]`,
			"text_orig":        `null`,
			"text_n":           `0`,
			"text_delim_null":  `null`,
		},
	}
	if len(rows) != len(want) {
		t.Fatalf("got %d rows, want %d", len(rows), len(want))
	}
	for name, wantRow := range want {
		for col, wantCell := range wantRow {
			if got[name][col] != wantCell {
				t.Errorf("%s %s = %s, want %s", name, col, got[name][col], wantCell)
			}
		}
	}

	rows, meta, err = execOnBase("basic", "SELECT list_text FROM tb_name GROUP BY list_text HAVING CARDINALITY(list_text) > 1", nil, optimizer.Flags{})
	if err != nil {
		t.Fatal(err)
	}
	gotCells := make([]string, 0, len(rows))
	for _, row := range rows {
		for _, col := range meta.Columns {
			gotCells = append(gotCells, string(row[col.ID]))
		}
	}
	slices.Sort(gotCells)
	if !slices.Equal(gotCells, []string{`["111"]`, `["222"]`}) {
		t.Fatalf("having rows %v", gotCells)
	}
}

func newListBase(t *testing.T) *bm.Base {
	t.Helper()
	baseID := uuid.NewString()
	base, err := bm.GetBase(baseID, true)
	if err != nil {
		t.Fatalf("create base: %v", err)
	}
	t.Cleanup(func() {
		base.Close()
		kv.Drop(baseID)
	})
	columns := []*sqltypes.Column{
		{Name: "name", Type: "text"},
		{Name: "n", Type: "float64"},
		{Name: "note", Type: "text"},
		{Name: "list_text", Type: "list", Data: map[string]any{"list_type": "text"}},
		{Name: "list_int", Type: "list", Data: map[string]any{"list_type": "int64"}},
		{Name: "list_float", Type: "list", Data: map[string]any{"list_type": "float64"}},
		{Name: "list_time", Type: "list", Data: map[string]any{"list_type": "datetime"}},
		{Name: "l", Type: "list", Data: map[string]any{"list_type": "float32"}},
		{Name: "choice", Type: "single-select", Data: map[string]any{
			"options": []any{
				map[string]any{"name": "done", "id": "opt_done"},
				map[string]any{"name": "open", "id": "opt_open"},
			},
		}},
		{Name: "multi", Type: "multiple-select", Data: map[string]any{
			"options": []any{
				map[string]any{"name": "a", "id": "opt_a"},
			},
		}},
	}
	if _, err := base.CreateTableWithColumns("t", nil, columns); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return base
}

func execListSQL(t *testing.T, base *bm.Base, sql string, params []any, tx kv.Txn) (*sqltypes.OutputMetadata, []byte, error) {
	t.Helper()
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, nil, err
	}
	req := &service.QueryRequest{Sql: sql, Params: params, Node: node}
	bases := optimizer.NewBases()
	bases.KV[base.ID] = base
	return service.RunQuery(ddlContext(), bases, "", "", req, false, tx)
}

func mustListSQL(t *testing.T, base *bm.Base, sql string, params ...any) {
	t.Helper()
	if _, _, err := execListSQL(t, base, sql, params, nil); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func insertListRow(t *testing.T, base *bm.Base, values map[string]any) {
	t.Helper()
	table, err := base.GetTableByName("t", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	row := sqltypes.Row{}
	for name, val := range values {
		col := table.ColumnsByName[name]
		if col == nil {
			t.Fatalf("no column %s", name)
		}
		converted, err := bm.ConvertValue(col, val, true)
		if err != nil {
			t.Fatalf("convert %s: %v", name, err)
		}
		row[col.Key] = converted
	}
	if _, err := table.Insert(ddlContext(), []sqltypes.Row{row}, nil); err != nil {
		t.Fatal(err)
	}
}

func selectListRows(t *testing.T, base *bm.Base, sql string) []map[string]string {
	t.Helper()
	meta, data, err := execListSQL(t, base, sql, nil, nil)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	var rows []map[string]sonic.NoCopyRawMessage
	if err := sonic.Unmarshal(data, &rows); err != nil {
		t.Fatalf("unmarshal %s: %v body %s", sql, err, data)
	}
	idToName := map[string]string{}
	for _, col := range meta.Columns {
		idToName[col.ID] = col.Name
	}
	out := make([]map[string]string, 0, len(rows))
	for _, row := range rows {
		item := map[string]string{}
		for id, raw := range row {
			item[idToName[id]] = string(raw)
		}
		out = append(out, item)
	}
	return out
}

func listRowByName(t *testing.T, rows []map[string]string, name string) map[string]string {
	t.Helper()
	want := strconv.Quote(name)
	for _, row := range rows {
		if row["name"] == want {
			return row
		}
	}
	t.Fatalf("row %s not found in %v", name, rows)
	return nil
}

func TestListFuncUpdateSyntax(t *testing.T) {
	for _, sql := range []string{
		"UPDATE t SET l = IF(1, 2, 3)",
		"UPDATE t SET a = a + 1",
		"UPDATE t SET b = a",
	} {
		if _, err := parser.Parse(sql); err == nil {
			t.Errorf("%s parsed", sql)
		}
	}
}

func TestListFuncUpdateCheck(t *testing.T) {
	base := newListBase(t)
	for _, sql := range []string{
		"UPDATE t SET n = ARRAY_APPEND(list_int, 1)",
		"UPDATE t SET multi = ARRAY_APPEND(list_text, 'a')",
		"UPDATE t SET list_int = STRING_TO_ARRAY('1,2', ',')",
		"UPDATE t SET name = CARDINALITY(list_int)",
	} {
		_, _, err := execListSQL(t, base, sql, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "type mismatch") {
			t.Errorf("%s: want %q, got %v", sql, "type mismatch", err)
		}
	}
}

func TestListFuncUpdateFormulaArg(t *testing.T) {
	base := newListBase(t)
	table, err := base.GetTableByName("t", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(table.Columns))
	for _, col := range table.Columns {
		ids = append(ids, col.Key)
	}
	formulaCol := &sqltypes.Column{
		Key:  utils.Generator4LengthId(ids),
		Name: "fml",
		Type: "formula",
		Data: map[string]any{
			"formula":          `lower("A")`,
			"operated_columns": []any{},
			"result_type":      "string",
		},
	}
	if err := table.AddColumns([]*sqltypes.Column{formulaCol}, false); err != nil {
		t.Fatalf("add formula column: %v", err)
	}
	if err := table.SaveMetadata(true); err != nil {
		t.Fatalf("save metadata: %v", err)
	}

	insertListRow(t, base, map[string]any{"name": "a", "list_text": []any{"x"}})
	insertListRow(t, base, map[string]any{"name": "b", "list_text": []any{"y"}})
	mustListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(list_text, fml) WHERE name = 'a'")
	mustListSQL(t, base, "UPDATE t SET list_text = STRING_TO_ARRAY(fml, ',') WHERE name = 'b'")
	rows := selectListRows(t, base, "SELECT name, list_text FROM t")
	if listRowByName(t, rows, "a")["list_text"] != `["x","a"]` || listRowByName(t, rows, "b")["list_text"] != `["a"]` {
		t.Fatalf("rows %v", rows)
	}
}

func TestListFuncUpdatePreImageAndDuplicate(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":     "a",
		"list_int": []any{int64(1), int64(2)},
	})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 1), n = CARDINALITY(list_int) WHERE name = 'a'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_int, n FROM t"), "a")
	if row["list_int"] != "[1,2,1]" || row["n"] != "2" {
		t.Fatalf("pre-image row %v", row)
	}

	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 9), list_int = [4] WHERE name = 'a'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[4]" {
		t.Fatalf("literal wins: %s", row["list_int"])
	}

	mustListSQL(t, base, "UPDATE t SET list_int = [8], list_int = ARRAY_APPEND(list_int, 9) WHERE name = 'a'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[4,9]" {
		t.Fatalf("function wins: %s", row["list_int"])
	}
}

func TestListFuncUpdateNoWhereAndParams(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{"name": "a", "list_int": []any{int64(1)}})
	insertListRow(t, base, map[string]any{"name": "b", "list_int": []any{int64(2)}})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 3)")
	rows := selectListRows(t, base, "SELECT name, list_int FROM t")
	if listRowByName(t, rows, "a")["list_int"] != "[1,3]" || listRowByName(t, rows, "b")["list_int"] != "[2,3]" {
		t.Fatalf("rows %v", rows)
	}

	mustListSQL(t, base, "UPDATE t SET name = ?, list_int = ARRAY_APPEND(list_int, ?) WHERE name = ?", "renamed", int64(7), "a")
	rows = selectListRows(t, base, "SELECT name, list_int FROM t")
	if listRowByName(t, rows, "renamed")["list_int"] != "[1,3,7]" {
		t.Fatalf("param order rows %v", rows)
	}
	if listRowByName(t, rows, "b")["list_int"] != "[2,3]" {
		t.Fatalf("other row changed %v", rows)
	}
}

func TestListFuncUpdateRoundAndScalarTargets(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":       "a",
		"list_float": []any{float64(1.5)},
		"list_text":  []any{"done"},
		"list_int":   []any{int64(1), int64(2), int64(3)},
	})
	mustListSQL(t, base, "UPDATE t SET list_float = ARRAY_APPEND(list_float, ROUND(?, 0)) WHERE name = 'a'", float64(1.2))
	mustListSQL(t, base, "UPDATE t SET n = CARDINALITY(list_int), name = ARRAY_TO_STRING(list_text, ','), choice = ARRAY_TO_STRING(list_text, ',') WHERE name = 'a'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_float, n, choice FROM t"), "done")
	if row["list_float"] != "[1.5,1]" || row["n"] != "3" || row["choice"] != `"opt_done"` {
		t.Fatalf("row %v", row)
	}
}

func TestListFuncUpdateConversions(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":     "a",
		"list_int": []any{int64(1)},
	})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 1.5), list_time = ARRAY_APPEND(list_time, '2024-01-02 03:04:05') WHERE name = 'a'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_int, list_time FROM t"), "a")
	if row["list_int"] != "[1,1]" || row["list_time"] != `["2024-01-02T03:04:05Z"]` {
		t.Fatalf("row %v", row)
	}

	mustListSQL(t, base, "UPDATE t SET list_time = ARRAY_APPEND(list_time, NOW()) WHERE name = 'a'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_time FROM t"), "a")
	var times []string
	if err := sonic.Unmarshal([]byte(row["list_time"]), &times); err != nil {
		t.Fatal(err)
	}
	if len(times) != 2 || times[0] != "2024-01-02T03:04:05Z" {
		t.Fatalf("times %v", times)
	}
	assertRecent(t, times[1])
}

func TestListFuncUpdateNullAndEmpty(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":     "a",
		"list_int": []any{int64(1)},
	})
	insertListRow(t, base, map[string]any{"name": "b"})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_REMOVE(list_int, 1) WHERE name = 'a'")
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 4) WHERE name = 'b'")
	mustListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(?, 'x') WHERE name = 'b'", nil)
	rows := selectListRows(t, base, "SELECT name, list_int, list_text FROM t")
	if listRowByName(t, rows, "a")["list_int"] != "null" {
		t.Fatalf("removed list %v", rows)
	}
	if listRowByName(t, rows, "b")["list_int"] != "[4]" || listRowByName(t, rows, "b")["list_text"] != `["x"]` {
		t.Fatalf("null list append %v", rows)
	}
}

func TestListFuncUpdateRowErrorWritesNothing(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":      "a",
		"list_time": []any{"2024-01-02 03:04:05"},
		"note":      "2024-06-01 00:00:00",
	})
	insertListRow(t, base, map[string]any{
		"name":      "b",
		"list_time": []any{"2024-01-02 03:04:05"},
		"note":      "not-a-time",
	})
	_, _, err := execListSQL(t, base, "UPDATE t SET list_time = ARRAY_APPEND(list_time, note)", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "invalid time") {
		t.Fatalf("got %v", err)
	}
	rows := selectListRows(t, base, "SELECT name, list_time FROM t")
	want := `["2024-01-02T03:04:05Z"]`
	if listRowByName(t, rows, "a")["list_time"] != want || listRowByName(t, rows, "b")["list_time"] != want {
		t.Fatalf("rows changed %v", rows)
	}

	base = newListBase(t)
	insertListRow(t, base, map[string]any{"name": "a"})
	insertListRow(t, base, map[string]any{
		"name": "b",
		"note": "2024-01-02 03:04:05",
	})
	_, _, err = execListSQL(t, base, "UPDATE t SET list_time = ARRAY_APPEND(list_time, note)", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "NULL element") {
		t.Fatalf("got %v", err)
	}
	rows = selectListRows(t, base, "SELECT name, list_time FROM t")
	if listRowByName(t, rows, "a")["list_time"] != "null" || listRowByName(t, rows, "b")["list_time"] != "null" {
		t.Fatalf("null elem wrote %v", rows)
	}
}

func belowChunkText(t *testing.T) []any {
	t.Helper()
	slice := sqltypes.NewSQLSlice(sqltypes.KindString)
	for {
		next := sqltypes.NewSQLSlice(sqltypes.KindString)
		next.Elements = append(append([]any{}, slice.Elements...), "x")
		if sqltypes.SizeOf(next) > bm.ChunkThreshold {
			break
		}
		slice = next
	}
	if len(slice.Elements) == 0 {
		t.Fatal("failed to build an inline list")
	}
	return slice.Elements
}

func TestListFuncUpdateChunk(t *testing.T) {
	base := newListBase(t)
	list := belowChunkText(t)
	insertListRow(t, base, map[string]any{"name": "big", "list_text": list})
	mustListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(list_text, 'y') WHERE name = 'big'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_text FROM t"), "big")
	var got []string
	if err := sonic.Unmarshal([]byte(row["list_text"]), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(list)+1 || got[0] != "x" || got[len(got)-1] != "y" {
		t.Fatalf("len %d first %q last %q", len(got), got[0], got[len(got)-1])
	}
	mustListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(list_text, 'z') WHERE name = 'big'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_text FROM t"), "big")
	got = nil
	if err := sonic.Unmarshal([]byte(row["list_text"]), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(list)+2 || got[0] != "x" || got[len(got)-2] != "y" || got[len(got)-1] != "z" {
		t.Fatalf("chunk reread got %v, want len %d", got, len(list)+2)
	}
}

func TestListFuncUpdateTransaction(t *testing.T) {
	base := newListBase(t)
	list := belowChunkText(t)
	insertListRow(t, base, map[string]any{"name": "big", "list_text": list})
	tx, err := base.NewWriteTx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	if _, _, err := execListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(list_text, 'y') WHERE name = 'big'", nil, tx); err != nil {
		t.Fatalf("first append: %v", err)
	}
	_, _, err = execListSQL(t, base, "UPDATE t SET list_text = ARRAY_APPEND(list_text, 'z') WHERE name = 'big'", nil, tx)
	if err == nil || !strings.Contains(err.Error(), "invalid list value") {
		t.Fatalf("second append: %v", err)
	}
	tx.Close()

	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_text FROM t"), "big")
	var got []string
	if err := sonic.Unmarshal([]byte(row["list_text"]), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(list) || got[len(got)-1] != "x" {
		t.Fatalf("data changed after abandon, len %d last %q", len(got), got[len(got)-1])
	}

	base = newListBase(t)
	insertListRow(t, base, map[string]any{"name": "a"})
	tx, err = base.NewWriteTx()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	if _, _, err := execListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 1) WHERE name = 'a'", nil, tx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := execListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 2) WHERE name = 'a'", nil, tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[1,2]" {
		t.Fatalf("committed list %s", row["list_int"])
	}
}

func TestListFuncUpdateStoredDuplicates(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":     "a",
		"list_int": []any{int64(1), int64(2), int64(1)},
	})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_REPLACE(list_int, 1, 3) WHERE name = 'a'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[3,2,3]" {
		t.Fatalf("replace %s", row["list_int"])
	}
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_REMOVE(list_int, 3) WHERE name = 'a'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[2]" {
		t.Fatalf("remove %s", row["list_int"])
	}
}

func TestListFuncFloat32(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name": "a",
		"l":    []any{float32(0.5), float32(1.5)},
	})
	row := listRowByName(t, selectListRows(t, base, "SELECT name, ARRAY_APPEND(l, 2.25) AS appended, ARRAY_REMOVE(l, 1.5) AS removed, ARRAY_POSITION(l, 1.5) AS pos, ARRAY_TO_STRING(l, ',') AS joined FROM t"), "a")
	if row["appended"] != "[0.5,1.5,2.25]" || row["removed"] != "[0.5]" || row["pos"] != "2" || row["joined"] != `"0.5,1.5"` {
		t.Fatalf("select %v", row)
	}
	mustListSQL(t, base, "UPDATE t SET l = ARRAY_APPEND(l, 2.25) WHERE name = 'a'")
	row = listRowByName(t, selectListRows(t, base, "SELECT name, l FROM t"), "a")
	if row["l"] != "[0.5,1.5,2.25]" {
		t.Fatalf("updated %s", row["l"])
	}
	table, err := base.GetTableByName("t", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := readFixtureRows(base, table)
	if err != nil {
		t.Fatal(err)
	}
	slice := storedSliceByName(t, stored, "a", "l")
	want := []float32{0.5, 1.5, 2.25}
	if len(slice.Elements) != len(want) {
		t.Fatalf("elements %v", slice.Elements)
	}
	for i, elem := range want {
		got, ok := slice.Elements[i].(float32)
		if !ok || got != elem {
			t.Fatalf("elem %d %T %v", i, slice.Elements[i], slice.Elements[i])
		}
	}
}

func TestListFuncUpdateFloatToInt(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{
		"name":       "a",
		"list_float": []any{float64(1.25), float64(2.75)},
	})
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_float, 1.5) WHERE name = 'a'")
	row := listRowByName(t, selectListRows(t, base, "SELECT name, list_int FROM t"), "a")
	if row["list_int"] != "[1,2,1]" {
		t.Fatalf("list_int %s", row["list_int"])
	}
}

func TestListFuncUpdateLegacyElementType(t *testing.T) {
	base := newListBase(t)
	table, err := base.GetTableByName("t", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	slice := sqltypes.NewSQLSlice(sqltypes.KindFloat64)
	slice.Elements = []any{float64(1.5), float64(2.25)}
	row := sqltypes.Row{
		table.ColumnsByName["name"].Key:     "a",
		table.ColumnsByName["list_int"].Key: slice,
	}
	if _, err := table.Insert(ddlContext(), []sqltypes.Row{row}, nil); err != nil {
		t.Fatal(err)
	}
	stored, err := readFixtureRows(base, table)
	if err != nil {
		t.Fatal(err)
	}
	before := storedSliceByName(t, stored, "a", "list_int")
	if before.ElmtKind != sqltypes.KindFloat64 || len(before.Elements) != 2 {
		t.Fatalf("before kind %v elems %v", before.ElmtKind, before.Elements)
	}
	for i, elem := range []float64{1.5, 2.25} {
		got, ok := before.Elements[i].(float64)
		if !ok || got != elem {
			t.Fatalf("before elem %d %T %v", i, before.Elements[i], before.Elements[i])
		}
	}
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 3.5) WHERE name = 'a'")
	stored, err = readFixtureRows(base, table)
	if err != nil {
		t.Fatal(err)
	}
	after := storedSliceByName(t, stored, "a", "list_int")
	want := []int64{1, 2, 3}
	if after.ElmtKind != sqltypes.KindInt || len(after.Elements) != len(want) {
		t.Fatalf("after kind %v elems %v", after.ElmtKind, after.Elements)
	}
	for i, elem := range want {
		got, ok := after.Elements[i].(int64)
		if !ok || got != elem {
			t.Fatalf("after elem %d %T %v", i, after.Elements[i], after.Elements[i])
		}
	}
}

func storedSliceByName(t *testing.T, rows []sqltypes.Row, name, column string) *sqltypes.SQLSlice {
	t.Helper()
	for _, row := range rows {
		if row["name"] != name {
			continue
		}
		slice, ok := row[column].(*sqltypes.SQLSlice)
		if !ok {
			t.Fatalf("%s type %T", column, row[column])
		}
		return slice
	}
	t.Fatalf("row %s not found", name)
	return nil
}

func TestListFuncUpdateCompositeIndex(t *testing.T) {
	base := newListBase(t)
	insertListRow(t, base, map[string]any{"name": "a", "n": float64(1), "list_int": []any{int64(10), int64(20)}})
	insertListRow(t, base, map[string]any{"name": "b", "n": float64(1), "list_int": []any{int64(30)}})
	insertListRow(t, base, map[string]any{"name": "c", "n": float64(2), "list_int": []any{int64(40)}})
	for i := 0; i < 40; i++ {
		insertListRow(t, base, map[string]any{
			"name":     "p" + strconv.Itoa(i),
			"n":        float64(100 + i),
			"list_int": []any{int64(i)},
		})
	}
	table, err := base.GetTableByName("t", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := table.CreateIndex(ddlContext(), false, []string{"n", "list_int"}); err != nil {
		t.Fatal(err)
	}
	if err := table.UpdateStats(false); err != nil {
		t.Fatal(err)
	}
	_, data, err := execListSQL(t, base, "EXPLAIN SELECT name FROM t WHERE n = 1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "Index Scan") || !strings.Contains(string(data), "n =") {
		t.Fatalf("update scan is not using the composite index: %s", data)
	}
	mustListSQL(t, base, "UPDATE t SET list_int = ARRAY_APPEND(list_int, 7) WHERE n = 1")
	rows := selectListRows(t, base, "SELECT name, list_int FROM t WHERE name = 'a' OR name = 'b' OR name = 'c'")
	if listRowByName(t, rows, "a")["list_int"] != "[10,20,7]" ||
		listRowByName(t, rows, "b")["list_int"] != "[30,7]" ||
		listRowByName(t, rows, "c")["list_int"] != "[40]" {
		t.Fatalf("rows %v", rows)
	}
}
