package optimizer

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/stretchr/testify/require"
)

func TestLinkFormulaCountLinksResolution(t *testing.T) {
	pk := &sqltypes.Column{Key: "_pk", Name: "_pk", Type: "int64", Kind: sqltypes.KindInt}
	match := &sqltypes.Column{Key: "match", Name: "match", Type: "text", Kind: sqltypes.KindString}
	link := &sqltypes.Column{Key: "link", Type: "auto-link", Data: map[string]any{
		"other_table_id": "self", "table1_key": "match", "table2_key": "match", "display_column_key": "match",
	}}
	table := &bm.Table{Base: &bm.Base{}, Id: "self", ColumnsByKey: map[string]*sqltypes.Column{"_pk": pk, "match": match, "link": link}}
	for _, formula := range []string{"countlinks", "count_links"} {
		column := &sqltypes.Column{Key: "count", Type: "link-formula", Data: map[string]any{
			"formula": formula, "link_column_key": "link",
		}}
		_, info, err := table.ResolveLinkFormula(column)
		require.NoError(t, err)
		require.Equal(t, "countlinks", info.Formula)
		require.Empty(t, info.TargetColumnKey)
		require.Equal(t, sqltypes.KindInt, column.Kind)
		require.Equal(t, "int64", column.DataString("result_type"))
		require.Equal(t, "int64", column.DataString("array_type"))
	}
}

func TestLinkFormulaFilteredQuery(t *testing.T) {
	storage := option.Storage
	t.Cleanup(func() { option.Storage = storage })
	option.Storage.Backend, option.Storage.DataDir = "pebble", t.TempDir()
	require.NoError(t, kv.Init())
	t.Cleanup(kv.Shutdown)
	config, tracker := SQLConfig, hjMemTracker
	seqGet, randGet, seqIO, randIO, buffer, hashGroup := SeqGetCost, RandGetCost, SeqIOCost, RandIOCost, BufferCost, HashGroupCost
	t.Cleanup(func() {
		SQLConfig, hjMemTracker = config, tracker
		SeqGetCost, RandGetCost, SeqIOCost, RandIOCost, BufferCost, HashGroupCost = seqGet, randGet, seqIO, randIO, buffer, hashGroup
	})
	Init(option.GetDefaultSQLOptions())
	base, err := bm.GetBase(uuid.NewString(), true)
	require.NoError(t, err)
	t.Cleanup(base.Close)
	t.Cleanup(bm.Shutdown)
	createTable := func(name string, columns []*sqltypes.Column) *bm.Table {
		id, err := base.CreateTableWithColumns(name, nil, columns)
		require.NoError(t, err)
		table, err := base.GetTableByID(id, false, nil)
		require.NoError(t, err)
		return table
	}
	target := createTable("LinkedTarget", []*sqltypes.Column{{Name: "Match", Type: "text"}, {Name: "Value", Type: "float64"}, {Name: "Gate", Type: "int64"}})
	source := createTable("LinkedSource", []*sqltypes.Column{{Name: "Match", Type: "text"}})
	match, value, gate := target.ColumnsByName["Match"].Key, target.ColumnsByName["Value"].Key, target.ColumnsByName["Gate"].Key
	_, err = target.Insert(context.Background(), []sqltypes.Row{
		{match: "a", value: float64(100), gate: int64(0)}, {match: "a", gate: int64(1)}, {match: "a", value: float64(2), gate: int64(1)}, {match: "a", value: float64(4), gate: int64(1)},
	}, nil)
	require.NoError(t, err)
	_, err = source.Insert(context.Background(), []sqltypes.Row{{source.ColumnsByName["Match"].Key: "a"}, {source.ColumnsByName["Match"].Key: "missing"}}, nil)
	require.NoError(t, err)
	link, err := source.CreateColumn("Linked", "auto-link", map[string]any{"other_table_id": target.Id, "table1_key": source.ColumnsByName["Match"].Key, "table2_key": match, "display_column_key": value})
	require.NoError(t, err)
	var countKey string
	for _, tc := range []struct{ name, formula, method string }{{"Lookup", "lookup", ""}, {"Sum", "rollup", "sum"}, {"Average", "rollup", "average"}, {"Count", "rollup", "count"}, {"Links", "count_links", ""}} {
		data := map[string]any{
			"formula": tc.formula, "summary_method": tc.method, "link_column_key": link,
			"include_condition": true, "condition_conjunction": "And", "conditions": []any{linkCondition(gate, "greater", float64(0))},
		}
		if tc.formula == "lookup" {
			data["level1_linked_table_column_key"] = value
		} else if tc.formula == "rollup" {
			data["column_key_in_linked_record"] = value
		}
		key, err := source.CreateColumn(tc.name, "link-formula", data)
		require.NoError(t, err)
		if tc.name == "Links" {
			countKey = key
		}
	}
	querySQL := "SELECT `Lookup`, `Sum`, `Average`, `Count`, `Links`, `Linked` FROM LinkedSource ORDER BY _pk"
	query := func(sql string) ([]map[string]any, *queryContext, []string) {
		node, err := parser.Parse(sql)
		require.NoError(t, err)
		stmt := node.(*ast.SelectStmt)
		bases := NewBases()
		bases.KV[base.ID] = base
		qc := NewQueryContext(context.Background(), bases)
		require.NoError(t, CheckSelectStmt(qc, stmt, nil, Flags{}))
		logical, err := buildSelectPlan(qc, stmt, Flags{})
		require.NoError(t, err)
		var joinKinds []string
		var inspect func(*plan.PlanNode)
		inspect = func(node *plan.PlanNode) {
			var links []*plan.AutoLinkPlan
			switch op := node.Op.(type) {
			case *plan.TableScanOp:
				links = op.AutoLinks
			case *plan.IndexScanOp:
				links = op.AutoLinks
			}
			for _, link := range links {
				switch link.JoinPlan.Op.(type) {
				case *plan.HashJoinOp:
					joinKinds = append(joinKinds, "hash")
				case *plan.LoopJoinOp:
					joinKinds = append(joinKinds, "loop")
				}
			}
			for _, child := range node.Children {
				inspect(child)
			}
		}
		inspect(logical)
		physical := buildPhysicalPlan(qc, logical, nil)
		defer ReleaseHashJoinMemory(physical.MemSize)
		data, err := execute.Execute(physical)
		require.NoError(t, err)
		var raw []map[string]any
		require.NoError(t, sonic.Unmarshal(data, &raw))
		rows := make([]map[string]any, len(raw))
		for i, row := range raw {
			rows[i] = make(map[string]any)
			for _, column := range qc.metadata.Columns {
				rows[i][column.Name] = row[column.ID]
			}
		}
		return rows, qc, joinKinds
	}
	check := func(expectedJoin string) {
		rows, qc, joinKinds := query(querySQL)
		require.Equal(t, []string{expectedJoin}, joinKinds)
		require.Len(t, qc.autoLinks[MakeTableKey(base.ID, source.Name)], 1)
		require.Len(t, rows, 2)
		require.Equal(t, []any{float64(2), float64(4)}, rows[0]["Lookup"])
		require.Equal(t, float64(6), rows[0]["Sum"])
		require.Equal(t, float64(2), rows[0]["Average"])
		require.Equal(t, float64(2), rows[0]["Count"])
		require.Equal(t, float64(3), rows[0]["Links"])
		require.Len(t, rows[0]["Linked"], 4)
		require.Equal(t, []any{}, rows[1]["Lookup"])
		require.Nil(t, rows[1]["Sum"])
		require.Equal(t, float64(0), rows[1]["Links"])
		rows, qc, _ = query("SELECT `Sum`, `Links` FROM LinkedSource WHERE `Sum` > 0 ORDER BY _pk")
		require.Len(t, rows, 1)
		require.Equal(t, float64(6), rows[0]["Sum"])
		require.Equal(t, float64(3), rows[0]["Links"])
		prepared := qc.autoLinks[MakeTableKey(base.ID, source.Name)]
		require.False(t, prepared[0].ComputeAutoLink)
	}
	require.NoError(t, target.UpdateStats(false))
	check("hash")
	// A cached plan is reused only while the generated predicate text is unchanged.
	checked := func() (*queryContext, *ast.SelectStmt) {
		node, err := parser.Parse(querySQL)
		require.NoError(t, err)
		stmt := node.(*ast.SelectStmt)
		bases := NewBases()
		bases.KV[base.ID] = base
		qc := NewQueryContext(context.Background(), bases)
		require.NoError(t, CheckSelectStmt(qc, stmt, nil, Flags{}))
		return qc, stmt
	}
	qc, stmt := checked()
	require.Nil(t, qc.planCacheItem.Plan)
	logical, err := buildSelectPlan(qc, stmt, Flags{})
	require.NoError(t, err)
	updateCachedPlan(qc.planCacheItem, logical)
	qc, stmt = checked()
	require.Same(t, logical, qc.planCacheItem.Plan)
	// Simulate a relative-date predicate that compiles differently on another day.
	qc.autoLinks[MakeTableKey(base.ID, source.Name)][0].LinkFormulas[0].FilterSQL += " "
	qc.planCacheItem.Plan = nil
	require.NoError(t, checkCachedPlan(qc, stmt, nil, Flags{}))
	require.Nil(t, qc.planCacheItem.Plan)
	require.NoError(t, target.CreateIndex(context.Background(), false, []string{"Match"}))
	// Force the indexed fallback without changing production planner costs.
	hjMemTracker.limitBytes = 1
	hjMemTracker.Consume(1)
	check("loop")
	require.NoError(t, source.UpdateColumn(countKey, "", "", map[string]any{"conditions": []any{linkCondition(gate, "greater", float64(10))}}))
	rows, _, _ := query(querySQL)
	require.Equal(t, float64(0), rows[0]["Links"])
	require.Equal(t, float64(6), rows[0]["Sum"])
	require.NoError(t, source.UpdateColumn(countKey, "", "", map[string]any{"include_condition": false}))
	rows, _, _ = query(querySQL)
	require.Equal(t, float64(4), rows[0]["Links"])
}

func linkFilterTable() *bm.Table {
	table := &bm.Table{Base: &bm.Base{ID: "base"}, Id: "target", Name: "Target",
		ColumnsByKey: make(map[string]*sqltypes.Column), ColumnsByName: make(map[string]*sqltypes.Column)}
	for _, column := range []*sqltypes.Column{
		{Key: "name", Name: "Name", Type: "text"},
		{Key: "number", Name: "Number", Type: "float64"},
		{Key: "integer", Name: "Integer", Type: "int64"},
		{Key: "float", Name: "Float", Type: "float32"},
		{Key: "flag", Name: "Flag", Type: "bool"},
		{Key: "date", Name: "Date", Type: "datetime"},
		{Key: "select", Name: "Select", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "Alpha"}, map[string]any{"id": "b", "name": "Beta"}}}},
		{Key: "multi", Name: "Multi", Type: "multiple-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "Alpha"}, map[string]any{"id": "b", "name": "Beta"}}}},
		{Key: "unconfigured", Name: "Unconfigured", Type: "single-select"},
		{Key: "quoted", Name: "Quoted", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "q", "name": "O'Brien"}}}},
		{Key: "same", Name: "Same", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "Same"}, map[string]any{"id": "b", "name": "Same"}}}},
		{Key: "sameMulti", Name: "SameMulti", Type: "multiple-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "Same"}, map[string]any{"id": "b", "name": "Same"}}}},
		{Key: "quotedID", Name: "QuotedID", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "'a", "name": "Quote"}, map[string]any{"id": "a", "name": "Plain"}}}},
		{Key: "virtual", Name: "Virtual", Type: "link-formula", Data: map[string]any{"result_type": "float64"}},
	} {
		column.Kind = sqltypes.SeaTableTypeToKind(column.Type)
		column.FillColumnKind(nil)
		table.Columns = append(table.Columns, column)
		table.ColumnsByKey[column.Key], table.ColumnsByName[column.Name] = column, column
	}
	return table
}

func linkCondition(key, predicate string, value any) map[string]any {
	return map[string]any{"column_key": key, "filter_predicate": predicate, "filter_term": value}
}

func TestLinkFormulaFilterCompilation(t *testing.T) {
	date := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		condition map[string]any
		row       sqltypes.Row
		want      bool
	}{
		{"text", linkCondition("name", "is", "O'Brien"), sqltypes.Row{"name": "O'Brien"}, true},
		{"backslash", linkCondition("name", "is", `a\b`), sqltypes.Row{"name": `a\b`}, true},
		{"contains quote", linkCondition("name", "contains", "O'Brien"), sqltypes.Row{"name": "Hi O'Brien"}, true},
		{"number", linkCondition("number", "greater", float64(2)), sqltypes.Row{"number": float64(3)}, true},
		{"integer", linkCondition("integer", "greater", float64(2)), sqltypes.Row{"integer": int64(3)}, true},
		{"int64 maximum not equal to upper bound", linkCondition("integer", "equal", float64(1<<63)), sqltypes.Row{"integer": int64(math.MaxInt64)}, false},
		{"int64 maximum less than upper bound", linkCondition("integer", "less", float64(1<<63)), sqltypes.Row{"integer": int64(math.MaxInt64)}, true},
		{"int64 minimum equal to lower bound", linkCondition("integer", "equal", float64(math.MinInt64)), sqltypes.Row{"integer": int64(math.MinInt64)}, true},
		{"int64 neighbor not equal to lower bound", linkCondition("integer", "equal", float64(math.MinInt64)), sqltypes.Row{"integer": int64(math.MinInt64 + 1)}, false},
		{"int64 exact term near upper bound", linkCondition("integer", "equal", float64(1<<63-1024)), sqltypes.Row{"integer": int64(1<<63 - 1024)}, true},
		{"float32", linkCondition("float", "less", float64(2)), sqltypes.Row{"float": float32(1)}, true},
		{"float32 decimal", linkCondition("float", "equal", float64(0.1)), sqltypes.Row{"float": float32(0.1)}, true},
		{"float32 decimal bound", linkCondition("float", "greater", float64(0.1)), sqltypes.Row{"float": float32(0.1)}, false},
		{"float32 negative decimal", linkCondition("float", "equal", float64(-0.1)), sqltypes.Row{"float": float32(-0.1)}, true},
		{"negative integer", linkCondition("integer", "greater", float64(-2)), sqltypes.Row{"integer": int64(-1)}, true},
		{"float32 large", linkCondition("float", "equal", float64(1e20)), sqltypes.Row{"float": float32(1e20)}, true},
		{"float32 positive infinity not equal to finite term", linkCondition("float", "equal", float64(1e40)), sqltypes.Row{"float": float32(math.Inf(1))}, false},
		{"float32 negative infinity not equal to finite term", linkCondition("float", "equal", float64(-1e40)), sqltypes.Row{"float": float32(math.Inf(-1))}, false},
		{"negative large number", linkCondition("number", "less", float64(-1e20)), sqltypes.Row{"number": float64(-2e20)}, true},
		{"bool", linkCondition("flag", "is", true), sqltypes.Row{"flag": true}, true},
		{"single select", linkCondition("select", "is", "a"), sqltypes.Row{"select": "a"}, true},
		{"quoted select", linkCondition("quoted", "is", "q"), sqltypes.Row{"quoted": "q"}, true},
		{"leading quote text", linkCondition("name", "is", "'a"), sqltypes.Row{"name": "'a"}, true},
		{"leading quote text other", linkCondition("name", "is", "'a"), sqltypes.Row{"name": "a"}, false},
		{"quoted option id", linkCondition("quotedID", "is", "'a"), sqltypes.Row{"quotedID": "'a"}, true},
		{"quoted option id other", linkCondition("quotedID", "is", "'a"), sqltypes.Row{"quotedID": "a"}, false},
		{"duplicate option", linkCondition("same", "is", "a"), sqltypes.Row{"same": "a"}, true},
		{"duplicate option other", linkCondition("same", "is", "a"), sqltypes.Row{"same": "b"}, false},
		{"duplicate option any", linkCondition("same", "is_any_of", []any{"a"}), sqltypes.Row{"same": "b"}, false},
		{"duplicate multi option", linkCondition("sameMulti", "has_any_of", []any{"a"}), sqltypes.Row{"sameMulti": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a"}}}, true},
		{"duplicate multi option other", linkCondition("sameMulti", "has_any_of", []any{"a"}), sqltypes.Row{"sameMulti": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"b"}}}, false},
		{"unconfigured select", linkCondition("unconfigured", "is_empty", nil), sqltypes.Row{}, true},
		{"multi select", linkCondition("multi", "has_all_of", []any{"a", "b"}), sqltypes.Row{"multi": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a", "b"}}}, true},
		{"null", linkCondition("name", "is_empty", nil), sqltypes.Row{}, true},
		{"date", map[string]any{"column_key": "date", "filter_predicate": "is", "filter_term": "2026-11-16", "filter_term_modifier": "exact_date"}, sqltypes.Row{"date": date}, true},
		{"rejected row", linkCondition("integer", "greater", float64(2)), sqltypes.Row{"integer": int64(1)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := &sqltypes.Column{Data: map[string]any{"include_condition": true, "conditions": []any{tc.condition}}}
			filter, filterSQL, keys, err := prepareLinkFormulaFilter(linkFilterTable(), column, nil)
			require.NoError(t, err)
			require.NotNil(t, filter)
			require.NotEmpty(t, filterSQL)
			require.Contains(t, keys, tc.condition["column_key"])
			row := sqltypes.NewJointRow()
			row.AddChild(0, sqltypes.Row{"name": "wrong source", "integer": int64(-1)})
			row.AddChild(1, tc.row)
			kind, value, err := filter.Eval(row)
			require.NoError(t, err)
			require.Equal(t, sqltypes.KindBool, kind)
			require.Equal(t, tc.want, value)
		})
	}
}

func TestLinkFormulaFilterConjunction(t *testing.T) {
	for _, tc := range []struct {
		conjunction string
		row         sqltypes.Row
		want        bool
	}{
		{"And", sqltypes.Row{"integer": int64(3), "name": "pass"}, true},
		{"And", sqltypes.Row{"integer": int64(3), "name": "fail"}, false},
		{"Or", sqltypes.Row{"integer": int64(3), "name": "fail"}, true},
		{"Or", sqltypes.Row{"integer": int64(1), "name": "fail"}, false},
	} {
		column := &sqltypes.Column{Data: map[string]any{"include_condition": true, "condition_conjunction": tc.conjunction, "conditions": []any{
			linkCondition("integer", "greater", float64(2)), linkCondition("name", "is", "pass"),
		}}}
		filter, _, _, err := prepareLinkFormulaFilter(linkFilterTable(), column, nil)
		require.NoError(t, err)
		row := sqltypes.NewJointRow()
		row.AddChild(1, tc.row)
		_, value, err := filter.Eval(row)
		require.NoError(t, err)
		require.Equal(t, tc.want, value)
	}
}

func linkConditionGroup(conjunction string, filters ...any) map[string]any {
	return map[string]any{"filter_conjunction": conjunction, "filters": filters}
}

func TestLinkFormulaFilterGroups(t *testing.T) {
	column := &sqltypes.Column{Data: map[string]any{"include_condition": true, "condition_conjunction": "And", "conditions": []any{
		linkConditionGroup("\t And \n", linkCondition("integer", "greater", float64(0)), linkCondition("integer", "less", float64(2))),
		linkConditionGroup("Or", linkCondition("number", "equal", float64(2)), linkCondition("number", "equal", float64(4))),
		linkConditionGroup("", linkCondition("name", "is", "pass")),
	}}}
	filter, _, _, err := prepareLinkFormulaFilter(linkFilterTable(), column, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		row  sqltypes.Row
		want bool
	}{
		{sqltypes.Row{"integer": int64(1), "number": float64(2), "name": "pass"}, true},
		{sqltypes.Row{"integer": int64(1), "number": float64(4), "name": "pass"}, true},
		{sqltypes.Row{"integer": int64(1), "number": float64(3), "name": "pass"}, false},
		{sqltypes.Row{"integer": int64(0), "number": float64(2), "name": "pass"}, false},
		{sqltypes.Row{"integer": int64(2), "number": float64(2), "name": "pass"}, false},
		{sqltypes.Row{"integer": int64(1), "number": float64(2), "name": "fail"}, false},
	} {
		row := sqltypes.NewJointRow()
		row.AddChild(1, tc.row)
		_, value, err := filter.Eval(row)
		require.NoError(t, err)
		require.Equal(t, tc.want, value, "row %v", tc.row)
	}
}

func TestLinkFormulaFilterConfiguration(t *testing.T) {
	for _, data := range []map[string]any{
		nil,
		{"include_condition": false, "conditions": "ignored"},
		{"include_condition": true},
		{"include_condition": true, "conditions": []any{}},
	} {
		filter, filterSQL, keys, err := prepareLinkFormulaFilter(linkFilterTable(), &sqltypes.Column{Data: data}, nil)
		require.NoError(t, err)
		require.Nil(t, filter)
		require.Empty(t, filterSQL)
		require.Empty(t, keys)
	}
	for _, data := range []map[string]any{
		{"include_condition": true, "conditions": "invalid"},
		{"include_condition": true, "conditions": []any{nil}},
		{"include_condition": true, "conditions": []any{linkCondition("missing", "is", "a")}},
		{"include_condition": true, "conditions": []any{linkCondition("name", "unknown", "a")}},
		{"include_condition": true, "conditions": []any{linkCondition("virtual", "greater", float64(2))}},
		{"include_condition": true, "conditions": []any{linkConditionGroup("Xor", linkCondition("integer", "greater", float64(0)), linkCondition("name", "is", "a"))}},
	} {
		_, _, _, err := prepareLinkFormulaFilter(linkFilterTable(), &sqltypes.Column{Data: data}, nil)
		require.Error(t, err)
	}
}

func TestLinkFormulaFilterReadColumns(t *testing.T) {
	p := &plan.AutoLinkPlan{DstMatchColumnKey: "match", LinkFormulas: []plan.LinkFormula{
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{TargetColumnKey: "value"}, FilterColumns: []string{"condition", "value"}},
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{TargetColumnKey: "_pk"}, FilterColumns: []string{"condition", "other"}},
	}}
	require.ElementsMatch(t, []string{"_pk", "match", "value", "condition", "other"}, autoLinkRefKeys(p))
}
