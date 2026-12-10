package optimizer

import (
	"context"
	"fmt"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/formula"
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
	column := &sqltypes.Column{Key: "count", Type: "link-formula", Data: map[string]any{
		"formula": "countlinks", "link_column_key": "link",
	}}
	_, info, err := table.ResolveLinkFormula(column)
	require.NoError(t, err)
	require.Equal(t, "countlinks", info.Formula)
	require.Empty(t, info.TargetColumnKey)
	require.Equal(t, sqltypes.KindInt, column.Kind)
	require.Equal(t, "int64", column.DataString("result_type"))
	require.Equal(t, "int64", column.DataString("array_type"))
	column.Data.(map[string]any)["formula"] = "count_links"
	_, _, err = table.ResolveLinkFormula(column)
	require.ErrorContains(t, err, "unsupported link formula: count_links")
}

func TestLinkFormulaConditionResolution(t *testing.T) {
	match := &sqltypes.Column{Key: "match", Name: "match", Type: "text", Kind: sqltypes.KindString}
	link := &sqltypes.Column{Key: "link", Type: "auto-link", Data: map[string]any{
		"other_table_id": "self", "table1_key": "match", "table2_key": "match", "display_column_key": "match",
	}}
	count := &sqltypes.Column{Key: "count", Type: "link-formula", Data: map[string]any{"formula": "countlinks", "link_column_key": "link"}}
	table := &bm.Table{Base: &bm.Base{}, Id: "self", ColumnsByKey: map[string]*sqltypes.Column{"match": match, "link": link, "count": count}}
	for _, formulaData := range []map[string]any{
		{"formula": "countlinks"},
		{"formula": "rollup", "summary_method": "count", "column_key_in_linked_record": "match"},
		{"formula": "lookup", "level1_linked_table_column_key": "match"},
	} {
		for _, tc := range []struct {
			name       string
			include    bool
			conditions []any
			wantErr    string
		}{
			{"valid", true, []any{linkCondition("match", "is", "a")}, ""},
			{"valid group", true, []any{linkConditionGroup("And", linkCondition("match", "is", "a"))}, ""},
			{"auto-link", true, []any{linkCondition("link", "is_empty", nil)}, "link-formula Filtered: unsupported filter column type auto-link"},
			{"link-formula", true, []any{linkCondition("count", "greater", float64(0))}, "link-formula Filtered: unsupported filter column type link-formula"},
			{"grouped auto-link", true, []any{linkConditionGroup("And", linkCondition("match", "is", "a")), linkConditionGroup("Or", linkCondition("link", "is_empty", nil))}, "unsupported filter column type auto-link"},
			{"grouped link-formula", true, []any{linkConditionGroup("And", linkCondition("match", "is", "a"), linkCondition("count", "greater", float64(0)))}, "unsupported filter column type link-formula"},
			{"missing", true, []any{linkCondition("missing", "is", "a")}, "link-formula Filtered: filter column missing does not exist"},
			{"not included", false, []any{linkCondition("link", "is_empty", nil), linkCondition("missing", "is", "a")}, ""},
		} {
			t.Run(formulaData["formula"].(string)+"/"+tc.name, func(t *testing.T) {
				data := map[string]any{"link_column_key": "link", "include_condition": tc.include, "conditions": tc.conditions}
				maps.Copy(data, formulaData)
				column := &sqltypes.Column{Key: "filtered", Name: "Filtered", Type: "link-formula", Data: data}
				_, _, err := table.ResolveLinkFormula(column)
				if tc.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.wantErr)
				}
			})
		}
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
	const gateName = "Owner's `Gate`"
	target := createTable("LinkedTarget", []*sqltypes.Column{{Name: "Match", Type: "int64"}, {Name: "Value", Type: "float64"}, {Name: gateName, Type: "int64"}})
	source := createTable("LinkedSource", []*sqltypes.Column{{Name: "Match", Type: "int64"}})
	match, value, gate := target.ColumnsByName["Match"].Key, target.ColumnsByName["Value"].Key, target.ColumnsByName[gateName].Key
	_, err = target.Insert(context.Background(), []sqltypes.Row{
		{match: int64(1), value: float64(100), gate: int64(0)}, {match: int64(1), gate: int64(1)}, {match: int64(1), value: float64(2), gate: int64(1)}, {match: int64(1), value: float64(4), gate: int64(1)},
	}, nil)
	require.NoError(t, err)
	_, err = source.Insert(context.Background(), []sqltypes.Row{{source.ColumnsByName["Match"].Key: int64(1)}, {source.ColumnsByName["Match"].Key: int64(2)}}, nil)
	require.NoError(t, err)
	link, err := source.CreateColumn("Linked", "auto-link", map[string]any{"other_table_id": target.Id, "table1_key": source.ColumnsByName["Match"].Key, "table2_key": match, "display_column_key": value})
	require.NoError(t, err)
	var countKey string
	for _, tc := range []struct{ name, formula, method string }{{"Lookup", "lookup", ""}, {"Sum", "rollup", "sum"}, {"Average", "rollup", "average"}, {"Count", "rollup", "count"}, {"Links", "countlinks", ""}} {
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
	previousCache := planCache
	planCache = newPlanCache()
	t.Cleanup(func() { planCache = previousCache })
	checked := func(sql string) (*queryContext, *ast.SelectStmt) {
		node, err := parser.Parse(sql)
		require.NoError(t, err)
		stmt := node.(*ast.SelectStmt)
		bases := NewBases()
		bases.KV[base.ID] = base
		qc := NewQueryContext(context.Background(), bases)
		require.NoError(t, CheckSelectStmt(qc, stmt, nil, Flags{}))
		return qc, stmt
	}
	qc, stmt := checked(querySQL)
	require.Equal(t, PlanCacheItem{}, qc.planCacheItem)
	logical, err := buildSelectPlan(qc, stmt, Flags{})
	require.NoError(t, err)
	updateCachedPlan(qc.planCacheItem, logical)
	_, found := planCache.Get(stmt.Hash)
	require.False(t, found)

	for _, sql := range []string{
		"SELECT `Match` FROM LinkedSource ORDER BY _pk",
		"SELECT `Linked` FROM LinkedSource ORDER BY _pk",
	} {
		qc, stmt := checked(sql)
		logical, err := buildSelectPlan(qc, stmt, Flags{})
		require.NoError(t, err)
		updateCachedPlan(qc.planCacheItem, logical)
		qc, _ = checked(sql)
		require.Same(t, logical, qc.planCacheItem.Plan)
	}

	// Seed an entry with the same dependencies under the filtered SQL's hash.
	// A lookup would move it to the head, even if the plan were not reused.
	plain, _ := checked("SELECT `Linked` FROM LinkedSource ORDER BY _pk")
	filteredEntry := plain.planCacheItem
	filteredEntry.Key = stmt.Hash
	planCache.Set(filteredEntry)
	planCache.Set(plain.planCacheItem)
	qc, _ = checked(querySQL)
	require.Equal(t, PlanCacheItem{}, qc.planCacheItem)
	require.Equal(t, plain.planCacheItem.Key, planCache.head.next.Key)
	updateCachedPlan(qc.planCacheItem, logical)
	cached, found := planCache.Get(stmt.Hash)
	require.True(t, found)
	require.Same(t, filteredEntry.Plan, cached.Plan)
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

	require.NoError(t, source.UpdateColumn(countKey, "", "", map[string]any{
		"include_condition": true, "conditions": []any{linkCondition(gate, "greater", nil)},
	}))
	const noPredicateSQL = "SELECT `Links` FROM LinkedSource ORDER BY _pk"
	rows, _, _ = query(noPredicateSQL)
	require.Equal(t, float64(4), rows[0]["Links"])
	qc, stmt = checked(noPredicateSQL)
	require.Equal(t, stmt.Hash, qc.planCacheItem.Key)
	logical, err = buildSelectPlan(qc, stmt, Flags{})
	require.NoError(t, err)
	updateCachedPlan(qc.planCacheItem, logical)
	qc, _ = checked(noPredicateSQL)
	require.Same(t, logical, qc.planCacheItem.Plan)
}

func TestLinkFormulaFilterPreservesLookupOrder(t *testing.T) {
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

	options, ids := make([]any, 56), make([]any, 56)
	for i := range ids {
		id := fmt.Sprintf("%04d", len(ids)-i)
		ids[i] = id
		options[i] = map[string]any{"id": id, "name": "Option " + id}
	}
	selections := &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: ids}
	// Chunked values are shared by the filter and lookup.
	require.Greater(t, sqltypes.SizeOf(selections), bm.ChunkThreshold)
	tableID, err := base.CreateTableWithColumns("LinkedOrder", nil, []*sqltypes.Column{
		{Name: "Match", Type: "text"},
		{Name: "Choices", Type: "multiple-select", Data: map[string]any{"options": options}},
	})
	require.NoError(t, err)
	table, err := base.GetTableByID(tableID, false, nil)
	require.NoError(t, err)
	match, choices := table.ColumnsByName["Match"].Key, table.ColumnsByName["Choices"].Key
	_, err = table.Insert(context.Background(), []sqltypes.Row{{match: "a", choices: selections}}, nil)
	require.NoError(t, err)
	link, err := table.CreateColumn("Linked", "auto-link", map[string]any{
		"other_table_id": tableID, "table1_key": match, "table2_key": match, "display_column_key": match,
	})
	require.NoError(t, err)
	_, err = table.CreateColumn("Lookup", "link-formula", map[string]any{
		"formula": "lookup", "link_column_key": link, "level1_linked_table_column_key": choices,
	})
	require.NoError(t, err)
	_, err = table.CreateColumn("Links", "link-formula", map[string]any{
		"formula": "countlinks", "link_column_key": link, "include_condition": true,
		"conditions": []any{linkCondition(choices, "is_exactly", ids)},
	})
	require.NoError(t, err)
	require.NoError(t, table.UpdateStats(true))

	query := func(sql string) map[string]any {
		node, err := parser.Parse(sql)
		require.NoError(t, err)
		stmt := node.(*ast.SelectStmt)
		bases := NewBases()
		bases.KV[base.ID] = base
		qc := NewQueryContext(context.Background(), bases)
		require.NoError(t, CheckSelectStmt(qc, stmt, nil, Flags{}))
		logical, err := buildSelectPlan(qc, stmt, Flags{})
		require.NoError(t, err)
		physical := buildPhysicalPlan(qc, logical, nil)
		defer ReleaseHashJoinMemory(physical.MemSize)
		data, err := execute.Execute(physical)
		require.NoError(t, err)
		var raw []map[string]any
		require.NoError(t, sonic.Unmarshal(data, &raw))
		require.Len(t, raw, 1)
		row := make(map[string]any, len(qc.metadata.Columns))
		for _, column := range qc.metadata.Columns {
			row[column.Name] = raw[0][column.ID]
		}
		return row
	}
	require.Equal(t, ids, query("SELECT `Lookup` FROM LinkedOrder")["Lookup"])
	row := query("SELECT `Lookup`, `Links` FROM LinkedOrder")
	require.Equal(t, float64(1), row["Links"])
	require.Equal(t, ids, row["Lookup"])
}

func linkFilterTable() *bm.Table {
	table := &bm.Table{Base: &bm.Base{ID: "base"}, Id: "target", Name: "Target",
		ColumnsByKey: make(map[string]*sqltypes.Column), ColumnsByName: make(map[string]*sqltypes.Column)}
	for _, column := range []*sqltypes.Column{
		{Key: "name", Name: "Bob's `Display Name`", Type: "text"},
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
		{Key: "texts", Name: "Texts", Type: "list", Data: map[string]any{"list_type": "text"}},
		{Key: "integers", Name: "Integers", Type: "list", Data: map[string]any{"list_type": "int64"}},
		{Key: "floats", Name: "Floats", Type: "list", Data: map[string]any{"list_type": "float32"}},
		{Key: "flags", Name: "Flags", Type: "list", Data: map[string]any{"list_type": "bool"}},
		{Key: "dates", Name: "Dates", Type: "list", Data: map[string]any{"list_type": "datetime"}},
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
		{"int64 minimum equal to lower bound", linkCondition("integer", "equal", float64(math.MinInt64)), sqltypes.Row{"integer": int64(math.MinInt64)}, true},
		{"int64 exact term near upper bound", linkCondition("integer", "equal", float64(1<<63-1024)), sqltypes.Row{"integer": int64(1<<63 - 1024)}, true},
		{"typed int64", linkCondition("integer", "equal", int64(math.MaxInt64-1)), sqltypes.Row{"integer": int64(math.MaxInt64 - 1)}, true},
		{"typed int64 neighbor", linkCondition("integer", "equal", int64(math.MaxInt64-1)), sqltypes.Row{"integer": int64(math.MaxInt64)}, false},
		{"int64 fractional bound", linkCondition("integer", "less", float64(1.5)), sqltypes.Row{"integer": int64(1)}, true},
		{"int64 fractional equality", linkCondition("integer", "equal", float64(1.5)), sqltypes.Row{"integer": int64(1)}, false},
		{"typed float32", linkCondition("float", "equal", float32(-0.1)), sqltypes.Row{"float": float32(-0.1)}, true},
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
		{"false bool includes null", linkCondition("flag", "is", false), sqltypes.Row{}, true},
		{"false bool excludes true", linkCondition("flag", "is", false), sqltypes.Row{"flag": true}, false},
		{"single select", linkCondition("select", "is", "a"), sqltypes.Row{"select": "a"}, true},
		{"unknown option is not a display name", linkCondition("select", "is", "Alpha"), sqltypes.Row{"select": "a"}, false},
		{"unknown option excluded", linkCondition("select", "is_any_of", []any{"Alpha", "b"}), sqltypes.Row{"select": "a"}, false},
		{"known option retained", linkCondition("select", "is_any_of", []any{"Alpha", "b"}), sqltypes.Row{"select": "b"}, true},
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
		{"unknown multi option", linkCondition("multi", "has_all_of", []any{"a", "Beta"}), sqltypes.Row{"multi": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a", "b"}}}, false},
		{"null", linkCondition("name", "is_empty", nil), sqltypes.Row{}, true},
		{"date", map[string]any{"column_key": "date", "filter_predicate": "is", "filter_term": "2026-11-16", "filter_term_modifier": "exact_date"}, sqltypes.Row{"date": date}, true},
		{"date is not", map[string]any{"column_key": "date", "filter_predicate": "is_not", "filter_term": "2026-11-16", "filter_term_modifier": "exact_date"}, sqltypes.Row{"date": date}, false},
		{"rejected row", linkCondition("integer", "greater", float64(2)), sqltypes.Row{"integer": int64(1)}, false},
		{"text list any", linkCondition("texts", "has_any_of", []any{"x", "b"}), sqltypes.Row{"texts": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a", "b"}}}, true},
		{"text list any other", linkCondition("texts", "has_any_of", []any{"x", "b"}), sqltypes.Row{"texts": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a"}}}, false},
		{"int64 list all", linkCondition("integers", "has_all_of", []any{float64(1), float64(2)}), sqltypes.Row{"integers": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindInt, Elements: []any{int64(1), int64(2), int64(3)}}}, true},
		{"int64 list all missing", linkCondition("integers", "has_all_of", []any{float64(1), float64(2)}), sqltypes.Row{"integers": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindInt, Elements: []any{int64(1), int64(3)}}}, false},
		{"float32 list decimal", linkCondition("floats", "has_any_of", []any{float64(0.1)}), sqltypes.Row{"floats": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindFloat32, Elements: []any{float32(0.1)}}}, true},
		{"float32 list decimal other", linkCondition("floats", "has_any_of", []any{float64(0.1)}), sqltypes.Row{"floats": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindFloat32, Elements: []any{float32(0.2)}}}, false},
		{"bool list none scalar", linkCondition("flags", "has_none_of", true), sqltypes.Row{"flags": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindBool, Elements: []any{false}}}, true},
		{"bool list none scalar other", linkCondition("flags", "has_none_of", true), sqltypes.Row{"flags": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindBool, Elements: []any{false, true}}}, false},
		{"datetime list exactly", linkCondition("dates", "is_exactly", []any{"2026-11-16T12:00:00Z"}), sqltypes.Row{"dates": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindTime, Elements: []any{date}}}, true},
		{"datetime list exactly other", linkCondition("dates", "is_exactly", []any{"2026-11-16T12:00:00Z"}), sqltypes.Row{"dates": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindTime, Elements: []any{date, date.AddDate(0, 0, 1)}}}, false},
		{"list empty", linkCondition("texts", "is_empty", nil), sqltypes.Row{}, true},
		{"list empty other", linkCondition("texts", "is_empty", nil), sqltypes.Row{"texts": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: []any{"a"}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := &sqltypes.Column{Data: map[string]any{"include_condition": true, "conditions": []any{tc.condition}}}
			filter, keys, err := prepareLinkFormulaFilter(linkFilterTable(), column)
			require.NoError(t, err)
			require.NotNil(t, filter)
			require.Contains(t, keys, tc.condition["column_key"])
			row := sqltypes.NewJointRow()
			row.AddChild(0, sqltypes.Row{"name": "wrong source", "integer": int64(-1), "flag": true})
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
		{" \tAnD \n", sqltypes.Row{"integer": int64(3), "name": "pass"}, true},
		{"And", sqltypes.Row{"integer": int64(3), "name": "fail"}, false},
		{" \tOr ", sqltypes.Row{"integer": int64(3), "name": "fail"}, true},
		{"Or", sqltypes.Row{"integer": int64(1), "name": "fail"}, false},
	} {
		column := &sqltypes.Column{Data: map[string]any{"include_condition": true, "condition_conjunction": tc.conjunction, "conditions": []any{
			linkCondition("integer", "greater", float64(2)), linkCondition("name", "is", "pass"),
		}}}
		filter, _, err := prepareLinkFormulaFilter(linkFilterTable(), column)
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
		linkConditionGroup("Xor", linkCondition("name", "is", "pass"), linkCondition("number", "equal", nil)),
	}}}
	filter, _, err := prepareLinkFormulaFilter(linkFilterTable(), column)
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
		{"include_condition": true, "condition_conjunction": "Xor", "conditions": []any{linkCondition("name", "is", nil), linkCondition("name", "contains", "")}},
		{"include_condition": true, "conditions": []any{linkCondition("select", "is", nil), linkCondition("select", "is", ""), linkCondition("select", "is", []any{})}},
	} {
		filter, keys, err := prepareLinkFormulaFilter(linkFilterTable(), &sqltypes.Column{Data: data})
		require.NoError(t, err)
		require.Nil(t, filter)
		require.Empty(t, keys)
	}
	for _, tc := range []struct {
		name       string
		conditions []any
		wantErr    string
	}{
		{"empty group", []any{linkConditionGroup("And", []any{}...)}, "filter group 1 has no predicates"},
		{"group with missing terms", []any{linkConditionGroup("And", linkCondition("name", "is", nil), linkCondition("name", "contains", ""))}, "filter group 1 has no predicates"},
		{"valid group and empty group", []any{linkConditionGroup("And", linkCondition("name", "is", "pass")), linkConditionGroup("And", []any{}...)}, "filter group 2 has no predicates"},
		{"boolean option term", []any{linkCondition("select", "is", true)}, "filter predicate is does not support option term type bool"},
		{"boolean text list term", []any{linkCondition("texts", "has_any_of", []any{"a", true})}, "filter predicate has_any_of does not support list term type bool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := &sqltypes.Column{Data: map[string]any{
				"include_condition": true, "condition_conjunction": "And", "conditions": tc.conditions,
			}}
			_, _, err := prepareLinkFormulaFilter(linkFilterTable(), column)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
	for _, data := range []map[string]any{
		{"include_condition": true, "conditions": "invalid"},
		{"include_condition": true, "conditions": []any{nil}},
		{"include_condition": true, "conditions": []any{linkCondition("missing", "is", "a")}},
		{"include_condition": true, "conditions": []any{linkCondition("name", "unknown", "a")}},
		{"include_condition": true, "condition_conjunction": "Xor", "conditions": []any{linkCondition("integer", "greater", float64(0)), linkCondition("name", "is", "a")}},
		{"include_condition": true, "condition_conjunction": "Xor", "conditions": []any{
			linkConditionGroup("And", linkCondition("integer", "greater", float64(0))),
			linkConditionGroup("And", linkCondition("name", "is", "a")),
		}},
		{"include_condition": true, "conditions": []any{linkConditionGroup("Xor", linkCondition("integer", "greater", float64(0)), linkCondition("name", "is", "a"))}},
	} {
		_, _, err := prepareLinkFormulaFilter(linkFilterTable(), &sqltypes.Column{Data: data})
		require.Error(t, err)
	}
}

func TestLinkFormulaFilterPublicSQL(t *testing.T) {
	table := linkFilterTable()
	conditions := []any{
		linkCondition("name", "contains", "O'Brien"),
		linkCondition("quoted", "is", "q"),
		linkCondition("multi", "has_all_of", []any{"b", "a"}),
		map[string]any{"column_key": "date", "filter_predicate": "is_not", "filter_term": "2026-11-16", "filter_term_modifier": "exact_date"},
	}
	where, params, err := formula.FilterToTableCondition(table, " AnD ", conditions)
	require.NoError(t, err)
	require.Equal(t, "`Bob's ``Display Name``` ILIKE ? AND `Quoted` = ? AND `Multi` HAS ALL OF (?, ?) AND (`Date` >= ? OR `Date` < ?)", where)
	require.Equal(t, []any{"%O'Brien%", "O'Brien", "Beta", "Alpha", "2026-11-17", "2026-11-16"}, params)

	text := *table.ColumnsByKey["name"]
	text.Name = "Bob\xff"
	table.ColumnsByKey["name"] = &text
	_, _, err = formula.FilterToTableCondition(table, "", conditions[:1])
	require.ErrorContains(t, err, "invalid SQL identifier")
}

func TestLinkFormulaFilterReadColumns(t *testing.T) {
	p := &plan.AutoLinkPlan{DstMatchColumnKeys: []string{"match", "match2"}, LinkFormulas: []plan.LinkFormula{
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{TargetColumnKey: "value"}, FilterColumns: []string{"condition", "value"}},
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{TargetColumnKey: "_pk"}, FilterColumns: []string{"condition", "other"}},
	}}
	require.ElementsMatch(t, []string{"_pk", "match", "match2", "value", "condition", "other"}, autoLinkRefKeys(p))
}
