package execute

import (
	"fmt"
	"testing"
	"time"

	formulaAST "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/stretchr/testify/require"
)

func linkedTestFilter(t *testing.T, condition string) ast.ExprNode {
	node, err := parser.Parse("SELECT 1 FROM t WHERE " + condition)
	require.NoError(t, err)
	filter := node.(*ast.SelectStmt).Where
	columns := sqltypes.Columns{
		"flag": {Key: "flag", Name: "flag", Type: "bool", Kind: sqltypes.KindBool},
		"gate": {Key: "gate", Name: "gate", Type: "int64", Kind: sqltypes.KindInt},
	}
	_, _, err = filter.Check(map[string]*ast.TableNameRef{"b.t": {BaseID: "b", Name: "t"}}, map[string]sqltypes.Columns{"b.t": columns}, nil)
	require.NoError(t, err)
	filter.Walk(func(node formulaAST.Walkable) bool {
		if column, ok := node.(*ast.ColumnNameExpr); ok {
			column.JoinIndex = 1
		}
		return true
	})
	return filter
}

func TestLinkFormulaFilteredOutputs(t *testing.T) {
	column := &sqltypes.Column{Key: "value", Type: "float64", Kind: sqltypes.KindFloat64}
	p := &plan.AutoLinkPlan{ComputeAutoLink: true, DisplayColumnKey: "value", DisplayColumnKind: sqltypes.KindFloat64}
	for _, tc := range []struct{ key, condition string }{{"pass", "flag = true"}, {"other", "flag = false"}, {"empty", "gate > 100"}, {"all", ""}} {
		var filter ast.ExprNode
		if tc.condition != "" {
			filter = linkedTestFilter(t, tc.condition)
		}
		for _, method := range []string{"sum", "average", "count", "min", "max", "concatenate"} {
			p.LinkFormulas = append(p.LinkFormulas, plan.LinkFormula{LinkFormulaInfo: sqltypes.LinkFormulaInfo{
				ColumnKey: tc.key + method, Formula: "rollup", SummaryMethod: method, TargetColumnKey: "value", TargetColumn: column,
			}, Filter: filter})
		}
		p.LinkFormulas = append(p.LinkFormulas,
			plan.LinkFormula{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: tc.key + "lookup", Formula: "lookup", TargetColumnKey: "value", TargetColumn: column, ElmtKind: sqltypes.KindFloat64}, Filter: filter},
			plan.LinkFormula{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: tc.key + "links", Formula: "countlinks"}, Filter: filter},
		)
	}
	calc := newLinkCalculator(p)
	for i, value := range []any{float64(100), nil, float64(2), float64(4)} {
		row := sqltypes.NewJointRow()
		row.AddChild(0, sqltypes.Row{"flag": false, "gate": int64(200)})
		row.AddChild(1, sqltypes.Row{"_pk": int64(i + 1), "flag": i != 0, "gate": int64(i), "value": value})
		require.NoError(t, calc.update(row))
	}
	result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
	require.NoError(t, calc.finish(result))
	require.Len(t, result.AutoLinkValues[0].Elements, 4)
	for key, want := range map[string]any{
		"passsum": float64(6), "passaverage": float64(2), "passcount": int64(2), "passmin": float64(2), "passmax": float64(4), "passconcatenate": "2 4", "passlinks": int64(3),
		"othersum": float64(100), "otheraverage": float64(100), "othercount": int64(1), "otherlinks": int64(1),
		"allsum": float64(106), "allaverage": float64(26.5), "allcount": int64(3), "alllinks": int64(4), "emptylinks": int64(0),
	} {
		require.Equal(t, want, result.FormulaValues[key][0], key)
	}
	for _, method := range []string{"sum", "average", "count", "min", "max", "concatenate"} {
		require.Nil(t, result.FormulaValues["empty"+method][0])
	}
	require.Equal(t, []any{float64(2), float64(4)}, result.FormulaValues["passlookup"][0].(*sqltypes.SQLSlice).Elements)
	require.Equal(t, []any{float64(100)}, result.FormulaValues["otherlookup"][0].(*sqltypes.SQLSlice).Elements)
	require.Empty(t, result.FormulaValues["emptylookup"][0].(*sqltypes.SQLSlice).Elements)

	empty := newLinkCalculator(p)
	row := sqltypes.NewJointRow()
	row.AddChild(0, sqltypes.Row{"_pk": int64(1)})
	require.NoError(t, empty.update(row))
	result = &AutoLinkResult{FormulaValues: make(map[string][]any)}
	require.NoError(t, empty.finish(result))
	require.Equal(t, int64(0), result.FormulaValues["passlinks"][0])
	require.Nil(t, result.FormulaValues["passsum"][0])
	require.Empty(t, result.FormulaValues["passlookup"][0].(*sqltypes.SQLSlice).Elements)
}

func TestLinkFormulaFilterBeforeLimit(t *testing.T) {
	column := &sqltypes.Column{Key: "value", Kind: sqltypes.KindFloat64}
	filter := linkedTestFilter(t, "gate > 100")
	calc := newLinkCalculator(&plan.AutoLinkPlan{ComputeAutoLink: true, DisplayColumnKey: "value", LinkFormulas: []plan.LinkFormula{
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "lookup", Formula: "lookup", TargetColumnKey: "value", TargetColumn: column, ElmtKind: sqltypes.KindFloat64}, Filter: filter},
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "sum", Formula: "rollup", TargetColumnKey: "value", TargetColumn: column, SummaryMethod: "sum"}, Filter: filter},
		{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "countlinks", Formula: "countlinks"}, Filter: filter},
	}})
	for i := 1; i <= 250; i++ {
		row := sqltypes.NewJointRow()
		row.AddChild(1, sqltypes.Row{"_pk": int64(i), "value": float64(i), "gate": int64(i)})
		require.NoError(t, calc.update(row))
	}
	result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
	require.NoError(t, calc.finish(result))
	lookup := result.FormulaValues["lookup"][0].(*sqltypes.SQLSlice)
	require.Len(t, lookup.Elements, 100)
	require.Equal(t, float64(101), lookup.Elements[0])
	require.Equal(t, float64(200), lookup.Elements[99])
	require.Equal(t, float64((101+250)*150/2), result.FormulaValues["sum"][0])
	require.Equal(t, int64(150), result.FormulaValues["countlinks"][0])
	require.Len(t, result.AutoLinkValues[0].Elements, 100)
}

func TestLinkFormulaFormatting(t *testing.T) {
	date := time.Date(2026, 10, 30, 12, 34, 0, 0, time.UTC)
	for _, tc := range []struct {
		column sqltypes.Column
		value  any
		want   string
	}{
		{sqltypes.Column{Type: "datetime", Kind: sqltypes.KindTime, Data: map[string]any{"format": "DD/MM/YYYY HH:mm"}}, date, "30/10/2026 12:34"},
		{sqltypes.Column{Type: "float64", Kind: sqltypes.KindFloat64, Data: map[string]any{"format": "percent", "enable_precision": true, "precision": float64(1)}}, 0.125, "12.5%"},
		{sqltypes.Column{Type: "int64", Kind: sqltypes.KindInt}, int64(123), "123"},
		{sqltypes.Column{Type: "float32", Kind: sqltypes.KindFloat32}, float32(1.5), "1.5"},
		{sqltypes.Column{Type: "multiple-select", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindString, OptionsByKey: map[string]string{"a": "Alpha", "b": "Beta"}}, &sqltypes.SQLSlice{Elements: []any{"b", "a", "b"}}, "[Beta,Alpha,Beta]"},
		{sqltypes.Column{Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindBool}, &sqltypes.SQLSlice{Elements: []any{true, nil, false}}, "[true,false,false]"},
		{sqltypes.Column{Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindString}, sqltypes.NewSQLSlice(sqltypes.KindString), "[]"},
		{sqltypes.Column{Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindString}, &sqltypes.SQLSlice{Elements: []any{"a", "b", "a"}}, "[a,b,a]"},
		{sqltypes.Column{Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindFloat64, Data: map[string]any{"format": "percent", "enable_precision": true, "precision": float64(1)}}, &sqltypes.SQLSlice{Elements: []any{0.125, 0.5}}, "[12.5%,50.0%]"},
		{sqltypes.Column{Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindTime, Data: map[string]any{"format": "DD/MM/YYYY HH:mm"}}, &sqltypes.SQLSlice{Elements: []any{date, date.Add(time.Hour)}}, "[30/10/2026 12:34,30/10/2026 13:34]"},
	} {
		t.Run(tc.column.Type, func(t *testing.T) {
			got, err := concatenateLinkValue(&tc.column, tc.value)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestLinkFormulaRollups(t *testing.T) {
	column := &sqltypes.Column{Key: "cost", Type: "float32", Kind: sqltypes.KindFloat32}
	p := &plan.AutoLinkPlan{}
	for _, method := range []string{"sum", "average", "count", "min", "max", "concatenate"} {
		p.LinkFormulas = append(p.LinkFormulas, plan.LinkFormula{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: method, Formula: "rollup", TargetColumnKey: "cost", SummaryMethod: method, TargetColumn: column}})
	}
	a := newLinkCalculator(p)
	for i, value := range []any{nil, float32(2), float32(4)} {
		row := sqltypes.NewJointRow()
		row.AddChild(1, sqltypes.Row{"_pk": float64(i + 1), "cost": value})
		require.NoError(t, a.update(row))
	}
	result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
	require.NoError(t, a.finish(result))
	require.Nil(t, result.AutoLinkValues)
	require.Nil(t, a.rows, "rollup-only queries must not retain joined rows")
	require.Equal(t, map[string][]any{"sum": {float64(6)}, "average": {float64(2)}, "count": {int64(2)}, "min": {float32(2)}, "max": {float32(4)}, "concatenate": {"2 4"}}, result.FormulaValues)
}

func TestLinkFormulaBoolLookup(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind sqltypes.Kind
		cell any
		want []any
	}{
		{"null scalar", sqltypes.KindBool, nil, []any{false}},
		{"null list", sqltypes.KindSlice, nil, []any{}},
		{"typed nil list", sqltypes.KindSlice, (*sqltypes.SQLSlice)(nil), []any{}},
		{"empty list", sqltypes.KindSlice, sqltypes.NewSQLSlice(sqltypes.KindBool), []any{}},
		{"list with null element", sqltypes.KindSlice, &sqltypes.SQLSlice{Elements: []any{true, nil, false}}, []any{true, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calc := newLinkCalculator(&plan.AutoLinkPlan{LinkFormulas: []plan.LinkFormula{{LinkFormulaInfo: sqltypes.LinkFormulaInfo{
				ColumnKey: "lookup", Formula: "lookup", TargetColumnKey: "flag", ElmtKind: sqltypes.KindBool,
				TargetColumn: &sqltypes.Column{Kind: tc.kind},
			}}}})
			row := sqltypes.NewJointRow()
			row.AddChild(1, sqltypes.Row{"_pk": float64(1), "flag": tc.cell})
			require.NoError(t, calc.update(row))
			result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
			require.NoError(t, calc.finish(result))
			require.Equal(t, tc.want, result.FormulaValues["lookup"][0].(*sqltypes.SQLSlice).Elements)
		})
	}
}

func TestLinkFormulaSortsOnlyLookupAndAutoLink(t *testing.T) {
	column := &sqltypes.Column{Key: "text", Type: "text", Kind: sqltypes.KindString}
	p := &plan.AutoLinkPlan{ComputeAutoLink: true, DisplayColumnKey: "text", DisplayColumnKind: sqltypes.KindString,
		LinkFormulas: []plan.LinkFormula{
			{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "lookup", Formula: "lookup", TargetColumnKey: "text", ElmtKind: sqltypes.KindString, TargetColumn: column}},
			{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "concat", Formula: "rollup", TargetColumnKey: "text", SummaryMethod: "concatenate", TargetColumn: column}},
		}}
	calc := newLinkCalculator(p)
	for _, item := range []struct {
		pk   float64
		text string
	}{{3, "last"}, {1, "first"}, {2, "middle"}} {
		row := sqltypes.NewJointRow()
		row.AddChild(1, sqltypes.Row{"_pk": item.pk, "text": item.text})
		require.NoError(t, calc.update(row))
	}
	result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
	require.NoError(t, calc.finish(result))
	require.Equal(t, []any{"first", "middle", "last"}, result.FormulaValues["lookup"][0].(*sqltypes.SQLSlice).Elements)
	require.Equal(t, []any{"last first middle"}, result.FormulaValues["concat"])
	require.Equal(t, []any{
		&sqltypes.LinkedRow{PrimaryKey: 1, DisplayValue: "first"},
		&sqltypes.LinkedRow{PrimaryKey: 2, DisplayValue: "middle"},
		&sqltypes.LinkedRow{PrimaryKey: 3, DisplayValue: "last"},
	}, result.AutoLinkValues[0].Elements)
}

func TestLinkFormulaDisplayLimit(t *testing.T) {
	column := &sqltypes.Column{Key: "num", Type: "float64", Kind: sqltypes.KindFloat64}
	listColumn := &sqltypes.Column{Key: "list", Type: "list", Kind: sqltypes.KindSlice, ElmtKind: sqltypes.KindFloat64}
	for _, size := range []int{0, 99, 100, 101, 150} {
		for _, computeAutoLink := range []bool{false, true} {
			t.Run(fmt.Sprintf("rows=%d/auto_link=%v", size, computeAutoLink), func(t *testing.T) {
				calc := newLinkCalculator(&plan.AutoLinkPlan{
					ComputeAutoLink: computeAutoLink, DisplayColumnKey: "num", DisplayColumnKind: sqltypes.KindFloat64,
					LinkFormulas: []plan.LinkFormula{
						{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "lookup", Formula: "lookup", TargetColumnKey: "num", ElmtKind: sqltypes.KindFloat64, TargetColumn: column}},
						{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "list_lookup", Formula: "lookup", TargetColumnKey: "list", ElmtKind: sqltypes.KindFloat64, TargetColumn: listColumn}},
						{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "sum", Formula: "rollup", TargetColumnKey: "num", SummaryMethod: "sum", TargetColumn: column}},
						{LinkFormulaInfo: sqltypes.LinkFormulaInfo{ColumnKey: "count", Formula: "rollup", TargetColumnKey: "num", SummaryMethod: "count", TargetColumn: column}},
					},
				})
				// Retain the first 100 input rows, then sort only those rows by _pk.
				// Rollups must still consume every matching row beyond that limit.
				for pk := size; pk > 0; pk-- {
					value := float64(pk)
					row := sqltypes.NewJointRow()
					row.AddChild(1, sqltypes.Row{"_pk": value, "num": value,
						"list": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindFloat64, Elements: []any{value, value}}})
					require.NoError(t, calc.update(row))
				}
				result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
				require.NoError(t, calc.finish(result))
				limit := min(size, 100)
				lookup := result.FormulaValues["lookup"][0].(*sqltypes.SQLSlice)
				listLookup := result.FormulaValues["list_lookup"][0].(*sqltypes.SQLSlice)
				require.Len(t, lookup.Elements, limit)
				require.Len(t, listLookup.Elements, limit*2)
				if computeAutoLink {
					require.Len(t, result.AutoLinkValues[0].Elements, limit)
				} else {
					require.Nil(t, result.AutoLinkValues)
				}
				for i := 0; i < limit; i++ {
					value := float64(size - limit + i + 1)
					require.Equal(t, value, lookup.Elements[i])
					require.Equal(t, []any{value, value}, listLookup.Elements[i*2:i*2+2])
					if computeAutoLink {
						require.Equal(t, &sqltypes.LinkedRow{PrimaryKey: int64(value), DisplayValue: value}, result.AutoLinkValues[0].Elements[i])
					}
				}
				if size == 0 {
					require.Nil(t, result.FormulaValues["sum"][0])
					require.Nil(t, result.FormulaValues["count"][0])
				} else {
					require.Equal(t, float64(size*(size+1)/2), result.FormulaValues["sum"][0])
					require.Equal(t, int64(size), result.FormulaValues["count"][0])
				}
			})
		}
	}
}
