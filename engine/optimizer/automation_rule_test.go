package optimizer

import (
	"encoding/json"
	"math"
	"slices"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/stretchr/testify/require"
)

func TestCompileAutomationRuleFilter(t *testing.T) {
	start := time.Date(2026, 11, 16, 0, 0, 0, 0, time.Local)
	for _, tc := range []struct {
		name, key, predicate, term, modifier string
		row                                  sqltypes.Row
		want                                 bool
	}{
		{name: "percent matches literally", key: "name", predicate: "contains", term: `"%"`, row: sqltypes.Row{"name": "100%"}, want: true},
		{name: "percent does not match plain text", key: "name", predicate: "contains", term: `"%"`, row: sqltypes.Row{"name": "plain"}},
		{name: "underscore matches literally", key: "name", predicate: "contains", term: `"_"`, row: sqltypes.Row{"name": "a_b"}, want: true},
		{name: "underscore does not match plain text", key: "name", predicate: "contains", term: `"_"`, row: sqltypes.Row{"name": "abc"}},
		{name: "backslash matches literally", key: "name", predicate: "contains", term: `"\\"`, row: sqltypes.Row{"name": `a\b`}, want: true},
		{name: "backslash does not match plain text", key: "name", predicate: "contains", term: `"\\"`, row: sqltypes.Row{"name": "ab"}},
		{name: "mixed literal term ignores case", key: "name", predicate: "contains", term: `"A_C%\\X"`, row: sqltypes.Row{"name": `pre a_c%\x suff`}, want: true},
		{name: "mixed literal term rejects wildcard match", key: "name", predicate: "contains", term: `"A_C%"`, row: sqltypes.Row{"name": "pre abc suff"}},
		{name: "negation excludes literal match", key: "name", predicate: "does_not_contain", term: `"A_C%\\X"`, row: sqltypes.Row{"name": `pre a_c%\x suff`}},
		{name: "negation accepts wildcard-only match", key: "name", predicate: "does_not_contain", term: `"A_C%"`, row: sqltypes.Row{"name": "pre abc suff"}, want: true},
		{name: "contains excludes null", key: "name", predicate: "contains", term: `"%"`, row: sqltypes.Row{"name": nil}},
		{name: "negation includes null", key: "name", predicate: "does_not_contain", term: `"%"`, row: sqltypes.Row{"name": nil}, want: true},
		{name: "empty text", key: "name", predicate: "is_empty", row: sqltypes.Row{"name": ""}, want: true},
		{name: "integer exact", key: "integer", predicate: "equal", term: `"9007199254740993"`, row: sqltypes.Row{"integer": int64(9007199254740993)}, want: true},
		{name: "adjacent integer", key: "integer", predicate: "equal", term: `"9007199254740993"`, row: sqltypes.Row{"integer": int64(9007199254740992)}},
		{name: "max int64", key: "integer", predicate: "equal", term: `"9223372036854775807"`, row: sqltypes.Row{"integer": int64(math.MaxInt64)}, want: true},
		{name: "float32 stored precision", key: "float", predicate: "equal", term: `0.1`, row: sqltypes.Row{"float": float32(0.1)}, want: true},
		{name: "float32 rounds once", key: "float", predicate: "equal", term: `1.00000005960464477539062500001`, row: sqltypes.Row{"float": math.Nextafter32(1, 2)}, want: true},
		{name: "float64 JSON number", key: "number", predicate: "less_or_equal", term: `1.25`, row: sqltypes.Row{"number": 1.25}, want: true},
		{name: "false includes null", key: "flag", predicate: "is", term: `false`, row: sqltypes.Row{}, want: true},
		{name: "false excludes true", key: "flag", predicate: "is", term: `false`, row: sqltypes.Row{"flag": true}},
		{name: "equal option ID", key: "same", predicate: "is", term: `"a"`, row: sqltypes.Row{"same": "a"}, want: true},
		{name: "different ID with same name", key: "same", predicate: "is", term: `"a"`, row: sqltypes.Row{"same": "b"}},
		{name: "option ID list", key: "same", predicate: "is_any_of", term: `["b"]`, row: sqltypes.Row{"same": "b"}, want: true},
		{name: "option ID exclusion", key: "same", predicate: "is_none_of", term: `["b"]`, row: sqltypes.Row{"same": "a"}, want: true},
		{name: "null does not match exact date", key: "date", predicate: "is", term: `"2026-11-16"`, modifier: "exact_date", row: sqltypes.Row{"date": nil}},
		{name: "empty date matches null", key: "date", predicate: "is_empty", row: sqltypes.Row{"date": nil}, want: true},
		{name: "empty date excludes datetime", key: "date", predicate: "is_empty", row: sqltypes.Row{"date": start}},
		{name: "non-empty date excludes null", key: "date", predicate: "is_not_empty", row: sqltypes.Row{"date": nil}},
		{name: "non-empty date matches datetime", key: "date", predicate: "is_not_empty", row: sqltypes.Row{"date": start}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := automationFilterRule("and", []bm.AutomationFilter{{ColumnKey: tc.key, FilterPredicate: tc.predicate, FilterTerm: json.RawMessage(tc.term), FilterTermModifier: tc.modifier}})
			filter, keys, err := compileAutomationFilter(linkFilterTable(), rule)
			require.NoError(t, err)
			require.ElementsMatch(t, []string{tc.key}, keys)
			kind, value, err := filter.Eval(tc.row)
			require.NoError(t, err)
			require.Equal(t, sqltypes.KindBool, kind)
			require.Equal(t, tc.want, value)
		})
	}
}

func TestCompileAutomationRuleFilterConjunction(t *testing.T) {
	table := linkFilterTable()
	filters := []bm.AutomationFilter{
		{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage(`false`)},
		{ColumnKey: "name", FilterPredicate: "is", FilterTerm: json.RawMessage(`"match"`)},
		{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage(`false`)},
	}
	for conj, want := range map[string]bool{"and": false, "or": true} {
		predicate, keys, err := compileAutomationFilter(table, automationFilterRule(conj, filters))
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"flag", "name"}, keys)
		_, value, err := predicate.Eval(sqltypes.Row{"name": "other"})
		require.NoError(t, err)
		require.Equal(t, want, value)
	}
	predicate, keys, err := compileAutomationFilter(table, automationFilterRule("and", []bm.AutomationFilter{}))
	require.NoError(t, err)
	require.Nil(t, predicate)
	require.Empty(t, keys)

	_, _, err = compileAutomationFilter(table, automationFilterRule("and", nil))
	require.Error(t, err)
	_, _, err = compileAutomationFilter(table, automationFilterRule("xor", []bm.AutomationFilter{}))
	require.Error(t, err)
}

func TestCompileAutomationRuleFilterMixedContains(t *testing.T) {
	filters := []bm.AutomationFilter{
		{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage(`true`)},
		{ColumnKey: "name", FilterPredicate: "contains", FilterTerm: json.RawMessage(`"%"`)},
		{ColumnKey: "same", FilterPredicate: "is", FilterTerm: json.RawMessage(`"a"`)},
		{ColumnKey: "name", FilterPredicate: "does_not_contain", FilterTerm: json.RawMessage(`"_"`)},
	}
	for _, tc := range []struct {
		name, conjunction string
		row               sqltypes.Row
		want              bool
		reads             []string
	}{
		{"and evaluates all predicates in order", "and", sqltypes.Row{"flag": true, "name": "50%", "same": "a"}, true, []string{"flag", "name", "same", "name"}},
		{"and stops at literal mismatch", "and", sqltypes.Row{"flag": true, "name": "plain"}, false, []string{"flag", "name"}},
		{"or stops at literal match", "or", sqltypes.Row{"name": "50%"}, true, []string{"flag", "name"}},
		{"or reaches later SQL predicate", "or", sqltypes.Row{"name": "plain", "same": "a"}, true, []string{"flag", "name", "same"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			predicate, keys, err := compileAutomationFilter(linkFilterTable(), automationFilterRule(tc.conjunction, filters))
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"flag", "name", "same"}, keys)
			row := &automationFilterReadRow{Row: tc.row, columns: keys}
			kind, matched, err := predicate.Eval(row)
			require.NoError(t, err)
			require.Equal(t, sqltypes.KindBool, kind)
			require.Equal(t, tc.want, matched)
			require.Equal(t, tc.reads, row.reads)
		})
	}
}

func TestCompileAutomationRuleFilterExactDateTransitions(t *testing.T) {
	type dateCase struct {
		date, instant string
		want          bool
	}
	for _, zone := range []struct {
		location string
		cases    []dateCase
	}{
		{
			location: "America/Sao_Paulo",
			cases: []dateCase{
				{"2018-11-03", "2018-11-03T02:59:59Z", false},
				{"2018-11-03", "2018-11-03T03:00:00Z", true},
				{"2018-11-03", "2018-11-04T02:59:59Z", true},
				{"2018-11-03", "2018-11-04T03:00:00Z", false},
				{"2018-11-04", "2018-11-04T02:59:59Z", false},
				{"2018-11-04", "2018-11-04T03:00:00Z", true},
				{"2018-11-04", "2018-11-05T01:59:59Z", true},
				{"2018-11-04", "2018-11-05T02:00:00Z", false},
			},
		},
		{
			location: "America/New_York",
			cases: []dateCase{
				{"2024-11-03", "2024-11-03T05:30:00Z", true},
				{"2024-11-03", "2024-11-03T06:30:00Z", true},
				{"2024-11-03", "2024-11-04T04:59:59Z", true},
				{"2024-11-03", "2024-11-04T05:00:00Z", false},
			},
		},
	} {
		t.Run(zone.location, func(t *testing.T) {
			loc, err := time.LoadLocation(zone.location)
			require.NoError(t, err)
			previous := time.Local
			t.Cleanup(func() { time.Local = previous })
			time.Local = loc

			table := linkFilterTable()
			for _, tc := range zone.cases {
				t.Run(tc.date+"/"+tc.instant, func(t *testing.T) {
					rule := automationFilterRule("and", []bm.AutomationFilter{{
						ColumnKey: "date", FilterPredicate: "is", FilterTermModifier: "exact_date", FilterTerm: json.RawMessage(`"` + tc.date + `"`),
					}})
					predicate, keys, err := compileAutomationFilter(table, rule)
					require.NoError(t, err)
					require.ElementsMatch(t, []string{"date"}, keys)
					instant, err := time.Parse(time.RFC3339, tc.instant)
					require.NoError(t, err)
					instant = instant.Local()
					for _, value := range []any{instant, sqltypes.NewDateTime(instant)} {
						kind, matched, err := predicate.Eval(sqltypes.Row{"date": value})
						require.NoError(t, err)
						require.Equal(t, sqltypes.KindBool, kind)
						require.Equal(t, tc.want, matched)
					}
				})
			}
		})
	}
}

func TestCompileAutomationRuleFilterMixedExactDate(t *testing.T) {
	date := bm.AutomationFilter{ColumnKey: "date", FilterPredicate: "is", FilterTermModifier: "exact_date", FilterTerm: json.RawMessage(`"2026-11-16"`)}
	filters := []bm.AutomationFilter{
		{ColumnKey: "name", FilterPredicate: "is", FilterTerm: json.RawMessage(`"match"`)},
		{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage(`true`)},
		date,
		date,
		{ColumnKey: "same", FilterPredicate: "is", FilterTerm: json.RawMessage(`"a"`)},
	}
	matchingTime := time.Date(2026, 11, 16, 12, 0, 0, 0, time.Local)
	for _, tc := range []struct {
		name, conjunction string
		row               sqltypes.Row
		want              bool
		reads             []string
	}{
		{"and reaches every condition", "and", sqltypes.Row{"name": "match", "flag": true, "same": "a", "date": matchingTime}, true, []string{"name", "flag", "date", "date", "same"}},
		{"and stops before date", "and", sqltypes.Row{"name": "other", "flag": true, "date": matchingTime}, false, []string{"name"}},
		{"and stops at null date", "and", sqltypes.Row{"name": "match", "flag": true, "same": "a"}, false, []string{"name", "flag", "date"}},
		{"or stops before date", "or", sqltypes.Row{"name": "match"}, true, []string{"name"}},
		{"or stops at date match", "or", sqltypes.Row{"name": "other", "flag": false, "date": matchingTime}, true, []string{"name", "flag", "date"}},
		{"or reaches later SQL group", "or", sqltypes.Row{"name": "other", "flag": false, "same": "a"}, true, []string{"name", "flag", "date", "date", "same"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			predicate, keys, err := compileAutomationFilter(linkFilterTable(), automationFilterRule(tc.conjunction, filters))
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"name", "flag", "date", "same"}, keys)
			row := &automationFilterReadRow{Row: tc.row, columns: keys}
			kind, matched, err := predicate.Eval(row)
			require.NoError(t, err)
			require.Equal(t, sqltypes.KindBool, kind)
			require.Equal(t, tc.want, matched)
			require.Equal(t, tc.reads, row.reads)
		})
	}
}

type automationFilterReadRow struct {
	sqltypes.Row
	columns []string
	reads   []string
}

func (row *automationFilterReadRow) Get(key string) any {
	// Formula evaluation also checks for a cached value by expression text.
	if slices.Contains(row.columns, key) {
		row.reads = append(row.reads, key)
	}
	return row.Row.Get(key)
}

func TestCompileAutomationRuleFilterRejectsInvalidTerms(t *testing.T) {
	for _, tc := range []struct {
		name, key, predicate, term, modifier string
	}{
		{name: "missing term", key: "name", predicate: "is"},
		{name: "null term", key: "name", predicate: "is", term: `null`},
		{name: "empty text term", key: "name", predicate: "contains", term: `""`},
		{name: "non-string negated contains term", key: "name", predicate: "does_not_contain", term: `1`},
		{name: "contains requires a text column", key: "same", predicate: "contains", term: `"a"`},
		{name: "non-string text term", key: "name", predicate: "is", term: `1`},
		{name: "JSON integer instead of string", key: "integer", predicate: "equal", term: `9007199254740993`},
		{name: "integer overflow", key: "integer", predicate: "equal", term: `"9223372036854775808"`},
		{name: "float32 overflow", key: "float", predicate: "equal", term: `3.5e38`},
		{name: "float64 overflow", key: "number", predicate: "equal", term: `1e400`},
		{name: "float JSON string", key: "float", predicate: "equal", term: `"0.1"`},
		{name: "non-bool term", key: "flag", predicate: "is", term: `"false"`},
		{name: "unsupported bool empty", key: "flag", predicate: "is_empty"},
		{name: "removed option", key: "same", predicate: "is", term: `"removed"`},
		{name: "option display name", key: "same", predicate: "is", term: `"Same"`},
		{name: "empty option ID list", key: "same", predicate: "is_any_of", term: `[]`},
		{name: "mixed valid and removed options", key: "same", predicate: "is_any_of", term: `["a","removed"]`},
		{name: "relative date", key: "date", predicate: "is", modifier: "today"},
		{name: "invalid day", key: "date", predicate: "is", term: `"2026-02-30"`, modifier: "exact_date"},
		{name: "unsupported date predicate", key: "date", predicate: "is_not", term: `"2026-11-16"`, modifier: "exact_date"},
		{name: "unsupported list", key: "texts", predicate: "is_empty"},
		{name: "unsupported multiple select", key: "multi", predicate: "is_empty"},
		{name: "unknown column", key: "other", predicate: "is_empty"},
		{name: "primary key", key: "_pk", predicate: "is_empty"},
		{name: "unsupported predicate", key: "name", predicate: "equal", term: `"x"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := automationFilterRule("or", []bm.AutomationFilter{
				{ColumnKey: "name", FilterPredicate: "is_empty"},
				{ColumnKey: tc.key, FilterPredicate: tc.predicate, FilterTerm: json.RawMessage(tc.term), FilterTermModifier: tc.modifier},
			})
			predicate, _, err := compileAutomationFilter(linkFilterTable(), rule)
			require.Error(t, err)
			require.Nil(t, predicate)
		})
	}
}

func TestCompileAutomationRuleFilterRejectsInvalidContainsColumn(t *testing.T) {
	rule := automationFilterRule("and", []bm.AutomationFilter{{ColumnKey: "name", FilterPredicate: "contains", FilterTerm: json.RawMessage(`"%"`)}})
	for _, tc := range []struct {
		name, wantError string
		alterColumn     func(*sqltypes.Column)
	}{
		{"empty name", "invalid SQL identifier", func(column *sqltypes.Column) { column.Name = "" }},
		{"invalid UTF-8 name", "invalid SQL identifier", func(column *sqltypes.Column) { column.Name = "Bob\xff" }},
		{"invalid kind", "require a string column", func(column *sqltypes.Column) { column.Kind = sqltypes.KindBool }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := linkFilterTable()
			tc.alterColumn(table.ColumnsByKey["name"])
			predicate, _, err := compileAutomationFilter(table, rule)
			require.ErrorContains(t, err, tc.wantError)
			require.Nil(t, predicate)
		})
	}
}

func TestAutomationRuleFilterGeneratorRejectsOmittedCondition(t *testing.T) {
	conditions := []any{linkCondition("name", "is_empty", nil), linkCondition("name", "equal", "x")}
	where, _, err := formula.FilterToTableCondition(linkFilterTable(), "or", conditions)
	require.NoError(t, err)
	require.NotEmpty(t, where)
	rule := automationFilterRule("or", []bm.AutomationFilter{
		{ColumnKey: "name", FilterPredicate: "is_empty"},
		{ColumnKey: "name", FilterPredicate: "equal", FilterTerm: json.RawMessage(`"x"`)},
	})
	_, _, _, err = formula.BuildAutomationCondition(linkFilterTable(), rule)
	require.ErrorContains(t, err, "filter 2 did not generate a predicate")
}

func automationFilterRule(conj string, filters []bm.AutomationFilter) bm.AutomationRule {
	return bm.AutomationRule{Name: "rule", Events: []string{"insert"}, FilterConjunction: conj, Filters: filters}
}

func compileAutomationFilter(table *bm.Table, rule bm.AutomationRule) (ast.ExprNode, []string, error) {
	if err := rule.Validate(); err != nil || len(rule.Filters) == 0 {
		return nil, nil, err
	}
	condition, params, columns, err := formula.BuildAutomationCondition(table, rule)
	if err != nil {
		return nil, nil, err
	}
	var keys []string
	for _, column := range columns {
		keys = append(keys, column.Key)
	}
	predicate, err := CompileTablePredicate(table, columns, condition, params)
	return predicate, keys, err
}
