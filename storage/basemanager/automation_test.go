package basemanager

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"

	"github.com/stretchr/testify/require"
)

func TestSameAutomationFilterTerms(t *testing.T) {
	for _, tc := range []struct {
		name, left, right string
		same              bool
	}{
		{name: "object key order", left: `{"a":1,"b":[true,null]}`, right: `{"b":[true, null], "a":1}`, same: true},
		{name: "array order", left: `["a","b"]`, right: `["b","a"]`},
		{name: "large numbers", left: `9007199254740992`, right: `9007199254740993`},
		{name: "adjacent integers beyond int64", left: `9223372036854775808`, right: `9223372036854775809`},
		{name: "number spelling", left: `1`, right: `1.0`, same: true},
		{name: "equivalent exponent", left: `1`, right: `10e-1`, same: true},
		{name: "signed zero", left: `0`, right: `-0.0e+7`, same: true},
		{name: "nonzero below float64 range", left: `0`, right: `1e-400`},
		{name: "number and numeric string", left: `1`, right: `"1"`},
		{name: "omitted and null", right: `null`},
		{name: "both omitted", same: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.same, sameAutomationFilterTerms(json.RawMessage(tc.left), json.RawMessage(tc.right)))
		})
	}
}

func TestAutomationRuleTaskCapacity(t *testing.T) {
	t.Run("match_budget", func(t *testing.T) {
		calls := 0
		task := AutomationTask{Triggers: []AutomationTrigger{{
			Event: "insert",
			Match: func(row sqltypes.SQLRow) bool {
				calls++
				return row.Get("done") == true
			},
		}}}
		for i := 1; i <= 10_000; i++ {
			task.addRow(uint64(i), nil, sqltypes.Row{"done": i > 200}, nil)
		}
		require.Equal(t, 200, calls)
		require.Empty(t, task.Triggers[0].RowPKs)
	})

	t.Run("watch_before_match", func(t *testing.T) {
		match := func(row sqltypes.SQLRow) bool { return row.Get("done") == true }
		task := AutomationTask{Triggers: []AutomationTrigger{
			{RuleID: "a", Event: "update", ColumnKeys: []string{"note"}, Match: match},
			{RuleID: "b", Event: "update", ColumnKeys: []string{"note", "flag"}, Match: match},
			{RuleID: "c", Event: "insert", Match: match},
		}}
		done := sqltypes.Row{"note": "same", "done": true}
		for range 200 {
			task.addRow(1, done, done, sqltypes.Row{"done": true})
		}
		for range 197 {
			task.addRow(1, done, sqltypes.Row{"done": false}, sqltypes.Row{"flag": nil})
		}
		task.addRow(2, done, done, sqltypes.Row{"note": "same"})
		task.addRow(2, done, done, sqltypes.Row{"note": "same"})
		task.addRow(3, done, done, sqltypes.Row{"note": nil})
		task.addRow(4, nil, done, nil)
		require.Equal(t, []uint64{2, 2, 3}, task.Triggers[0].RowPKs)
		require.Equal(t, []uint64{2, 2, 3}, task.Triggers[1].RowPKs)
		require.Empty(t, task.Triggers[2].RowPKs)
	})
}

func TestAutomationRuleWrittenTime(t *testing.T) {
	date := time.Unix(1, 0).UTC()
	row := automationWrittenRow{sqltypes.Row{
		"date": date, "typed": sqltypes.NewDateTime(date), "epoch": sqltypes.NewDateTime(time.Unix(0, 0)), "text": "abc",
	}}
	require.Equal(t, date.Local(), row.Get("date"))
	require.Equal(t, date.Local(), row.Get("typed"))
	require.Nil(t, row.Get("epoch"))
	require.Equal(t, "abc", row.Get("text"))
}

func TestAutomationRuleKeyEncoding(t *testing.T) {
	const id = "b6e82a1c-fc36-4d7f-b724-f55150221f0e"
	key, err := automationRuleKey(id)
	require.NoError(t, err)
	require.Equal(t, []byte{0x0a, 0xb6, 0xe8, 0x2a, 0x1c, 0xfc, 0x36, 0x4d, 0x7f, 0xb7, 0x24, 0xf5, 0x51, 0x50, 0x22, 0x1f, 0x0e}, key)
	for _, invalid := range []string{"", "b6e82a1cfc364d7fb724f55150221f0e", strings.ToUpper(id)} {
		_, err := automationRuleKey(invalid)
		require.ErrorIs(t, err, ErrInvalidAutomationRuleID)
	}
}

func TestAutomationRuleValueEncoding(t *testing.T) {
	rule := AutomationRule{
		TableID: "0001", RuleID: "b6e82a1c-fc36-4d7f-b724-f55150221f0e",
		Name: "notification", Enabled: false, Events: []string{"insert", "update"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	value, err := rule.encode()
	require.NoError(t, err)
	require.JSONEq(t, `{"table_id":"0001","name":"notification","enabled":false,"events":["insert","update"],"filter_conjunction":"and","filters":[]}`, string(value))
}

func TestAutomationRuleValueLimit(t *testing.T) {
	rule := AutomationRule{
		TableID: "0001", Name: "a", Enabled: true, Events: []string{"insert"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	value, err := json.Marshal(rule)
	require.NoError(t, err)
	rule.Name += strings.Repeat("a", 99_999-len(value))
	value, err = rule.encode()
	require.NoError(t, err)
	require.Len(t, value, 99_999)
	rule.Enabled = false
	value, err = rule.encode()
	require.NoError(t, err)
	require.Len(t, value, 100_000)

	rule.Name += "a"
	for _, enabled := range []bool{true, false} {
		rule.Enabled = enabled
		_, err = rule.encode()
		require.ErrorIs(t, err, ErrAutomationRuleValueLimit)
	}
}
