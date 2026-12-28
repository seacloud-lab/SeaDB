package basemanager

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"

	"github.com/stretchr/testify/require"
)

func TestAutomationRuleWatchedListChanges(t *testing.T) {
	task := AutomationTask{
		Remaining: 4,
		Triggers: []AutomationTrigger{{
			AutomationBatch: AutomationBatch{Event: "update"},
			ColumnKeys:      []string{"list"},
			Match:           func(sqltypes.SQLRow) bool { return true },
		}},
	}
	const large = int64(1<<53 + 1)
	old := sqltypes.Row{"list": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindInt, Elements: []any{large}}}
	same := sqltypes.Row{"list": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindInt, Elements: []any{large}}}
	changed := sqltypes.Row{"list": &sqltypes.SQLSlice{ElmtKind: sqltypes.KindFloat64, Elements: []any{float64(1 << 53)}}}
	empty := sqltypes.Row{"list": sqltypes.NewSQLSlice(sqltypes.KindInt)}
	null := sqltypes.Row{"list": nil}

	task.addRow(1, old, same, same)
	task.addRow(2, old, changed, changed)
	task.addRow(3, null, empty, empty)
	task.addRow(4, old, null, null)
	require.Equal(t, []uint64{2, 4}, task.Triggers[0].RowPKs)
}

func TestAutomationRuleTaskCapacity(t *testing.T) {
	match := func(row sqltypes.SQLRow) bool { return row.Get("done") == true }
	task := AutomationTask{
		Remaining: 3,
		Triggers: []AutomationTrigger{
			{AutomationBatch: AutomationBatch{RuleID: "a", Event: "update"}, Match: match},
			{AutomationBatch: AutomationBatch{RuleID: "b", Event: "update"}, Match: match},
		},
	}
	pending := sqltypes.Row{"done": false}
	done := sqltypes.Row{"done": true}
	task.addRow(1, done, pending, pending)
	require.Equal(t, 3, task.Remaining)
	task.addRow(2, pending, done, done)
	task.addRow(2, done, done, done)
	task.addRow(3, pending, done, done)
	task.addRow(4, done, pending, pending)
	require.Zero(t, task.Remaining)
	require.Equal(t, 3, task.Dropped)
	require.Equal(t, []uint64{2, 2}, task.Triggers[0].RowPKs)
	require.Equal(t, []uint64{2}, task.Triggers[1].RowPKs)
}

func TestAutomationRuleKeyEncoding(t *testing.T) {
	prefix, err := automationRuleTablePrefix("0001")
	require.NoError(t, err)
	require.Equal(t, []byte{0x0a, 0x00, 0x04, '0', '0', '0', '1'}, prefix)
	other, err := automationRuleTablePrefix("0001x")
	require.NoError(t, err)
	require.False(t, bytes.HasPrefix(other, prefix))
	multibyte, err := automationRuleTablePrefix("表1")
	require.NoError(t, err)
	require.Equal(t, []byte("\x0a\x00\x04表1"), multibyte)

	id, err := parseAutomationRuleID("b6e82a1c-fc36-4d7f-b724-f55150221f0e")
	require.NoError(t, err)
	key := append(prefix, id[:]...)
	require.Equal(t, []byte{0xb6, 0xe8, 0x2a, 0x1c, 0xfc, 0x36, 0x4d, 0x7f, 0xb7, 0x24, 0xf5, 0x51, 0x50, 0x22, 0x1f, 0x0e}, key[len(prefix):])
	for _, invalid := range []string{"", "b6e82a1cfc364d7fb724f55150221f0e", strings.ToUpper(id.String())} {
		require.ErrorIs(t, ValidateAutomationRuleID(invalid), ErrInvalidAutomationRuleID)
	}
	maxTableIDLength := 10000 - len(option.Storage.KeyPrefix) - 5 - 3 - 16
	require.NoError(t, ValidateAutomationRuleTableID(strings.Repeat("x", maxTableIDLength)))
	for _, invalid := range []string{"", strings.Repeat("x", maxTableIDLength+1), strings.Repeat("x", 1<<16)} {
		require.ErrorIs(t, ValidateAutomationRuleTableID(invalid), ErrInvalidAutomationTableID)
	}
}

func TestAutomationRuleValueEncoding(t *testing.T) {
	id, err := parseAutomationRuleID("b6e82a1c-fc36-4d7f-b724-f55150221f0e")
	require.NoError(t, err)
	definition := AutomationRuleDefinition{
		Name: "notification", Enabled: false, Events: []string{"insert", "update"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	value, err := json.Marshal(definition)
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"notification","enabled":false,"events":["insert","update"],"filter_conjunction":"and","filters":[]}`, string(value))
	rule, err := decodeAutomationRule("0001", id[:], value)
	require.NoError(t, err)
	require.Equal(t, AutomationRule{TableID: "0001", RuleID: id.String(), AutomationRuleDefinition: definition}, rule)

	definition.ColumnKeys = []string{"num0", "note"}
	definition.Filters = []AutomationFilter{{ColumnKey: "num0", FilterPredicate: "equal", FilterTerm: json.RawMessage(`"9007199254740993"`)}}
	value, err = json.Marshal(definition)
	require.NoError(t, err)
	rule, err = decodeAutomationRule("0001", id[:], value)
	require.NoError(t, err)
	require.Equal(t, definition, rule.AutomationRuleDefinition)

	_, err = decodeAutomationRule("0001", id[:15], value)
	require.Error(t, err)
}

func TestAutomationRuleValueLimit(t *testing.T) {
	const valueLimit = 100_000
	definition := AutomationRuleDefinition{
		Name: "a", Enabled: true, Events: []string{"insert"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	encode := func(t *testing.T, definition AutomationRuleDefinition) []byte {
		t.Helper()
		encoded, err := json.Marshal(definition)
		require.NoError(t, err)
		return encoded
	}
	definition.Name += strings.Repeat("a", valueLimit-1-len(encode(t, definition)))
	encoded := encode(t, definition)
	require.Len(t, encoded, valueLimit-1)
	require.NoError(t, checkAutomationRuleValueLimit(encoded, definition.Enabled))

	definition.Enabled = false
	encoded = encode(t, definition)
	require.Len(t, encoded, valueLimit)
	require.NoError(t, checkAutomationRuleValueLimit(encoded, definition.Enabled))

	definition.Name += "a"
	for _, tc := range []struct {
		name    string
		enabled bool
		size    int
	}{
		{name: "enabled_at_limit", enabled: true, size: valueLimit},
		{name: "disabled_over_limit", enabled: false, size: valueLimit + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oversized := definition
			oversized.Enabled = tc.enabled
			require.Len(t, encode(t, oversized), tc.size)

			// Both writes must reject the rule before reaching the nil KV handle.
			base := &Base{}
			table := &Table{Id: "0001"}
			_, err := base.CreateAutomationRule(table, oversized)
			require.ErrorIs(t, err, ErrAutomationRuleValueLimit)
			_, err = base.UpdateAutomationRule(table, "b6e82a1c-fc36-4d7f-b724-f55150221f0e", oversized, func(AutomationRuleDefinition) (bool, error) {
				return false, errors.New("unexpected current rule validation")
			})
			require.ErrorIs(t, err, ErrAutomationRuleValueLimit)
		})
	}
	require.EqualError(t, ErrAutomationRuleValueLimit, "automation rule exceeds the 100000 byte value limit")
}
