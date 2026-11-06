package basemanager

import (
	"testing"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/stretchr/testify/require"
)

func TestAutoLinkTypeValidation(t *testing.T) {
	for _, pair := range [][2]string{{"text", "text"}, {"text", "single-select"}, {"float64", "float64"},
		{"float32", "float32"}, {"int64", "int64"}, {"bool", "bool"}, {"datetime", "datetime"},
		{"single-select", "single-select"}, {"single-select", "text"}, {"float64", "int64"}, {"float32", "float64"}, {"list", "list"}, {"multiple-select", "multiple-select"}} {
		t.Run(pair[0]+"/"+pair[1], func(t *testing.T) {
			left := &sqltypes.Column{Key: "left", Type: pair[0]}
			right := &sqltypes.Column{Key: "right", Type: pair[1]}
			left.Kind = sqltypes.SeaTableTypeToKind(left.Type)
			right.Kind = sqltypes.SeaTableTypeToKind(right.Type)
			table := &Table{Base: &Base{}, Id: "self", ColumnsByKey: map[string]*sqltypes.Column{"left": left, "right": right}}
			column := &sqltypes.Column{Type: "auto-link", Data: map[string]any{"other_table_id": "self", "table1_key": "left", "table2_key": "right", "display_column_key": "right"}}
			_, err := table.ResolveAutoLink(column)
			valid := pair[0] == pair[1] && pair[0] != "list" && pair[0] != "multiple-select"
			if valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			left.Type, right.Type = "text", "text"
			left.Kind, right.Kind = sqltypes.KindString, sqltypes.KindString
			left.Data = map[string]any{"compressed": true}
			_, err = table.ResolveAutoLink(column)
			require.NoError(t, err)
			right.Data = map[string]any{"compressed": true}
			_, err = table.ResolveAutoLink(column)
			require.NoError(t, err)
		})
	}
}
