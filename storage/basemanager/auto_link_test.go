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

func TestAutoLinkMultiKeyValidation(t *testing.T) {
	col := func(key, typ string) *sqltypes.Column {
		return &sqltypes.Column{Key: key, Name: key, Type: typ, Kind: sqltypes.SeaTableTypeToKind(typ)}
	}
	src := &Table{
		Base: &Base{ID: "base"},
		Id:   "src",
		Name: "Source",
		ColumnsByKey: map[string]*sqltypes.Column{
			"s_txt1": col("s_txt1", "text"),
			"s_txt2": col("s_txt2", "text"),
			"s_int1": col("s_int1", "int64"),
			"s_flt1": col("s_flt1", "float64"),
			"s_list": col("s_list", "list"),
		},
	}

	t.Run("only_key_lists", func(t *testing.T) {
		column := &sqltypes.Column{
			Key:  "link",
			Name: "link",
			Type: "auto-link",
			Data: map[string]any{
				"other_table_id":     "src",
				"table1_key_list":    []any{"s_txt1", "s_int1"},
				"table2_key_list":    []any{"s_txt2", "s_int1"},
				"display_column_key": "s_txt1",
			},
		}
		info, err := src.ResolveAutoLink(column)
		require.NoError(t, err)
		require.Len(t, info.MatchConditions, 2)
		require.Equal(t, "s_txt1", info.MatchConditions[0].SrcColumn.Key)
		require.Equal(t, "s_txt2", info.MatchConditions[0].DstColumn.Key)
		require.Equal(t, "s_int1", info.MatchConditions[1].SrcColumn.Key)
		require.Equal(t, "s_int1", info.MatchConditions[1].DstColumn.Key)
	})

	t.Run("combined_and_deduplicated_keys", func(t *testing.T) {
		column := &sqltypes.Column{
			Key:  "link",
			Name: "link",
			Type: "auto-link",
			Data: map[string]any{
				"other_table_id":     "src",
				"table1_key":         "s_txt1",
				"table2_key":         "s_txt2",
				"table1_key_list":    []string{"s_int1", "s_flt1"},
				"table2_key_list":    []string{"s_int1", "s_flt1"},
				"display_column_key": "s_txt1",
			},
		}
		info, err := src.ResolveAutoLink(column)
		require.NoError(t, err)
		require.Len(t, info.MatchConditions, 3)
		require.Equal(t, [][2]string{
			{"s_txt1", "s_txt2"},
			{"s_int1", "s_int1"},
			{"s_flt1", "s_flt1"},
		}, [][2]string{
			{info.MatchConditions[0].SrcColumn.Key, info.MatchConditions[0].DstColumn.Key},
			{info.MatchConditions[1].SrcColumn.Key, info.MatchConditions[1].DstColumn.Key},
			{info.MatchConditions[2].SrcColumn.Key, info.MatchConditions[2].DstColumn.Key},
		})
	})

	t.Run("invalid_cases", func(t *testing.T) {
		cases := []map[string]any{
			// No keys at all
			{"other_table_id": "src", "display_column_key": "s_txt1"},
			// Both lists empty and no single keys
			{"other_table_id": "src", "table1_key_list": []any{}, "table2_key_list": []any{}, "display_column_key": "s_txt1"},
			// Missing table2_key when table1_key is set, even if key_list is valid
			{"other_table_id": "src", "table1_key": "s_txt1", "table1_key_list": []any{"s_int1"}, "table2_key_list": []any{"s_int1"}, "display_column_key": "s_txt1"},
			// Only one non-empty key_list provided
			{"other_table_id": "src", "table1_key": "s_txt1", "table2_key": "s_txt2", "table1_key_list": []any{"s_int1"}, "display_column_key": "s_txt1"},
			// Length mismatch
			{"other_table_id": "src", "table1_key_list": []any{"s_txt1", "s_int1"}, "table2_key_list": []any{"s_txt2"}, "display_column_key": "s_txt1"},
			// Non-string types in key_list
			{"other_table_id": "src", "table1_key_list": "s_txt1", "table2_key_list": []any{"s_txt2"}, "display_column_key": "s_txt1"},
			{"other_table_id": "src", "table1_key_list": []any{123}, "table2_key_list": []any{"s_txt2"}, "display_column_key": "s_txt1"},
			// Missing column in list
			{"other_table_id": "src", "table1_key": "s_txt1", "table2_key": "s_txt2", "table1_key_list": []any{"missing"}, "table2_key_list": []any{"s_int1"}, "display_column_key": "s_txt1"},
			// Incompatible type in list
			{"other_table_id": "src", "table1_key": "s_txt1", "table2_key": "s_txt2", "table1_key_list": []any{"s_int1"}, "table2_key_list": []any{"s_flt1"}, "display_column_key": "s_txt1"},
			// Unsupported match type in list
			{"other_table_id": "src", "table1_key_list": []any{"s_list"}, "table2_key_list": []any{"s_list"}, "display_column_key": "s_txt1"},
		}
		for i, data := range cases {
			_, err := src.ResolveAutoLink(&sqltypes.Column{Key: "link", Name: "link", Type: "auto-link", Data: data})
			require.Errorf(t, err, "case %d should fail: %+v", i, data)
		}
	})
}
