package basemanager

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var columns = map[string]*sqltypes.Column{
	"text":          {Name: "text", Type: "text"},
	"long_text":     {Name: "long_text", Type: "text"},
	"float64":       {Name: "float64", Type: "float64"},
	"float32":       {Name: "float32", Type: "float32"},
	"bool":          {Name: "bool", Type: "bool"},
	"datetime":      {Name: "datetime", Type: "datetime"},
	"single":        {Name: "single", Type: "single-select"},
	"multiple":      {Name: "multiple", Type: "multiple-select"},
	"int64":         {Name: "int64", Type: "int64"},
	"compress_text": {Name: "compress_text", Type: "text"},
	"list_text":     {Name: "list_text", Type: "list"},
	"list_float":    {Name: "list_float", Type: "list"},
	"list_float32":  {Name: "list_float32", Type: "list"},
	"list_int":      {Name: "list_int", Type: "list"},
	"list_time":     {Name: "list_time", Type: "list"},
	"list_bool":     {Name: "list_bool", Type: "list"},
	"long_list":     {Name: "long_list", Type: "list"},
}

func TestRowSchema(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	err := testRowSchema(baseID)
	if err != nil {
		t.Fatalf("%v", err)
	}
}

func testRowSchema(baseID string) error {
	base, err := GetBase(baseID, true)
	if err != nil {
		return fmt.Errorf("failed to create base: %w", err)
	}
	defer base.Close()

	tableId, err := CreateTable(baseID, "Table1")
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	for _, column := range columns {
		columnData := map[string]any{}
		if column.Name == "compress_text" {
			columnData["compressed"] = true
		} else if column.Type == "list" {
			switch column.Name {
			case "list_text":
				columnData["list_type"] = "text"
			case "list_float":
				columnData["list_type"] = "float64"
			case "list_float32":
				columnData["list_type"] = "float32"
			case "list_int":
				columnData["list_type"] = "int64"
			case "list_time":
				columnData["list_type"] = "datetime"
			case "list_bool":
				columnData["list_type"] = "bool"
			case "long_list":
				columnData["list_type"] = "float32"
			}
		}
		_, err := table.CreateColumn(column.Name, column.Type, columnData)
		if err != nil {
			return fmt.Errorf("failed to create column: %w", err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	column := table.ColumnsByName["single"]
	_, err = table.CreateColumnOption(column.Key, "", "tag1", nil)
	if err != nil {
		return fmt.Errorf("failed to create single select option: %w", err)
	}
	column = table.ColumnsByName["multiple"]
	_, err = table.CreateColumnOption(column.Key, "", "tag2", nil)
	if err != nil {
		return fmt.Errorf("failed to create multiple select option: %w", err)
	}
	_, err = table.CreateColumnOption(column.Key, "", "tag3", nil)
	if err != nil {
		return fmt.Errorf("failed to create multimle select option: %w", err)
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	row, err := buildTestRowData1(table.ColumnsByName)
	if err != nil {
		return fmt.Errorf("failed to build test row data: %w", err)
	}

	pk, err := table.pkCache.getPrimaryKey()
	if err != nil {
		return fmt.Errorf("failed to get next sequence: %w", err)
	}
	data, group, err := table.marshalRow(row, pk)
	if err != nil {
		return fmt.Errorf("failed to marshal row: %w", err)
	}

	err = writeChunks(table, group)
	if err != nil {
		return fmt.Errorf("failed to write chunks: %w", err)
	}

	newRow, err := table.unmarshalRow(data, pk, nil, nil)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %w", err)
	}

	newRow, err = unmarshalRow(table, data, pk)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %w", err)
	}

	for _, column := range columns {
		if column.Name == "float64" || column.Name == "float32" || column.Name == "datetime" {
			continue
		}
		col := table.ColumnsByName[column.Name]
		err := table.DeleteColumn(col.Key, "")
		if err != nil {
			return fmt.Errorf("failed to delete column: %w", err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	row = buildTestRowData2(table.ColumnsByName)

	pk, err = table.pkCache.getPrimaryKey()
	if err != nil {
		return fmt.Errorf("failed to get next sequence: %w", err)
	}
	data, group, err = table.marshalRow(row, pk)
	if err != nil {
		return fmt.Errorf("failed to marshal row: %w", err)
	}

	err = writeChunks(table, group)
	if err != nil {
		return fmt.Errorf("failed to write chunks: %w", err)
	}

	newRow, err = table.unmarshalRow(data, pk, nil, nil)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %w", err)
	}

	newRow, err = unmarshalRow(table, data, pk)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %w", err)
	}

	return nil
}

func writeChunks(table *Table, group *ChunkGroup) error {
	wtx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	table.writeChunks(group, nil, wtx)

	err = wtx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func compareRow(columns []*sqltypes.Column, row1, row2 sqltypes.Row) error {
	for _, column := range columns {
		v1 := row1.Get(column.Key)
		v2 := row2.Get(column.Key)

		if v1 == nil && v2 == nil {
			continue
		}

		switch column.Name {
		case "long_text", "text", "float64", "float32", "bool", "single", "int64":
			if v1 != v2 {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
		case "compress_text":
			if v1 != v2 {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
		case "datetime":
			t1, _ := v1.(time.Time)
			t2, _ := v2.(time.Time)
			if t1.Local() != t2.Local() {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
		case "list_time":
			s1, _ := v1.(*sqltypes.SQLSlice)
			s2, _ := v2.(*sqltypes.SQLSlice)
			if s1.ElmtKind != s2.ElmtKind {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
			for i := range s1.Elements {
				t1, ok := s1.Elements[i].(time.Time)
				if !ok {
					return fmt.Errorf("failed to check column: %v", column.Name)
				}
				t2, ok := s2.Elements[i].(time.Time)
				if !ok {
					return fmt.Errorf("failed to check column: %v", column.Name)
				}
				if t1.Unix() != t2.Unix() {
					return fmt.Errorf("failed to check column: %v", column.Name)
				}
			}
		default:
			s1, _ := v1.(*sqltypes.SQLSlice)
			s2, _ := v2.(*sqltypes.SQLSlice)
			if s1.ElmtKind != s2.ElmtKind {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
			for i := range s1.Elements {
				if s1.Elements[i] != s2.Elements[i] {
					return fmt.Errorf("failed to check column: %v", column.Name)
				}
			}
		}
	}

	return nil
}

func buildTestRowData1(columnsByName map[string]*sqltypes.Column) (sqltypes.Row, error) {
	row := make(sqltypes.Row)
	row[columnsByName["text"].Key] = "test data"
	longText := make([]byte, 1024*1024)
	for i := range longText {
		longText[i] = 'a'
	}
	row[columnsByName["long_text"].Key] = string(longText)
	row[columnsByName["float64"].Key] = float64(100)
	row[columnsByName["float32"].Key] = float32(99)
	row[columnsByName["bool"].Key] = true
	row[columnsByName["datetime"].Key] = time.Now()
	value, err := ConvertValue(columnsByName["single"], "tag1", true)
	if err != nil {
		return nil, err
	}
	row[columnsByName["single"].Key] = value
	value, err = ConvertValue(columnsByName["multiple"], []string{"tag2", "tag3"}, true)
	if err != nil {
		return nil, err
	}
	row[columnsByName["multiple"].Key] = value
	row[columnsByName["int64"].Key] = int64(1111)
	row[columnsByName["compress_text"].Key] = "test compress text"

	value, err = ConvertValue(columnsByName["list_text"], []string{"111", "222"}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_text"].Key] = value

	value, err = ConvertValue(columnsByName["list_float"], []float64{111.1, 222.2}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_float"].Key] = value

	value, err = ConvertValue(columnsByName["list_float32"], []float32{111.1, 222.2}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_float32"].Key] = value

	value, err = ConvertValue(columnsByName["list_int"], []int64{111, 222}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_int"].Key] = value

	value, err = ConvertValue(columnsByName["list_time"], []time.Time{time.Now()}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_time"].Key] = value

	value, err = ConvertValue(columnsByName["list_bool"], []bool{true, false}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_bool"].Key] = value

	longList := make([]float32, 1024*1024)
	for i := range longList {
		longList[i] = float32(111.2)
	}
	value, err = ConvertValue(columnsByName["long_list"], longList, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["long_list"].Key] = value

	return row, nil
}

func buildTestRowData2(columnsByName map[string]*sqltypes.Column) sqltypes.Row {
	row := make(sqltypes.Row)
	row[columnsByName["float64"].Key] = float64(5000)
	row[columnsByName["float32"].Key] = float32(4999)
	row[columnsByName["datetime"].Key] = time.Now()

	return row
}

func TestUpdateColumn(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	err := testUpdateColumn(baseID)
	if err != nil {
		t.Fatalf("%v", err)
	}
}

func testUpdateColumn(baseID string) error {
	base, err := GetBase(baseID, true)
	if err != nil {
		return fmt.Errorf("failed to create base: %w", err)
	}
	defer base.Close()

	tableId, err := CreateTable(baseID, "Table1")
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	// add text, float64, bool column.
	for _, column := range columns {
		if column.Name == "datetime" || column.Name == "single" || column.Name == "multiple" || column.Name == "compress_text" || column.Type == "list" {
			continue
		}
		_, err := table.CreateColumn(column.Name, column.Type, nil)
		if err != nil {
			return fmt.Errorf("failed to create column %s: %w", column.Name, err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	row, err := buildTestRowData3(table.ColumnsByName)
	if err != nil {
		return fmt.Errorf("failed to build test row data: %w", err)
	}

	pk, err := table.pkCache.getPrimaryKey()
	if err != nil {
		return fmt.Errorf("failed to get next sequence: %w", err)
	}
	data, group, err := table.marshalRow(row, pk)
	if err != nil {
		return fmt.Errorf("failed to marshal row: %w", err)
	}

	err = writeChunks(table, group)
	if err != nil {
		return fmt.Errorf("failed to write chunks: %w", err)
	}

	// add datetime, single, multiple column.
	for _, column := range columns {
		if column.Name == "text" || column.Name == "long_text" || column.Name == "float64" || column.Name == "float32" || column.Name == "int64" || column.Name == "bool" {
			continue
		}
		columnData := map[string]any{}
		if column.Name == "compress_text" {
			columnData["compressed"] = true
		} else if column.Type == "list" {
			switch column.Name {
			case "list_text":
				columnData["list_type"] = "text"
			case "list_float":
				columnData["list_type"] = "float64"
			case "list_float32":
				columnData["list_type"] = "float32"
			case "list_int":
				columnData["list_type"] = "int64"
			case "list_time":
				columnData["list_type"] = "datetime"
			case "list_bool":
				columnData["list_type"] = "bool"
			}
		}
		_, err := table.CreateColumn(column.Name, column.Type, columnData)
		if err != nil {
			return fmt.Errorf("failed to create column %s: %w", column.Name, err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %w", err)
	}

	column := table.ColumnsByName["single"]
	_, err = table.CreateColumnOption(column.Key, "", "tag1", nil)
	if err != nil {
		return fmt.Errorf("failed to create single select option: %v", err)
	}
	column = table.ColumnsByName["multiple"]
	_, err = table.CreateColumnOption(column.Key, "", "tag2", nil)
	if err != nil {
		return fmt.Errorf("failed to create multiple select option: %v", err)
	}
	_, err = table.CreateColumnOption(column.Key, "", "tag3", nil)
	if err != nil {
		return fmt.Errorf("failed to create multimle select option: %v", err)
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %v", err)
	}

	// unmarshal old data with new columns.
	newRow, err := table.unmarshalRow(data, pk, nil, nil)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %v", err)
	}

	// compare row after add columns.
	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %v", err)
	}

	newRow, err = unmarshalRow(table, data, pk)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	// compare row after add columns.
	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %v", err)
	}

	row, err = buildTestRowData4(table.ColumnsByName)
	if err != nil {
		return fmt.Errorf("failed to build test row data: %v", err)
	}

	pk, err = table.pkCache.getPrimaryKey()
	if err != nil {
		return fmt.Errorf("failed to get next sequence: %w", err)
	}
	data, group, err = table.marshalRow(row, pk)
	if err != nil {
		return fmt.Errorf("failed to marshal row: %v", err)
	}

	err = writeChunks(table, group)
	if err != nil {
		return fmt.Errorf("failed to write chunks: %w", err)
	}

	// delete float64 and datetime column.
	for _, column := range columns {
		if column.Name == "float64" || column.Name == "float32" || column.Name == "datetime" {
			continue
		}
		col := table.ColumnsByName[column.Name]
		err := table.DeleteColumn(col.Key, "")
		if err != nil {
			return fmt.Errorf("failed to delete column: %v", err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table: %v", err)
	}

	// unmarshal old data with new columns.
	newRow, err = table.unmarshalRow(data, pk, nil, nil)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %v", err)
	}

	// compare row after delete columns.
	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %v", err)
	}

	newRow, err = unmarshalRow(table, data, pk)
	if err != nil {
		return fmt.Errorf("failed to unmarshal row: %w", err)
	}

	// compare row after delete columns.
	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return fmt.Errorf("failed to compare row: %v", err)
	}

	return nil
}

func buildTestRowData3(columnsByName map[string]*sqltypes.Column) (sqltypes.Row, error) {
	row := make(sqltypes.Row)
	row[columnsByName["text"].Key] = "test data 3"
	row[columnsByName["float64"].Key] = float64(500)
	row[columnsByName["float32"].Key] = float32(499)
	row[columnsByName["bool"].Key] = false

	return row, nil
}

func buildTestRowData4(columnsByName map[string]*sqltypes.Column) (sqltypes.Row, error) {
	row := make(sqltypes.Row)
	row[columnsByName["text"].Key] = "test data 4"
	row[columnsByName["float64"].Key] = float64(600)
	row[columnsByName["float32"].Key] = float32(599)
	row[columnsByName["bool"].Key] = true
	row[columnsByName["datetime"].Key] = time.Now()
	value, err := ConvertValue(columnsByName["single"], "tag1", true)
	if err != nil {
		return nil, err
	}
	row[columnsByName["single"].Key] = value
	value, err = ConvertValue(columnsByName["multiple"], []string{"tag2", "tag3"}, true)
	if err != nil {
		return nil, err
	}
	row[columnsByName["multiple"].Key] = value
	row[columnsByName["int64"].Key] = int64(2222)
	row[columnsByName["compress_text"].Key] = "test compress text"

	value, err = ConvertValue(columnsByName["list_text"], []string{"111", "222"}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_text"].Key] = value

	value, err = ConvertValue(columnsByName["list_float"], []float64{111.1, 222.2}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_float"].Key] = value

	value, err = ConvertValue(columnsByName["list_float32"], []float32{111.1, 222.2}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_float32"].Key] = value

	value, err = ConvertValue(columnsByName["list_int"], []int64{111, 222}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_int"].Key] = value

	value, err = ConvertValue(columnsByName["list_time"], []time.Time{time.Now()}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_time"].Key] = value

	value, err = ConvertValue(columnsByName["list_bool"], []bool{true, false}, false)
	if err != nil {
		return nil, err
	}
	row[columnsByName["list_bool"].Key] = value

	return row, nil
}

func unmarshalRow(table *Table, data []byte, pk uint64) (sqltypes.Row, error) {
	tableId := table.Id
	cols := table.Columns
	rowDesc := table.rowSchema.Messages().ByName("Row")
	valueDesc := table.rowSchema.Messages().ByName("Value")

	tx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer tx.Close()

	row := make(sqltypes.Row)
	for _, col := range cols {
		name := protoreflect.Name("_" + col.Key)
		val := sqltypes.UnmarshalPbField(data, rowDesc, name)
		if val != nil {
			row[col.Key] = val
		}
		if col.NeedChunk() && val == nil {
			prefix := makeChunkPrefixKey(tableId, col.Key, pk)
			valsList, err := tx.GetRangeValues([][]byte{prefix})
			if err != nil {
				return nil, err
			}
			val, err := readChunks(valueDesc, valsList[0])
			if err != nil {
				return nil, err
			}
			if val != nil {
				row[col.Key] = val
			}
		}
	}
	return row, nil
}
