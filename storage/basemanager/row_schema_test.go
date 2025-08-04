package basemanager

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

var columns = map[string]*sqltypes.Column{
	"text":     {Name: "text", Type: "text"},
	"number":   {Name: "number", Type: "number"},
	"checkbox": {Name: "checkbox", Type: "checkbox"},
	"date":     {Name: "date", Type: "date"},
	"single":   {Name: "single", Type: "single-select"},
	"multiple": {Name: "multiple", Type: "multiple-select"},
}

func TestRowSchema(t *testing.T) {
	baseID, err := testRowSchema()
	if err != nil {
		t.Fatalf("%v", err)
	}
	if baseID != "" {
		os.RemoveAll("testdata/" + baseID)
	}
}

func testRowSchema() (string, error) {
	baseID := uuid.New().String()
	base, err := GetBase(baseID, true)
	if err != nil {
		return "", fmt.Errorf("failed to create base: %v", err)
	}
	defer base.Close(true)

	tableId, err := CreateTable(baseID, "Table1")
	if err != nil {
		return baseID, fmt.Errorf("failed to create table: %v", err)
	}

	for _, column := range columns {
		columnKey, err := CreateColumn(baseID, tableId, column.Name, column.Type, nil)
		if err != nil {
			return baseID, fmt.Errorf("failed to create column: %v", err)
		}
		column.Key = columnKey
	}

	_, err = CreateColumnOption(baseID, tableId, columns["single"].Key, "tag1")
	if err != nil {
		return baseID, fmt.Errorf("failed to create single select option: %v", err)
	}
	_, err = CreateColumnOption(baseID, tableId, columns["multiple"].Key, "tag2")
	if err != nil {
		return baseID, fmt.Errorf("failed to create multiple select option: %v", err)
	}
	_, err = CreateColumnOption(baseID, tableId, columns["multiple"].Key, "tag3")
	if err != nil {
		return baseID, fmt.Errorf("failed to create multimle select option: %v", err)
	}

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		return baseID, fmt.Errorf("failed to get table: %v", err)
	}

	row, err := buildTestRowData1(table.ColumnsByName)
	if err != nil {
		return baseID, fmt.Errorf("failed to build test row data: %v", err)
	}

	data, err := table.rowSchema.marshal(table.Columns, row)
	if err != nil {
		return baseID, fmt.Errorf("failed to marshal row: %v", err)
	}

	newRow, err := table.rowSchema.unmarshal(table.Columns, data)
	if err != nil {
		return baseID, fmt.Errorf("failed to unmarshal row: %v", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return baseID, fmt.Errorf("failed to compare row: %v", err)
	}

	for _, column := range columns {
		if column.Name == "number" || column.Name == "date" {
			continue
		}
		err := DeleteColumn(baseID, tableId, column.Key)
		if err != nil {
			return baseID, fmt.Errorf("failed to delete column: %v", err)
		}
	}

	table, err = base.GetTableByID(tableId, false, nil)
	if err != nil {
		return baseID, fmt.Errorf("failed to get table: %v", err)
	}

	row = buildTestRowData2(table.ColumnsByName)
	if err != nil {
		return baseID, fmt.Errorf("failed to build test row data: %v", err)
	}

	data, err = table.rowSchema.marshal(table.Columns, row)
	if err != nil {
		return baseID, fmt.Errorf("failed to marshal row: %v", err)
	}

	newRow, err = table.rowSchema.unmarshal(table.Columns, data)
	if err != nil {
		return baseID, fmt.Errorf("failed to unmarshal row: %v", err)
	}

	err = compareRow(table.Columns, row, newRow)
	if err != nil {
		return baseID, fmt.Errorf("failed to compare row: %v", err)
	}

	return baseID, nil
}

func compareRow(columns []*sqltypes.Column, row1, row2 sqltypes.Row) error {
	for _, column := range columns {
		v1 := row1.Get(column.Key)
		v2 := row2.Get(column.Key)
		switch column.Name {
		case "text", "number", "checkbox", "single":
			if v1 != v2 {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
		case "date":
			t1, _ := v1.(time.Time)
			t2, _ := v2.(time.Time)
			if t1.Local() != t2.Local() {
				return fmt.Errorf("failed to check column: %v", column.Name)
			}
		case "multiple":
			s1, _ := v1.(*sqltypes.SQLSlice)
			s2, _ := v2.(*sqltypes.SQLSlice)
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
	row[columnsByName["number"].Key] = float64(100)
	row[columnsByName["checkbox"].Key] = true
	row[columnsByName["date"].Key] = time.Now()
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

	return row, nil
}

func buildTestRowData2(columnsByName map[string]*sqltypes.Column) sqltypes.Row {
	row := make(sqltypes.Row)
	row[columnsByName["number"].Key] = float64(5000)
	row[columnsByName["date"].Key] = time.Now()

	return row
}
