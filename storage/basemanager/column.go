package basemanager

import (
	"errors"
	"fmt"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/utils"
)

var (
	ErrColumnTypeNotSupported = fmt.Errorf("column type not supported")
)

// CreateColumn creates a new column named columnname in table.
func CreateColumn(baseID, tableId, columnName, columnType string, columnData map[string]any) (string, error) {
	ok := verifyColumnType(columnType)
	if !ok {
		return "", ErrColumnTypeNotSupported
	}
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close(false)

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return "", err
	}

	columnIds := map[string]struct{}{}
	for _, col := range table.Columns {
		columnIds[col.Key] = struct{}{}
	}

	columnKey := utils.Generator4LengthIdWithMap(columnIds)

	column := new(sqltypes.Column)
	column.Key = columnKey
	column.Name = columnName
	column.Type = columnType
	column.Data = columnData

	err = table.AddColumns([]*sqltypes.Column{column})
	if err != nil {
		return "", err
	}

	err = table.SaveMetadata()
	if err != nil {
		return "", err
	}

	return columnKey, nil
}

func verifyColumnType(columnType string) bool {
	switch columnType {
	case "text", "number", "checkbox", "date", "single-select", "multiple-select":
		return true
	}
	return false
}

// DeleteColumn deletes an existing column in table.
func DeleteColumn(baseID, tableId, columnKey string) error {
	base, err := GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close(false)

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return nil
	}

	columns := table.Columns
	for i, col := range columns {
		if col.Key == columnKey {
			table.Columns = append(table.Columns[0:i], table.Columns[i+1:]...)
			break
		}
	}
	delete(table.ColumnsByKey, columnKey)
	delete(table.ColumnsByName, column.Name)

	err = table.SaveMetadata()
	if err != nil {
		return err
	}

	return nil
}

// toColumnKeys converts list from Columns to column keys
func toColumnKeys(columns []*sqltypes.Column) []string {
	keys := make([]string, len(columns))
	for i, col := range columns {
		keys[i] = col.Key
	}
	return keys
}

// sliceToMap converts a slice to a map with the key being defined by fn.
func sliceToMap[T any](items []T, fn func(t T) string) map[string]T {
	hash := make(map[string]T)
	for _, item := range items {
		hash[fn(item)] = item
	}
	return hash
}
