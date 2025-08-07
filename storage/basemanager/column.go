package basemanager

import (
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrColumnTypeNotSupported = fmt.Errorf("column type not supported")
	ErrColumnExist            = fmt.Errorf("column exist")
)

// CreateColumn creates a new column named columnname in table.
func CreateColumn(baseID, tableId, columnName, columnType string, columnData map[string]any) (string, error) {
	// check if column type is supproted.
	ok := verifyColumnType(columnType)
	if !ok {
		return "", ErrColumnTypeNotSupported
	}
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return "", err
	}

	if _, ok := table.ColumnsByName[columnName]; ok {
		return "", ErrColumnExist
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

	column.Kind = sqltypes.SeaTableTypeToKind(column.Type)
	column.FillColumnKind()
	table.Columns = append(table.Columns, column)

	if _, ok := table.ColumnsByKey[column.Key]; ok {
		return "", fmt.Errorf("columns %s already exist in table %s", column.Name, table.Name)
	}
	table.ColumnsByKey = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	table.ColumnsByName = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)

	err = table.rowSchema.addColumn(column)
	if err != nil {
		return "", err
	}

	err = table.SaveMetadata(true)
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

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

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

	err = table.rowSchema.delColumn(column)
	if err != nil {
		return err
	}

	err = table.SaveMetadata(true)
	if err != nil {
		return err
	}

	return nil
}

func CreateColumnOption(baseID, tableId, columnKey, optionName string, optionData map[string]any) (string, error) {
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return "", err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return "", fmt.Errorf("no such column %s", columnKey)
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return "", fmt.Errorf("column is neither single-select nor multiple-select")
	}

	optionId, err := column.OptionNameToID(optionName)
	if err == nil {
		return optionId, nil
	} else if !errors.Is(err, sqltypes.ErrOptionNotExists) {
		return "", err
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		columnData = make(map[string]any)
	}

	optionIdMap := map[string]any{}
	options, _ := columnData["options"].([]any)
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			if id, _ := optMap["id"].(string); id != "" {
				optionIdMap[id] = struct{}{}
			}
		}
	}

	optionId = utils.Generator4LengthIdWithMap(optionIdMap)
	option := map[string]any{
		"id":   optionId,
		"name": optionName,
	}
	for key, value := range optionData {
		if key == "id" || key == "name" {
			continue
		}
		option[key] = value
	}
	options = append(options, option)
	columnData["options"] = options
	column.Data = columnData

	err = table.SaveMetadata(false)
	if err != nil {
		return "", err
	}

	return optionId, nil
}

func DeleteColumnOption(baseID, tableId, columnKey, optionId string) error {
	base, err := GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return fmt.Errorf("no such column %s", columnKey)
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return fmt.Errorf("column is neither single-select nor multiple-select")
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		return nil
	}
	options, _ := columnData["options"].([]any)
	i := 0
	found := false
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			if id, _ := optMap["id"].(string); id == optionId {
				found = true
				break
			}
		}
		i++
	}

	if !found {
		return nil
	}

	options = append(options[:i], options[i+1:]...)
	columnData["options"] = options

	err = table.SaveMetadata(false)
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
