package basemanager

import (
	"context"
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrColumnTypeNotSupported = fmt.Errorf("column type not supported")
	ErrColumnExist            = fmt.Errorf("column exist")
	ErrColumnNotExist         = fmt.Errorf("column not exist")
	ErrInvalidColumnMove      = fmt.Errorf("invalid column move")
	ErrInvalidFrozenColumns   = fmt.Errorf("invalid frozen columns")
	ErrOptionExist            = fmt.Errorf("option exist")
	ErrOptionNotExist         = fmt.Errorf("option not exist")
)

// CreateColumn creates a new column named columnname in table.
func (table *Table) CreateColumn(columnName, columnType string, columnData map[string]any) (string, error) {
	if table.IsBoundTable() {
		return "", ErrMetadataManagedByTemplate
	}
	// check if column type is supproted.
	ok := sqltypes.VerifyColumnType(columnType)
	if !ok {
		return "", ErrColumnTypeNotSupported
	}

	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return "", fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	if _, ok := t.ColumnsByName[columnName]; ok {
		return "", ErrColumnExist
	}

	columnIds := map[string]struct{}{}
	for _, col := range t.Columns {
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
	t.Columns = append(t.Columns, column)

	if _, ok := t.ColumnsByKey[column.Key]; ok {
		return "", fmt.Errorf("columns %s already exist in table %s", column.Name, t.Name)
	}
	t.ColumnsByKey = sliceToMap(t.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	t.ColumnsByName = sliceToMap(t.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)

	err = t.rowSchema.addColumn(column)
	if err != nil {
		return "", err
	}

	err = t.SaveMetadata(true)
	if err != nil {
		return "", err
	}

	return columnKey, nil
}

func (table *Table) getColumnByKeyOrName(columnKey, columnName string) (*sqltypes.Column, bool) {
	if columnKey != "" {
		column, ok := table.ColumnsByKey[columnKey]
		return column, ok
	} else if columnName != "" {
		column, ok := table.ColumnsByName[columnName]
		return column, ok
	}
	return nil, false
}

func (table *Table) MoveColumn(columnKey, targetColumnKey, position string) error {
	if table.IsBoundTable() {
		return ErrMetadataManagedByTemplate
	}
	if columnKey == "" || targetColumnKey == "" || columnKey == targetColumnKey || (position != "before" && position != "after") {
		return ErrInvalidColumnMove
	}

	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	sourceIndex := -1
	targetIndex := -1
	firstColumnKey := ""
	for index, column := range t.Columns {
		if column.Key != "_pk" && firstColumnKey == "" {
			firstColumnKey = column.Key
		}
		if column.Key == columnKey {
			sourceIndex = index
		}
		if column.Key == targetColumnKey {
			targetIndex = index
		}
	}
	if sourceIndex < 0 || targetIndex < 0 {
		return ErrColumnNotExist
	}
	if columnKey == "_pk" || targetColumnKey == "_pk" || columnKey == firstColumnKey || targetColumnKey == firstColumnKey {
		return ErrInvalidColumnMove
	}

	sourceColumn := t.Columns[sourceIndex]
	targetColumn := t.Columns[targetIndex]
	if sourceColumn.Frozen != targetColumn.Frozen {
		return ErrInvalidColumnMove
	}

	t.Columns = append(t.Columns[:sourceIndex], t.Columns[sourceIndex+1:]...)
	targetIndex = -1
	for index, column := range t.Columns {
		if column.Key == targetColumnKey {
			targetIndex = index
			break
		}
	}
	if position == "after" {
		targetIndex++
	}
	t.Columns = append(t.Columns, nil)
	copy(t.Columns[targetIndex+1:], t.Columns[targetIndex:])
	t.Columns[targetIndex] = sourceColumn

	return t.SaveMetadata(false)
}

func (table *Table) FreezeColumns(columnKeys []string) error {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	frozenKeys := make(map[string]struct{}, len(columnKeys))
	for _, columnKey := range columnKeys {
		if columnKey == "" || columnKey == "_pk" {
			return ErrInvalidFrozenColumns
		}
		frozenKeys[columnKey] = struct{}{}
	}
	if len(frozenKeys) != len(columnKeys) {
		return ErrInvalidFrozenColumns
	}

	seenUnfrozen := false
	matchedKeys := 0
	for _, column := range t.Columns {
		if column.Key == "_pk" {
			continue
		}
		_, frozen := frozenKeys[column.Key]
		if frozen {
			matchedKeys++
			if seenUnfrozen {
				return ErrInvalidFrozenColumns
			}
		} else {
			seenUnfrozen = true
		}
	}
	if matchedKeys != len(frozenKeys) {
		return ErrColumnNotExist
	}

	changedColumns := make([]*sqltypes.Column, 0)
	for _, column := range t.Columns {
		if column.Key == "_pk" {
			continue
		}
		_, frozen := frozenKeys[column.Key]
		if column.Frozen != frozen {
			column.Frozen = frozen
			changedColumns = append(changedColumns, column)
		}
	}
	if len(changedColumns) == 0 {
		return nil
	}
	if t.IsBoundTable() {
		return t.saveColumnOverrides(changedColumns)
	}
	return t.SaveMetadata(false)
}

// DeleteColumn deletes an existing column in table.
func (table *Table) DeleteColumn(columnKey, columnName string) error {
	if table.IsBoundTable() {
		return ErrMetadataManagedByTemplate
	}
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	column, ok := t.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return nil
	}

	// When a column is deleted, the indexes related to that column are also removed.
	for _, index := range t.GetIndexes(IndexMatchContains, column.Key) {
		delete(t.Indexes, index.Id)
		t.DeletedIndexes = append(t.DeletedIndexes, index.Id)
	}

	columns := t.Columns
	for i, col := range columns {
		if col.Key == column.Key {
			t.Columns = append(t.Columns[0:i], t.Columns[i+1:]...)
			break
		}
	}

	delete(t.ColumnsByKey, column.Key)
	delete(t.ColumnsByName, column.Name)

	err = t.rowSchema.delColumn(column)
	if err != nil {
		return err
	}

	err = t.SaveMetadata(true)
	if err != nil {
		return err
	}

	return nil
}

func (table *Table) deleteCustomColumns(columnKeys map[string]struct{}) error {
	if len(columnKeys) == 0 {
		return nil
	}

	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	customColumns := t.CustomColumns[:0]
	for _, column := range t.CustomColumns {
		if _, ok := columnKeys[column.Key]; ok {
			delete(t.CustomColumnsByKey, column.Key)
		} else {
			customColumns = append(customColumns, column)
		}
	}
	t.CustomColumns = customColumns

	err = t.SaveMetadata(true)
	if err != nil {
		return err
	}

	return nil
}

// UpdateColumn updates an existing column's name or data in table.
func (table *Table) UpdateColumn(columnKey, columnName, newColumnName string, updatedColumnData map[string]any) error {
	if table.IsBoundTable() && newColumnName != "" {
		return ErrMetadataManagedByTemplate
	}
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	if newColumnName != "" {
		if _, ok := t.ColumnsByName[newColumnName]; ok {
			return ErrColumnExist
		}
	}

	column, ok := t.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return ErrColumnNotExist
	}

	customized := false
	if updatedColumnData != nil {
		columnData, ok := column.Data.(map[string]any)
		if !ok {
			columnData = make(map[string]any)
		}
		for key, value := range updatedColumnData {
			columnData[key] = value
		}
		column.Data = columnData
		customized = true
	}

	if customized && t.IsBoundTable() {
		return t.saveColumnDataOverride(column)
	}

	if newColumnName != "" {
		delete(t.ColumnsByName, column.Name)
		column.Name = newColumnName
		t.ColumnsByName[column.Name] = column
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

func (table *Table) CreateColumnOption(columnKey, columnName, optionName string, optionData map[string]any) (string, error) {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return "", err
	}

	column, ok := t.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return "", ErrColumnNotExist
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

	if t.IsBoundTable() {
		return optionId, t.saveColumnDataOverride(column)
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return "", err
	}

	return optionId, nil
}

func (table *Table) DeleteColumnOption(columnKey, columnName string, optionIds, optionNames map[string]struct{}) error {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	column, ok := t.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return nil
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return fmt.Errorf("column is neither single-select nor multiple-select")
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		return nil
	}
	options, _ := columnData["options"].([]any)
	found := false
	var newOptions []any
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			id, _ := optMap["id"].(string)
			name, _ := optMap["name"].(string)
			if _, ok := optionIds[id]; ok {
				found = true
				continue
			}
			if _, ok := optionNames[name]; ok {
				found = true
				continue
			}
		}
		newOptions = append(newOptions, option)
	}

	if !found {
		return nil
	}

	columnData["options"] = newOptions

	if t.IsBoundTable() {
		return t.saveColumnDataOverride(column)
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

func (table *Table) UpdateColumnOption(columnKey, columnName, optionId, optionName, newOptionName string, optionData map[string]any) error {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	column, ok := t.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return ErrColumnNotExist
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return fmt.Errorf("column is neither single-select nor multiple-select")
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		return ErrOptionNotExist
	}
	options, _ := columnData["options"].([]any)
	if newOptionName != "" {
		for _, option := range options {
			if optMap, ok := option.(map[string]any); ok {
				if name, _ := optMap["name"].(string); name == newOptionName {
					return ErrOptionExist
				}
			}
		}
	}

	found := false
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			id, _ := optMap["id"].(string)
			name, _ := optMap["name"].(string)
			if (optionId != "" && id == optionId) || (optionName != "" && name == optionName) {
				found = true
				if newOptionName != "" {
					optMap["name"] = newOptionName
				}
				for key, value := range optionData {
					if key == "name" || key == "id" {
						continue
					}
					optMap[key] = value
				}
				break
			}
		}
	}

	if !found {
		return ErrOptionNotExist
	}

	if t.IsBoundTable() {
		return t.saveColumnDataOverride(column)
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

// saveColumnDataOverride persists only a bound table's explicitly customized
// column data, leaving all other column definitions owned by the template.
func (table *Table) saveColumnDataOverride(column *sqltypes.Column) error {
	return table.saveColumnOverrides([]*sqltypes.Column{column})
}

func (table *Table) saveColumnOverrides(columns []*sqltypes.Column) error {
	t, err := table.Base.getTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	customColumns := make(map[string]*sqltypes.Column, len(t.CustomColumns))
	for _, column := range t.CustomColumns {
		customColumns[column.Key] = column
	}
	for _, column := range columns {
		if localColumn, ok := customColumns[column.Key]; ok {
			localColumn.Name = column.Name
			localColumn.Data = column.Data
			localColumn.Frozen = column.Frozen
			continue
		}
		override := *column
		t.CustomColumns = append(t.CustomColumns, &override)
	}
	return t.SaveMetadata(false)
}

func (table *Table) CopyColumn(srcColumnName, dstColumnName string) (string, error) {
	if table.IsBoundTable() {
		return "", ErrMetadataManagedByTemplate
	}
	srcColumnKey, dstColumnKey, err := table.copyColumn(srcColumnName, dstColumnName)
	if err != nil {
		return "", err
	}

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return "", fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	rtx, err := t.Base.NewReadTx()
	if err != nil {
		return "", fmt.Errorf("failed to start read tx: %w", err)
	}
	defer rtx.Close()

	srcColumn := t.ColumnsByKey[srcColumnKey]
	rowMeta := t.NewKVRowMeta(nil, BuildChunkedColumnIndex([]*sqltypes.Column{srcColumn}))
	it := table.ScanKVRows(rowMeta, rtx)

	updatedRows := make([]UpdatedRow, 0, vectorizedFetchRows)
	for row := range it.Range() {
		data := make(sqltypes.Row)
		data[dstColumnKey] = row.Get(srcColumnKey)
		updatedRow := UpdatedRow{
			PKey: uint64(row.PrimaryKey()),
			Data: data,
		}
		updatedRows = append(updatedRows, updatedRow)
		if len(updatedRows) >= vectorizedFetchRows {
			err := t.Update(context.Background(), updatedRows, nil)
			if err != nil {
				return "", err
			}
			updatedRows = updatedRows[:0]
		}
	}
	if it.Error() != nil {
		return "", it.Error()
	}
	if len(updatedRows) > 0 {
		err := t.Update(context.Background(), updatedRows, nil)
		if err != nil {
			return "", err
		}
	}

	return dstColumnKey, nil
}

func (table *Table) copyColumn(srcColumnName, dstColumnName string) (string, string, error) {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return "", "", fmt.Errorf("failed to get table %s: %w", table.Id, err)
	}

	srcColumn, ok := t.ColumnsByName[srcColumnName]
	if !ok {
		return "", "", ErrColumnNotExist
	}

	if _, ok := t.ColumnsByName[dstColumnName]; ok {
		return "", "", ErrColumnExist
	}

	columnIds := map[string]struct{}{}
	for _, col := range t.Columns {
		columnIds[col.Key] = struct{}{}
	}

	columnKey := utils.Generator4LengthIdWithMap(columnIds)

	column := new(sqltypes.Column)
	column.Key = columnKey
	column.Name = dstColumnName
	column.Type = srcColumn.Type
	column.Data = srcColumn.Data

	column.Kind = sqltypes.SeaTableTypeToKind(column.Type)
	column.FillColumnKind()
	t.Columns = append(t.Columns, column)

	if _, ok := t.ColumnsByKey[column.Key]; ok {
		return "", "", fmt.Errorf("columns %s already exist in table %s", column.Name, t.Name)
	}
	t.ColumnsByKey = sliceToMap(t.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	t.ColumnsByName = sliceToMap(t.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)

	err = t.rowSchema.addColumn(column)
	if err != nil {
		return "", "", err
	}

	err = t.SaveMetadata(true)
	if err != nil {
		return "", "", err
	}

	return srcColumn.Key, columnKey, nil
}

func (table *Table) AddCustomColumns(customColumns []*sqltypes.Column) error {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	for _, overrideColumn := range customColumns {
		if _, ok := t.ColumnsByName[overrideColumn.Name]; !ok {
			return fmt.Errorf("no such column %s", overrideColumn.Name)
		}
	}

	for _, overrideColumn := range customColumns {
		col := t.ColumnsByName[overrideColumn.Name]

		customColumn, ok := t.CustomColumnsByKey[col.Key]
		if !ok {
			override := *col
			override.Data = overrideColumn.Data
			t.CustomColumns = append(t.CustomColumns, &override)
		} else {
			customColumn.Data = overrideColumn.Data
		}
	}

	return t.SaveMetadata(false)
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
