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
	ErrOptionExist            = fmt.Errorf("option exist")
	ErrOptionNotExist         = fmt.Errorf("option not exist")
	ErrOptionMissingID        = fmt.Errorf("option has no id and cannot be deleted asynchronously")
)

// CreateColumn creates a new column named columnname in table.
func (table *Table) CreateColumn(columnName, columnType string, columnData map[string]any) (string, error) {
	if sqltypes.IsVirtual(columnType) && table.Base.IsTemplate() {
		return "", ErrColumnInTemplate
	}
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
	column.FillColumnKind(nil)
	if column.Type == "auto-link" {
		if _, err := t.ResolveAutoLink(column); err != nil {
			return "", err
		}
	} else if column.Type == "link-formula" {
		if _, _, err := t.ResolveLinkFormula(column); err != nil {
			return "", err
		}
	}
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

// UpdateColumn updates an existing column's name in table.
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

	if updatedColumnData != nil {
		tmpCol := column.Copy()
		columnData, ok := tmpCol.Data.(map[string]any)
		if !ok {
			columnData = make(map[string]any)
		}
		for key, value := range updatedColumnData {
			columnData[key] = value
		}
		tmpCol.Data = columnData
		if tmpCol.Type == "auto-link" {
			if _, err := t.ResolveAutoLink(tmpCol); err != nil {
				return err
			}
		} else if tmpCol.Type == "link-formula" {
			if _, _, err := t.ResolveLinkFormula(tmpCol); err != nil {
				return err
			}
		}
		column.Data = columnData
		column.FillColumnKind(nil)

		if t.IsBoundTable() {
			return t.saveColumnDataOverride(column)
		}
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
	column.FillColumnKind(nil)

	if t.IsBoundTable() {
		return optionId, t.saveColumnDataOverride(column)
	}

	err = t.SaveMetadata(false)
	if err != nil {
		return "", err
	}

	return optionId, nil
}

// PrepareDeleteColumnOption fixes the deletion targets to a column key and option
// IDs under the metadata lock. The returned set belongs to the caller.
// Missing targets are ignored; matching options without IDs are rejected.
func (table *Table) PrepareDeleteColumnOption(columnKey, columnName string, optionIDs, optionNames map[string]struct{}) (string, map[string]struct{}, error) {
	meta := table.Base.meta
	meta.Lock()
	defer meta.Unlock()

	currentTable, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return "", nil, err
	}

	column, ok := currentTable.getColumnByKeyOrName(columnKey, columnName)
	if !ok {
		return "", nil, nil
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return "", nil, fmt.Errorf("column is neither single-select nor multiple-select: %w", ErrColumnTypeNotSupported)
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		return column.Key, nil, nil
	}
	options, ok := columnData["options"].([]any)
	if !ok {
		return column.Key, nil, nil
	}

	targetOptionIDs := make(map[string]struct{})
	for _, option := range options {
		optionData, ok := option.(map[string]any)
		if !ok {
			continue
		}

		optionID, _ := optionData["id"].(string)
		optionName, _ := optionData["name"].(string)
		_, matchesID := optionIDs[optionID]
		_, matchesName := optionNames[optionName]
		if !matchesID && !matchesName {
			continue
		}

		if optionID == "" {
			return "", nil, ErrOptionMissingID
		}
		targetOptionIDs[optionID] = struct{}{}
	}

	return column.Key, targetOptionIDs, nil
}

func (table *Table) DeleteColumnOption(ctx context.Context, columnKey string, optionIDs map[string]struct{}) error {
	meta := table.Base.meta
	// Hold the metadata lock through row cleanup and metadata saving so concurrent
	// DDL cannot make the schema used to rewrite rows stale.
	meta.Lock()
	defer meta.Unlock()

	t, err := table.Base.GetTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	column, ok := t.ColumnsByKey[columnKey]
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
	deletedOptionIDs := make(map[string]struct{})
	var newOptions []any
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			id, _ := optMap["id"].(string)
			_, matchID := optionIDs[id]
			if matchID {
				found = true
				if id != "" {
					deletedOptionIDs[id] = struct{}{}
				}
				continue
			}
		}
		newOptions = append(newOptions, option)
	}

	if !found {
		return nil
	}

	if !t.Base.IsTemplate() && !t.IsBoundTable() {
		err = t.clearColumnOptions(ctx, column, deletedOptionIDs)
		if err != nil {
			return err
		}
	}

	columnData["options"] = newOptions
	column.FillColumnKind(nil)

	if t.IsBoundTable() {
		return t.saveColumnDataOverride(column)
	}

	return t.SaveMetadata(false)
}

func (table *Table) clearColumnOptions(ctx context.Context, column *sqltypes.Column, optionIDs map[string]struct{}) error {
	if len(optionIDs) == 0 {
		return nil
	}

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return fmt.Errorf("failed to start read tx: %w", err)
	}
	defer rtx.Close()

	rowMeta := table.NewKVRowMeta(nil, BuildChunkedColumnIndex([]*sqltypes.Column{column}))
	// Scan only for primary keys. Read option values after acquiring the row locks.
	it := table.ScanKVRows(table.NewKVRowMeta(nil, nil), rtx)
	pkeys := make([]uint64, 0, vectorizedFetchRows)
	for row := range it.Range() {
		if err := ctx.Err(); err != nil {
			return err
		}
		pkeys = append(pkeys, row.PKey)
		if len(pkeys) == vectorizedFetchRows {
			if err := table.clearColumnOptionsBatch(ctx, column, optionIDs, rowMeta, pkeys); err != nil {
				return err
			}
			pkeys = pkeys[:0]
		}
	}
	if err := it.Error(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(pkeys) > 0 {
		return table.clearColumnOptionsBatch(ctx, column, optionIDs, rowMeta, pkeys)
	}
	return nil
}

func (table *Table) clearColumnOptionsBatch(ctx context.Context, column *sqltypes.Column, optionIDs map[string]struct{}, rowMeta *sqltypes.KVRowMeta, pkeys []uint64) error {
	rowLock, err := table.CC.ModifyRows(ctx, pkeys)
	if err != nil {
		return fmt.Errorf("failed to lock rows for option cleanup: %w", err)
	}
	defer rowLock.Close()

	rows, err := table.ReadRows(rowLock.PKeys(), rowMeta, nil)
	if err != nil {
		return fmt.Errorf("failed to reread rows for option cleanup: %w", err)
	}
	updatedRows := make([]UpdatedRow, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}

		var newValue any
		switch column.Type {
		case "single-select":
			id, ok := row.Get(column.Key).(string)
			if !ok {
				continue
			}
			if _, ok := optionIDs[id]; !ok {
				continue
			}
		case "multiple-select":
			value, _ := row.Get(column.Key).(*sqltypes.SQLSlice)
			if value == nil {
				continue
			}
			remaining := sqltypes.NewSQLSlice(sqltypes.KindString)
			for _, element := range value.Elements {
				id, ok := element.(string)
				if _, deleted := optionIDs[id]; ok && deleted {
					continue
				}
				remaining.Elements = append(remaining.Elements, element)
			}
			if len(remaining.Elements) == len(value.Elements) {
				continue
			}
			if len(remaining.Elements) > 0 {
				newValue = remaining
			}
		}

		updatedRows = append(updatedRows, UpdatedRow{
			PKey:          row.PKey,
			UpdatedValues: sqltypes.Row{column.Key: newValue},
		})
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(updatedRows) > 0 {
		if err := table.Update(ctx, updatedRows, nil); err != nil {
			return fmt.Errorf("failed to clear column options: %w", err)
		}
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
	column.FillColumnKind(nil)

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
	t, err := table.Base.getTableByID(table.Id, true, nil)
	if err != nil {
		return err
	}

	for _, localColumn := range t.CustomColumns {
		if localColumn.Key == column.Key {
			localColumn.Name = column.Name
			localColumn.Data = column.Data
			return t.SaveMetadata(false)
		}
	}

	override := *column
	t.CustomColumns = append(t.CustomColumns, &override)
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

	srcColumn := t.ColumnsByKey[srcColumnKey]
	if sqltypes.IsVirtual(srcColumn.Type) {
		return dstColumnKey, nil
	}

	rtx, err := t.Base.NewReadTx()
	if err != nil {
		return "", fmt.Errorf("failed to start read tx: %w", err)
	}
	defer rtx.Close()

	rowMeta := t.NewKVRowMeta(nil, BuildChunkedColumnIndex([]*sqltypes.Column{srcColumn}))
	it := table.ScanKVRows(rowMeta, rtx)

	updatedRows := make([]UpdatedRow, 0, vectorizedFetchRows)
	for row := range it.Range() {
		data := make(sqltypes.Row)
		data[dstColumnKey] = row.Get(srcColumnKey)
		updatedRow := UpdatedRow{
			PKey:          uint64(row.PrimaryKey()),
			UpdatedValues: data,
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
	column.FillColumnKind(nil)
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
