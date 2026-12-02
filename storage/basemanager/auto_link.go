package basemanager

import (
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
)

var (
	ErrColumnInTemplate = errors.New("auto-link or link-formula columns are not supported in template tables")
)

func (table *Table) ResolveAutoLink(column *sqltypes.Column) (*sqltypes.AutoLinkInfo, error) {
	otherTableID := column.DataString("other_table_id")
	if otherTableID == "" {
		return nil, fmt.Errorf("auto-link %s: missing other_table_id", column.Name)
	}

	otherTable := table
	if otherTableID != table.Id {
		var err error
		otherTable, err = table.Base.GetTableByID(otherTableID, false, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to get table %s: %w", otherTableID, err)
		}
	}

	displayColumn := otherTable.ColumnsByKey[column.DataString("display_column_key")]
	if displayColumn == nil {
		return nil, fmt.Errorf("auto-link %s: matching or display column does not exist", column.Name)
	}

	if sqltypes.IsVirtual(displayColumn.Type) {
		return nil, fmt.Errorf("auto-link %s: display column can't be %s: %w", column.Name, displayColumn.Type, ErrColumnTypeNotSupported)
	}

	srcMatchKey := column.DataString("table1_key")
	dstMatchKey := column.DataString("table2_key")

	srcKeyList, err := column.DataStringSlice("table1_key_list")
	if err != nil {
		return nil, fmt.Errorf("auto-link %s: table1_key_list is invalid", column.Name)

	}
	dstKeyList, err := column.DataStringSlice("table2_key_list")
	if err != nil {
		return nil, fmt.Errorf("auto-link %s: table2_key_list is invalid", column.Name)

	}

	if len(srcKeyList) != len(dstKeyList) {
		return nil, fmt.Errorf("auto-link %s: table1_key_list and table2_key_list length mismatch", column.Name)
	}

	matchConditions := make([]sqltypes.AutoLinkMatch, 0, len(srcKeyList)+1)

	if srcMatchKey != "" || dstMatchKey != "" {
		srcMatchColumn := table.ColumnsByKey[srcMatchKey]
		dstMatchColumn := otherTable.ColumnsByKey[dstMatchKey]

		if !srcMatchColumn.CanMatchAutoLinkWith(dstMatchColumn) {
			return nil, fmt.Errorf("auto-link %s: incompatible matching column types", column.Name)
		}

		matchConditions = append(matchConditions, sqltypes.AutoLinkMatch{
			SrcColumn: srcMatchColumn,
			DstColumn: dstMatchColumn,
		})
	}

	for i, srcKey := range srcKeyList {
		dstKey := dstKeyList[i]

		srcMatchColumn := table.ColumnsByKey[srcKey]
		dstMatchColumn := otherTable.ColumnsByKey[dstKey]

		if !srcMatchColumn.CanMatchAutoLinkWith(dstMatchColumn) {
			return nil, fmt.Errorf("auto-link %s: incompatible matching column types", column.Name)
		}

		matchConditions = append(matchConditions, sqltypes.AutoLinkMatch{
			SrcColumn: srcMatchColumn,
			DstColumn: dstMatchColumn,
		})
	}

	if len(matchConditions) == 0 {
		return nil, fmt.Errorf("auto-link %s: matching column does not exist", column.Name)
	}

	info := &sqltypes.AutoLinkInfo{
		BaseID:          table.Base.ID,
		ColumnKey:       column.Key,
		TableID:         table.Id,
		TableName:       table.Name,
		OtherTableID:    otherTable.Id,
		OtherTableName:  otherTable.Name,
		MatchConditions: matchConditions,
		DisplayColumn:   displayColumn,
	}
	column.AutoLinkInfo = info
	column.FillColumnKind(displayColumn)
	column.OptionsByKey, column.OptionsByName = displayColumn.OptionsByKey, displayColumn.OptionsByName

	fillArrayData(column, displayColumn.Type, displayColumn.Data)

	return info, nil
}

func (table *Table) ResolveLinkFormula(column *sqltypes.Column) (*sqltypes.AutoLinkInfo, sqltypes.LinkFormulaInfo, error) {
	var linkInfo *sqltypes.AutoLinkInfo
	var info sqltypes.LinkFormulaInfo
	var err error

	link := table.ColumnsByKey[column.DataString("link_column_key")]
	if link == nil || link.Type != "auto-link" {
		return nil, info, fmt.Errorf("link-formula %s: link_column_key must reference an auto-link", column.Name)
	}

	linkInfo, err = table.ResolveAutoLink(link)
	if err != nil {
		return nil, info, err
	}

	formulaStr := column.DataString("formula")
	var linkedColumnKey string
	switch formulaStr {
	case "rollup":
		linkedColumnKey = column.DataString("column_key_in_linked_record")
	case "lookup":
		linkedColumnKey = column.DataString("level1_linked_table_column_key")
	case "countlinks":
		break
	default:
		return nil, info, fmt.Errorf("unsupported link formula: %s", formulaStr)
	}

	otherTable := table
	if linkInfo.OtherTableID != table.Id {
		otherTable, err = table.Base.GetTableByID(linkInfo.OtherTableID, false, nil)
		if err != nil {
			return nil, info, err
		}
	}

	err = checkLinkFormulaConditions(column, otherTable)
	if err != nil {
		return nil, info, err
	}

	if formulaStr == "countlinks" {
		info = sqltypes.LinkFormulaInfo{
			ColumnKey: column.Key,
			Formula:   "countlinks",
			Kind:      sqltypes.KindInt,
			ElmtKind:  sqltypes.KindInt,
		}
		column.AutoLinkInfo, column.LinkFormulaInfo = linkInfo, &info
		column.Kind, column.ElmtKind = info.Kind, info.ElmtKind
		fillArrayData(column, sqltypes.KindToSeaTableType(info.Kind), nil)

		return linkInfo, info, nil
	}

	linkedColumn := otherTable.ColumnsByKey[linkedColumnKey]
	if linkedColumn == nil {
		return nil, info, fmt.Errorf("link-formula %s: linked column does not exist", column.Name)
	}

	if sqltypes.IsVirtual(linkedColumn.Type) {
		return nil, info, fmt.Errorf("link-formula %s: linked column can't be %s: %w", column.Name, linkedColumn.Type, ErrColumnTypeNotSupported)
	}

	info, err = resolveLinkFormula(column, linkedColumn)
	if err != nil {
		return nil, info, err
	}

	column.AutoLinkInfo, column.LinkFormulaInfo = linkInfo, &info
	column.Kind, column.ElmtKind = info.Kind, info.ElmtKind

	realType := sqltypes.KindToSeaTableType(info.Kind)
	var realData any
	if info.Formula == "lookup" || info.SummaryMethod == "min" || info.SummaryMethod == "max" {
		realType, realData = linkedColumn.Type, linkedColumn.Data
		column.OptionsByKey, column.OptionsByName = linkedColumn.OptionsByKey, linkedColumn.OptionsByName
	} else if info.SummaryMethod == "sum" || info.SummaryMethod == "average" {
		realData = linkedColumn.Data
	}

	fillArrayData(column, realType, realData)

	return linkInfo, info, err
}

// checkLinkFormulaConditions rejects filters on missing or virtual columns, since the linked rows
// do not contain virtual column values. Malformed shapes are left to the query-time filter compiler.
func checkLinkFormulaConditions(column *sqltypes.Column, otherTable *Table) error {
	if !column.DataBool("include_condition") {
		return nil
	}
	data, _ := column.Data.(map[string]any)
	conditions, _ := data["conditions"].([]any)
	if len(conditions) == 0 {
		return nil
	}
	first, _ := conditions[0].(map[string]any)
	_, grouped := first["filters"]
	for _, entry := range conditions {
		filters := []any{entry}
		if grouped {
			group, _ := entry.(map[string]any)
			filters, _ = group["filters"].([]any)
		}
		for _, filter := range filters {
			condition, ok := filter.(map[string]any)
			if !ok {
				continue
			}
			key, _ := condition["column_key"].(string)
			filterColumn := otherTable.ColumnsByKey[key]
			if filterColumn == nil {
				return fmt.Errorf("link-formula %s: filter column %s does not exist", column.Name, key)
			}
			if sqltypes.IsVirtual(filterColumn.Type) {
				return fmt.Errorf("link-formula %s: unsupported filter column type %s", column.Name, filterColumn.Type)
			}
		}
	}
	return nil
}

func fillArrayData(column *sqltypes.Column, realType string, realData any) {
	copyColumn := column.Copy()
	data, _ := copyColumn.Data.(map[string]any)
	if data == nil {
		data = make(map[string]any)
	}
	data["array_type"] = realType
	data["array_data"] = realData
	data["result_type"] = sqltypes.KindToSeaTableType(column.Kind)
	column.Data = data
}

// SQL Check calls table.InitLinkColumns  before checking expressions and before query execution reads the
// cached columns. Failed resolved columns are checked only when referenced by a query.
func (table *Table) InitLinkColumns() {
	for _, column := range table.Columns {
		var err error
		switch column.Type {
		case "auto-link":
			_, err = table.ResolveAutoLink(column)
		case "link-formula":
			_, _, err = table.ResolveLinkFormula(column)
		default:
			continue
		}
		column.LinkResolveError = err
	}
}

func resolveLinkFormula(linkColumn, linkedColumn *sqltypes.Column) (sqltypes.LinkFormulaInfo, error) {
	info := sqltypes.LinkFormulaInfo{
		ColumnKey:       linkColumn.Key,
		Formula:         linkColumn.DataString("formula"),
		SummaryMethod:   linkColumn.DataString("summary_method"),
		TargetColumnKey: linkedColumn.Key,
		TargetColumn:    linkedColumn,
	}

	valid := linkedColumn.CanMatchAutoLink() || linkedColumn.Type == "multiple-select"
	if linkedColumn.Type == "list" {
		switch linkedColumn.DataString("list_type") {
		case "text", "float64", "float32", "int64", "bool", "datetime":
			valid = true
		}
	}
	if !valid {
		return info, fmt.Errorf("unsupported linked column type %s", linkedColumn.Type)
	}

	switch info.Formula {
	case "lookup":
		info.Kind, info.ElmtKind = sqltypes.KindSlice, linkedColumn.Kind
		if linkedColumn.Kind == sqltypes.KindSlice {
			info.ElmtKind = linkedColumn.ElmtKind
		}
	case "rollup":
		switch info.SummaryMethod {
		case "sum", "average":
			if linkedColumn.Kind != sqltypes.KindFloat64 && linkedColumn.Kind != sqltypes.KindFloat32 && linkedColumn.Kind != sqltypes.KindInt {
				return info, fmt.Errorf("%s requires a numeric linked column", info.SummaryMethod)
			}
			info.Kind = sqltypes.KindFloat64
		case "count":
			info.Kind = sqltypes.KindInt
		case "min", "max":
			if linkedColumn.Kind == sqltypes.KindSlice {
				return info, fmt.Errorf("unsupported linked column for %s", info.SummaryMethod)
			}
			info.Kind = linkedColumn.Kind
		case "concatenate":
			info.Kind = sqltypes.KindString
		default:
			return info, fmt.Errorf("invalid summary_method %s", info.SummaryMethod)
		}
		info.ElmtKind = info.Kind
	default:
		return info, fmt.Errorf("invalid formula %s", info.Formula)
	}

	return info, nil
}
