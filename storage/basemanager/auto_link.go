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

	srcMatchColumn := table.ColumnsByKey[column.DataString("table1_key")]
	dstMatchColumn := otherTable.ColumnsByKey[column.DataString("table2_key")]
	displayColumn := otherTable.ColumnsByKey[column.DataString("display_column_key")]
	if srcMatchColumn == nil || dstMatchColumn == nil || displayColumn == nil {
		return nil, fmt.Errorf("auto-link %s: matching or display column does not exist", column.Name)
	}

	if !srcMatchColumn.CanMatchAutoLink() || !dstMatchColumn.CanMatchAutoLink() || srcMatchColumn.Type != dstMatchColumn.Type {
		return nil, fmt.Errorf("auto-link %s: incompatible matching column types", column.Name)
	}

	if sqltypes.IsVirtual(displayColumn.Type) {
		return nil, fmt.Errorf("auto-link %s: display column can't be virtual", column.Name)
	}

	return &sqltypes.AutoLinkInfo{BaseID: table.Base.ID, ColumnKey: column.Key, TableID: table.Id, TableName: table.Name,
		OtherTableID: otherTable.Id, OtherTableName: otherTable.Name,
		SrcMatchColumn: srcMatchColumn, DstMatchColumn: dstMatchColumn, DisplayColumn: displayColumn}, nil
}

func (table *Table) ResolveLinkFormula(column *sqltypes.Column) (*sqltypes.AutoLinkInfo, sqltypes.LinkFormulaInfo, error) {
	var linkInfo *sqltypes.AutoLinkInfo
	var info sqltypes.LinkFormulaInfo
	var err error

	link := table.ColumnsByKey[column.DataString("link_column_key")]
	if link == nil || link.Type != "auto-link" {
		return nil, info, fmt.Errorf("link-formula %s: link_column_key must reference an auto-link", column.Name)
	}
	linkInfo = link.AutoLinkInfo
	if linkInfo == nil {
		linkInfo, err = table.ResolveAutoLink(link)
	}
	if err != nil {
		return nil, info, err
	}

	var linkedColumnKey string
	if column.DataString("formula") == "rollup" {
		linkedColumnKey = column.DataString("column_key_in_linked_record")
	} else {
		linkedColumnKey = column.DataString("level1_linked_table_column_key")
	}

	otherTable := table
	if linkInfo.OtherTableID != table.Id {
		otherTable, err = table.Base.GetTableByID(linkInfo.OtherTableID, false, nil)
		if err != nil {
			return nil, info, err
		}
	}
	linkedColumn := otherTable.ColumnsByKey[linkedColumnKey]
	if linkedColumn == nil {
		return nil, info, fmt.Errorf("link-formula %s: linked column does not exist", column.Name)
	}

	info, err = sqltypes.ResolveLinkFormula(column, linkedColumn)
	return linkInfo, info, err
}
