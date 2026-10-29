package basemanager

import (
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
)

var ErrAutoLinkInTemplate = errors.New("auto-link columns are not supported in template tables")

type AutoLinkInfo struct {
	Column         *sqltypes.Column
	Table          *Table
	OtherTable     *Table
	SrcMatchColumn *sqltypes.Column
	DstMatchColumn *sqltypes.Column
	DisplayColumn  *sqltypes.Column
}

func (table *Table) ResolveAutoLink(column *sqltypes.Column) (*AutoLinkInfo, error) {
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

	if displayColumn.Type == "auto-link" {
		return nil, fmt.Errorf("auto-link %s: display column can't be auto-link", column.Name)
	}

	return &AutoLinkInfo{Column: column, Table: table, OtherTable: otherTable,
		SrcMatchColumn: srcMatchColumn, DstMatchColumn: dstMatchColumn, DisplayColumn: displayColumn}, nil
}
