package service

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/common"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
)

func exportBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		err := fmt.Errorf("failed to get base %s: %w", uuid, err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	w.Header().Set("Content-Type", common.ImportExportContentType)

	rtx, err := base.NewReadTx()
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer rtx.Close()

	tables, err := base.GetTables(rtx)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	exportMeta := buildExportMetadata(base, tables)
	if err := writeJSONL(w, exportMeta); err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		if err := writeJSONL(w, common.ExportTableName{Table: table.Name}); err != nil {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
		if err := exportTableRows(w, table, rtx); err != nil {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	return nil
}

// buildExportMetadata formats the base metadata, including metadata definitions for all tables.
func buildExportMetadata(base *bm.Base, tables []*bm.Table) *common.TransferMeta {
	metadata := &common.BaseMetadata{
		BaseID:             base.ID,
		ExportTemplateName: base.TemplateName(),
		Tables:             make([]*common.TableMetadata, 0, len(tables)),
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		templateTableName := getTemplateTableName(base, table)
		metadata.Tables = append(metadata.Tables, &common.TableMetadata{
			Name:              table.Name,
			TemplateTableName: templateTableName,
			Columns:           buildExportColumns(table),
			CustomColumns:     buildExportCustomColumns(table),
			Indexes:           buildExportIndexes(table),
		})
	}

	return &common.TransferMeta{
		Meta: metadata,
	}
}

func getTemplateTableName(base *bm.Base, table *bm.Table) string {
	if table.TemplateTableID == "" || base.TemplateBase == nil {
		return ""
	}
	tplTable, err := base.TemplateBase.GetTableByID(table.TemplateTableID, false, nil)
	if err != nil {
		return ""
	}
	return tplTable.Name
}

func buildExportColumns(table *bm.Table) []*sqltypes.Column {
	columns := make([]*sqltypes.Column, 0, len(table.Columns))
	for _, col := range table.Columns {
		if col.Key == "_pk" {
			continue
		}
		columns = append(columns, col)
	}
	return columns
}

func buildExportCustomColumns(table *bm.Table) []*sqltypes.Column {
	columns := make([]*sqltypes.Column, 0, len(table.CustomColumns))
	columns = append(columns, table.CustomColumns...)

	return columns
}

func buildExportIndexes(table *bm.Table) []*common.IndexMetadata {
	indexes := make([]*common.IndexMetadata, 0, len(table.Indexes))
	for _, idx := range table.Indexes {
		if idx.IsPrimaryKey() {
			continue
		}
		columns := make([]string, 0, len(idx.ColumnKeys))
		isValidIndex := true
		for _, key := range idx.ColumnKeys {
			if col, ok := table.ColumnsByKey[key]; ok {
				columns = append(columns, col.Name)
			} else {
				isValidIndex = false
				break
			}
		}
		if isValidIndex {
			indexes = append(indexes, &common.IndexMetadata{Columns: columns, Unique: idx.Unique})
		}
	}
	return indexes
}

// exportTableRows exports all row data, including primary keys and chunk data.
func exportTableRows(w http.ResponseWriter, table *bm.Table, rtx fkv.Txn) error {
	chunkedColumnIndex := bm.BuildChunkedColumnIndex(table.Columns)
	rowMeta := table.NewKVRowMeta(nil, chunkedColumnIndex)

	columnKeys := make([]string, 0, len(table.Columns))
	columnNames := make([]string, 0, len(table.Columns))

	for _, col := range table.Columns {
		columnKeys = append(columnKeys, col.Key)
		columnNames = append(columnNames, col.Name)
	}

	it := table.ScanKVRows(rowMeta, rtx)
	for row := range it.Range() {
		outRow := make(map[string]any, len(table.Columns)+1)

		values, err := row.GetColumns(columnKeys)
		if err != nil {
			return err
		}

		for i, colName := range columnNames {
			outRow[colName] = values[i]
		}
		outRow["_pk"] = row.PrimaryKey()

		if err := writeJSONL(w, common.ExportRowData{Row: outRow}); err != nil {
			return err
		}
	}

	return it.Error()
}

func writeJSONL(w http.ResponseWriter, v any) error {
	data, err := sonic.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	_, err = w.Write(data)
	return err
}
