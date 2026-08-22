package service

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
)

const importExportContentType = "application/x-ndjson"

type transferBaseMeta struct {
	Meta *baseMetadata `json:"metadata"`
}

type exportTableName struct {
	Table string `json:"table"`
}

// baseMetadata is the first line of an export file. It describes the base and
// the table definitions required before row data can be imported.
type baseMetadata struct {
	BaseID string `json:"base_id"`
	// ExportTemplateName identifies the template currently bound to the source base.
	// The CLI uses it as the default template to bind when importing the dump.
	ExportTemplateName string `json:"export_template_name"`
	// ImportTemplateName identifies the template to bind to the new base during import.
	// It is normally derived from ExportTemplateName, but can be replaced by an import option.
	ImportTemplateName string `json:"import_template_name"`
	// Definitions of exported, non-deleted tables.
	Tables []*tableMetadata `json:"tables"`
	// TableTemplates optionally overrides template-table mappings by destination table name.
	TableTemplates map[string]*tableTemplateMetadata `json:"table_templates"`
}

type tableTemplateMetadata struct {
	Name          string   `json:"name"`
	CustomColumns []string `json:"custom_columns"`
}

// tableMetadata describes one table before its exported rows are read.
type tableMetadata struct {
	Name string `json:"name"`
	// TemplateTableName identifies the source template table from which this table was created.
	// On import, it creates the table from that template and verifies that its exported schema matches.
	TemplateTableName string             `json:"template_table_name"`
	Columns           []*sqltypes.Column `json:"columns"`
	CustomColumns     []*sqltypes.Column `json:"custom_columns"`
	Indexes           []*indexMetadata   `json:"indexes"`
}

type indexMetadata struct {
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique"`
}

type exportRowData struct {
	Row map[string]any `json:"row"`
}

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

	w.Header().Set("Content-Type", importExportContentType)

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
		if err := writeJSONL(w, exportTableName{Table: table.Name}); err != nil {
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
func buildExportMetadata(base *bm.Base, tables []*bm.Table) *transferBaseMeta {
	metadata := &baseMetadata{
		BaseID:             base.ID,
		ExportTemplateName: base.TemplateName(),
		Tables:             make([]*tableMetadata, 0, len(tables)),
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		templateTableName := getTemplateTableName(base, table)
		metadata.Tables = append(metadata.Tables, &tableMetadata{
			Name:              table.Name,
			TemplateTableName: templateTableName,
			Columns:           buildExportColumns(table),
			CustomColumns:     buildExportCustomColumns(table),
			Indexes:           buildExportIndexes(table),
		})
	}

	return &transferBaseMeta{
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
	for _, col := range table.CustomColumns {
		columns = append(columns, col)
	}
	return columns
}

func buildExportIndexes(table *bm.Table) []*indexMetadata {
	indexes := make([]*indexMetadata, 0, len(table.Indexes))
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
			indexes = append(indexes, &indexMetadata{Columns: columns, Unique: idx.Unique})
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

		if err := writeJSONL(w, exportRowData{Row: outRow}); err != nil {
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
