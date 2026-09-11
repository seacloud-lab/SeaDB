package common

import (
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const ImportExportContentType = "application/x-ndjson"

type TransferMeta struct {
	Meta *BaseMetadata `json:"metadata"`
}

// BaseMetadata is the first line of an export file. It describes the base and
// the table definitions required before row data can be imported.
type BaseMetadata struct {
	BaseID string `json:"base_id"`
	// Definitions of exported, non-deleted tables.
	Tables []*TableMetadata `json:"tables"`
}

// TableMetadata describes one table before its exported rows are read.
type TableMetadata struct {
	Name string `json:"name"`
	// ExportTemplateBaseName identifies the template currently bound to the source table.
	// The CLI uses it as the default template to bind when importing the dump.
	ExportTemplateBaseName string `json:"export_template_base_name"`
	// ImportTemplateBaseName identifies the template to bind to the new table during import.
	// It is normally derived from ExportTemplateBaseName, but can be replaced by an import option.
	ImportTemplateBaseName string             `json:"import_template_base_name"`
	TemplateTableName      string             `json:"template_table_name"`
	Columns                []*sqltypes.Column `json:"columns"`
	CustomColumns          []*sqltypes.Column `json:"custom_columns"`
	Indexes                []*IndexMetadata   `json:"indexes"`
	CustomColumnNames      []string           `json:"custom_column_names"`
}

type IndexMetadata struct {
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique"`
}

type ExportTableName struct {
	Table string `json:"table"`
}

type ExportRowData struct {
	Row map[string]any `json:"row"`
}

type ExportDone struct {
	Done bool `json:"done"`
}
