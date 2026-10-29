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
	ID                string             `json:"id"`
	Name              string             `json:"name"`
	TemplateTableName string             `json:"template_table_name"`
	Columns           []*sqltypes.Column `json:"columns"`
	CustomColumns     []*sqltypes.Column `json:"custom_columns"`
	Indexes           []*IndexMetadata   `json:"indexes"`
	CustomColumnNames []string           `json:"custom_column_names"`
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
