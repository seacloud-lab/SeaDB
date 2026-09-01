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
	// ExportTemplateName identifies the template currently bound to the source base.
	// The CLI uses it as the default template to bind when importing the dump.
	ExportTemplateName string `json:"export_template_name"`
	// ImportTemplateName identifies the template to bind to the new base during import.
	// It is normally derived from ExportTemplateName, but can be replaced by an import option.
	ImportTemplateName string `json:"import_template_name"`
	// Definitions of exported, non-deleted tables.
	Tables []*TableMetadata `json:"tables"`
	// TableTemplates optionally overrides template-table mappings by destination table name.
	TableTemplates map[string]*TableTemplateMetadata `json:"table_templates"`
}

type TableTemplateMetadata struct {
	Name          string   `json:"name"`
	CustomColumns []string `json:"custom_columns"`
}

// TableMetadata describes one table before its exported rows are read.
type TableMetadata struct {
	Name string `json:"name"`
	// TemplateTableName identifies the source template table from which this table was created.
	// On import, it creates the table from that template and verifies that its exported schema matches.
	TemplateTableName string             `json:"template_table_name"`
	Columns           []*sqltypes.Column `json:"columns"`
	CustomColumns     []*sqltypes.Column `json:"custom_columns"`
	Indexes           []*IndexMetadata   `json:"indexes"`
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
