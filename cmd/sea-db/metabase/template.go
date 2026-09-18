package metabase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

const (
	dbTimeout = 60 * time.Second
)

var ErrTemplateNotFound = fmt.Errorf("template not found")

type TemplateInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func TemplateInit() error {
	for _, spec := range templateTableSpecs() {
		table, err := kvMetaBase.GetTableByName(spec.name, false, nil)
		if err != nil {
			if !errors.Is(err, bm.ErrTableNotExist) {
				return err
			}
			table, err = kvMetaBase.NewTable(spec.id, spec.name, 0)
			if err != nil {
				return err
			}
			if err := initTable(table, spec.columns, spec.indexes); err != nil {
				return err
			}
			if _, err := kvMetaBase.GetTableByName(spec.name, true, nil); err != nil {
				return err
			}
		}
		if err := updateColumns(table, spec.columns); err != nil {
			return err
		}
	}

	return nil
}

func templateTableSpecs() []metabaseTableSpec {
	return []metabaseTableSpec{
		{
			id:   "0007",
			name: "templates",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "name", Type: "text"},
				{Key: "0001", Name: "base_id", Type: "text"},
				{Key: "0002", Name: "user", Type: "text"},
				{Key: "0003", Name: "is_default", Type: "bool"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"name"}, unique: true}, {columns: []string{"base_id"}}, {columns: []string{"user"}}},
		},
		{
			id:   "0008",
			name: "template_table_bindings",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "base_id", Type: "text"},
				{Key: "0001", Name: "table_id", Type: "text"},
				{Key: "0002", Name: "template_base_id", Type: "text"},
				{Key: "0003", Name: "template_table_id", Type: "text"},
			},
			indexes: []metabaseIndexSpec{
				{columns: []string{"base_id", "table_id"}, unique: true},
				{columns: []string{"template_base_id"}},
			},
		},
	}
}

func CreateTemplateMeta(ctx context.Context, id, name, user string, isDefault bool) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := Insert(ctx, `INSERT INTO templates (name, base_id, user, is_default) VALUES (?, ?, ?, ?)`, name, id, user, isDefault); err != nil {
		return nil, err
	}

	return &TemplateInfo{ID: id, Name: name}, nil
}

func GetTemplateByName(ctx context.Context, name string) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := Query(ctx, `SELECT base_id FROM templates WHERE name = ?`, name)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrTemplateNotFound
	}

	baseID, ok := rows[0]["base_id"].(string)
	if !ok || baseID == "" {
		return nil, ErrTemplateNotFound
	}
	return &TemplateInfo{
		ID:   baseID,
		Name: name,
	}, nil
}

func GetTemplateByBaseID(ctx context.Context, baseID string) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := Query(ctx, `SELECT name FROM templates WHERE base_id = ?`, baseID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrTemplateNotFound
	}

	name, _ := rows[0]["name"].(string)

	return &TemplateInfo{ID: baseID, Name: name}, nil
}

func GetDefaultTemplateByUser(ctx context.Context, user string) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := Query(ctx, `SELECT name, base_id FROM templates WHERE user = ? AND is_default is TRUE`, user)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrTemplateNotFound
	}

	baseID, ok := rows[0]["base_id"].(string)
	if !ok {
		return nil, ErrTemplateNotFound
	}
	name, _ := rows[0]["name"].(string)

	return &TemplateInfo{ID: baseID, Name: name}, nil
}

func ListTemplates(ctx context.Context, offset, limit int) ([]*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT name, base_id FROM templates ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := Query(ctx, query)
	if err != nil {
		return nil, err
	}

	items := make([]*TemplateInfo, 0, len(rows))
	for _, row := range rows {
		name, _ := row["name"].(string)
		baseID, _ := row["base_id"].(string)
		items = append(items, &TemplateInfo{ID: baseID, Name: name})
	}

	return items, nil
}

type TableBinding struct {
	BaseID          string `json:"base_id"`
	TableID         string `json:"table_id"`
	TemplateBaseID  string `json:"template_base_id"`
	TemplateTableID string `json:"template_table_id"`
}

func BindTableToTemplate(ctx context.Context, baseID, tableID, templateBaseID, templateTableID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Insert(ctx, `REPLACE INTO template_table_bindings (base_id, table_id, template_base_id, template_table_id) VALUES (?, ?, ?, ?)`,
		baseID, tableID, templateBaseID, templateTableID)
	if err != nil {
		return err
	}
	return nil
}

func RemoveTableTemplateBinding(ctx context.Context, baseID, tableID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Delete(ctx, `DELETE FROM template_table_bindings WHERE base_id = ? AND table_id = ?`, baseID, tableID)
	if err != nil {
		return err
	}

	return nil
}

func RemoveBaseTemplateBindings(ctx context.Context, baseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Delete(ctx, `DELETE FROM template_table_bindings WHERE base_id = ?`, baseID)
	if err != nil {
		return err
	}

	return nil
}

// GetTemplateTablesForUpgrade returns a stable _pk-ordered page of every table
// bound to a template. Version checks happen after opening a locally assigned
// base, so cluster workers can advance past bindings owned by other nodes.
func GetTemplateTablesForUpgrade(ctx context.Context, templateBaseID string, offset, limit int) ([]*TableBinding, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT base_id, table_id, template_table_id FROM template_table_bindings WHERE template_base_id = ? ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := Query(ctx, query, templateBaseID)
	if err != nil {
		return nil, err
	}

	bindings := make([]*TableBinding, 0, len(rows))
	for _, row := range rows {
		baseID, _ := row["base_id"].(string)
		tableID, _ := row["table_id"].(string)
		templateTableID, _ := row["template_table_id"].(string)
		if baseID != "" && tableID != "" {
			bindings = append(bindings, &TableBinding{
				BaseID:          baseID,
				TableID:         tableID,
				TemplateBaseID:  templateBaseID,
				TemplateTableID: templateTableID,
			})
		}
	}
	return bindings, nil
}

func UpdateTableTemplateBindingBaseID(ctx context.Context, baseID, newBaseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Update(ctx, `UPDATE template_table_bindings SET base_id = ? WHERE base_id = ?`, newBaseID, baseID)
	if err != nil {
		return fmt.Errorf("failed to update bound base id for base %s: %w", baseID, err)
	}
	return nil
}

func GetAllTemplates(ctx context.Context, offset, limit int) ([]*TemplateInfo, error) {
	return ListTemplates(ctx, offset, limit)
}
