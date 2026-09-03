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
	ID      string `json:"id"`
	Name    string `json:"name"`
	Version int64  `json:"version"`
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
				{Key: "0002", Name: "version", Type: "int64"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"name"}, unique: true}, {columns: []string{"base_id"}}},
		},
		{
			id:   "0008",
			name: "template_base_bindings",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "base_id", Type: "text"},
				{Key: "0001", Name: "template_base_id", Type: "text"},
				{Key: "0002", Name: "template_version", Type: "int64"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"base_id"}, unique: true}, {columns: []string{"template_base_id"}}},
		},
	}
}

func CreateTemplateMeta(ctx context.Context, id, name string, version int64) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := Insert(ctx, `INSERT INTO templates (name, base_id, version) VALUES (?, ?, ?)`, name, id, version); err != nil {
		return nil, err
	}

	return &TemplateInfo{ID: id, Name: name, Version: version}, nil
}

func GetTemplateByName(ctx context.Context, name string) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := Query(ctx, `SELECT base_id, version FROM templates WHERE name = ?`, name)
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
	version, _ := sqltypes.ToInt64(rows[0]["version"])

	return &TemplateInfo{
		ID:      baseID,
		Name:    name,
		Version: version,
	}, nil
}

func GetTemplateByBaseID(ctx context.Context, baseID string) (*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := Query(ctx, `SELECT name, version FROM templates WHERE base_id = ?`, baseID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrTemplateNotFound
	}

	name, _ := rows[0]["name"].(string)
	version, _ := sqltypes.ToInt64(rows[0]["version"])

	return &TemplateInfo{ID: baseID, Name: name, Version: version}, nil
}

func ListTemplates(ctx context.Context, offset, limit int) ([]*TemplateInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT name, base_id, version FROM templates ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := Query(ctx, query)
	if err != nil {
		return nil, err
	}

	items := make([]*TemplateInfo, 0, len(rows))
	for _, row := range rows {
		name, _ := row["name"].(string)
		baseID, _ := row["base_id"].(string)
		version, _ := sqltypes.ToInt64(row["version"])
		items = append(items, &TemplateInfo{ID: baseID, Name: name, Version: version})
	}

	return items, nil
}

func BindBaseToTemplate(ctx context.Context, baseID string, info *TemplateInfo) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Insert(ctx, `REPLACE INTO template_base_bindings (base_id, template_base_id, template_version) VALUES (?, ?, ?)`,
		baseID, info.ID, info.Version)
	if err != nil {
		return err
	}
	return nil
}

func RemoveBaseTemplateBinding(ctx context.Context, baseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Delete(ctx, `DELETE FROM template_base_bindings WHERE base_id = ?`, baseID)
	if err != nil {
		return err
	}

	return nil
}

// GetTemplateBasesForUpgrade returns a stable _pk-ordered page of every base
// bound to a template. Version checks happen after opening a locally assigned
// base, so cluster workers can advance past bindings owned by other nodes.
func GetTemplateBasesForUpgrade(ctx context.Context, templateBaseID string, offset, limit int) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT base_id FROM template_base_bindings WHERE template_base_id = ? ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := Query(ctx, query, templateBaseID)
	if err != nil {
		return nil, err
	}

	baseIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		baseID, _ := row["base_id"].(string)
		if baseID != "" {
			baseIDs = append(baseIDs, baseID)
		}
	}
	return baseIDs, nil
}

func UpdateBaseTemplateBindingVersion(ctx context.Context, baseID string, version int64) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Update(ctx, `UPDATE template_base_bindings SET template_version = ? WHERE base_id = ?`, version, baseID)
	if err != nil {
		return fmt.Errorf("failed to update template version for base %s: %w", baseID, err)
	}
	return nil
}

func UpdateBaseTemplateBindingBaseID(ctx context.Context, baseID, newBaseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Update(ctx, `UPDATE template_base_bindings SET base_id = ? WHERE base_id = ?`, newBaseID, baseID)
	if err != nil {
		return fmt.Errorf("failed to update template version for base %s: %w", baseID, err)
	}
	return nil
}

func UpdateTemplateVersion(ctx context.Context, templateBaseID string, version int64) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	err := Update(ctx, `UPDATE templates SET version = ? WHERE base_id = ?`, version, templateBaseID)
	if err != nil {
		return fmt.Errorf("failed to update version for template base %s: %w", templateBaseID, err)
	}
	return nil
}

func GetAllTemplates(ctx context.Context, offset, limit int) ([]*TemplateInfo, error) {
	return ListTemplates(ctx, offset, limit)
}
