package basemanager

import (
	"context"
	"errors"
	"fmt"
	"strings"

	log "github.com/sirupsen/logrus"
)

var (
	ErrMetadataManagedByTemplate        = fmt.Errorf("base metadata is managed by template")
	ErrTemplateTableNotAvailable        = fmt.Errorf("template table is not available")
	ErrTemplateBaseTableCannotBeDeleted = fmt.Errorf("tables in template base cannot be deleted")
)

// loadBaseTemplate opens the referenced template base so metadata reads can be redirected there.
func (base *Base) loadTemplateBase() error {
	tplInfo := base.kv.GetTemplateInfo()
	if tplInfo == nil {
		return nil
	}

	if tplInfo.IsTemplate {
		return nil
	}

	templateBase, err := GetBase(tplInfo.TemplateBaseID, false)
	if err != nil {
		return fmt.Errorf("failed to open template base %s for base %s: %w", tplInfo.TemplateBaseID, base.ID, err)
	}
	base.TemplateBase = templateBase

	return nil
}

func (base *Base) IsTemplate() bool {
	tplInfo := base.kv.GetTemplateInfo()

	return tplInfo != nil && tplInfo.IsTemplate
}

func (base *Base) TemplateBaseID() string {
	tplInfo := base.kv.GetTemplateInfo()

	if tplInfo != nil {
		return tplInfo.TemplateBaseID
	}

	return ""
}

func (base *Base) TemplateVersion() int64 {
	tplInfo := base.kv.GetTemplateInfo()

	if tplInfo != nil {
		return tplInfo.TemplateVersion
	}

	return 0
}

func (base *Base) TemplateName() string {
	tplInfo := base.kv.GetTemplateInfo()

	if tplInfo == nil || tplInfo.IsTemplate {
		return ""
	}

	return tplInfo.TemplateName
}

// UpgradeBaseFromTemplate reconciles one bound base's local indexes with its template metadata.
func (base *Base) UpgradeBaseFromTemplate(ctx context.Context) (int64, error) {
	templateBase := base.TemplateBase
	if templateBase == nil {
		return 0, fmt.Errorf("base is not a template-managed base")
	}

	base.meta.Lock()
	base.meta.isUpgradingTemplate = true
	base.meta.Unlock()
	defer func() {
		base.meta.Lock()
		base.meta.isUpgradingTemplate = false
		base.meta.Unlock()
	}()

	targetVersion := templateBase.TemplateVersion()

	baseTables, err := base.GetTables(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to get base tables: %w", err)
	}

	for _, baseTable := range baseTables {
		if baseTable.TemplateTableID == "" {
			continue
		}
		templateTable, err := templateBase.GetTableByID(baseTable.TemplateTableID, true, nil)
		if errors.Is(err, ErrTableNotExist) {
			log.Warnf("template table %s no longer exists for base %s table %s", baseTable.TemplateTableID, base.ID, baseTable.Name)
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("failed to get template table %s: %w", baseTable.TemplateTableID, err)
		}

		templateIndexByKey := make(map[string]*Index)
		for _, idx := range templateTable.Indexes {
			if idx.IsPrimaryKey() {
				continue
			}
			templateIndexByKey[indexColumnKey(idx)] = idx
		}

		baseIndexByKey := make(map[string]*Index)
		for _, idx := range baseTable.Indexes {
			if idx.IsPrimaryKey() {
				continue
			}
			baseIndexByKey[indexColumnKey(idx)] = idx
		}

		for key, idx := range templateIndexByKey {
			if _, exists := baseIndexByKey[key]; exists {
				continue
			}

			columnNames := indexColumnNames(idx, templateTable)
			err := baseTable.CreateIndexForUpgrade(ctx, idx.Unique, columnNames)
			if err != nil {
				if errors.Is(err, ErrIndexDuplicated) {
					log.Warnf("skipping duplicated index creation during template upgrade for base %s table %s columns [%v]: %v",
						base.ID, baseTable.Name, columnNames, err)
				} else if errors.Is(err, ErrIndexEntryDuplicated) {
					log.Warnf("skipping unique index creation during template upgrade for base %s table %s columns [%v]: %v",
						base.ID, baseTable.Name, columnNames, err)

				} else {
					return 0, fmt.Errorf("failed to create index [%v] on table %s: %w", columnNames, baseTable.Name, err)
				}
			}
		}

		for key, idx := range baseIndexByKey {
			if _, exists := templateIndexByKey[key]; exists {
				continue
			}

			err := baseTable.DeleteIndexForUpgrade(idx.Id)
			if err != nil {
				return 0, fmt.Errorf("failed to delete index %s on table %s: %w", idx.Id, baseTable.Name, err)
			}
		}

		if err := checkAndDeleteCustomColumn(templateTable, baseTable); err != nil {
			return 0, fmt.Errorf("failed to delete custom column on table %s: %w", baseTable.Name, err)
		}
	}

	if err := base.kv.SetTemplateVersion(targetVersion); err != nil {
		return 0, fmt.Errorf("failed to update base template version: %w", err)
	}

	return targetVersion, nil
}

func checkAndDeleteCustomColumn(templateTable, baseTable *Table) error {
	deletedColumnKeys := make(map[string]struct{})
	for _, col := range baseTable.CustomColumns {
		if _, ok := templateTable.ColumnsByKey[col.Key]; !ok {
			deletedColumnKeys[col.Key] = struct{}{}
		}
	}

	return baseTable.deleteCustomColumns(deletedColumnKeys)
}

func indexColumnKey(index *Index) string {
	return strings.Join(index.ColumnKeys, ",")
}

func indexColumnNames(index *Index, table *Table) []string {
	names := make([]string, len(index.ColumnKeys))
	for i, key := range index.ColumnKeys {
		if col, ok := table.ColumnsByKey[key]; ok {
			names[i] = col.Name
		} else {
			names[i] = key
		}
	}
	return names
}
