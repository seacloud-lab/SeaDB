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

func (base *Base) IsTemplate() bool {
	tplInfo := base.kv.GetTemplateInfo()
	return tplInfo != nil
}

func (base *Base) TemplateName() string {
	tplInfo := base.kv.GetTemplateInfo()
	if tplInfo == nil {
		return ""
	}
	return tplInfo.TemplateBaseName
}

// UpgradeTableFromTemplate reconciles one bound table's local indexes and custom columns with its template table metadata.
func (base *Base) UpgradeTableFromTemplate(ctx context.Context, tableID string, targetVersion int64) (int64, error) {
	return base.upgradeTableFromTemplate(ctx, tableID, targetVersion, nil)
}

func (base *Base) upgradeTableFromTemplate(ctx context.Context, tableID string, targetVersion int64, templateTable *Table) (int64, error) {
	base.meta.templateUpgradeMutex.Lock()
	defer base.meta.templateUpgradeMutex.Unlock()

	table, err := base.GetTableWithInvalidIndexByID(tableID)
	if err != nil {
		return 0, err
	}
	if !table.IsBoundTable() {
		return 0, fmt.Errorf("table %s is not a template bound table", tableID)
	}

	if table.TemplateVersion >= targetVersion {
		return table.TemplateVersion, nil
	}

	if templateTable == nil {
		templateBase, err := base.getTemplateBase(table.TemplateBaseID)
		if err != nil {
			return 0, fmt.Errorf("failed to open template base %s: %w", table.TemplateBaseID, err)
		}

		templateTable, err = templateBase.GetTableByID(table.TemplateTableID, true, nil)
		if errors.Is(err, ErrTableNotExist) {
			log.Warnf("template table %s no longer exists for base %s table %s", table.TemplateTableID, base.ID, table.Name)
			return table.TemplateVersion, nil
		}
		if err != nil {
			return 0, fmt.Errorf("failed to get template table %s: %w", table.TemplateTableID, err)
		}
	}

	templateIndexByKey := make(map[string]*Index)
	for _, idx := range templateTable.Indexes {
		if idx.IsPrimaryKey() {
			continue
		}
		templateIndexByKey[indexColumnKey(idx)] = idx
	}

	baseIndexByKey := make(map[string]*Index)
	for _, idx := range table.Indexes {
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
		err := table.CreateIndexForUpgrade(ctx, idx.Unique, columnNames)
		if err != nil {
			if errors.Is(err, ErrIndexDuplicated) {
				log.Warnf("skipping duplicated index creation during template upgrade for base %s table %s columns [%v]: %v",
					base.ID, table.Name, columnNames, err)
			} else if errors.Is(err, ErrIndexEntryDuplicated) {
				log.Warnf("skipping unique index creation during template upgrade for base %s table %s columns [%v]: %v",
					base.ID, table.Name, columnNames, err)
			} else {
				return 0, fmt.Errorf("failed to create index [%v] on table %s: %w", columnNames, table.Name, err)
			}
		}
	}

	for key, idx := range baseIndexByKey {
		if _, exists := templateIndexByKey[key]; exists {
			continue
		}

		err := table.DeleteIndexForUpgrade(idx.Id)
		if err != nil {
			return 0, fmt.Errorf("failed to delete index %s on table %s: %w", idx.Id, table.Name, err)
		}
	}

	if err := checkAndDeleteCustomColumn(templateTable, table); err != nil {
		return 0, fmt.Errorf("failed to delete custom column on table %s: %w", table.Name, err)
	}

	if err := table.SetTemplateVersion(targetVersion); err != nil {
		return 0, fmt.Errorf("failed to set template version on table %s: %w", table.Name, err)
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
