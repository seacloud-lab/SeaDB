package basemanager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/storage/fkv"
	log "github.com/sirupsen/logrus"
)

var (
	ErrMetadataManagedByTemplate = fmt.Errorf("base metadata is managed by template")
)

type BaseTemplate struct {
	TemplateBaseID  string `json:"template_base_id"`
	TemplateName    string `json:"template_name"`
	TemplateVersion int    `json:"template_version"`
	IsTemplate      bool   `json:"is_template"`
}

type TableIndex struct {
	// table id
	Id string `json:"id"`
	// index id -> Index
	Indexes map[string]*Index `json:"indexes"`
	// ids of deleted indexes
	DeletedIndexes []string `json:"deleted_indexes"`
}

func makeBaseTemplateKey() []byte {
	return []byte{templateKeyFlag}
}

const tableIndexSubFlag byte = '\x00'

func makeTableIndexKey(tableId string) []byte {
	key := new(bytes.Buffer)
	key.WriteByte(templateKeyFlag)
	key.WriteByte(tableIndexSubFlag)
	key.WriteString(tableId)
	return key.Bytes()
}

// loadBaseTemplate loads template binding metadata for the current base.
// For bound bases it also opens the referenced template base so metadata reads can be redirected there.
func (base *Base) loadBaseTemplate() error {
	data, err := base.kv.Get(makeBaseTemplateKey())
	if err != nil {
		if errors.Is(err, fkv.ErrKeyNotFound) {
			base.MetadataBase = base
			return nil
		}
		return err
	}

	baseTemplate := new(BaseTemplate)
	if err := sonic.Unmarshal(data, baseTemplate); err != nil {
		return fmt.Errorf("failed to unmarshal base template: %w", err)
	}

	base.template = baseTemplate

	if baseTemplate.IsTemplate {
		base.MetadataBase = base
		return nil
	}

	metaBase, err := GetBase(baseTemplate.TemplateBaseID, false)
	if err != nil {
		return fmt.Errorf("failed to open template base %s for base %s: %w", baseTemplate.TemplateBaseID, base.ID, err)
	}
	metaBase.MetadataBase = metaBase
	base.MetadataBase = metaBase

	return nil
}

// saveBaseTemplate persists template bookkeeping after metadata changes.
// Template bases bump and save their version, while bound bases only persist per-table index state.
func (base *Base) saveBaseTemplate(table *Table) error {
	baseTemplate := base.template

	if baseTemplate.IsTemplate {
		baseTemplate.TemplateVersion++
		data, err := sonic.Marshal(baseTemplate)
		if err != nil {
			return fmt.Errorf("failed to marshal base template: %w", err)
		}

		if err := base.kv.Set(makeBaseTemplateKey(), data); err != nil {
			return fmt.Errorf("failed to save base template: %w", err)
		}
	} else {
		if err := base.saveTableIndex(table); err != nil {
			return err
		}
	}

	return nil
}

// ApplyTemplate records template binding metadata on a base and initializes the metadata view.
// baseTemplate carries the referenced template identity/version.
func (base *Base) ApplyTemplate(ctx context.Context, baseTemplate *BaseTemplate) error {
	base.template = baseTemplate

	data, err := sonic.Marshal(baseTemplate)
	if err != nil {
		return fmt.Errorf("failed to marshal base template: %w", err)
	}

	if err := base.kv.Set(makeBaseTemplateKey(), data); err != nil {
		return fmt.Errorf("failed to save base template: %w", err)
	}

	if baseTemplate.IsTemplate {
		base.MetadataBase = base
		return nil
	}

	metaBase, err := GetBase(baseTemplate.TemplateBaseID, false)
	if err != nil {
		return fmt.Errorf("failed to open template base %s for base %s: %w", baseTemplate.TemplateBaseID, base.ID, err)
	}
	metaBase.MetadataBase = metaBase
	base.MetadataBase = metaBase

	_, err = base.UpgradeBaseFromTemplate(ctx)
	if err != nil {
		return err
	}

	return nil
}

// loadTableIndex loads the bound base's local index state for one table.
// tableId identifies the template table, and tx can reuse an existing read transaction when provided.
func (base *Base) loadTableIndex(tableId string, tx fkv.Txn) (*TableIndex, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	tableIndex := new(TableIndex)
	data, err := tx.Get(makeTableIndexKey(tableId))
	if err != nil {
		if errors.Is(err, fkv.ErrKeyNotFound) {
			tableIndex.Indexes = make(map[string]*Index)
			return tableIndex, nil
		}
		return nil, err
	}

	if err := sonic.Unmarshal(data, tableIndex); err != nil {
		return nil, fmt.Errorf("failed to unmarshal base template: %w", err)
	}

	if tableIndex.Indexes == nil {
		tableIndex.Indexes = make(map[string]*Index)
	}

	return tableIndex, nil
}

func (base *Base) loadAllTableIndexes(tx fkv.Txn) (map[string]*TableIndex, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	prefix := []byte{templateKeyFlag, tableIndexSubFlag}
	it := tx.Scan(prefix, nil, false)

	result := make(map[string]*TableIndex)
	for key, val := range it.Range() {
		tableId := string(key[2:])

		tableIndex := new(TableIndex)
		if err := sonic.Unmarshal(val, tableIndex); err != nil {
			return nil, fmt.Errorf("failed to unmarshal table index for %s: %w", tableId, err)
		}

		if tableIndex.Indexes == nil {
			tableIndex.Indexes = make(map[string]*Index)
		}

		result[tableId] = tableIndex
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan table indexes: %w", it.Error())
	}

	return result, nil
}

// saveTableIndex persists a bound base's local index definitions for one table.
// table is the bound-base view that carries shared metadata plus local index state.
func (base *Base) saveTableIndex(table *Table) error {
	tableIndex := new(TableIndex)
	tableIndex.Id = table.Id
	tableIndex.Indexes = table.Indexes
	tableIndex.DeletedIndexes = table.DeletedIndexes

	data, err := sonic.Marshal(tableIndex)
	if err != nil {
		return fmt.Errorf("failed to marshal table index: %w", err)
	}

	if err := base.kv.Set(makeTableIndexKey(table.Id), data); err != nil {
		return fmt.Errorf("failed to save table index: %w", err)
	}

	return nil
}

// EnsureMetadataWritable rejects metadata mutations on bases managed by a template.
// Bound bases must modify shared schema through the template base instead of local metadata.
func (base *Base) EnsureMetadataWritable() error {
	if base.template != nil && !base.template.IsTemplate {
		return ErrMetadataManagedByTemplate
	}
	return nil
}

func (base *Base) IsTemplate() bool {
	return base.template != nil && base.template.IsTemplate
}

func (base *Base) TemplateBaseID() string {
	if base.template != nil {
		return base.template.TemplateBaseID
	}
	return ""
}

func (base *Base) TemplateVersion() int {
	if base.template != nil {
		return base.template.TemplateVersion
	}
	return 0
}

func (base *Base) setTemplateVersion(version int) error {
	base.template.TemplateVersion = version
	data, err := sonic.Marshal(base.template)
	if err != nil {
		return fmt.Errorf("failed to marshal base template: %w", err)
	}

	if err := base.kv.Set(makeBaseTemplateKey(), data); err != nil {
		return fmt.Errorf("failed to save base template: %w", err)
	}

	return nil
}

// UpgradeBaseFromTemplate reconciles one bound base's local indexes with its template metadata.
func (base *Base) UpgradeBaseFromTemplate(ctx context.Context) (int, error) {
	if base.template == nil || base.template.IsTemplate {
		return 0, fmt.Errorf("base is not a template-managed base")
	}

	metaBase := base.MetadataBase
	targetVersion := metaBase.TemplateVersion()

	metaTables, err := metaBase.GetTables(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to get template tables: %w", err)
	}

	tableIndexes, err := base.loadAllTableIndexes(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to load table indexes: %w", err)
	}

	for _, metaTable := range metaTables {
		if metaTable.IsDeleted {
			continue
		}

		tableIndex := tableIndexes[metaTable.Id]
		if tableIndex == nil {
			tableIndex = &TableIndex{Indexes: make(map[string]*Index)}
		}

		baseTable, err := base.attachMetadataAndIndex(metaTable, tableIndex)
		if err != nil {
			return 0, fmt.Errorf("failed to attach metadata for table %v: %w", metaTable.Id, err)
		}

		templateIndexByKey := make(map[string]*Index)
		for _, idx := range metaTable.Indexes {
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

			columnNames := indexColumnNames(idx, metaTable)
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
	}

	if err := base.setTemplateVersion(targetVersion); err != nil {
		return 0, fmt.Errorf("failed to update base template version: %w", err)
	}

	return targetVersion, nil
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
