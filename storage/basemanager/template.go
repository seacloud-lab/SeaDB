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

// TableIndex stores only the index state owned by a template-bound base.
// A bound table could otherwise need metadata from both the template base and
// the current base. Persisting only indexes keeps all table metadata in the
// template base, so creating, renaming, or deleting a table requires changing
// only the template rather than synchronizing table metadata to every bound base.
type TableIndex struct {
	// table id
	Id string `json:"id"`
	// index id -> Index
	Indexes map[string]*Index `json:"indexes"`
	// ids of deleted indexes
	DeletedIndexes []string `json:"deleted_indexes"`
}

const tableIdRecordSubFlag byte = '\x00'
const tableIndexSubFlag byte = '\x01'

func makeTableIdRecordKey(tableId string) []byte {
	key := new(bytes.Buffer)
	key.WriteByte(templateKeyFlag)
	key.WriteByte(tableIdRecordSubFlag)
	key.WriteString(tableId)
	return key.Bytes()
}

func makeTableIndexKey(tableId string) []byte {
	key := new(bytes.Buffer)
	key.WriteByte(templateKeyFlag)
	key.WriteByte(tableIndexSubFlag)
	key.WriteString(tableId)
	return key.Bytes()
}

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

func (base *Base) loadAllTableIdRecords(tx fkv.Txn) (map[string]struct{}, error) {
	if tx == nil {
		var err error
		tx, err = base.NewReadTx()
		if err != nil {
			return nil, err
		}
		defer tx.Close()
	}

	prefix := []byte{templateKeyFlag, tableIdRecordSubFlag}
	it := tx.Scan(prefix, nil, false)

	tableIds := make(map[string]struct{})
	for key := range it.Range() {
		tableId := string(key[2:])
		tableIds[tableId] = struct{}{}
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("failed to scan table indexes: %w", it.Error())
	}

	return tableIds, nil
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
	tplInfo := base.kv.GetTemplateInfo()

	if tplInfo != nil && !tplInfo.IsTemplate {
		return ErrMetadataManagedByTemplate
	}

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

func (base *Base) initBaseFromTemplate(ctx context.Context) error {
	templateBase := base.TemplateBase
	if templateBase == nil {
		return nil
	}

	templateTables, err := templateBase.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get template tables: %w", err)
	}

	bw := base.NewBatchWriter()

	// Record all template table ids. When a table is deleted from the template, delete the corresponding data from the current table based on these records.
	for _, templateTable := range templateTables {
		key := makeTableIdRecordKey(templateTable.Id)
		bw.Set(key, nil)
	}

	if err := bw.Flush(); err != nil {
		return err
	}

	_, err = base.UpgradeBaseFromTemplate(ctx)
	if err != nil {
		return err
	}

	return nil
}

// UpgradeBaseFromTemplate reconciles one bound base's local indexes with its template metadata.
func (base *Base) UpgradeBaseFromTemplate(ctx context.Context) (int64, error) {
	templateBase := base.TemplateBase
	if templateBase == nil {
		return 0, fmt.Errorf("base is not a template-managed base")
	}

	targetVersion := templateBase.TemplateVersion()

	templateTables, err := templateBase.GetTables(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to get template tables: %w", err)
	}

	tableIds, err := base.loadAllTableIdRecords(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to load table id records: %w", err)
	}

	tableIndexes, err := base.loadAllTableIndexes(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to load table indexes: %w", err)
	}

	for _, templateTable := range templateTables {
		if templateTable.IsDeleted {
			continue
		}

		tableIndex := tableIndexes[templateTable.Id]
		if tableIndex == nil {
			tableIndex = &TableIndex{Indexes: make(map[string]*Index)}
		}

		baseTable, err := base.attachMetadataAndIndex(templateTable, tableIndex)
		if err != nil {
			return 0, fmt.Errorf("failed to attach metadata for table %v: %w", templateTable.Id, err)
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
	}

	if err := base.cleanupTemplateTables(templateTables, tableIds, tableIndexes); err != nil {
		return 0, fmt.Errorf("failed to update base template version: %w", err)
	}

	if err := base.kv.SetTemplateVersion(targetVersion); err != nil {
		return 0, fmt.Errorf("failed to update base template version: %w", err)
	}

	return targetVersion, nil
}

func (base *Base) cleanupTemplateTables(templateTables []*Table, recordedTableIDs map[string]struct{}, tableIndexesByID map[string]*TableIndex) error {
	var (
		addedTableIDs   []string
		removedTableIDs []string
	)

	// Determine the active template tables and identify tables newly introduced
	// since the bound base last recorded the template's table IDs.
	activeTableIDs := make(map[string]struct{})
	for _, templateTable := range templateTables {
		// A deleted template table is already inaccessible to bound bases, so
		// remove its local data during this upgrade instead of waiting for the
		// template metadata to be physically cleaned up.
		if templateTable.IsDeleted {
			continue
		}
		activeTableIDs[templateTable.Id] = struct{}{}
		if _, ok := recordedTableIDs[templateTable.Id]; !ok {
			addedTableIDs = append(addedTableIDs, templateTable.Id)
		}
	}

	// Any previously recorded table missing from the active template must have
	// its bound-base data removed.
	for tableID := range recordedTableIDs {
		if _, ok := activeTableIDs[tableID]; !ok {
			removedTableIDs = append(removedTableIDs, tableID)
		}
	}

	// Delete every data namespace owned by tables removed from the template.
	for _, tableID := range removedTableIDs {
		prefixes := [][]byte{
			append([]byte{rowKeyFlag}, tableID...),
			append([]byte{rowSeqKeyFlag}, tableID...),
			append([]byte{colStatsKeyFlag}, tableID...),
			append([]byte{rowCountKeyFlag}, tableID...),
			append([]byte{statsKeyFlag, '\x01'}, tableID...),
			append([]byte{statsKeyFlag, '\x02'}, tableID...),
			append([]byte{chunkKeyFlag}, tableID...),
		}
		for _, prefix := range prefixes {
			if err := base.deleteByPrefix(prefix); err != nil {
				return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
			}
		}
		tableIndex := tableIndexesByID[tableID]
		if tableIndex != nil {
			for _, index := range tableIndex.Indexes {
				prefix := append([]byte{indexKeyFlag}, index.Id...)
				if err := base.deleteByPrefix(prefix); err != nil {
					return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
				}
			}
			for _, indexId := range tableIndex.DeletedIndexes {
				prefix := append([]byte{indexKeyFlag}, indexId...)
				if err := base.deleteByPrefix(prefix); err != nil {
					return fmt.Errorf("failed to delete prefix %q: %w", prefix, err)
				}
			}
		}
	}

	bw := base.NewBatchWriter()

	// Persist tableId records after the associated data cleanup succeeds.
	for _, tableID := range addedTableIDs {
		key := makeTableIdRecordKey(tableID)
		bw.Set(key, nil)
	}

	for _, tableID := range removedTableIDs {
		key := makeTableIdRecordKey(tableID)
		bw.Delete(key)
		key = makeTableIndexKey(tableID)
		bw.Delete(key)
	}

	if err := bw.Flush(); err != nil {
		return err
	}

	return nil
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
