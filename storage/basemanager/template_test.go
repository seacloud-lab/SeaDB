package basemanager

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
)

func TestBoundTableReceivesTemplateIndexes(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer kv.Drop(templateBaseID)
	defer kv.Drop(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &kv.TemplateInfo{TemplateBaseName: "template1"})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	templateTable := mustCreateTableWithColumns(t, templateBase, "template_table", []*sqltypes.Column{
		{Name: "value", Type: "text"},
	})
	valueKey := templateTable.ColumnsByName["value"].Key

	boundBase, err := CreateBase(ctx, boundBaseID, nil)
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	boundTableID, err := boundBase.CreateTableFromTemplate(ctx, "local_name", templateBaseID, "template_table")
	if err != nil {
		t.Fatalf("failed to create template-bound table: %v", err)
	}

	// Adding an index to the template table bumps the template version.
	if err := templateTable.CreateIndex(ctx, true, []string{"value"}); err != nil {
		t.Fatalf("failed to create index on template table: %v", err)
	}

	templateTable, err = templateBase.GetTableByID(templateTable.Id, true, nil)
	if err != nil {
		t.Fatalf("failed to get template table: %v", err)
	}

	// Reconcile the bound base against the bumped template version.
	if _, err := boundBase.UpgradeTableFromTemplate(ctx, boundTableID, templateTable.TemplateVersion); err != nil {
		t.Fatalf("failed to upgrade bound base from template: %v", err)
	}

	boundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load template-bound table: %v", err)
	}

	if len(boundTable.DeletedIndexes) != 0 {
		t.Fatalf("template index was recorded as deleted: %v", boundTable.DeletedIndexes)
	}

	found := false
	for _, idx := range boundTable.Indexes {
		if idx.IsPrimaryKey() {
			continue
		}
		for _, key := range idx.ColumnKeys {
			if key == valueKey {
				found = true
				break
			}
		}
		if found {
			break
		}
	}
	if !found {
		t.Fatalf("bound table did not receive template index on column %q", "value")
	}
}

func TestBoundTableRemovesCustomColumnForDeletedTemplateColumn(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer kv.Drop(templateBaseID)
	defer kv.Drop(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &kv.TemplateInfo{TemplateBaseName: "template1"})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	templateTable := mustCreateTableWithColumns(t, templateBase, "template_table", []*sqltypes.Column{
		{Name: "value", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "A"}}}},
		{Name: "status", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "open", "name": "Open"}}}},
	})
	valueKey := templateTable.ColumnsByName["value"].Key
	statusKey := templateTable.ColumnsByName["status"].Key

	boundBase, err := CreateBase(ctx, boundBaseID, nil)
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	boundTableID, err := boundBase.CreateTableFromTemplate(ctx, "local_name", templateBaseID, "template_table")
	if err != nil {
		t.Fatalf("failed to create template-bound table: %v", err)
	}
	boundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load template-bound table: %v", err)
	}
	if _, err := boundTable.CreateColumnOption(valueKey, "", "B", nil); err != nil {
		t.Fatalf("failed to customize bound column options: %v", err)
	}
	if _, err := boundTable.CreateColumnOption(statusKey, "", "Closed", nil); err != nil {
		t.Fatalf("failed to customize bound column options: %v", err)
	}

	if err := templateTable.DeleteColumn(valueKey, ""); err != nil {
		t.Fatalf("failed to delete template column: %v", err)
	}
	if err := templateTable.DeleteColumn(statusKey, ""); err != nil {
		t.Fatalf("failed to delete template column: %v", err)
	}

	templateTable, err = templateBase.GetTableByID(templateTable.Id, true, nil)
	if err != nil {
		t.Fatalf("failed to get template table: %v", err)
	}

	if _, err := boundBase.UpgradeTableFromTemplate(ctx, boundTableID, templateTable.TemplateVersion); err != nil {
		t.Fatalf("failed to upgrade bound base from template: %v", err)
	}

	boundTable, err = boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to reload template-bound table: %v", err)
	}
	for _, columnKey := range []string{valueKey, statusKey} {
		if _, ok := boundTable.CustomColumnsByKey[columnKey]; ok {
			t.Fatalf("custom column override for deleted template column %q was retained", columnKey)
		}
	}
	if len(boundTable.CustomColumns) != 0 {
		t.Fatalf("deleted template column override was persisted: %+v", boundTable.CustomColumns)
	}
}

func TestBoundBaseSupportsLocalAndTemplateBoundTables(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer kv.Drop(templateBaseID)
	defer kv.Drop(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &kv.TemplateInfo{TemplateBaseName: "template1"})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	templateTable := mustCreateTableWithColumns(t, templateBase, "template_table", []*sqltypes.Column{
		{Name: "value", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "A"}}}},
	})

	boundBase, err := CreateBase(ctx, boundBaseID, nil)
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	boundTableID, err := boundBase.CreateTableFromTemplate(ctx, "local_name", templateBaseID, "template_table")
	if err != nil {
		t.Fatalf("failed to create template-bound table: %v", err)
	}
	boundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load template-bound table: %v", err)
	}
	if boundTable.Id == templateTable.Id || boundTable.Name != "local_name" || boundTable.TemplateTableID != templateTable.Id || boundTable.TemplateBaseID != templateBaseID {
		t.Fatalf("unexpected template-bound table: %+v", boundTable)
	}
	if _, ok := boundTable.ColumnsByName["value"]; !ok {
		t.Fatal("template-bound table did not use template columns")
	}
	if _, err := boundTable.CreateColumnOption("", "value", "B", nil); err != nil {
		t.Fatalf("failed to customize bound column options: %v", err)
	}
	reloadedBoundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to reload template-bound table: %v", err)
	}
	if _, err := reloadedBoundTable.ColumnsByName["value"].OptionNameToID("B"); err != nil {
		t.Fatalf("bound column data override was not retained: %v", err)
	}

	normalTableID, err := boundBase.CreateTable("normal_table")
	if err != nil {
		t.Fatalf("failed to create normal table: %v", err)
	}
	normalTable, err := boundBase.GetTableByID(normalTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load normal table: %v", err)
	}
	if normalTable.TemplateTableID != "" {
		t.Fatalf("normal table unexpectedly has a template binding: %+v", normalTable)
	}
	if _, err := normalTable.CreateColumn("local_value", "text", nil); err != nil {
		t.Fatalf("failed to change normal table metadata: %v", err)
	}

	if _, err := boundTable.CreateColumn("forbidden", "text", nil); !errors.Is(err, ErrMetadataManagedByTemplate) {
		t.Fatalf("bound table allowed creating a column: %v", err)
	}
	if err := boundBase.UpdateTable(boundTableID, "", "renamed_local_table"); err != nil {
		t.Fatalf("failed to rename bound table: %v", err)
	}
	if err := boundBase.DeleteTable(boundTableID, ""); err != nil {
		t.Fatalf("failed to delete bound table: %v", err)
	}
	if _, err := boundBase.GetTableByID(boundTableID, true, nil); !errors.Is(err, ErrTableNotExist) {
		t.Fatalf("deleted bound table is still available: %v", err)
	}
	if _, err := templateBase.GetTableByID(templateTable.Id, true, nil); err != nil {
		t.Fatalf("deleting a bound table removed the template table: %v", err)
	}
}

func TestBoundTableHandlesDeletedTemplateColumnWithIndex(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer kv.Drop(templateBaseID)
	defer kv.Drop(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &kv.TemplateInfo{TemplateBaseName: "template1"})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	templateTable := mustCreateTableWithColumns(t, templateBase, "template_table", []*sqltypes.Column{
		{Name: "name", Type: "text"},
		{Name: "code", Type: "text"},
		{Name: "desc", Type: "text"},
	})
	nameKey := templateTable.ColumnsByName["name"].Key
	codeKey := templateTable.ColumnsByName["code"].Key
	descKey := templateTable.ColumnsByName["desc"].Key

	// Create a unique index on "code" and a normal index on "name"
	if err := templateTable.CreateIndex(ctx, true, []string{"code"}); err != nil {
		t.Fatalf("failed to create unique index on code: %v", err)
	}
	if err := templateTable.CreateIndex(ctx, false, []string{"name"}); err != nil {
		t.Fatalf("failed to create index on name: %v", err)
	}

	boundBase, err := CreateBase(ctx, boundBaseID, nil)
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	boundTableID, err := boundBase.CreateTableFromTemplate(ctx, "local_table", templateBaseID, "template_table")
	if err != nil {
		t.Fatalf("failed to create template-bound table: %v", err)
	}

	templateTable, err = templateBase.GetTableByID(templateTable.Id, true, nil)
	if err != nil {
		t.Fatalf("failed to get template table: %v", err)
	}

	// Upgrade bound table so it receives template indexes
	if _, err := boundBase.UpgradeTableFromTemplate(ctx, boundTableID, templateTable.TemplateVersion); err != nil {
		t.Fatalf("failed to upgrade bound table from template: %v", err)
	}

	boundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load template-bound table: %v", err)
	}

	findIdx := func(tbl *Table, colKey string) *Index {
		for _, idx := range tbl.Indexes {
			if idx.IsPrimaryKey() {
				continue
			}
			if slices.Contains(idx.ColumnKeys, colKey) {
				return idx
			}
		}
		return nil
	}

	codeIdx := findIdx(boundTable, codeKey)
	if codeIdx == nil || !codeIdx.IsValid() {
		t.Fatalf("expected valid code index on bound table")
	}
	nameIdx := findIdx(boundTable, nameKey)
	if nameIdx == nil || !nameIdx.IsValid() {
		t.Fatalf("expected valid name index on bound table")
	}

	// Insert test data
	insertedRows := []sqltypes.Row{
		{nameKey: "Alice", codeKey: "C01", descKey: "admin"},
		{nameKey: "Bob", codeKey: "C02", descKey: "user"},
	}
	if _, err := boundTable.Insert(ctx, insertedRows, nil); err != nil {
		t.Fatalf("failed to insert rows: %v", err)
	}

	// Now delete column "code" from template table
	if err := templateTable.DeleteColumn(codeKey, ""); err != nil {
		t.Fatalf("failed to delete template column: %v", err)
	}

	templateTable, err = templateBase.GetTableByID(templateTable.Id, true, nil)
	if err != nil {
		t.Fatalf("failed to get updated template table: %v", err)
	}

	// Loading bound table before upgrade must succeed (not fail with "failed to find column")
	boundTable, err = boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load bound table after template column deletion: %v", err)
	}

	// Code index must be marked invalid
	codeIdx = findIdx(boundTable, codeKey)
	if codeIdx == nil {
		t.Fatalf("expected code index to still be present in boundTable.Indexes before upgrade")
	}
	if codeIdx.IsValid() {
		t.Fatalf("expected code index to be invalid after its column was deleted")
	}

	// GetIndexes should not return the invalid index
	if len(boundTable.GetIndexes(IndexMatchExact, codeKey)) != 0 {
		t.Fatalf("GetIndexes returned invalid index")
	}

	// Insert and Replace on bound table must succeed without panic
	if _, err := boundTable.Insert(ctx, []sqltypes.Row{{nameKey: "Charlie", descKey: "guest"}}, nil); err != nil {
		t.Fatalf("failed to insert row on bound table with invalid index: %v", err)
	}
	if _, err := boundTable.Replace(ctx, []sqltypes.Row{{nameKey: "Alice", descKey: "superadmin"}}, nil); err != nil {
		t.Fatalf("failed to replace row on bound table with invalid index: %v", err)
	}

	// Upgrade bound table to delete the invalid index
	targetVersion, err := boundBase.UpgradeTableFromTemplate(ctx, boundTableID, templateTable.TemplateVersion)
	if err != nil {
		t.Fatalf("failed to upgrade bound table after column deletion: %v", err)
	}
	if targetVersion != templateTable.TemplateVersion {
		t.Fatalf("expected target version %d, got %d", templateTable.TemplateVersion, targetVersion)
	}

	// Reload bound table and verify invalid index is cleaned up
	boundTable, err = boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to reload bound table: %v", err)
	}
	if idx := findIdx(boundTable, codeKey); idx != nil {
		t.Fatalf("expected code index to be removed from boundTable.Indexes, but found: %+v", idx)
	}
	if !slices.Contains(boundTable.DeletedIndexes, codeIdx.Id) {
		t.Fatalf("expected code index %s to be in DeletedIndexes: %v", codeIdx.Id, boundTable.DeletedIndexes)
	}
	nameIdx = findIdx(boundTable, nameKey)
	if nameIdx == nil || !nameIdx.IsValid() {
		t.Fatalf("expected name index to still exist and be valid")
	}
}
