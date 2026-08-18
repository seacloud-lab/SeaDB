package basemanager

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
)

func TestBoundBaseSupportsLocalAndTemplateBoundTables(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer fkv.DropBase(templateBaseID)
	defer fkv.DropBase(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &fkv.TemplateInfo{IsTemplate: true, TemplateVersion: 1})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	templateTable := mustCreateTableWithColumns(t, templateBase, "template_table", []*sqltypes.Column{
		{Name: "value", Type: "single-select", Data: map[string]any{"options": []any{map[string]any{"id": "a", "name": "A"}}}},
	})

	boundBase, err := CreateBase(ctx, boundBaseID, &fkv.TemplateInfo{
		TemplateBaseID:  templateBaseID,
		TemplateVersion: templateBase.TemplateVersion(),
	})
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	boundTableID, err := boundBase.CreateTableFromTemplate(ctx, "local_name", "template_table")
	if err != nil {
		t.Fatalf("failed to create template-bound table: %v", err)
	}
	boundTable, err := boundBase.GetTableByID(boundTableID, true, nil)
	if err != nil {
		t.Fatalf("failed to load template-bound table: %v", err)
	}
	if boundTable.Id == templateTable.Id || boundTable.Name != "local_name" || boundTable.TemplateTableID != templateTable.Id {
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
