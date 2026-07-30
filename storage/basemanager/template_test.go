package basemanager

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
)

func TestUpgradeBaseFromTemplateSyncsAddedAndDeletedTables(t *testing.T) {
	ctx := context.Background()
	templateBaseID := uuid.NewString()
	boundBaseID := uuid.NewString()
	defer fkv.DropBase(templateBaseID)
	defer fkv.DropBase(boundBaseID)

	templateBase, err := CreateBase(ctx, templateBaseID, &fkv.TemplateInfo{
		IsTemplate:      true,
		TemplateVersion: 1,
	})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer templateBase.Close()

	deletedTable := mustCreateTableWithColumns(t, templateBase, "deleted_table", []*sqltypes.Column{
		{Name: "value", Type: "text"},
	})

	boundBase, err := CreateBase(ctx, boundBaseID, &fkv.TemplateInfo{
		TemplateBaseID:  templateBaseID,
		TemplateVersion: templateBase.TemplateVersion(),
	})
	if err != nil {
		t.Fatalf("failed to create bound base: %v", err)
	}
	defer boundBase.Close()

	// Seed each table-scoped namespace so the upgrade must remove all of them.
	keys := [][]byte{
		append([]byte{rowKeyFlag}, deletedTable.Id...),
		append([]byte{rowSeqKeyFlag}, deletedTable.Id...),
		append([]byte{colStatsKeyFlag}, deletedTable.Id...),
		append([]byte{rowCountKeyFlag}, deletedTable.Id...),
		append([]byte{statsKeyFlag, '\x01'}, deletedTable.Id...),
		append([]byte{statsKeyFlag, '\x02'}, deletedTable.Id...),
		append([]byte{chunkKeyFlag}, deletedTable.Id...),
	}
	for _, key := range keys {
		if err := boundBase.kv.Set(key, []byte("data")); err != nil {
			t.Fatalf("failed to write test data for key %q: %v", key, err)
		}
	}

	if err := templateBase.DeleteTable(deletedTable.Id, deletedTable.Name); err != nil {
		t.Fatalf("failed to delete template table: %v", err)
	}
	addedTable := mustCreateTableWithColumns(t, templateBase, "added_table", []*sqltypes.Column{
		{Name: "value", Type: "text"},
	})

	if _, err := boundBase.UpgradeBaseFromTemplate(ctx); err != nil {
		t.Fatalf("failed to upgrade bound base: %v", err)
	}

	if _, err := boundBase.GetTableByID(addedTable.Id, true, nil); err != nil {
		t.Fatalf("added template table was not available on bound base: %v", err)
	}
	if _, err := boundBase.GetTableByID(deletedTable.Id, true, nil); !errors.Is(err, ErrTableNotExist) {
		t.Fatalf("deleted template table is still available on bound base: %v", err)
	}
	if _, err := boundBase.kv.Get(makeTableIdRecordKey(addedTable.Id)); err != nil {
		t.Fatalf("added table ID was not recorded: %v", err)
	}
	if _, err := boundBase.kv.Get(makeTableIdRecordKey(deletedTable.Id)); !errors.Is(err, fkv.ErrKeyNotFound) {
		t.Fatalf("deleted table ID record still exists: %v", err)
	}
	for _, key := range keys {
		if _, err := boundBase.kv.Get(key); !errors.Is(err, fkv.ErrKeyNotFound) {
			t.Errorf("deleted table data still exists for key %q: %v", key, err)
		}
	}
}
