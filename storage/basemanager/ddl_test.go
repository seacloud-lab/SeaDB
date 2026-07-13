package basemanager

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/fkv"
)

// init makes basemanager tests honor SEADB_FDB_CLUSTER_FILE.
func init() {
	if v := os.Getenv("SEADB_FDB_CLUSTER_FILE"); v != "" {
		option.Storage.FDBClusterFile = v
	}
}

func mustCreateTableWithColumns(t *testing.T, base *Base, name string, cols []*sqltypes.Column) *Table {
	t.Helper()
	id, err := base.CreateTableWithColumns(name, cols)
	if err != nil {
		t.Fatalf("CreateTableWithColumns %q failed: %v", name, err)
	}
	table, err := base.GetTableByID(id, false, nil)
	if err != nil {
		t.Fatalf("GetTableByID %s failed: %v", id, err)
	}
	return table
}

func TestCreateTableWithColumns(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to create base: %v", err)
	}
	defer base.Close()

	cols := []*sqltypes.Column{
		{Name: "name", Type: "text"},
		{Name: "count", Type: "int64"},
		{Name: "ratio", Type: "float64"},
	}
	table := mustCreateTableWithColumns(t, base, "DDLTable", cols)

	// NewTable seeds a builtin _pk column; only user columns count here.
	userCols := make([]*sqltypes.Column, 0, len(cols))
	for _, c := range table.Columns {
		if c.Key == "_pk" || c.Name == "_pk" {
			continue
		}
		userCols = append(userCols, c)
	}
	if got := len(userCols); got != 3 {
		t.Fatalf("expected 3 user columns, got %d", got)
	}
	for _, col := range userCols {
		switch col.Name {
		case "name":
			if col.Type != "text" {
				t.Errorf("name type = %s, want text", col.Type)
			}
		case "count":
			if col.Type != "int64" {
				t.Errorf("count type = %s, want int64", col.Type)
			}
		case "ratio":
			if col.Type != "float64" {
				t.Errorf("ratio type = %s, want float64", col.Type)
			}
		}
		if col.Key == "" {
			t.Errorf("column %s has empty key", col.Name)
		}
	}

	if _, err := base.CreateTableWithColumns("DDLTable", cols); !errors.Is(err, ErrTableExist) {
		t.Errorf("duplicate table: expected ErrTableExist, got %v", err)
	}

	// Validation failures must not persist partial tables.
	dupCols := []*sqltypes.Column{
		{Name: "a", Type: "text"},
		{Name: "a", Type: "int64"},
	}
	if _, err := base.CreateTableWithColumns("DDLTableDup", dupCols); err == nil {
		t.Errorf("expected error for duplicate column name, got nil")
	}
	if _, err := base.GetTableByName("DDLTableDup", false, nil); !errors.Is(err, ErrTableNotExist) {
		t.Errorf("expected no partial table DDLTableDup, got err=%v", err)
	}

	// unsupported column type rejected, no partial table created
	badCols := []*sqltypes.Column{{Name: "a", Type: "numeric"}}
	if _, err := base.CreateTableWithColumns("DDLTableBad", badCols); err == nil {
		t.Errorf("expected error for unsupported type, got nil")
	}
	if _, err := base.GetTableByName("DDLTableBad", false, nil); !errors.Is(err, ErrTableNotExist) {
		t.Errorf("expected no partial table DDLTableBad, got err=%v", err)
	}

	// empty column list creates an empty table
	emptyID, err := base.CreateTableWithColumns("DDLEmpty", nil)
	if err != nil {
		t.Fatalf("CreateTableWithColumns empty failed: %v", err)
	}
	empty, err := base.GetTableByID(emptyID, false, nil)
	if err != nil {
		t.Fatalf("GetTableByID empty failed: %v", err)
	}
	// an empty table still carries the builtin _pk column
	if len(empty.Columns) != 1 || empty.Columns[0].Key != "_pk" {
		t.Errorf("expected only the builtin _pk column, got %d cols: %+v", len(empty.Columns), empty.Columns)
	}
}

func TestBaseCreateUpdateDeleteTable(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to create base: %v", err)
	}
	defer base.Close()

	id, err := base.CreateTableWithColumns("BaseT", nil)
	if err != nil {
		t.Fatalf("CreateTableWithColumns failed: %v", err)
	}
	if _, err := base.CreateTableWithColumns("BaseT", nil); !errors.Is(err, ErrTableExist) {
		t.Errorf("duplicate CreateTableWithColumns: expected ErrTableExist, got %v", err)
	}

	if err := base.UpdateTable(id, "BaseT", "BaseTRenamed"); err != nil {
		t.Fatalf("UpdateTable failed: %v", err)
	}
	if _, err := base.GetTableByName("BaseT", true, nil); !errors.Is(err, ErrTableNotExist) {
		t.Errorf("old name should not exist, got err=%v", err)
	}
	renamed, err := base.GetTableByName("BaseTRenamed", true, nil)
	if err != nil {
		t.Fatalf("renamed table not found: %v", err)
	}
	if renamed.Id != id {
		t.Errorf("renamed table id = %s, want %s", renamed.Id, id)
	}

	if err := base.DeleteTable(id, "BaseTRenamed"); err != nil {
		t.Fatalf("DeleteTable failed: %v", err)
	}
	if _, err := base.GetTableByName("BaseTRenamed", true, nil); err == nil {
		t.Errorf("deleted table should not be reachable by name")
	}
}

func TestConcurrentCreateTable(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withColumns bool
	}{
		{name: "empty"},
		{name: "with columns", withColumns: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseID := uuid.NewString()
			defer fkv.DropBase(baseID)

			base1, err := GetBase(baseID, true)
			if err != nil {
				t.Fatalf("failed to create base: %v", err)
			}
			defer base1.Close()
			base2, err := GetBase(baseID, false)
			if err != nil {
				t.Fatalf("failed to reopen base: %v", err)
			}
			defer base2.Close()

			start := make(chan struct{})
			results := make(chan error, 2)
			create := func(base *Base) {
				<-start
				var createErr error
				if tc.withColumns {
					_, createErr = base.CreateTableWithColumns("ConcurrentT", []*sqltypes.Column{{Name: "value", Type: "text"}})
				} else {
					_, createErr = base.CreateTableWithColumns("ConcurrentT", nil)
				}
				results <- createErr
			}
			go create(base1)
			go create(base2)
			close(start)

			successes := 0
			duplicates := 0
			for i := 0; i < 2; i++ {
				switch err := <-results; {
				case err == nil:
					successes++
				case errors.Is(err, ErrTableExist):
					duplicates++
				default:
					t.Fatalf("concurrent create failed: %v", err)
				}
			}
			if successes != 1 || duplicates != 1 {
				t.Fatalf("successes = %d, duplicates = %d; want 1 and 1", successes, duplicates)
			}

			tables, err := base1.GetTables(nil)
			if err != nil {
				t.Fatalf("GetTables failed: %v", err)
			}
			matches := 0
			for _, table := range tables {
				if !table.IsDeleted && table.Name == "ConcurrentT" {
					matches++
				}
			}
			if matches != 1 {
				t.Fatalf("found %d tables named ConcurrentT, want 1", matches)
			}
		})
	}
}

func nonPKIndex(table *Table) *Index {
	for _, idx := range table.Indexes {
		if idx.isObsoletePKIndex() || idx.Id == "_pk" {
			continue
		}
		return idx
	}
	return nil
}

func TestCreateIndexWithName(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to create base: %v", err)
	}
	defer base.Close()

	table := mustCreateTableWithColumns(t, base, "IdxTable", []*sqltypes.Column{
		{Name: "text", Type: "text"},
	})

	ctx := context.Background()
	if err := table.CreateIndexWithName(ctx, false, []string{"text"}, "named_idx"); err != nil {
		t.Fatalf("CreateIndexWithName failed: %v", err)
	}

	reloaded, err := base.GetTableByID(table.Id, true, nil)
	if err != nil {
		t.Fatalf("reload table failed: %v", err)
	}
	idx := nonPKIndex(reloaded)
	if idx == nil {
		t.Fatalf("expected one non-pk index, got none")
	}
	if idx.Name != "named_idx" {
		t.Errorf("index name = %q, want named_idx", idx.Name)
	}
	exists, err := base.IndexNameExists("named_idx", nil)
	if err != nil {
		t.Fatalf("IndexNameExists failed: %v", err)
	}
	if !exists {
		t.Errorf("IndexNameExists did not find named_idx")
	}
	exists, err = base.IndexNameExists("missing_idx", nil)
	if err != nil {
		t.Fatalf("IndexNameExists for missing name failed: %v", err)
	}
	if exists {
		t.Errorf("IndexNameExists found missing_idx")
	}

	table2 := mustCreateTableWithColumns(t, base, "IdxTable2", []*sqltypes.Column{
		{Name: "text", Type: "text"},
	})
	if err := table2.CreateIndexWithName(ctx, false, []string{"text"}, "named_idx"); !errors.Is(err, ErrIndexNameDuplicated) {
		t.Errorf("duplicate index name: expected ErrIndexNameDuplicated, got %v", err)
	}
	if err := table.CreateIndexWithName(ctx, false, []string{"text"}, "_pk"); err == nil {
		t.Errorf("expected error for reserved index name _pk, got nil")
	}

	// Unnamed indexes remain compatible with the REST index path.
	if err := table2.CreateIndex(ctx, false, []string{"text"}); err != nil {
		t.Errorf("CreateIndex failed: %v", err)
	}
}

// dropByNameOrID locates the owning table via FindIndexByNameOrID and deletes
// the index through that table.
func dropByNameOrID(base *Base, nameOrID string) error {
	owner, indexID, matches, err := base.FindIndexByNameOrID(nameOrID)
	if err != nil {
		return err
	}
	if matches == 0 {
		return ErrIndexNotExist
	}
	return owner.DeleteIndex(indexID)
}

func TestDropIndexByNameOrID(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to create base: %v", err)
	}
	defer base.Close()

	ctx := context.Background()

	// T1 gets an unnamed index; reuse its generated id as the NAME of an index on
	// T2, so the same token matches T2 by name and T1 by id. DROP INDEX must prefer
	// the name match (T2), then fall back to the id match (T1) once the name is gone.
	t1 := mustCreateTableWithColumns(t, base, "T1", []*sqltypes.Column{{Name: "text", Type: "text"}})
	if err := t1.CreateIndex(ctx, false, []string{"text"}); err != nil {
		t.Fatalf("create index on T1 failed: %v", err)
	}
	t1Reloaded, err := base.GetTableByID(t1.Id, true, nil)
	if err != nil {
		t.Fatalf("reload T1 failed: %v", err)
	}
	idA := nonPKIndex(t1Reloaded).Id

	t2 := mustCreateTableWithColumns(t, base, "T2", []*sqltypes.Column{{Name: "text", Type: "text"}})
	if err := t2.CreateIndexWithName(ctx, false, []string{"text"}, idA); err != nil {
		t.Fatalf("create named index on T2 failed: %v", err)
	}

	// Name matches have priority over id matches, so idA deletes T2's named index.
	if err := dropByNameOrID(base, idA); err != nil {
		t.Fatalf("delete by prioritized name %q failed: %v", idA, err)
	}
	t2Reloaded, err := base.GetTableByID(t2.Id, true, nil)
	if err != nil {
		t.Fatalf("reload T2 failed: %v", err)
	}
	if idx := nonPKIndex(t2Reloaded); idx != nil {
		t.Fatalf("expected T2 index to be deleted by name, got %+v", idx)
	}
	t1Reloaded, err = base.GetTableByID(t1.Id, true, nil)
	if err != nil {
		t.Fatalf("reload T1 failed: %v", err)
	}
	if idx := nonPKIndex(t1Reloaded); idx == nil || idx.Id != idA {
		t.Fatalf("expected T1 index id %q to remain after name-priority delete, got %+v", idA, idx)
	}

	// After the name match is gone, the same token falls back to id matching.
	if err := dropByNameOrID(base, idA); err != nil {
		t.Errorf("delete by id %q failed: %v", idA, err)
	}
	if _, _, matches, _ := base.FindIndexByNameOrID(idA); matches != 0 {
		t.Errorf("after delete, FindIndexByNameOrID expected 0 matches, got %d", matches)
	}

	// not found
	if err := dropByNameOrID(base, "no_such_index"); !errors.Is(err, ErrIndexNotExist) {
		t.Errorf("expected ErrIndexNotExist, got %v", err)
	}

	// delete by id for a fresh unnamed index
	t3 := mustCreateTableWithColumns(t, base, "T3", []*sqltypes.Column{{Name: "text", Type: "text"}})
	if err := t3.CreateIndex(ctx, false, []string{"text"}); err != nil {
		t.Fatalf("create index on T3 failed: %v", err)
	}
	t3Reloaded, err := base.GetTableByID(t3.Id, true, nil)
	if err != nil {
		t.Fatalf("reload T3 failed: %v", err)
	}
	idC := nonPKIndex(t3Reloaded).Id
	if err := dropByNameOrID(base, idC); err != nil {
		t.Errorf("delete by id %s failed: %v", idC, err)
	}
}

func TestReserveIndex(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	base, err := GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to create base: %v", err)
	}
	defer base.Close()

	rtx, err := base.NewReadTx()
	if err != nil {
		t.Fatalf("create read transaction failed: %v", err)
	}
	defer rtx.Close()

	id, err := base.reserveIndex(rtx, "reserved_idx")
	if err != nil {
		t.Fatalf("reserve index failed: %v", err)
	}
	if _, err := base.reserveIndex(rtx, "reserved_idx"); !errors.Is(err, ErrIndexNameDuplicated) {
		t.Fatalf("duplicate reserve: expected ErrIndexNameDuplicated, got %v", err)
	}

	base.meta.indexAddingMutex.Lock()
	_, nameReserved := base.meta.indexNameAdding["reserved_idx"]
	_, idReserved := base.meta.indexIDAdding[id]
	base.meta.indexAddingMutex.Unlock()
	if !nameReserved || !idReserved {
		t.Fatalf("reservation missing: name=%t id=%t", nameReserved, idReserved)
	}

	base.releaseIndex("reserved_idx", id)
	base.meta.indexAddingMutex.Lock()
	_, nameReserved = base.meta.indexNameAdding["reserved_idx"]
	_, idReserved = base.meta.indexIDAdding[id]
	base.meta.indexAddingMutex.Unlock()
	if nameReserved || idReserved {
		t.Fatalf("reservation not released: name=%t id=%t", nameReserved, idReserved)
	}

	id, err = base.reserveIndex(rtx, "reserved_idx")
	if err != nil {
		t.Fatalf("reserve after release failed: %v", err)
	}
	base.releaseIndex("reserved_idx", id)
}
