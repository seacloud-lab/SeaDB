package test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"
)

func ddlContext() context.Context {
	return context.WithValue(context.Background(), utils.UserInfoKey, &utils.UserInfo{IsJWTAuth: false})
}

func ddlReadOnlyContext() context.Context {
	return context.WithValue(context.Background(), utils.UserInfoKey, &utils.UserInfo{
		IsJWTAuth:   true,
		Tables:      []string{"ddl_t"},
		Permissions: []string{utils.PermRead},
	})
}

func runDDL(t *testing.T, kvBase *bm.Base, sql string) ([]byte, error) {
	t.Helper()
	req := &service.QueryRequest{Sql: sql}
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	req.Node = node
	bases := optimizer.NewBases()
	bases.KV[kvBase.ID] = kvBase
	_, data, err := service.RunQuery(ddlContext(), bases, "", "", req, false, nil)
	return data, err
}

func TestRunQueryDDLTableColumn(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	kvBase, err := bm.GetBase(baseID, true)
	if err != nil {
		t.Fatalf("create base failed: %v", err)
	}
	defer kvBase.Close()

	// CREATE TABLE with columns and PG-compatible types
	if _, err := runDDL(t, kvBase, "CREATE TABLE ddl_t (name VARCHAR(20), count INTEGER, ratio DOUBLE PRECISION, active BOOLEAN, ts TIMESTAMP)"); err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	table, err := kvBase.GetTableByName("ddl_t", true, nil)
	if err != nil {
		t.Fatalf("get table failed: %v", err)
	}
	wantTypes := map[string]string{"name": "text", "count": "int64", "ratio": "float64", "active": "bool", "ts": "datetime"}
	for _, col := range table.Columns {
		if want, ok := wantTypes[col.Name]; ok && col.Type != want {
			t.Errorf("column %s type = %s, want %s", col.Name, col.Type, want)
		}
	}

	// IF NOT EXISTS is a no-op when the table exists
	if _, err := runDDL(t, kvBase, "CREATE TABLE IF NOT EXISTS ddl_t (name text)"); err != nil {
		t.Errorf("create if not exists failed: %v", err)
	}
	// without IF NOT EXISTS, duplicate is an error
	if _, err := runDDL(t, kvBase, "CREATE TABLE ddl_t (name text)"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("duplicate create: expected ErrCheckFailure, got %v", err)
	}
	// schema-qualified name is rejected
	if _, err := runDDL(t, kvBase, "CREATE TABLE other.ddl_s (a int)"); err == nil {
		t.Errorf("expected error for schema-qualified table name, got nil")
	}
	// unsupported type is rejected and leaves no partial table
	if _, err := runDDL(t, kvBase, "CREATE TABLE ddl_bad (a numeric)"); err == nil {
		t.Errorf("expected error for unsupported type, got nil")
	}
	if _, err := kvBase.GetTableByName("ddl_bad", true, nil); !errors.Is(err, bm.ErrTableNotExist) {
		t.Errorf("expected no partial table ddl_bad, got err=%v", err)
	}
	// a backtick-quoted '*' name would poison permission wildcard matching and is rejected
	if _, err := runDDL(t, kvBase, "CREATE TABLE `*` (a int)"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("create table `*`: expected ErrCheckFailure, got %v", err)
	}
	if _, err := kvBase.GetTableByName("*", true, nil); !errors.Is(err, bm.ErrTableNotExist) {
		t.Errorf("expected no table named *, got err=%v", err)
	}
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME TO `*`"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("rename to `*`: expected ErrCheckFailure, got %v", err)
	}

	// ADD COLUMN
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t ADD COLUMN note TEXT"); err != nil {
		t.Errorf("add column failed: %v", err)
	}
	table, _ = kvBase.GetTableByName("ddl_t", true, nil)
	if _, ok := table.ColumnsByName["note"]; !ok {
		t.Errorf("column note not added")
	}
	// ADD COLUMN IF NOT EXISTS is a no-op when the column exists
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t ADD COLUMN IF NOT EXISTS note text"); err != nil {
		t.Errorf("add column if not exists failed: %v", err)
	}
	// ADD COLUMN without IF NOT EXISTS on existing column is an error
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t ADD COLUMN note text"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("duplicate add column: expected ErrCheckFailure, got %v", err)
	}

	// RENAME COLUMN
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME COLUMN note TO remark"); err != nil {
		t.Errorf("rename column failed: %v", err)
	}
	table, _ = kvBase.GetTableByName("ddl_t", true, nil)
	if _, ok := table.ColumnsByName["remark"]; !ok {
		t.Errorf("column remark not found after rename")
	}
	if _, ok := table.ColumnsByName["note"]; ok {
		t.Errorf("column note should be gone after rename")
	}

	// DROP COLUMN IF EXISTS on missing column is a no-op
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t DROP COLUMN IF EXISTS missing"); err != nil {
		t.Errorf("drop column if exists failed: %v", err)
	}
	// DROP COLUMN without IF EXISTS on missing column is an error
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t DROP COLUMN missing"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("drop missing column: expected ErrCheckFailure, got %v", err)
	}
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t DROP COLUMN remark"); err != nil {
		t.Errorf("drop column failed: %v", err)
	}
	table, _ = kvBase.GetTableByName("ddl_t", true, nil)
	if _, ok := table.ColumnsByName["remark"]; ok {
		t.Errorf("column remark should be gone after drop")
	}
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t DROP COLUMN _pk"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("drop _pk column: expected ErrCheckFailure, got %v", err)
	}
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME COLUMN _pk TO row_id"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("rename _pk column: expected ErrCheckFailure, got %v", err)
	}
	// RENAME COLUMN delegates existence checks to UpdateColumn
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME COLUMN missing TO whatever"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("rename missing column: expected ErrCheckFailure, got %v", err)
	}
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME COLUMN name TO count"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("rename to existing column: expected ErrCheckFailure, got %v", err)
	}

	// RENAME TABLE
	if _, err := runDDL(t, kvBase, "ALTER TABLE ddl_t RENAME TO ddl_t2"); err != nil {
		t.Errorf("rename table failed: %v", err)
	}
	if _, err := kvBase.GetTableByName("ddl_t2", true, nil); err != nil {
		t.Errorf("renamed table ddl_t2 not found: %v", err)
	}

	// DROP TABLE IF EXISTS on missing table is a no-op
	if _, err := runDDL(t, kvBase, "DROP TABLE IF EXISTS no_such_table"); err != nil {
		t.Errorf("drop table if exists failed: %v", err)
	}
	// DROP TABLE without IF EXISTS on missing table is an error
	if _, err := runDDL(t, kvBase, "DROP TABLE no_such_table"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("drop missing table: expected ErrCheckFailure, got %v", err)
	}
	if _, err := runDDL(t, kvBase, "DROP TABLE ddl_t2"); err != nil {
		t.Errorf("drop table failed: %v", err)
	}
	if _, err := kvBase.GetTableByName("ddl_t2", true, nil); !errors.Is(err, bm.ErrTableNotExist) {
		t.Errorf("dropped table should not exist, got err=%v", err)
	}
}

func TestRunQueryDDLIndex(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	kvBase, err := bm.GetBase(baseID, true)
	if err != nil {
		t.Fatalf("create base failed: %v", err)
	}
	defer kvBase.Close()

	if _, err := runDDL(t, kvBase, "CREATE TABLE ddl_idx (a int, b text)"); err != nil {
		t.Fatalf("create table failed: %v", err)
	}

	data, err := runDDL(t, kvBase, "CREATE INDEX ddl_a_idx ON ddl_idx (a)")
	if err != nil {
		t.Fatalf("create index failed: %v", err)
	}
	var resp struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		t.Fatalf("create index response is not task_id json: %v (data=%s)", err, string(data))
	}
	if resp.TaskID == "" {
		t.Fatalf("create index returned empty task_id: %s", string(data))
	}

	// wait for the background index build to finish and verify the name persisted
	deadline := time.Now().Add(10 * time.Second)
	var status worker.IndexTaskStatus
	for time.Now().Before(deadline) {
		task := worker.GetIndexTask(baseID, resp.TaskID)
		if task != nil && (task.Status == worker.IndexTaskSuccess || task.Status == worker.IndexTaskFailure) {
			status = task.Status
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if status != worker.IndexTaskSuccess {
		t.Fatalf("index build did not succeed: status=%q", status)
	}
	table, err := kvBase.GetTableByName("ddl_idx", true, nil)
	if err != nil {
		t.Fatalf("get table failed: %v", err)
	}
	var named *bm.Index
	for _, idx := range table.Indexes {
		if idx.Name == "ddl_a_idx" {
			named = idx
		}
	}
	if named == nil {
		t.Fatalf("index ddl_a_idx not found after build")
	}

	// duplicate name is rejected at enqueue
	if _, err := runDDL(t, kvBase, "CREATE INDEX ddl_a_idx ON ddl_idx (b)"); err == nil {
		t.Errorf("expected error for duplicate index name, got nil")
	}

	// IF NOT EXISTS with an existing name is a no-op (returns no task_id, no error)
	if data, err := runDDL(t, kvBase, "CREATE INDEX IF NOT EXISTS ddl_a_idx ON ddl_idx (b)"); err != nil {
		t.Errorf("create index if not exists failed: %v", err)
	} else if len(data) != 0 {
		t.Errorf("IF NOT EXISTS with existing name should return empty data, got %s", string(data))
	}
	if _, err := runDDL(t, kvBase, "CREATE INDEX IF NOT EXISTS ddl_a_idx2 ON ddl_idx (a)"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("same-column create index if not exists: expected ErrCheckFailure, got %v", err)
	}
	if _, err := runDDL(t, kvBase, "CREATE INDEX _pk ON ddl_idx (b)"); err == nil {
		t.Errorf("expected error for _pk index name, got nil")
	}

	// DROP INDEX by name
	if _, err := runDDL(t, kvBase, "DROP INDEX ddl_a_idx"); err != nil {
		t.Errorf("drop index failed: %v", err)
	}
	// DROP INDEX IF EXISTS on missing index is a no-op
	if _, err := runDDL(t, kvBase, "DROP INDEX IF EXISTS ddl_a_idx"); err != nil {
		t.Errorf("drop index if exists failed: %v", err)
	}
	// DROP INDEX without IF EXISTS on missing index is an error
	if _, err := runDDL(t, kvBase, "DROP INDEX ddl_a_idx"); !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("drop missing index: expected ErrCheckFailure, got %v", err)
	}

	// Simulate legacy metadata that predates base-wide index-name uniqueness.
	for _, tableName := range []string{"legacy_idx_1", "legacy_idx_2"} {
		if _, err := runDDL(t, kvBase, "CREATE TABLE "+tableName+" (a text)"); err != nil {
			t.Fatalf("create %s failed: %v", tableName, err)
		}
		legacyTable, err := kvBase.GetTableByName(tableName, true, nil)
		if err != nil {
			t.Fatalf("get %s failed: %v", tableName, err)
		}
		if err := legacyTable.CreateIndex(context.Background(), false, []string{"a"}); err != nil {
			t.Fatalf("create unnamed index on %s failed: %v", tableName, err)
		}
		legacyTable, err = kvBase.GetTableByName(tableName, true, nil)
		if err != nil {
			t.Fatalf("reload %s failed: %v", tableName, err)
		}
		renamed := false
		for _, index := range legacyTable.Indexes {
			if index.Id == "_pk" {
				continue
			}
			index.Name = "legacy_duplicate"
			renamed = true
		}
		if !renamed {
			t.Fatalf("unnamed index on %s not found", tableName)
		}
		if err := legacyTable.SaveMetadata(false); err != nil {
			t.Fatalf("save duplicate index name on %s failed: %v", tableName, err)
		}
	}
	if _, err := runDDL(t, kvBase, "DROP INDEX legacy_duplicate"); !errors.Is(err, optimizer.ErrCheckFailure) ||
		!strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("ambiguous drop: expected ErrCheckFailure, got %v", err)
	}
	if _, _, matches, err := kvBase.FindIndexByNameOrID("legacy_duplicate"); err != nil {
		t.Fatalf("find ambiguous indexes failed: %v", err)
	} else if matches != 2 {
		t.Errorf("ambiguous drop left %d matches, want 2", matches)
	}
}

func TestRunQueryDDLRejectedByExecutionMode(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	kvBase, err := bm.GetBase(baseID, true)
	if err != nil {
		t.Fatalf("create base failed: %v", err)
	}
	defer kvBase.Close()

	req := &service.QueryRequest{Sql: "CREATE TABLE ddl_tx (a int)"}
	node, err := parser.Parse(req.Sql)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	req.Node = node
	bases := optimizer.NewBases()
	bases.KV[kvBase.ID] = kvBase

	tx, err := kvBase.NewReadTx()
	if err != nil {
		t.Fatalf("new read tx failed: %v", err)
	}
	defer tx.Close()

	_, _, err = service.RunQuery(ddlContext(), bases, "", "", req, false, tx)
	if err == nil || !strings.Contains(err.Error(), "transaction") || !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("expected transaction rejection error, got %v", err)
	}

	_, _, err = service.RunQuery(ddlContext(), bases, "", "", req, true, nil)
	if err == nil || !strings.Contains(err.Error(), "read-only") || !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Errorf("expected read-only rejection error, got %v", err)
	}
}

func TestRunQueryDDLPermissionDenied(t *testing.T) {
	baseID := uuid.NewString()
	defer fkv.DropBase(baseID)

	kvBase, err := bm.GetBase(baseID, true)
	if err != nil {
		t.Fatalf("create base failed: %v", err)
	}
	defer kvBase.Close()

	req := &service.QueryRequest{Sql: "CREATE TABLE ddl_denied (a int)"}
	node, err := parser.Parse(req.Sql)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	req.Node = node
	bases := optimizer.NewBases()
	bases.KV[kvBase.ID] = kvBase

	_, _, err = service.RunQuery(ddlReadOnlyContext(), bases, "", "", req, false, nil)
	if !errors.Is(err, optimizer.ErrTablePermissionDenied) {
		t.Errorf("expected optimizer.ErrTablePermissionDenied, got %v", err)
	}
}
