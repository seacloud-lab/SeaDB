package basemanager

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
)

var base *Base

func TestMain(m *testing.M) {
	option.Storage.Backend = "fdb"
	option.Storage.DataDir = "testdata"
	option.Backup.BackupInterval = 24 * 3600
	option.Others.Env = "test"

	err := kv.Init()
	if err != nil {
		fmt.Printf("failed to init: %v\n", err)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

func TestImportDTable(t *testing.T) {
	id1 := uuid.NewString()
	defer kv.Drop(id1)

	prepareDatabase(t, "testdata/dtable.json", id1)
	check(t)

	id2 := uuid.NewString()
	defer kv.Drop(id2)

	backupAndLoadDB(t, id2)
	check(t)
}

func check(t *testing.T) {
	checkMetadata(t)
	checkData(t)
}

func checkMetadata(t *testing.T) {
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Fatalf("failed to get table: %v", err)
	}
	if table.FormatVersion != CurrentDBFormatVersion {
		t.Errorf("expected %v but got %v", CurrentDBFormatVersion, table.FormatVersion)
	}
	if table.Name != "Table1" {
		t.Errorf("expected %v but got %v", "Table1", table.Name)
	}
}

func checkData(t *testing.T) {
	rtx, _ := base.NewReadTx()
	defer rtx.Close()
	table, err := base.GetTableByName("Table1", true, rtx)
	if err != nil {
		t.Fatalf("failed to get table: %v", err)
	}
	row, found, err := table.ReadRow(1, table.rowMeta, nil)
	if err != nil {
		t.Fatalf("failed to read row: %v", err)
	} else if !found {
		t.Fatalf("row not found")
	}
	for _, column := range table.Columns {
		switch column.Name {
		case "Name":
			if _, ok := row.Get(column.Key).(string); !ok {
				t.Errorf("expected string but got %T", row.Get(column.Key))
			}
		case "NewName":
			if _, ok := row.Get(column.Key).(string); !ok {
				t.Errorf("expected string but got %T", row.Get(column.Key))
			}
		case "float64":
			if _, ok := row.Get(column.Key).(float64); !ok {
				t.Errorf("expected float64 but got %T", row.Get(column.Key))
			}
		case "bool":
			if _, ok := row.Get(column.Key).(bool); !ok {
				t.Errorf("expected bool but got %T", row.Get(column.Key))
			}
		case "datetime":
			if _, ok := row.Get(column.Key).(time.Time); !ok {
				t.Errorf("expected time.Time but got %T", row.Get(column.Key))
			}
		case "single select":
			if _, ok := row.Get(column.Key).(string); !ok {
				t.Errorf("expected string but got %T", row.Get(column.Key))
			}
		case "multi select":
			if _, ok := row.Get(column.Key).(*sqltypes.SQLSlice); !ok {
				t.Errorf("expected []interface{} but got %T", row.Get(column.Key))
			}
		case "new multi select":
			if _, ok := row.Get(column.Key).(*sqltypes.SQLSlice); !ok {
				t.Errorf("expected []interface{} but got %T", row.Get(column.Key))
			}
		}
	}
}

func prepareDatabase(t *testing.T, filename, baseID string) {
	data, err := os.ReadFile(filename)
	if err != nil {
		t.Fatalf("failed to prepare database: %v", err)
	}
	err = Init(true)
	if err != nil {
		t.Fatalf("failed to init: %v", err)
	}

	base, err = GetBase(baseID, true)
	if err != nil {
		t.Fatalf("failed to prepare database: %v", err)
	}

	var db BaseValue
	if err := sonic.Unmarshal(data, &db); err != nil {
		t.Fatalf("failed to import from dtable: %v", err)
	}

	for i := range db.Tables {
		dt := db.Tables[i]
		tableId, err := base.CreateTable(dt.Name)
		if err != nil {
			t.Fatalf("failed to create table %s: %v", dt.Name, err)
		}
		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			t.Fatalf("failed to get table %s: %v", tableId, err)
		}
		for _, column := range dt.Columns {
			if !sqltypes.VerifyColumnType(column.Type) {
				continue
			}
			columnData, _ := column.Data.(map[string]any)
			_, err := table.CreateColumn(column.Name, column.Type, columnData)
			if err != nil {
				t.Fatalf("failed to create column %s: %v", column.Name, err)
			}
		}
		table, err = base.GetTableByID(tableId, false, nil)
		if err != nil {
			t.Fatalf("failed to get table %s: %v", tableId, err)
		}
		rows, err := convertRows(table, dt.Rows, false)
		if err != nil {
			t.Fatalf("failed to convert rows: %v", err)
		}
		_, err = table.Insert(context.Background(), rows, nil)
		if err != nil {
			t.Fatalf("failed to insert rows: %v", err)
		}
	}

	table, err := base.GetTableByName("Table1", true, nil)
	if err != nil {
		t.Fatalf("failed to get table: %v", err)
	}
	_, err = table.CopyColumn("Name", "NewName")
	if err != nil {
		t.Fatalf("failed to copy column: %v", err)
	}
	_, err = table.CopyColumn("multi select", "new multi select")
	if err != nil {
		t.Fatalf("failed to copy column: %v", err)
	}
}

func backupAndLoadDB(t *testing.T, baseID string) {
	file, err := os.CreateTemp(option.Storage.DataDir, "backup")
	if err != nil {
		t.Errorf("failed to open temp file: %v", err)
	}
	defer os.Remove(file.Name())
	err = base.Backup(file)
	if err != nil {
		t.Errorf("failed to backup: %v", err)
	}

	_, err = file.Seek(0, io.SeekStart)
	if err != nil {
		t.Errorf("failed to seek file: %v", err)
	}

	err = Load(baseID, file)
	if err != nil {
		t.Errorf("failed to restore: %v", err)
	}
	base, err = GetBase(baseID, false)
	if err != nil {
		t.Errorf("failed to get base %s: %v", baseID, err)
	}
}
