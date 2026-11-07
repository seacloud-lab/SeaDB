package basemanager

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
)

type updateReadCountingTx struct {
	kv.WTX
	reads int
}

func (tx *updateReadCountingTx) Get(key []byte) ([]byte, bool, error) {
	tx.reads++
	return tx.WTX.Get(key)
}

func TestUpdateWithOldRows(t *testing.T) {
	testWriteWithOldRows(t, false)
}

func TestDeleteWithOldRows(t *testing.T) {
	testWriteWithOldRows(t, true)
}

func testWriteWithOldRows(t *testing.T, deletion bool) {
	for _, explicitTx := range []bool{false, true} {
		name := "batch"
		if explicitTx {
			name = "transaction"
		}
		t.Run(name, func(t *testing.T) {
			baseID := uuid.NewString()
			defer kv.Drop(baseID)
			base, err := GetBase(baseID, true)
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			tableID, err := base.CreateTable("PreparedUpdates")
			if err != nil {
				t.Fatal(err)
			}
			table, err := base.GetTableByID(tableID, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"indexed", "untouched"} {
				if _, err := table.CreateColumn(name, "text", nil); err != nil {
					t.Fatal(err)
				}
			}
			table, err = base.GetTableByID(tableID, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := table.CreateIndex(context.Background(), false, []string{"indexed"}); err != nil {
				t.Fatal(err)
			}
			table, err = base.GetTableByID(tableID, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			indexedKey := table.ColumnsByName["indexed"].Key
			untouchedKey := table.ColumnsByName["untouched"].Key
			chunk := strings.Repeat("preserved", ChunkThreshold)
			rows := make([]sqltypes.Row, batchSize+1)
			for i := range rows {
				rows[i] = sqltypes.Row{indexedKey: "old", untouchedKey: chunk}
			}
			pks, err := table.Insert(context.Background(), rows, nil)
			if err != nil {
				t.Fatal(err)
			}
			blocker, err := table.CC.ModifyRows(context.Background(), pks)
			if err != nil {
				t.Fatal(err)
			}
			defer blocker.Close()
			oldRows, err := table.ReadRows(pks, table.rowMeta, nil)
			if err != nil {
				t.Fatal(err)
			}
			updates := make([]UpdatedRow, len(pks))
			for i, pk := range pks {
				updates[i] = UpdatedRow{PKey: pk, UpdatedValues: sqltypes.Row{indexedKey: "new"}, OldRow: oldRows[i]}
			}
			// Capture DML old/new values as an online index build would.
			task := newIndexTask(nil)
			dmlLog := base.GetDMLLog(tableID)
			dmlLog.taskById["test"] = task
			defer delete(dmlLog.taskById, "test")
			var wtx kv.WTX
			if explicitTx {
				tx, err := base.NewWriteTx()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Close()
				wtx = &updateReadCountingTx{WTX: tx.(kv.WTX)}
			}
			if deletion {
				deletions := make([]DeletedRow, len(pks))
				for i, pk := range pks {
					deletions[i] = DeletedRow{PKey: pk, OldRow: oldRows[i]}
				}
				err = table.DeleteRows(context.Background(), deletions, wtx)
			} else {
				err = table.Update(context.Background(), updates, wtx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if wtx != nil {
				if reads := wtx.(*updateReadCountingTx).reads; reads != 0 {
					t.Fatalf("prepared writes reread rows %d times", reads)
				}
				if err := wtx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			got, err := table.ReadRows(pks, table.rowMeta, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i, row := range got {
				if deletion {
					if row != nil {
						t.Fatalf("row %d was not deleted", i)
					}
					continue
				}
				if row == nil || row.Get(indexedKey) != "new" || row.Get(untouchedKey) != chunk {
					t.Fatalf("row %d did not preserve its columns: %v", i, row)
				}
				rows[i][indexedKey] = "new"
			}
			if !deletion {
				if err := checkIndexExists(table, rows, pks); err != nil {
					t.Fatal(err)
				}
			} else {
				count, err := table.RowCount()
				if err != nil || count != 0 {
					t.Fatalf("row count = %d, err = %v; want zero", count, err)
				}
				rtx, err := base.NewReadTx()
				if err != nil {
					t.Fatal(err)
				}
				defer rtx.Close()
				for _, pk := range pks {
					chunks, err := rtx.GetPrefixValues([][]byte{makeChunkPrefixKey(tableID, untouchedKey, pk)})
					if err != nil || len(chunks) != 1 || len(chunks[0]) != 0 {
						t.Fatalf("chunks remain for deleted row %d: %v, %v", pk, chunks, err)
					}
				}
			}
			if err := checkIndexNotExists(table, []sqltypes.Row{{indexedKey: "old"}}); err != nil {
				t.Fatal(err)
			}
			loggedRows := 0
			for _, op := range task.ops.items {
				if deletion && (op.OpType != opTypeDelete || len(op.NewItems) != 0) {
					t.Fatal("incorrect delete DML operation")
				}
				for i, old := range op.Items {
					if old.Get(indexedKey) != "old" || old.Get(untouchedKey) != chunk {
						t.Fatal("incorrect old row in DML log")
					}
					if !deletion && (op.NewItems[i].Get(indexedKey) != "new" || op.NewItems[i].Get(untouchedKey) != chunk) {
						t.Fatal("incorrect old/new rows in DML log")
					}
					loggedRows++
				}
			}
			if loggedRows != len(pks) {
				t.Fatalf("logged %d rows, want %d", loggedRows, len(pks))
			}
		})
	}
}
