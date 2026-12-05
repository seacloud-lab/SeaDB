package basemanager

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/stretchr/testify/require"
)

// automationWriteTx models physical segment data separately from confirmed data.
// A test can change confirmed data only at the split boundary.
type automationWriteTx struct {
	kv.WTX
	pending, confirmed map[string][]byte
	segment            driver.SegmentState
	commitErr          error
	split              func() error
	prepareSizes       []int
	prepareAllowSplit  []bool
	budget             int
	closes             int
}

func newAutomationWriteTx() *automationWriteTx {
	return &automationWriteTx{pending: make(map[string][]byte), confirmed: make(map[string][]byte)}
}

func (tx *automationWriteTx) Set(key, val []byte) {
	// An empty protobuf row and a valueless index are present, not missing.
	tx.pending[string(key)] = append([]byte{}, val...)
}

func (tx *automationWriteTx) Delete(key []byte) { tx.pending[string(key)] = nil }

func (tx *automationWriteTx) DeletePrefix(prefix []byte) {
	for key := range tx.Scan(prefix, nil, false).Range() {
		tx.Delete(key)
	}
}

func (tx *automationWriteTx) Get(key []byte) ([]byte, bool, error) {
	val, ok := tx.pending[string(key)]
	if !ok {
		val = tx.confirmed[string(key)]
	}
	return val, val != nil, nil
}

func (tx *automationWriteTx) GetValues(keys [][]byte) ([][]byte, error) {
	values := make([][]byte, len(keys))
	for i, key := range keys {
		values[i], _, _ = tx.Get(key)
	}
	return values, nil
}

func (tx *automationWriteTx) Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		all := maps.Clone(tx.confirmed)
		maps.Copy(all, tx.pending)
		keys := slices.Sorted(maps.Keys(all))
		if reverse {
			slices.Reverse(keys)
		}
		for _, key := range keys {
			if all[key] == nil || !strings.HasPrefix(key, string(prefix)) {
				continue
			}
			if start != nil && ((!reverse && key < string(start)) || (reverse && key > string(start))) {
				continue
			}
			if !yield([]byte(key), all[key]) {
				break
			}
		}
		return nil
	})
}

func (tx *automationWriteTx) ScanUniqueKey(prefix []byte) ([]byte, bool, error) {
	for key := range tx.Scan(prefix, nil, false).Range() {
		return key, true, nil
	}
	return nil, false, nil
}

func (tx *automationWriteTx) GetPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	values := make([][][]byte, len(prefixes))
	for i, prefix := range prefixes {
		for _, val := range tx.Scan(prefix, nil, false).Range() {
			values[i] = append(values[i], val)
		}
	}
	return values, nil
}

func (tx *automationWriteTx) GetSnapshotPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	return tx.GetPrefixValues(prefixes)
}

func (tx *automationWriteTx) CommitIfNeeded(int) error { return nil }

func (tx *automationWriteTx) SegmentPostCommitState(init func() (any, func())) any {
	return tx.segment.Get(init)
}

func (tx *automationWriteTx) PrepareSegment(size int, allowSplit bool) (bool, error) {
	tx.prepareSizes = append(tx.prepareSizes, size)
	tx.prepareAllowSplit = append(tx.prepareAllowSplit, allowSplit)
	if tx.budget > 0 && size > tx.budget {
		return false, errors.New("row write exceeds segment size budget")
	}
	if allowSplit && tx.split != nil {
		if err := tx.Commit(); err != nil {
			return false, err
		}
		tx.Close()
		if err := tx.split(); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (tx *automationWriteTx) Abort(err error) {
	if tx.commitErr == nil {
		tx.commitErr = err
	}
}

func (tx *automationWriteTx) Commit() error {
	tx.segment.CommitResult(tx.commitErr)
	if tx.commitErr != nil {
		return tx.commitErr
	}
	maps.Copy(tx.confirmed, tx.pending)
	return nil
}

func (tx *automationWriteTx) Close() {
	tx.closes++
	clear(tx.pending)
	tx.segment.Close()
}

func newAutomationTestTable(t *testing.T) *Table {
	t.Helper()
	table := &Table{Id: "0001", Base: &Base{ID: "base"}, Indexes: make(map[string]*Index), Columns: []*sqltypes.Column{
		{Key: "_pk", Name: "_pk", Type: "float64"},
		{Key: "uniq", Name: "uniq", Type: "text"},
		{Key: "text", Name: "text", Type: "text"},
		{Key: "ints", Name: "ints", Type: "int64"},
	}}
	if err := table.initializeColumns(); err != nil {
		t.Fatal(err)
	}
	if err := table.NewRowSchema(); err != nil {
		t.Fatal(err)
	}
	for _, column := range table.Columns[1:] {
		if err := table.rowSchema.addColumn(column); err != nil {
			t.Fatal(err)
		}
	}
	table.rowMeta = table.NewKVRowMeta(nil, BuildChunkedColumnIndex(table.Columns))
	table.initializePrimaryKeyIndex()
	for _, key := range []string{"uniq", "text"} {
		column := table.ColumnsByKey[key]
		table.Indexes[key] = &Index{Id: key, ColumnKeys: []string{key}, ColumnKinds: []sqltypes.Kind{column.Kind}, columns: []*sqltypes.Column{column}, Unique: key == "uniq"}
	}
	return table
}

type automationCounterTx struct {
	*automationWriteTx
}

func (tx automationCounterTx) NextSequence(key []byte) (uint64, error) {
	if err := tx.AddInt64(key, 1); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(tx.pending[string(key)]), nil
}

func (tx automationCounterTx) AddInt64(key []byte, delta int64) error {
	val, _, err := tx.Get(key)
	if err != nil {
		return err
	}
	var current uint64
	if val != nil {
		current = binary.LittleEndian.Uint64(val)
	}
	tx.Set(key, binary.LittleEndian.AppendUint64(nil, current+uint64(delta)))
	return nil
}

func TestAutomationExplicitInsertReplaceTxnCounters(t *testing.T) {
	table := newAutomationTestTable(t)
	table.Base.meta = &BaseMeta{dmlLogByTableId: make(map[string]*DMLLog)}
	tx := automationCounterTx{newAutomationWriteTx()}
	// No primary-key cache or Base KV handle: any nested write would fail.
	seqKey := append([]byte{rowSeqKeyFlag}, table.Id...)
	countKey := append(append([]byte{rowCountKeyFlag}, table.Id...), "row_count"...)
	tx.Set(seqKey, binary.LittleEndian.AppendUint64(nil, 40))
	tx.Set(countKey, binary.LittleEndian.AppendUint64(nil, 1))
	if _, err := table.insertRow(40, sqltypes.Row{"uniq": "existing"}, tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx.Close()

	var published []AutomationBatch
	newContext := func() context.Context {
		return WithAutomationRowObserver(context.Background(), &AutomationRowObserver{
			RefColumns: func(string) []string { return nil },
			Match:      func(string, sqltypes.SQLRow) []string { return []string{"rule"} },
			OnCommit:   func(got []AutomationBatch) { published = append(published, got...) },
		})
	}
	for _, commit := range []bool{false, true} {
		pks, err := table.Insert(newContext(), []sqltypes.Row{{"uniq": "first"}, {"uniq": "second"}}, tx)
		if err != nil || !slices.Equal(pks, []uint64{41, 42}) {
			t.Fatalf("insert keys = %v, error = %v", pks, err)
		}
		pks, err = table.Replace(newContext(), []sqltypes.Row{{"uniq": "existing"}, {"uniq": "new"}}, tx)
		if err != nil || !slices.Equal(pks, []uint64{43, 44}) {
			t.Fatalf("replace keys = %v, error = %v", pks, err)
		}
		if got := binary.LittleEndian.Uint64(tx.pending[string(countKey)]); got != 4 {
			t.Fatalf("pending row count = %d, want 4", got)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
		if len(published) != 0 {
			t.Fatal("published before close")
		}
		tx.Close()
		wantCount, wantSeq := uint64(1), uint64(40)
		if commit {
			wantCount, wantSeq = 4, 44
		}
		if got := binary.LittleEndian.Uint64(tx.confirmed[string(countKey)]); got != wantCount {
			t.Fatalf("confirmed row count = %d, want %d", got, wantCount)
		}
		if got := binary.LittleEndian.Uint64(tx.confirmed[string(seqKey)]); got != wantSeq {
			t.Fatalf("confirmed sequence = %d, want %d", got, wantSeq)
		}
		if !commit && len(published) != 0 {
			t.Fatal("published rolled-back rows")
		}
		if _, found, _ := tx.Get(makeRowKey(table.Id, 40)); found == commit {
			t.Fatalf("original row is present: %v, commit = %v", found, commit)
		}
	}
	if len(published) != 3 || published[0].Event != "insert" || !slices.Equal(published[0].RowPKs, []uint64{41, 42}) ||
		published[1].Event != "update" || !slices.Equal(published[1].RowPKs, []uint64{43}) ||
		published[2].Event != "insert" || !slices.Equal(published[2].RowPKs, []uint64{44}) {
		t.Fatalf("wrong confirmed batches: %v", published)
	}
	pks, err := table.Insert(newContext(), []sqltypes.Row{{"uniq": "after commit"}}, tx)
	if err != nil || !slices.Equal(pks, []uint64{45}) {
		t.Fatalf("next insert after commit reused a confirmed key: %v, %v", pks, err)
	}
	tx.Close()
}

func TestAutomationSegmentGroupingAndCapacity(t *testing.T) {
	for _, commitErr := range []error{nil, errors.New("commit outcome unknown")} {
		name := "committed"
		if commitErr != nil {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			table, tx := newAutomationTestTable(t), newAutomationWriteTx()
			var aBatches, bBatches []AutomationBatch
			var matched int
			observerA := &AutomationRowObserver{
				RefColumns: func(string) []string { return nil },
				Match: func(string, sqltypes.SQLRow) []string {
					matched++
					if matched <= 200 {
						return nil
					}
					return []string{"rule"}
				},
				OnCommit: func(batches []AutomationBatch) { aBatches = append(aBatches, batches...) },
			}
			observerB := &AutomationRowObserver{
				RefColumns: func(string) []string { return nil },
				Match:      func(string, sqltypes.SQLRow) []string { return []string{"rule"} },
				OnCommit:   func(batches []AutomationBatch) { bBatches = append(bBatches, batches...) },
			}
			const pk = uint64(1<<53 + 1)
			for i := range 1202 {
				table.observeAutomationRow(tx, observerA, "update", pk+uint64(i/2), nil, nil, nil)
				if i == 200 {
					table.observeAutomationRow(tx, observerB, "update", pk, nil, nil, nil)
				}
			}
			if matched != 1202 {
				t.Fatalf("matched %d rows, want 1202", matched)
			}
			tx.commitErr = commitErr
			if err := tx.Commit(); !errors.Is(err, commitErr) {
				t.Fatalf("commit = %v, want %v", err, commitErr)
			}
			if len(aBatches)+len(bBatches) != 0 {
				t.Fatal("published before close")
			}
			tx.Close()
			tx.Close()
			if commitErr != nil {
				if len(aBatches)+len(bBatches) != 0 {
					t.Fatal("published an unconfirmed segment")
				}
				return
			}
			if len(aBatches) != 5 || len(bBatches) != 1 || !slices.Equal(bBatches[0].RowPKs, []uint64{pk}) {
				t.Fatalf("observer grouping: %d, %v", len(aBatches), bBatches)
			}
			for i, batch := range aBatches {
				wantSize := min(200, 999-i*200)
				if batch.BaseID != "base" || batch.TableID != "0001" || batch.RuleID != "rule" || batch.Event != "update" || len(batch.RowPKs) != wantSize {
					t.Fatalf("bad batch %d: %v", i, batch)
				}
				for j, key := range batch.RowPKs {
					if want := pk + uint64((200+i*200+j)/2); key != want {
						t.Fatalf("batch %d index %d: %d, want %d", i, j, key, want)
					}
				}
			}
		})
	}
}

func TestAutomationSegmentGroupsByEventAndRule(t *testing.T) {
	var batches []AutomationBatch
	observer := &AutomationRowObserver{OnCommit: func(got []AutomationBatch) { batches = got }}
	var segment automationSegment
	for i := range 201 {
		segment.add(observer, "base", "0001", "insert", uint64(i+1), []string{"rule-a"})
		if i == 0 {
			segment.add(observer, "base", "0001", "update", 1, []string{"rule-a", "rule-b"})
		}
	}
	segment.publish()
	if len(batches) != 4 || len(batches[0].RowPKs) != 200 || !slices.Equal(batches[1].RowPKs, []uint64{201}) ||
		batches[0].Event != "insert" || batches[1].Event != "insert" || batches[2].Event != "update" || batches[3].Event != "update" ||
		batches[0].RuleID != "rule-a" || batches[2].RuleID != "rule-a" || batches[3].RuleID != "rule-b" {
		t.Fatalf("incorrect batch keys or grouping: %v", batches)
	}
}

func TestAutomationWriteTxnChunksAreVisible(t *testing.T) {
	for _, initial := range []string{"short", strings.Repeat("A", ChunkThreshold+1)} {
		t.Run(fmt.Sprintf("initial length %d", len(initial)), func(t *testing.T) {
			table, tx := newAutomationTestTable(t), newAutomationWriteTx()
			const pk = uint64(1<<53 + 1)
			long := strings.Repeat("B", ChunkThreshold+1)
			if _, err := table.insertRow(pk, sqltypes.Row{"uniq": "id", "text": initial, "ints": int64(1)}, tx); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			tx.Close()
			if _, _, err := table.updateRow(pk, sqltypes.Row{"text": long}, tx, nil); err != nil {
				t.Fatal(err)
			}
			assertText := func(row *sqltypes.KVRow) {
				t.Helper()
				if row == nil || row.PKey != pk || row.Get("text") != long {
					t.Fatalf("row has stale or missing text: %v", row)
				}
			}
			row, found, err := table.ReadRow(pk, table.rowMeta, tx)
			if err != nil || !found {
				t.Fatalf("read row: %v, %v", found, err)
			}
			assertText(row)
			rows, err := table.ReadRows([]uint64{pk}, table.rowMeta, tx)
			if err != nil || len(rows) != 1 {
				t.Fatalf("read rows: %v, %v", rows, err)
			}
			assertText(rows[0])
			for _, it := range []utils.Iter[*sqltypes.KVRow]{table.ScanKVRows(table.rowMeta, tx), table.Indexes["_pk"].ScanPrimaryKey(table.rowMeta, nil, false, tx)} {
				var seen bool
				for row := range it.Range() {
					assertText(row)
					seen = true
				}
				if it.Error() != nil || !seen {
					t.Fatalf("scan did not yield the row: %v", it.Error())
				}
			}
			second := table.Indexes["text"].Scan([]any{long}, false, tx)
			var indexed []uint64
			for item := range second.Range() {
				indexed = append(indexed, item.Key)
			}
			if second.Error() != nil || !slices.Equal(indexed, []uint64{pk}) {
				t.Fatalf("secondary index: %v, %v", indexed, second.Error())
			}
			indexedRows, err := table.ReadRows(indexed, table.rowMeta, tx)
			if err != nil || len(indexedRows) != 1 {
				t.Fatalf("fetch indexed row: %v, %v", indexedRows, err)
			}
			assertText(indexedRows[0])
			var published []AutomationBatch
			observer := &AutomationRowObserver{
				RefColumns: func(string) []string { return []string{"text", "ints"} },
				Match: func(event string, row sqltypes.SQLRow) []string {
					values, err := row.GetColumns([]string{"text", "ints"})
					if err != nil || !slices.Equal(values, []any{long, int64(2)}) || event != "update" {
						t.Fatalf("incorrect write-after image: %v %v %v", event, values, err)
					}
					return []string{"rule"}
				},
				OnCommit: func(batches []AutomationBatch) { published = append(published, batches...) },
			}
			stored := sqltypes.NewKVRow(pk, row.Raw, table.rowMeta)
			if err := table.ReadRowsChunksWithTxn([]*sqltypes.KVRow{stored}, map[string]int{"text": 0}, tx); err != nil {
				t.Fatal(err)
			}
			table.Base.meta = &BaseMeta{dmlLogByTableId: make(map[string]*DMLLog)}
			ctx := WithAutomationRowObserver(context.Background(), observer)
			if err := table.Update(ctx, []UpdatedRow{{PKey: pk, OldRow: stored, UpdatedValues: sqltypes.Row{"ints": int64(2)}}}, tx); err != nil {
				t.Fatal(err)
			}
			if tx.closes != 1 {
				t.Fatal("read helpers closed borrowed transaction")
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			tx.Close()
			if len(published) != 1 || !slices.Equal(published[0].RowPKs, []uint64{pk}) {
				t.Fatalf("incorrect integer primary key: %v", published)
			}
		})
	}
}

func TestAutomationMissingChunkIsNotNull(t *testing.T) {
	table, tx := newAutomationTestTable(t), newAutomationWriteTx()
	const pk = 1
	val, _, err := table.marshalRow(sqltypes.Row{"text": strings.Repeat("missing", ChunkThreshold), "ints": int64(7)}, pk)
	if err != nil {
		t.Fatal(err)
	}
	var batches []AutomationBatch
	observer := &AutomationRowObserver{
		RefColumns: func(string) []string { return []string{"text", "ints"} },
		Match: func(_ string, row sqltypes.SQLRow) []string {
			if _, err := row.GetColumns([]string{"text"}); err == nil {
				t.Error("missing chunk was treated as a value")
			}
			values, err := row.GetColumns([]string{"ints"})
			if err != nil || !slices.Equal(values, []any{int64(7)}) {
				t.Fatalf("unrelated rule could not read value: %v, %v", values, err)
			}
			return []string{"independent-rule"}
		},
		OnCommit: func(got []AutomationBatch) { batches = got },
	}
	table.observeAutomationRow(tx, observer, "update", pk, val, nil, nil)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx.Close()
	if len(batches) != 1 || batches[0].RuleID != "independent-rule" {
		t.Fatalf("batches = %v", batches)
	}
}

func TestAutomationDoesNotRegisterIncompleteRow(t *testing.T) {
	table, tx := newAutomationTestTable(t), newAutomationWriteTx()
	var batches []AutomationBatch
	observer := &AutomationRowObserver{
		RefColumns: func(string) []string { return nil },
		Match:      func(string, sqltypes.SQLRow) []string { return []string{"rule"} },
		OnCommit:   func(got []AutomationBatch) { batches = got },
	}
	if _, err := table.insertObservedRow(1, sqltypes.Row{"uniq": "duplicate"}, tx, observer); err != nil {
		t.Fatal(err)
	}
	if _, err := table.insertObservedRow(2, sqltypes.Row{"uniq": "duplicate"}, tx, observer); !errors.Is(err, ErrIndexEntryDuplicated) {
		t.Fatalf("insert error = %v, want duplicate index entry", err)
	}
	if _, found, _ := tx.Get(makeRowKey(table.Id, 2)); !found {
		t.Fatal("test did not reach index failure after writing the row key")
	}
	if err := tx.Commit(); !errors.Is(err, ErrIndexEntryDuplicated) {
		t.Fatalf("commit = %v, want abort error", err)
	}
	tx.Close()
	if len(batches) != 0 {
		t.Fatalf("incomplete write reached the publisher: %v", batches)
	}
	for _, pk := range []uint64{1, 2} {
		if _, found := tx.confirmed[string(makeRowKey(table.Id, pk))]; found {
			t.Fatalf("confirmed data contains staged row %d", pk)
		}
	}
}

func TestAutomationReplaceRelocatesAfterSplit(t *testing.T) {
	const firstPK = uint64(1<<53 + 1)
	const secondPK = firstPK + 1
	const newPK = secondPK + 1
	before := strings.Repeat("A", ChunkThreshold+1)
	after := strings.Repeat("B", ChunkThreshold+1)
	for _, tc := range []struct {
		name          string
		before, after bool
		oversize      bool
		rotationFails bool
	}{
		{name: "target replaced", before: true, after: true},
		{name: "target disappeared", before: true},
		{name: "target appeared", after: true},
		{name: "new target exceeds budget", after: true, oversize: true},
		{name: "new physical segment fails to open", rotationFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table, tx := newAutomationTestTable(t), newAutomationWriteTx()
			var batches []AutomationBatch
			observer := &AutomationRowObserver{
				RefColumns: func(string) []string { return []string{"text"} },
				Match: func(_ string, row sqltypes.SQLRow) []string {
					values, err := row.GetColumns([]string{"text"})
					if err != nil || (tc.after && uint64(row.PrimaryKey()) == newPK && values[0] != after) {
						t.Fatalf("wrong observed text: %v, %v", values, err)
					}
					return []string{"rule"}
				},
				OnCommit: func(got []AutomationBatch) { batches = append(batches, got...) },
			}
			if _, err := table.insertObservedRow(1, sqltypes.Row{"uniq": "prior"}, tx, observer); err != nil {
				t.Fatal(err)
			}
			if tc.before {
				if _, err := table.insertRow(firstPK, sqltypes.Row{"uniq": "id", "text": before}, tx); err != nil {
					t.Fatal(err)
				}
			}
			rotationErr := errors.New("new physical segment unavailable")
			tx.split = func() error {
				if len(batches) != 1 || !slices.Equal(batches[0].RowPKs, []uint64{1}) {
					t.Fatalf("first segment not transferred before rotation: %v", batches)
				}
				if tc.rotationFails {
					return rotationErr
				}
				other := newAutomationWriteTx()
				other.confirmed = maps.Clone(tx.confirmed)
				if tc.before {
					if _, err := table.deleteRow(firstPK, other); err != nil {
						t.Fatal(err)
					}
				}
				if tc.after {
					if _, err := table.insertRow(secondPK, sqltypes.Row{"uniq": "id", "text": after}, other); err != nil {
						t.Fatal(err)
					}
				}
				if err := other.Commit(); err != nil {
					t.Fatal(err)
				}
				tx.confirmed = other.confirmed
				if tc.oversize {
					tx.budget = tx.prepareSizes[0] + 1
				}
				return nil
			}
			old, _, err := table.replaceRow(newPK, sqltypes.Row{"uniq": "id", "ints": int64(5)}, tx, observer)
			if tc.rotationFails {
				tx.Close()
				if !errors.Is(err, rotationErr) || len(batches) != 1 || len(tx.prepareSizes) != 1 {
					t.Fatalf("opening the next segment: %v, batches %v, prepare sizes %v", err, batches, tx.prepareSizes)
				}
				return
			}
			if !slices.Equal(tx.prepareAllowSplit, []bool{true, false}) {
				t.Fatalf("split attempts = %v", tx.prepareAllowSplit)
			}
			if tc.oversize {
				if err == nil || len(tx.pending) != 0 || len(batches) != 1 {
					t.Fatalf("oversized row was registered: %v %d %v", err, len(tx.pending), batches)
				}
				tx.Close()
				return
			}
			if err != nil || (old != nil) != tc.after {
				t.Fatalf("replace result: %v, %v", old, err)
			}
			if tc.after {
				if uint64(old.PrimaryKey()) != secondPK {
					t.Fatalf("replaced stale primary key: %v", old.PrimaryKey())
				}
				keys, err := tx.GetPrefixValues([][]byte{makeChunkPrefixKey(table.Id, "text", secondPK), makeChunkPrefixKey(table.Id, "text", newPK)})
				if err != nil || len(keys[0]) != 0 || len(keys[1]) == 0 {
					t.Fatalf("chunks were not migrated: lengths %v; error %v", len(keys), err)
				}
				var got []uint64
				it := table.Indexes["text"].Scan([]any{after}, false, tx)
				for item := range it.Range() {
					got = append(got, item.Key)
				}
				if it.Error() != nil || !slices.Equal(got, []uint64{newPK}) {
					t.Fatalf("secondary index keys: %v, %v", got, it.Error())
				}
				if _, found, _ := tx.Get(makeRowKey(table.Id, secondPK)); found {
					t.Fatal("old row key not removed")
				}
			}
			item, err := table.Indexes["uniq"].ScanUniqueKey([]any{"id"}, tx)
			if err != nil || item == nil || item.Key != newPK {
				t.Fatalf("unique index: %v %v", item, err)
			}
			if len(batches) != 1 {
				t.Fatal("second segment published before close")
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			tx.Close()
			wantEvent := "insert"
			if tc.after {
				wantEvent = "update"
			}
			if len(batches) != 2 || batches[1].Event != wantEvent || !slices.Equal(batches[1].RowPKs, []uint64{newPK}) {
				t.Fatalf("wrong confirmed batches: %+v", batches)
			}
		})
	}
}

func TestAutomationRuleKeyEncoding(t *testing.T) {
	prefix, err := automationRuleTablePrefix("0001")
	require.NoError(t, err)
	require.Equal(t, []byte{0x0a, 0x00, 0x04, '0', '0', '0', '1'}, prefix)
	other, err := automationRuleTablePrefix("0001x")
	require.NoError(t, err)
	require.False(t, bytes.HasPrefix(other, prefix))
	multibyte, err := automationRuleTablePrefix("表1")
	require.NoError(t, err)
	require.Equal(t, []byte("\x0a\x00\x04表1"), multibyte)

	id, err := parseAutomationRuleID("b6e82a1c-fc36-4d7f-b724-f55150221f0e")
	require.NoError(t, err)
	key := append(prefix, id[:]...)
	require.Equal(t, []byte{0xb6, 0xe8, 0x2a, 0x1c, 0xfc, 0x36, 0x4d, 0x7f, 0xb7, 0x24, 0xf5, 0x51, 0x50, 0x22, 0x1f, 0x0e}, key[len(prefix):])
	for _, invalid := range []string{"", "b6e82a1cfc364d7fb724f55150221f0e", strings.ToUpper(id.String())} {
		require.ErrorIs(t, ValidateAutomationRuleID(invalid), ErrInvalidAutomationRuleID)
	}
	maxTableIDLength := 10000 - len(option.Storage.KeyPrefix) - 5 - 3 - 16
	require.NoError(t, ValidateAutomationRuleTableID(strings.Repeat("x", maxTableIDLength)))
	for _, invalid := range []string{"", strings.Repeat("x", maxTableIDLength+1), strings.Repeat("x", 1<<16)} {
		require.ErrorIs(t, ValidateAutomationRuleTableID(invalid), ErrInvalidAutomationTableID)
	}
}

func TestAutomationRuleValueEncoding(t *testing.T) {
	id, err := parseAutomationRuleID("b6e82a1c-fc36-4d7f-b724-f55150221f0e")
	require.NoError(t, err)
	definition := AutomationRuleDefinition{
		Name: "notification", Enabled: false, Events: []string{"insert", "update"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	value, err := json.Marshal(definition)
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"notification","enabled":false,"events":["insert","update"],"filter_conjunction":"and","filters":[]}`, string(value))
	rule, err := decodeAutomationRule("0001", id[:], value)
	require.NoError(t, err)
	require.Equal(t, AutomationRule{TableID: "0001", RuleID: id.String(), AutomationRuleDefinition: definition}, rule)

	definition.Filters = []AutomationFilter{{ColumnKey: "num0", FilterPredicate: "equal", FilterTerm: json.RawMessage(`"9007199254740993"`)}}
	value, err = json.Marshal(definition)
	require.NoError(t, err)
	rule, err = decodeAutomationRule("0001", id[:], value)
	require.NoError(t, err)
	require.Equal(t, definition, rule.AutomationRuleDefinition)

	_, err = decodeAutomationRule("0001", id[:15], value)
	require.Error(t, err)
}

func TestAutomationRuleValueLimit(t *testing.T) {
	const valueLimit = 100_000
	definition := AutomationRuleDefinition{
		Name: "a", Enabled: true, Events: []string{"insert"},
		FilterConjunction: "and", Filters: []AutomationFilter{},
	}
	encode := func(t *testing.T, definition AutomationRuleDefinition) []byte {
		t.Helper()
		encoded, err := json.Marshal(definition)
		require.NoError(t, err)
		return encoded
	}
	definition.Name += strings.Repeat("a", valueLimit-1-len(encode(t, definition)))
	encoded := encode(t, definition)
	require.Len(t, encoded, valueLimit-1)
	require.NoError(t, checkAutomationRuleValueLimit(encoded, definition.Enabled))

	definition.Enabled = false
	encoded = encode(t, definition)
	require.Len(t, encoded, valueLimit)
	require.NoError(t, checkAutomationRuleValueLimit(encoded, definition.Enabled))

	definition.Name += "a"
	for _, tc := range []struct {
		name    string
		enabled bool
		size    int
	}{
		{name: "enabled_at_limit", enabled: true, size: valueLimit},
		{name: "disabled_over_limit", enabled: false, size: valueLimit + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oversized := definition
			oversized.Enabled = tc.enabled
			require.Len(t, encode(t, oversized), tc.size)

			// Both writes must reject the rule before reaching the nil KV handle.
			base := &Base{}
			table := &Table{Id: "0001"}
			_, err := base.CreateAutomationRule(table, oversized)
			require.ErrorIs(t, err, ErrAutomationRuleValueLimit)
			_, err = base.UpdateAutomationRule(table, "b6e82a1c-fc36-4d7f-b724-f55150221f0e", oversized, func(AutomationRuleDefinition) (bool, error) {
				return false, errors.New("unexpected current rule validation")
			})
			require.ErrorIs(t, err, ErrAutomationRuleValueLimit)
		})
	}
	require.EqualError(t, ErrAutomationRuleValueLimit, "automation rule exceeds the 100000 byte value limit")
}
