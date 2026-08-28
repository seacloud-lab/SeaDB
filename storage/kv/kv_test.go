package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
)

func TestKV(t *testing.T) {
	for _, backend := range []string{"fdb", "pebble"} {
		withBackend(t, backend)
	}
}

func withBackend(t *testing.T, backend string) {
	option.Storage.Backend = backend
	option.Storage.DataDir = t.TempDir()

	err := Init()
	if err != nil {
		t.Fatalf("kv.Init failed for backend %s: %v", backend, err)
	}
	defer Shutdown()

	t.Run(backend, func(t *testing.T) {
		t.Run("CreateOpenListDrop", testKVCreateOpenListDrop)
		t.Run("BaseCRUD", testKVBaseCRUD)
		t.Run("Txn", testKVTxn)
		t.Run("WTX", testKVWTX)
		t.Run("Batch", testBatch)
		t.Run("Sequence", testSequence)
		t.Run("BackupRestore", testKVBackupRestore)
	})
}

func testKVCreateOpenListDrop(t *testing.T) {
	baseID := uuid.NewString()

	base, err := Create(baseID, nil)
	if err != nil {
		t.Fatalf("create base failed: %v", err)
	}
	base.Close()
	defer closeAndDropBase(t, baseID, nil)

	opened, err := Open(baseID)
	if err != nil {
		t.Fatalf("open existing base failed: %v", err)
	}
	opened.Close()

	bases, err := List()
	if err != nil {
		t.Fatalf("list bases failed: %v", err)
	}
	if !slices.Contains(bases, baseID) {
		t.Fatalf("list bases does not contain %s", baseID)
	}

	if err := Drop(baseID); err != nil {
		t.Fatalf("drop base failed: %v", err)
	}

	_, err = Open(baseID)
	if !errors.Is(err, ErrBaseNotFound) {
		t.Fatalf("open after drop should return ErrBaseNotFound, got: %v", err)
	}
}

func testKVBaseCRUD(t *testing.T) {
	baseID, base := createTestBase(t)
	defer closeAndDropBase(t, baseID, base)

	val, found, err := base.Get([]byte("k/missing"))
	if err != nil {
		t.Fatalf("get missing key failed: %v", err)
	}
	if found || val != nil {
		t.Fatalf("missing key should return found=false and nil value")
	}

	err = base.Set([]byte("k/1"), []byte("v1"))
	if err != nil {
		t.Fatalf("set failed: %v", err)
	}

	val, found, err = base.Get([]byte("k/1"))
	if err != nil {
		t.Fatalf("get existing key failed: %v", err)
	}
	if !found || !bytes.Equal(val, []byte("v1")) {
		t.Fatalf("unexpected get value, found=%v value=%#v", found, string(val))
	}

	if err := base.Add([]byte("n/1"), 2); err != nil {
		t.Fatalf("add initialize failed: %v", err)
	}
	if err := base.Add([]byte("n/1"), 3); err != nil {
		t.Fatalf("add increment failed: %v", err)
	}
	nval, found, err := base.Get([]byte("n/1"))
	if err != nil {
		t.Fatalf("get add value failed: %v", err)
	}
	if !found {
		t.Fatalf("add value not found")
	}
	if len(nval) != 8 {
		t.Fatalf("add value malformed")
	}
	got := binary.LittleEndian.Uint64(nval)
	if got != 5 {
		t.Fatalf("unexpected add value: got=%d want=5", got)
	}

	size, err := base.Size()
	if err != nil {
		t.Fatalf("size failed: %v", err)
	}
	if size < 0 {
		t.Fatalf("size should not be negative: %d", size)
	}

	if err := base.Delete([]byte("k/1")); err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	val, found, err = base.Get([]byte("k/1"))
	if err != nil {
		t.Fatalf("get after delete failed: %v", err)
	}
	if found || val != nil {
		t.Fatalf("deleted key should return found=false and nil value")
	}
}

func testKVTxn(t *testing.T) {
	baseID, base := createTestBase(t)
	defer closeAndDropBase(t, baseID, base)

	mustSet(t, base, "p/a", "va")
	mustSet(t, base, "p/b", "vb")
	mustSet(t, base, "q/a", "qa")

	rtx, err := base.NewRTX()
	if err != nil {
		t.Fatalf("new rtx failed: %v", err)
	}
	defer rtx.Close()

	vals, err := rtx.GetValues([][]byte{[]byte("p/a"), []byte("missing")})
	if err != nil {
		t.Fatalf("get values failed: %v", err)
	}
	if len(vals) != 2 || !bytes.Equal(vals[0], []byte("va")) || vals[1] != nil {
		t.Fatalf("unexpected get values result: %#v", vals)
	}

	prefixVals, err := rtx.GetPrefixValues([][]byte{[]byte("p/"), []byte("missing/")})
	if err != nil {
		t.Fatalf("get prefix values failed: %v", err)
	}
	if len(prefixVals) != 2 {
		t.Fatalf("unexpected prefix values length: %d", len(prefixVals))
	}
	if len(prefixVals[0]) != 2 || !bytes.Equal(prefixVals[0][0], []byte("va")) || !bytes.Equal(prefixVals[0][1], []byte("vb")) {
		t.Fatalf("unexpected values for prefix p/: %#v", prefixVals[0])
	}
	if len(prefixVals[1]) != 0 {
		t.Fatalf("missing prefix should return empty result")
	}

	keys, err := collectScanKeys(rtx, []byte("p/"), nil, false)
	if err != nil {
		t.Fatalf("scan forward failed: %v", err)
	}
	if !slices.Equal(keys, []string{"p/a", "p/b"}) {
		t.Fatalf("unexpected forward scan keys: %#v", keys)
	}

	keys, err = collectScanKeys(rtx, []byte("p/"), []byte("p/b"), true)
	if err != nil {
		t.Fatalf("scan reverse failed: %v", err)
	}
	if !slices.Equal(keys, []string{"p/b", "p/a"}) {
		t.Fatalf("unexpected reverse scan keys: %#v", keys)
	}
}

func testKVWTX(t *testing.T) {
	baseID, base := createTestBase(t)
	defer closeAndDropBase(t, baseID, base)

	wtx, err := base.NewWTX()
	if err != nil {
		t.Fatalf("new wtx failed: %v", err)
	}
	wtx.Set([]byte("w/a"), []byte("1"))
	wtx.Set([]byte("w/b"), []byte("2"))

	unique, found, err := wtx.ScanUniqueKey([]byte("w/"))
	if err != nil {
		t.Fatalf("scan unique key failed: %v", err)
	}
	if !found || (string(unique) != "w/a" && string(unique) != "w/b") {
		t.Fatalf("unexpected unique key result: found=%v key=%q", found, string(unique))
	}

	wtx.Delete([]byte("w/a"))
	wtx.DeletePrefix([]byte("w/b"))
	if err := wtx.CommitIfNeeded(1); err != nil {
		t.Fatalf("commit if needed failed: %v", err)
	}
	if err := wtx.Commit(); err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	wtx.Close()

	_, found, err = base.Get([]byte("w/a"))
	if err != nil {
		t.Fatalf("get w/a failed: %v", err)
	}
	if found {
		t.Fatalf("w/a should be deleted")
	}

	_, found, err = base.Get([]byte("w/b"))
	if err != nil {
		t.Fatalf("get w/b failed: %v", err)
	}
	if found {
		t.Fatalf("w/b should be deleted by prefix")
	}
}

func testBatch(t *testing.T) {
	baseID, base := createTestBase(t)
	defer closeAndDropBase(t, baseID, base)

	batch := base.NewBatch()
	batch.Set([]byte("b/1"), []byte("v1"))
	batch.Set([]byte("b/2"), []byte("v2"))
	batch.Delete([]byte("b/1"))
	if err := batch.Error(); err != nil {
		t.Fatalf("batch should not have error: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("batch commit failed: %v", err)
	}
	batch.Close()

	_, found, err := base.Get([]byte("b/1"))
	if err != nil {
		t.Fatalf("get b/1 failed: %v", err)
	}
	if found {
		t.Fatalf("b/1 should be deleted")
	}

	val, found, err := base.Get([]byte("b/2"))
	if err != nil {
		t.Fatalf("get b/2 failed: %v", err)
	}
	if !found || !bytes.Equal(val, []byte("v2")) {
		t.Fatalf("unexpected b/2 value: found=%v val=%q", found, string(val))
	}

	batch = base.NewBatch()
	for i := range 10000 {
		batch.Set(fmt.Appendf(nil, "b/%v", i), fmt.Appendf(nil, "%v", i))
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("batch commit failed: %v", err)
	}
	batch.Close()

	val, found, err = base.Get([]byte("b/9999"))
	if err != nil {
		t.Fatalf("get b/9999 failed: %v", err)
	}
	if !found || !bytes.Equal(val, []byte("9999")) {
		t.Fatalf("unexpected b/9999 value: found=%v val=%q", found, string(val))
	}
}

func testSequence(t *testing.T) {
	baseID, base := createTestBase(t)
	defer closeAndDropBase(t, baseID, base)

	seq, err := base.NewSequence([]byte("seq/main"))
	if err != nil {
		t.Fatalf("new sequence failed: %v", err)
	}
	n1, err := seq.Next()
	if err != nil {
		t.Fatalf("sequence next #1 failed: %v", err)
	}
	n2, err := seq.Next()
	if err != nil {
		t.Fatalf("sequence next #2 failed: %v", err)
	}
	if n2 != n1+1 {
		t.Fatalf("sequence should be monotonic: n1=%d n2=%d", n1, n2)
	}

	base2, err := Open(baseID)
	if err != nil {
		t.Fatalf("reopen base failed: %v", err)
	}
	defer closeAndDropBase(t, baseID, base2)

	seq, err = base2.NewSequence([]byte("seq/main"))
	if err != nil {
		t.Fatalf("reopen sequence failed: %v", err)
	}
	n3, err := seq.Next()
	if err != nil {
		t.Fatalf("sequence next #3 failed: %v", err)
	}
	if n3 != n2+1 {
		t.Fatalf("sequence should continue after reopen: n2=%d n3=%d", n2, n3)
	}
}

func testKVBackupRestore(t *testing.T) {
	sourceID, source := createTestBase(t)
	defer closeAndDropBase(t, sourceID, source)

	mustSet(t, source, "bk/1", "v1")
	mustSet(t, source, "bk/2", "v2")

	var buf bytes.Buffer
	if err := source.Backup(&buf); err != nil {
		t.Fatalf("backup failed: %v", err)
	}

	targetID := uuid.NewString()
	defer closeAndDropBase(t, targetID, nil)

	if err := Restore(targetID, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("restore failed: %v", err)
	}

	target, err := Open(targetID)
	if err != nil {
		t.Fatalf("open restored base failed: %v", err)
	}
	defer target.Close()

	mustGet(t, target, "bk/1", "v1")
	mustGet(t, target, "bk/2", "v2")
}

func createTestBase(t *testing.T) (string, *KVBase) {
	t.Helper()
	baseID := uuid.NewString()
	base, err := Create(baseID, nil)
	if err != nil {
		t.Fatalf("create test base failed: %v", err)
	}
	return baseID, base
}

func closeAndDropBase(t *testing.T, baseID string, base *KVBase) {
	t.Helper()
	if base != nil {
		base.Close()
	}
	if err := Drop(baseID); err != nil {
		t.Fatalf("drop base %s failed: %v", baseID, err)
	}
}

func mustGet(t *testing.T, base *KVBase, key string, expect string) {
	t.Helper()
	val, found, err := base.Get([]byte(key))
	if err != nil {
		t.Fatalf("get %s failed: %v", key, err)
	}
	if !found || !bytes.Equal(val, []byte(expect)) {
		t.Fatalf("unexpected value for %s: found=%v val=%q", key, found, string(val))
	}
}

func mustSet(t *testing.T, base *KVBase, key string, val string) {
	t.Helper()
	if err := base.Set([]byte(key), []byte(val)); err != nil {
		t.Fatalf("set %s failed: %v", key, err)
	}
}

func collectScanKeys(txn Txn, prefix []byte, start []byte, reverse bool) ([]string, error) {
	keys := make([]string, 0)
	it := txn.Scan(prefix, start, reverse)
	for key := range it.Range() {
		keys = append(keys, string(key))
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return keys, nil
}
