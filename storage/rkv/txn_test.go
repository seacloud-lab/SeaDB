package rkv

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/seafileltd/dtable-db/storage/db"

	"github.com/dgraph-io/badger/v3"
	"github.com/seafileltd/dtable-db/storage/kvstore"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func prepareDatabase(dir string) (string, error) {
	kvstore.Init(dir)
	baseID := uuid.New().String()
	store, err := kvstore.GetKvStore(baseID, true, kvstore.RaftBadgerOption)
	if err != nil {
		err := fmt.Errorf("failed to get kvstore: %v", err)
		return "", err
	}
	store.Close(true)

	return baseID, nil
}

func runTxnTest(t *testing.T, test func(t *testing.T, orc *DB)) {

	dir := t.TempDir()
	defer func() {
		os.RemoveAll(dir)
	}()

	baseID, err := prepareDatabase(dir)
	if err != nil {
		t.Fatalf("failed to prapare database:%v", err)
		return
	}

	setNextTs(1)

	orc, _ := NewDB(baseID)

	test(t, orc)

	orc.Close(true)
}

func TestTxnSimple(t *testing.T) {
	runTxnTest(t, func(t *testing.T, orc *DB) {
		txn, err := orc.NewTransaction(false)
		require.NoError(t, err)

		for i := 0; i < 10; i++ {
			k := []byte(fmt.Sprintf("key=%d", i))
			v := []byte(fmt.Sprintf("val=%d", i))
			require.NoError(t, txn.Set(k, v))
		}

		item, err := txn.Get([]byte("key=8"))
		require.NoError(t, err)

		val, err := item.ValueCopy(nil)
		require.NoError(t, err)

		require.Equal(t, []byte("val=8"), val)

		require.NoError(t, txn.Commit())
	})
}

func TestTxnReadAfterWrite(t *testing.T) {
	test := func(t *testing.T, orc *DB) {
		var wg sync.WaitGroup
		N := 100
		wg.Add(N)
		for i := 0; i < N; i++ {
			go func(i int) {
				defer wg.Done()
				key := []byte(fmt.Sprintf("key%d", i))

				err := txnUpdate(orc, func(txn db.Txn) {
					txn.Set(key, key)
				})
				require.NoError(t, err)

				err = txnView(orc, func(tx db.Txn) {
					item, err := tx.Get(key)
					require.NoError(t, err)
					val, err := item.ValueCopy(nil)
					require.NoError(t, err)
					require.Equal(t, val, key)
				})
				require.NoError(t, err)
			}(i)
		}
		wg.Wait()
	}

	runTxnTest(t, func(t *testing.T, orc *DB) {
		test(t, orc)
	})
}

func txnUpdate(orc *DB, fn func(txn db.Txn)) error {
	txn, err := orc.NewTransaction(false)
	if err != nil {
		return err
	}
	defer txn.Discard()

	fn(txn)

	return txn.Commit()
}

func txnView(orc *DB, fn func(txn db.Txn)) error {
	txn, err := orc.NewTransaction(true)
	if err != nil {
		return err
	}
	defer txn.Discard()

	fn(txn)

	return txn.Commit()
}

// a3, a2, b4 (del), b3, c2, c1
// Read at ts=4 -> a3, c2
// Read at ts=4(uncommitted) -> a3, b4
// Read at ts=3 -> a3, b3, c2
// Read at ts=2 -> a2, c2
// Read at ts=1 -> c1
func TestTxnIterationEdgeCase1(t *testing.T) {
	runTxnTest(t, func(t *testing.T, orc *DB) {
		ka := []byte("a")
		kb := []byte("b")
		kc := []byte("c")

		rev := badger.DefaultIteratorOptions
		rev.Reverse = true

		checkIterator := func(itr db.Iterator, expected []string) {
			defer itr.Close()
			var i int
			for itr.Rewind(); itr.Valid(); itr.Next() {
				item := itr.Item()
				val, err := item.ValueCopy(nil)
				require.NoError(t, err)
				// require.Equal(t, expected[i], string(val), "readts=%d", itr.readTs)
				require.Equal(t, expected[i], string(val))
				i++
			}
			require.Equal(t, len(expected), i)
		}

		// c1
		txn, err := orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(kc, []byte("c1")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(2), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr := txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"c1"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c1"})
		txn.Discard()

		// a2, c2
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(ka, []byte("a2")))
		require.NoError(t, txn.Set(kc, []byte("c2")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(3), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a2", "c2"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c2", "a2"})
		txn.Discard()

		// b3
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(ka, []byte("a3")))
		require.NoError(t, txn.Set(kb, []byte("b3")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(4), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a3", "b3", "c2"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c2", "b3", "a3"})
		txn.Discard()

		// b4, c4(del) (uncommitted)
		txn4, err := orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn4.Set(kb, []byte("b4")))
		require.NoError(t, txn4.Delete(kc))
		require.Equal(t, uint64(4), orc.nextTs)

		// b4 (del)
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		txn.Delete(kb)
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(5), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		defer txn.Discard()
		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		itr5 := txn4.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a3", "c2"})
		checkIterator(itr5, []string{"a3", "b4"})

		itr = txn.NewIterator(rev)
		itr5 = txn4.NewIterator(rev)
		checkIterator(itr, []string{"c2", "a3"})
		checkIterator(itr5, []string{"b4", "a3"})

	})
}

// a2, a3, b4 (del), b3, c2, c1
// Read at ts=4 -> a3, c2
// Read at ts=3 -> a3, b3, c2
// Read at ts=2 -> a2, c2
// Read at ts=1 -> c1
func TestTxnIterationEdgeCase2(t *testing.T) {
	runTxnTest(t, func(t *testing.T, orc *DB) {
		ka := []byte("a")
		kb := []byte("aa")
		kc := []byte("aaa")

		rev := badger.DefaultIteratorOptions
		rev.Reverse = true

		checkIterator := func(itr db.Iterator, expected []string) {
			defer itr.Close()
			var i int
			for itr.Rewind(); itr.Valid(); itr.Next() {
				item := itr.Item()
				val, err := item.ValueCopy(nil)
				require.NoError(t, err)
				require.Equal(t, expected[i], string(val))
				i++
			}
			require.Equal(t, len(expected), i)
		}

		// c1
		txn, err := orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(kc, []byte("c1")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(2), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr := txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"c1"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c1"})
		txn.Discard()

		// a2, c2
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(ka, []byte("a2")))
		require.NoError(t, txn.Set(kc, []byte("c2")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(3), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a2", "c2"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c2", "a2"})
		txn.Discard()

		// b3
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(ka, []byte("a3")))
		require.NoError(t, txn.Set(kb, []byte("b3")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(4), orc.nextTs)

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a3", "b3", "c2"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c2", "b3", "a3"})
		txn.Discard()

		// b4 (del)
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		txn.Delete(kb)
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(5), orc.nextTs)

		txn, err = orc.NewTransaction(true)
		require.NoError(t, err)
		defer txn.Discard()

		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		checkIterator(itr, []string{"a3", "c2"})
		itr = txn.NewIterator(rev)
		checkIterator(itr, []string{"c2", "a3"})

		itr = txn.NewIterator(badger.DefaultIteratorOptions)
		itr.Seek(ka)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), ka)
		itr.Seek(kc)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Close()

		itr = txn.NewIterator(rev)
		itr.Seek(ka)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), ka)
		itr.Seek(kc)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Close()
	})
}

func TestTxnIterationEdgeCase3(t *testing.T) {
	runTxnTest(t, func(t *testing.T, orc *DB) {
		kb := []byte("abc")
		kc := []byte("acd")
		kd := []byte("ade")

		// c1
		txn, err := orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(kc, []byte("c1")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(2), orc.nextTs)

		// b2
		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn.Set(kb, []byte("b2")))
		require.NoError(t, txn.Commit())
		require.Equal(t, uint64(3), orc.nextTs)

		txn2, err := orc.NewTransaction(false)
		require.NoError(t, err)
		require.NoError(t, txn2.Set(kd, []byte("d2")))
		require.NoError(t, txn2.Delete(kc))

		txn, err = orc.NewTransaction(false)
		require.NoError(t, err)
		defer txn.Discard()
		rev := badger.DefaultIteratorOptions
		rev.Reverse = true

		itr := txn.NewIterator(badger.DefaultIteratorOptions)
		itr.Seek([]byte("ab"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ac"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ac"))
		itr.Rewind()
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ac"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Close()

		//  Keys: "abc", "ade"
		// Read pending writes.
		itr = txn2.NewIterator(badger.DefaultIteratorOptions)
		itr.Seek([]byte("ab"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ac"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kd)
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ac"))
		itr.Rewind()
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ad"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kd)
		itr.Close()

		itr = txn.NewIterator(rev)
		itr.Seek([]byte("ac"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ad"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Seek([]byte("ac"))
		itr.Rewind()
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Seek([]byte("ad"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kc)
		itr.Close()

		//  Keys: "abc", "ade"
		itr = txn2.NewIterator(rev)
		itr.Seek([]byte("ad"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Seek([]byte("ae"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kd)
		itr.Seek(nil)
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kd)
		itr.Seek([]byte("ab"))
		itr.Rewind()
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kd)
		itr.Seek([]byte("ac"))
		require.True(t, itr.Valid())
		require.Equal(t, itr.Item().Key(), kb)
		itr.Close()
	})
}
