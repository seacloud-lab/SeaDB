package db

import (
	"fmt"
	"io"

	"github.com/dgraph-io/badger/v3"
)

type DB interface {
	NewTransaction(readOnly bool) (Txn, error)
	Close()
	MaxVersion() (uint64, error)
	Backup(w io.Writer, since uint64) (uint64, error)

	AcquireSequence([]byte) (Sequence, error)
}

type Sequence interface {
	Release()
	Next() (uint64, error)
}

type Txn interface {
	Get(key []byte) (Item, error)

	Set(key, value []byte) error

	Delete(key []byte) error

	Commit() error

	Discard()

	NewIterator(opt badger.IteratorOptions) Iterator
}

type Iterator interface {
	Item() Item

	Valid() bool

	ValidForPrefix(prefix []byte) bool

	Close()

	Next()

	Seek(key []byte)
}

type Item interface {
	Key() []byte

	KeyCopy(dst []byte) []byte

	ValueCopy([]byte) ([]byte, error)
}

// A ReadTxn is just an alias for a Txn created with readOnly parameter.
type ReadTxn = Txn

// entry records a write operation on WriteTxn
type entry struct {
	// del tells if the operation is Delete()
	del bool

	key []byte

	val []byte
}

func NewWriteTx(db DB, tx Txn) *WriteTx {
	return &WriteTx{
		db:  db,
		txn: tx,
	}
}

type WriteTxn = *WriteTx

// WriteTx is a wrapper around write transaction which handles oversized commits transparently.
type WriteTx struct {
	db DB

	txn Txn

	// uncommitted records all write operations that have been applied on txn
	// but not been committed by txn.
	uncommitted []entry

	// savePoint marks an offset within the uncommitted slice. The entries
	// before this offset are the operations for updating a set of complete
	// data structures (such as all data related to a row, including indexes,
	// links) provided by the user of this transaction. Such data structures
	// have to be committed in an atomic manner.
	// If an ErrTxnTooBig error is returned by underlying txn, we'll discard
	// the current transaction, replay the operations in uncommitted slice
	// until savePoint. This shouldn't cause another ErrTxnTooBig and we save
	// the data structures before savePoint atomically.
	// The entries after savePoint are partial changes for the next data
	// structure and will be committed in the next commit operation.
	SavePoint int

	// deleteCount records the number of delete operations during transaction.
	deleteCount uint64
}

func (tx *WriteTx) Get(key []byte) (Item, error) {
	return tx.txn.Get(key)
}

func (tx *WriteTx) Set(key, val []byte) error {
	tx.uncommitted = append(tx.uncommitted, entry{key: key, val: val})
	err := tx.txn.Set(key, val)
	if err == badger.ErrTxnTooBig {
		return tx.handleOversizedTxn()
	}
	return err
}

func (tx *WriteTx) Delete(key []byte) error {
	tx.uncommitted = append(tx.uncommitted, entry{del: true, key: key})
	tx.deleteCount++
	err := tx.txn.Delete(key)
	if err == badger.ErrTxnTooBig {
		return tx.handleOversizedTxn()
	}
	return err
}

func (tx *WriteTx) NewIterator(opt badger.IteratorOptions) Iterator {
	return tx.txn.NewIterator(opt)
}

// handleOversizedTxn is called after an ErrTxnTooBig error returned by a write
// operation. The ErrTxnTooBig error occurs when the uncommitted write
// operations can not fit into a single BadgerDB transaction. Thus we have to
// split it into two parts: commit the first half, then reapply the rest.
func (tx *WriteTx) handleOversizedTxn() error {
	savePoint := tx.SavePoint

	// No save point has been marked since last handleOversizedTxn(), it means
	// we're still in the updates of a single data structure. The current data
	// structure is so large that it cannot be committed in one transaction.
	// We'll commit as much as we can.
	if savePoint == 0 {
		savePoint = len(tx.uncommitted) - 1

		// In case of having only one operation in the uncommitted slice, and
		// causing the ErrTxnTooBig error. Though this hardly happens, we will
		// return an error.
		if savePoint == 0 {
			return fmt.Errorf("an operation is too large to commit")
		}
	}

	// We reapply and commit operations before the nextCommitOffset.
	var err error
	tx.txn.Discard()
	tx.txn, err = tx.db.NewTransaction(false)
	if err != nil {
		return err
	}

	for _, entry := range tx.uncommitted[:savePoint] {
		if entry.del {
			err = tx.txn.Delete(entry.key)
		} else {
			err = tx.txn.Set(entry.key, entry.val)
		}
		if err != nil {
			return fmt.Errorf("failed to apply operations: %w", err)
		}
	}
	err = tx.txn.Commit()
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}
	tx.uncommitted = tx.uncommitted[savePoint:]
	tx.SavePoint = 0

	// We reapply the rest operations.
	tx.txn, err = tx.db.NewTransaction(false)
	if err != nil {
		return err
	}
	for _, entry := range tx.uncommitted {
		if entry.del {
			err = tx.txn.Delete(entry.key)
		} else {
			err = tx.txn.Set(entry.key, entry.val)
		}
		if err != nil {
			return fmt.Errorf("failed to apply operations: %w", err)
		}
	}

	return nil
}

// MarkSavepoint marks a savepoint on the WriteTx. When write operations can
// not fit into a single BadgerDB transaction, operations before the latest
// savepoint will be committed first and all savepoints will be discarded. If
// no savepoint has been marked, all operations except the last will be
// committed.
func (tx *WriteTx) MarkSavepoint() error {
	tx.SavePoint = len(tx.uncommitted)

	// We commit the BadgerDB transaction if there are more than 500 operations
	// before the save point. That we may avoid too much ErrTxnTooBig errors
	// which causes discarding of the BadgerDB transaction.
	if tx.SavePoint > 500 {
		err := tx.txn.Commit()
		if err != nil {
			return fmt.Errorf("failed to commit: %w", err)
		}
		tx.txn, err = tx.db.NewTransaction(false)
		if err != nil {
			return err
		}
		tx.uncommitted = tx.uncommitted[:0]
		tx.SavePoint = 0
	}

	return nil
}

func (tx *WriteTx) Commit() error {
	err := tx.txn.Commit()
	tx.Discard()
	return err
}

func (tx *WriteTx) Discard() {
	tx.txn.Discard()
	tx.uncommitted = nil
	tx.SavePoint = 0
}
