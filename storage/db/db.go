package db

import (
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	"github.com/dgraph-io/badger/v3"
)

type DB interface {
	NewTransaction(readOnly bool) (Txn, error)
	Close(waitClose bool)
	MaxVersion() uint64
	Flatten() error
	RunVLogGC() error
	Backup(w io.Writer, since uint64) (uint64, error)
	NewStream() *badger.Stream
}

type Txn interface {
	Get(key []byte) (Item, error)

	Set(key, value []byte) error

	Delete(key []byte) error

	Commit() error

	Discard()

	NewIterator(opt badger.IteratorOptions) Iterator

	ReadTs() uint64
}

type Iterator interface {
	Item() Item

	Valid() bool

	ValidForPrefix(prefix []byte) bool

	Close()

	Next()

	Seek(key []byte)

	Rewind()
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

func (tx *WriteTx) ReadTs() uint64 {
	return tx.txn.ReadTs()
}

type Sequence struct {
	lock      sync.Mutex
	db        DB
	key       []byte
	next      uint64
	leased    uint64
	bandwidth uint64
}

// Next would return the next integer in the sequence, updating the lease by running a transaction
// if needed.
func (seq *Sequence) Next() (uint64, error) {
	seq.lock.Lock()
	defer seq.lock.Unlock()
	if seq.next >= seq.leased {
		if err := seq.updateLease(); err != nil {
			return 0, err
		}
	}
	val := seq.next
	seq.next++
	return val, nil
}

// Release the leased sequence to avoid wasted integers. This should be done right
// before closing the associated DB. However it is valid to use the sequence after
// it was released, causing a new lease with full bandwidth.
func (seq *Sequence) Release() error {
	seq.lock.Lock()
	defer seq.lock.Unlock()

	update := func(txn Txn) error {
		item, err := txn.Get(seq.key)
		if err != nil {
			return err
		}

		v, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		num := binary.BigEndian.Uint64(v)

		if num == seq.leased {
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], seq.next)
			return txn.Set(seq.key, buf[:])
		}
		return nil
	}

	txn, err := seq.db.NewTransaction(false)
	if err != nil {
		return err
	}
	defer txn.Discard()

	err = update(txn)
	if err != nil {
		return err
	}

	err = txn.Commit()
	if err != nil {
		return err
	}
	seq.leased = seq.next
	return nil
}

func (seq *Sequence) updateLease() error {
	update := func(txn Txn) error {
		item, err := txn.Get(seq.key)
		switch {
		case err == badger.ErrKeyNotFound:
			seq.next = 0
		case err != nil:
			return err
		default:
			var num uint64
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}

			num = binary.BigEndian.Uint64(v)
			seq.next = num
		}

		lease := seq.next + seq.bandwidth
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], lease)
		if err = txn.Set(seq.key, buf[:]); err != nil {
			return err
		}
		seq.leased = lease
		return nil
	}
	txn, err := seq.db.NewTransaction(false)
	if err != nil {
		return err
	}

	defer txn.Discard()
	err = update(txn)
	if err != nil {
		return err
	}
	return txn.Commit()
}

func GetSequence(db DB, key []byte, bandwidth uint64) (*Sequence, error) {
	switch {
	case len(key) == 0:
		return nil, badger.ErrEmptyKey
	case bandwidth == 0:
		return nil, badger.ErrZeroBandwidth
	}
	seq := &Sequence{
		db:        db,
		key:       key,
		next:      0,
		leased:    0,
		bandwidth: bandwidth,
	}
	err := seq.updateLease()
	return seq, err
}
