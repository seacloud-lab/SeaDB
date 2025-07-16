package rkv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/badger/v3/skl"
	"github.com/dgraph-io/badger/v3/y"
	pb "github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/seafileltd/dtable-db/storage/kvstore"
)

type ItemSrc int

const (
	ItemFromMutation ItemSrc = iota
	ItemFromDB
)

var (
	isTest     bool
	raftNextTs uint64

	ErrKeyExceedSize   = errors.New("key is too big")
	ErrValueExceedSize = errors.New("value is too big")
)

func setNextTs(nextTs uint64) {
	isTest = true
	raftNextTs = nextTs
}

// Txn represents a dtable-db transaction.
type Txn struct {
	startTs  uint64
	commitTs uint64
	size     int64
	count    int64

	storeTxn *badger.Txn

	// Back link to the DB
	db *DB

	// Key -> change to the value
	pendingMutations map[string]*pb.Mutation

	// Whether this is a read-only transaction.
	readOnly bool

	// Whether this is a discarded transaction.
	discarded bool
}

type dtableItem struct {
	key []byte
	val []byte
}

// Key returns the key.
func (item *dtableItem) Key() []byte {
	return item.key
}

// ValueCopy returns a copy of the value.
func (item *dtableItem) ValueCopy(dst []byte) ([]byte, error) {
	return y.SafeCopy(dst, item.val), nil
}

func (item *dtableItem) KeyCopy(dst []byte) []byte {
	return y.SafeCopy(dst, item.key)
}

// Get looks for key from pending mutations and badgerdb and returns corresponding Item.
func (txn *Txn) Get(key []byte) (db.Item, error) {
	if !txn.readOnly {
		if m, has := txn.pendingMutations[string(key)]; has && bytes.Equal(key, m.Key) {
			if m.MutateType == pb.Mutation_DEl {
				return nil, badger.ErrKeyNotFound
			}

			dItem := new(dtableItem)
			dItem.val = m.Value
			dItem.key = key
			return dItem, nil
		}
	}

	item, err := txn.storeTxn.Get(key)
	if err != nil {
		return nil, err
	}

	return item, nil
}

const maxKeySize = 65000

// Set adds a set mutation to pendingMutations.
func (txn *Txn) Set(key, value []byte) error {
	return txn.modify(pb.Mutation_SET, key, value)
}

// Delete adds a delete mutation to pendingMutations.
func (txn *Txn) Delete(key []byte) error {
	return txn.modify(pb.Mutation_DEl, key, nil)
}

func (txn *Txn) modify(mutateType pb.Mutation_MutateType, key, value []byte) error {
	switch {
	case txn.readOnly:
		return badger.ErrReadOnlyTxn
	case txn.discarded:
		return badger.ErrDiscardedTxn
	case len(key) == 0:
		return badger.ErrEmptyKey
	case len(key) > maxKeySize:
		return ErrKeyExceedSize
	case len(value) > kvstore.ValueLogFileSize:
		return ErrValueExceedSize
	}

	mutation := new(pb.Mutation)
	mutation.MutateType = mutateType
	mutation.Key = key
	mutation.Value = value

	if err := txn.checkSize(mutation); err != nil {
		return err
	}

	txn.pendingMutations[string(mutation.Key)] = mutation

	return nil
}

// Check if the size of key and value exceeds the maxBatchSize of badgerDB.
func (txn *Txn) checkSize(mutation *pb.Mutation) error {
	k := int64(len(mutation.Key))
	v := int64(len(mutation.Value))

	size := txn.size + 10
	count := txn.count + 1
	// If the size of the value does not exceed the ValueThreshold(1k in dtable-db), it will not be written to the vlog,
	// but will be written directly to the LSM.
	if v < kvstore.ValueThreshold {
		size += k + v + 2 // 2 for badgerDB metas
	} else {
		size += k + 12 + 2 // 12 for badgerDB ValuePointer, 2 for badgerDB metas.
	}

	maxBatchSize := int64((15 * kvstore.MemTableSize) / 100)
	maxBatchCount := maxBatchSize / int64(skl.MaxNodeSize)
	if count >= maxBatchCount || size >= maxBatchSize {
		return badger.ErrTxnTooBig
	}

	return nil
}

type Iterator struct {
	opt badger.IteratorOptions
	txn *Txn

	currItemSrc ItemSrc

	iter *badger.Iterator

	idx       int
	mutations []*pb.Mutation
}

// NewIterator returns a new iterator.
// If txn is not read-only, we should merge the results of badgerDB and pending mutations.
func (txn *Txn) NewIterator(opt badger.IteratorOptions) db.Iterator {
	if txn.discarded {
		return nil
	}

	iter := new(Iterator)
	iter.opt = opt
	iter.txn = txn
	iter.iter = txn.storeTxn.NewIterator(opt)

	if txn.readOnly || len(txn.pendingMutations) == 0 {
		return iter
	}

	mutations := make([]*pb.Mutation, 0, len(txn.pendingMutations))
	for _, mutation := range txn.pendingMutations {
		mutations = append(mutations, mutation)
	}

	sort.Slice(mutations, func(i, j int) bool {
		cmp := bytes.Compare(mutations[i].Key, mutations[j].Key)
		if !opt.Reverse {
			return cmp < 0
		}
		return cmp > 0
	})
	iter.mutations = mutations

	return iter
}

func (it *Iterator) Item() db.Item {
	if it.currItemSrc == ItemFromMutation {
		item := new(dtableItem)
		item.key = it.mutations[it.idx].Key
		item.val = it.mutations[it.idx].Value
		return item
	} else {
		item := it.iter.Item()
		return item
	}
}

func (it *Iterator) Valid() bool {
	return it.idx < len(it.mutations) || it.iter.Valid()
}

func (it *Iterator) ValidForPrefix(prefix []byte) bool {
	if !it.Valid() {
		return false
	}
	item := it.Item()
	return bytes.HasPrefix(item.Key(), prefix)
}

func (it *Iterator) Close() {
	it.iter.Close()
}

func (it *Iterator) Next() {
	if it.currItemSrc == ItemFromMutation {
		it.idx++
	} else {
		it.iter.Next()
	}

	it.findSmallestValidItem()
}

// findSmallestValidItem compares items obtained from the two sources to determine which source should be used to return items from the next Item() call.
// When the items from the two sources are the same, if the operation of mutation source is a delete operation, then skip this item,
// otherwise return the item from the mutation source, and skip the item in badgerDB.
func (it *Iterator) findSmallestValidItem() {
	for it.idx < len(it.mutations) && it.iter.Valid() {
		m := it.mutations[it.idx]
		kvItem := it.iter.Item()

		cmp := bytes.Compare(m.Key, kvItem.Key())
		if cmp == 0 {
			if m.MutateType == pb.Mutation_DEl {
				it.idx++
				it.iter.Next()
				continue
			} else {
				it.iter.Next()
				it.currItemSrc = ItemFromMutation
				return
			}
		} else if cmp < 0 {
			if !it.opt.Reverse {
				if m.MutateType == pb.Mutation_DEl {
					it.idx++
					continue
				}
				it.currItemSrc = ItemFromMutation
				return
			}
			it.currItemSrc = ItemFromDB
			return
		} else {
			if !it.opt.Reverse {
				it.currItemSrc = ItemFromDB
				return
			}
			if m.MutateType == pb.Mutation_DEl {
				it.idx++
				continue
			}
			it.currItemSrc = ItemFromMutation
			return
		}
	}

	if it.idx >= len(it.mutations) {
		it.currItemSrc = ItemFromDB
		return
	}

	for it.idx < len(it.mutations) {
		m := it.mutations[it.idx]
		if m.MutateType == pb.Mutation_DEl {
			it.idx++
			continue
		}
		break
	}

	it.currItemSrc = ItemFromMutation
}

func (it *Iterator) Seek(key []byte) {
	if len(it.mutations) == 0 {
		it.iter.Seek(key)
		if it.iter.Valid() {
			it.currItemSrc = ItemFromDB
			return
		}
		return
	}

	cmpKey := key
	if len(it.opt.Prefix) != 0 {
		cmpKey = append(it.opt.Prefix, cmpKey...)
	}

	if len(cmpKey) != 0 {
		it.idx = sort.Search(len(it.mutations), func(idx int) bool {
			cmp := bytes.Compare(it.mutations[idx].Key, cmpKey)
			if !it.opt.Reverse {
				return cmp >= 0
			}
			return cmp <= 0
		})
	}

	if it.idx >= len(it.mutations) {
		it.iter.Seek(key)
		if it.iter.Valid() {
			it.currItemSrc = ItemFromDB
		}
		return
	}

	it.iter.Seek(key)

	// prepare the first item.
	it.findSmallestValidItem()
}

func (it *Iterator) Rewind() {
	it.idx = 0
	it.Seek(nil)
}

// Commit serializes pendingMutations into protocol buffers format, and then proposes to raft node.
func (txn *Txn) Commit() error {
	if txn.discarded {
		return fmt.Errorf("commiting a discard txn")
	}

	defer txn.Discard()

	if len(txn.pendingMutations) == 0 {
		return nil
	}

	maxStartTs := txn.db.startTsMark.DoneUntil() - 1
	txn.db.kvStore.SetDiscardTs(maxStartTs)

	err := txn.propose()
	if err != nil {
		return err
	}

	return nil
}

func (txn *Txn) propose() error {
	txn.db.proposalLock.Lock()
	defer txn.db.proposalLock.Unlock()

	// check conflict if necessary
	txn.commitTs = txn.db.nextTs
	txn.db.nextTs++

	mutations := new(pb.Mutations)
	mutations.BaseId = txn.db.baseID
	mutations.CommitTs = txn.commitTs
	mutations.StartTs = txn.startTs
	mutations.Mutations = make([]*pb.Mutation, 0, len(txn.pendingMutations))
	for _, mutation := range txn.pendingMutations {
		mutations.Mutations = append(mutations.Mutations, mutation)
	}

	if isTest {
		err := txn.writeToDB(mutations)
		return err
	}

	ctx := context.Background()
	err := txn.db.raftNode.Propose(ctx, mutations)
	if err != nil {
		return err
	}

	return nil
}

func (txn *Txn) writeToDB(mutations *pb.Mutations) error {
	for _, mutation := range mutations.Mutations {
		if mutation.MutateType == pb.Mutation_SET {
			txn.storeTxn.Set(mutation.Key, mutation.Value)
		} else if mutation.MutateType == pb.Mutation_DEl {
			txn.storeTxn.Delete(mutation.Key)
		}
	}

	err := txn.storeTxn.CommitAt(mutations.CommitTs, nil)

	return err
}

// Discard discards a created transaction.
func (txn *Txn) Discard() {
	if txn.discarded {
		return
	}
	txn.discarded = true
	txn.storeTxn.Discard()
	txn.db.startTsMark.Done(txn.startTs)
}

func (txn *Txn) ReadTs() uint64 {
	return txn.startTs
}
