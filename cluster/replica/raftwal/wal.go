package raftwal

import (
	"errors"
	"fmt"
	"github.com/dgraph-io/badger/v3"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

const (
	entryPrefix byte = '\x01'
	// use for reverse traversal
	nextEntryPrefix byte = '\x02'
)

var (
	emptyEntry  = raftpb.Entry{}
	errNotFound = errors.New("unable to find raft entry")
)

func (s *Storage) seekEntry(idx uint64) (*raftpb.Entry, error) {
	if idx == 0 {
		return &emptyEntry, nil
	}

	fi, err := s.firstIndex()
	if err != nil {
		return nil, err
	}
	if idx < fi {
		return nil, raft.ErrCompacted
	}
	last, err := s.lastIndex()
	if err != nil {
		return nil, err
	}
	if idx > last {
		return nil, raft.ErrUnavailable
	}
	key := indexToKey(idx)

	buf, err := s.getValue(key)
	if err != nil {
		return nil, err
	}
	var entry raftpb.Entry
	if err := entry.Unmarshal(buf); err != nil {
		return nil, err
	}
	if entry.Index == 0 {
		return &emptyEntry, raft.ErrUnavailable
	}
	if entry.Index != idx {
		return &emptyEntry, errNotFound
	}
	return &entry, nil
}

func (s *Storage) term(idx uint64) (term uint64, err error) {

	entry, err := s.seekEntry(idx)
	if err != nil {
		return
	}
	return entry.Term, nil
}

func (s *Storage) firstIndex() (idx uint64, err error) {
	txn := s.db.NewTransaction(false)
	defer txn.Discard()
	opt := badger.DefaultIteratorOptions
	opt.PrefetchValues = false
	it := txn.NewIterator(opt)
	defer it.Close()

	prefix := []byte{entryPrefix}
	var dst []byte
	for it.Seek(prefix); it.ValidForPrefix(prefix); {
		dst = it.Item().KeyCopy(dst)
		break
	}
	if dst == nil {
		// we don't have any entries, but we return 1, RAFT expects the first index to always
		// be greater than zero.
		return 1, nil
	}
	return keyToIndex(dst), nil
}

func (s *Storage) lastIndex() (idx uint64, err error) {
	txn := s.db.NewTransaction(false)
	defer txn.Discard()
	opt := badger.DefaultIteratorOptions
	opt.Reverse = true
	opt.PrefetchValues = false
	it := txn.NewIterator(opt)
	defer it.Close()

	prefix := []byte{nextEntryPrefix}
	validPrefix := []byte{entryPrefix}

	var dst []byte
	for it.Seek(prefix); it.ValidForPrefix(validPrefix); {
		dst = it.Item().KeyCopy(dst)
		break
	}

	return keyToIndex(dst), nil
}

func (s *Storage) getEntries(lo, hi, maxSize uint64) ([]raftpb.Entry, error) {
	txn := s.db.NewTransaction(false)
	defer txn.Discard()
	it := txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()

	var result []raftpb.Entry
	var size uint64

	prefix := []byte{entryPrefix}
	first := indexToKey(lo)
	for it.Seek(first); it.ValidForPrefix(prefix); it.Next() {
		dst, err := it.Item().ValueCopy(nil)
		if err != nil {
			return result, err
		}
		var entry raftpb.Entry
		if err = entry.Unmarshal(dst); err != nil {
			return result, err
		}
		if entry.Index >= hi {
			break
		}

		size += uint64(entry.Size())
		if len(result) > 0 && size > maxSize {
			break
		}

		result = append(result, entry)
	}
	return result, nil
}

// addEntriesAndTruncate save entries to wal.
// it will truncate compacted entries which is lower than first index.
func (s *Storage) addEntriesAndTruncate(entries []raftpb.Entry) error {
	first, err := s.firstIndex()
	if err != nil {
		return err
	}

	if len(entries) == 0 {
		return nil
	}
	firste := entries[0].Index
	if firste+uint64(len(entries))-1 < first {
		// All of these entries have already been compacted.
		return nil
	}
	if first > firste {
		// Truncate compacted entries
		entries = entries[first-firste:]
	}

	return s.addEntries(entries)
}

// addEntries
// If there are entries in the log with the same index
// they will be overwritten and the entries after that will be clean out.
func (s *Storage) addEntries(entries []raftpb.Entry) error {
	last, err := s.lastIndex()
	if err != nil {
		return err
	}
	first, err := s.firstIndex()
	if err != nil {
		return err
	}

	if len(entries) <= 0 {
		return nil
	}

	// there are entries in the log with the same index
	// they will be overwritten and the entries after that deleted.
	if entries[0].Index <= last && entries[0].Index >= first {
		err := s.deleteAfter(entries[0].Index)
		if err != nil {
			return err
		}
	}

	txn := NewWriteTx(s.db)
	defer txn.Discard()
	for _, ent := range entries {
		key := indexToKey(ent.Index)
		buf, err := ent.Marshal()
		if err != nil {
			return err
		}
		err = txn.Set(key, buf)
		if err != nil {
			return err
		}
	}
	err = txn.Commit()
	if err != nil {
		return err
	}

	return nil
}

func (s *Storage) deleteBefore(index uint64) error {
	rtx := s.db.NewTransaction(false)
	defer rtx.Discard()
	opt := badger.DefaultIteratorOptions
	opt.PrefetchValues = false
	it := rtx.NewIterator(opt)
	defer it.Close()

	needDels := make([][]byte, 0)
	prefix := []byte{entryPrefix}
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		key := it.Item().KeyCopy(nil)
		idx := keyToIndex(key)
		if idx <= index {
			needDels = append(needDels, key)
		} else {
			break
		}
	}
	txn := NewWriteTx(s.db)
	defer txn.Discard()

	for _, key := range needDels {
		err := txn.Delete(key)
		if err != nil {
			return fmt.Errorf("error deleteBefore entries: %v", err)
		}
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("error commit deleteBefore entries: %v", err)
	}
	return nil
}

func (s *Storage) deleteAfter(index uint64) error {
	rtx := s.db.NewTransaction(false)
	opt := badger.DefaultIteratorOptions
	opt.PrefetchValues = false
	it := rtx.NewIterator(opt)

	needDels := make([][]byte, 0)
	prefix := []byte{entryPrefix}
	start := indexToKey(index)
	for it.Seek(start); it.ValidForPrefix(prefix); it.Next() {
		key := it.Item().KeyCopy(nil)
		needDels = append(needDels, key)
	}
	it.Close()
	rtx.Discard()

	txn := NewWriteTx(s.db)
	defer txn.Discard()

	for _, key := range needDels {
		err := txn.Delete(key)
		if err != nil {
			return fmt.Errorf("error deleteBefore entries: %v", err)

		}
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("error commit deleteBefore entries: %v", err)
	}
	return nil
}

func (s *Storage) reset() error {
	return s.db.DropPrefix([]byte{entryPrefix})
}
