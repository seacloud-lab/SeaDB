package raftwal

import (
	"github.com/dgraph-io/badger/v3"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"math"
	"os"
	"sync"
)

type Storage struct {
	db   *badger.DB
	dir  string
	lock sync.Mutex
}

func Init(dir string) (*Storage, error) {
	err := os.MkdirAll(dir, os.ModePerm)
	if err != nil && !os.IsExist(err) {
		log.Fatal(err)
	}

	db, err := openBadger(dir)
	if err != nil {
		return nil, err
	}
	s := &Storage{
		dir: dir,
		db:  db,
	}
	return s, nil
}

func (s *Storage) ShutDown() {
	_ = s.db.Close()
}

func openBadger(dir string) (*badger.DB, error) {

	opts := badger.DefaultOptions(dir)

	opts = opts.WithLoggingLevel(badger.ERROR)
	return badger.Open(opts)
}

func (s *Storage) InitialState() (hs raftpb.HardState, cs raftpb.ConfState, err error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	hs, err = s.getHardState()
	if err != nil {
		return
	}

	snap, err := s.getSnapshot()
	if err != nil {
		return
	}

	return hs, snap.Metadata.ConfState, err
}

func (s *Storage) Entries(lo, hi, maxSize uint64) ([]raftpb.Entry, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	first, err := s.firstIndex()
	if err != nil {
		return nil, err
	}
	if lo < first {
		return nil, raft.ErrCompacted
	}

	last, err := s.lastIndex()
	if err != nil {
		return nil, err
	}
	if hi > last+1 {
		return nil, raft.ErrUnavailable
	}

	return s.getEntries(lo, hi, maxSize)
}

func (s *Storage) Term(i uint64) (term uint64, err error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	snapIndex := s.getSnapshotIndex()
	if i < snapIndex {
		return 0, raft.ErrCompacted
	}

	if i == snapIndex {
		return s.getSnapshotTerm(), nil
	}

	return s.term(i)
}

func (s *Storage) LastIndex() (uint64, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	snapIndex := s.getSnapshotIndex()
	lastIndex, err := s.lastIndex()
	if err != nil {
		return snapIndex, err
	}
	if lastIndex < snapIndex {
		return snapIndex, nil
	}

	return lastIndex, nil
}

func (s *Storage) FirstIndex() (uint64, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	snapIndex := s.getSnapshotIndex()
	if snapIndex > 0 {
		return snapIndex + 1, nil
	}

	return s.firstIndex()
}

func (s *Storage) Snapshot() (raftpb.Snapshot, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	return s.getSnapshot()
}

func (s *Storage) Checkpoint() (uint64, error) {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.getCheckpoint(), nil
}

func (s *Storage) HardState() (raftpb.HardState, error) {
	return s.getHardState()
}

func (s *Storage) Sync() error {
	s.lock.Lock()
	defer s.lock.Unlock()

	return s.db.Sync()
}

func (s *Storage) SaveCheckpoint(val uint64) error {
	s.lock.Lock()
	defer s.lock.Unlock()

	return s.storeCheckpoint(val)
}

func (s *Storage) CreateSnapshot(i uint64, cs *raftpb.ConfState, data []byte) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	if cs == nil {
		log.Fatal("ConfState should not be nil")
	}
	first, err := s.firstIndex()
	if err != nil {
		return err
	}
	if i < first {
		return raft.ErrSnapOutOfDate
	}

	e, err := s.seekEntry(i)
	if err != nil {
		return err
	}

	var snap raftpb.Snapshot
	snap.Metadata.Index = i
	snap.Metadata.Term = e.Term

	snap.Metadata.ConfState = *cs
	snap.Data = data

	if err := s.storeSnapshot(&snap); err != nil {
		return err
	}
	// delete entries before snap index.
	return s.deleteBefore(snap.Metadata.Index)
}

func (s *Storage) Save(h *raftpb.HardState, es []raftpb.Entry, snap *raftpb.Snapshot) error {
	s.lock.Lock()
	defer s.lock.Unlock()

	err := s.addEntries(es)
	if err != nil {
		return err
	}

	err = s.storeHardState(h)
	if err != nil {
		return err
	}

	err = s.storeSnapshot(snap)
	if err != nil {
		return err
	}
	return nil
}

// Reset used for test.
func (s *Storage) Reset(es []raftpb.Entry) error {
	err := s.reset()
	if err != nil {
		return err
	}
	err = s.addEntriesAndTruncate(es)
	if err != nil {
		return err
	}
	return nil
}

func (s *Storage) NumEntries() int {
	s.lock.Lock()
	defer s.lock.Unlock()

	start, err := s.firstIndex()
	if err != nil {
		return 0
	}
	var count int
	for {
		ents, err := s.getEntries(start, math.MaxUint64, 64<<20)
		if err != nil {
			return 0
		}
		if len(ents) == 0 {
			return count
		}
		count += len(ents)
		start = ents[len(ents)-1].Index + 1
	}
}
