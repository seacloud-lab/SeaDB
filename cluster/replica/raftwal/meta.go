package raftwal

import (
	"encoding/binary"
	"github.com/dgraph-io/badger/v3"
	"github.com/pkg/errors"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

// these variables are immutable
var (
	raftIdKey        = []byte("\x02_raftId")
	groupIdKey       = []byte("\x02_groupId")
	hardStateKey     = []byte("\x02_hard_state")
	checkPointKey    = []byte("\x02_checkpoint")
	snapshotIndexKey = []byte("\x02_snapshot_index")
	snapshotTermKey  = []byte("\x02_snapshot_term")
	snapshotDataKey  = []byte("\x02_snapshot_data")
)

func (s *Storage) getHardState() (raftpb.HardState, error) {
	var hs raftpb.HardState
	buf, err := s.getValue(hardStateKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return hs, nil
		} else {
			return hs, err
		}
	}

	if err := hs.Unmarshal(buf); err != nil {
		return hs, errors.Wrapf(err, "cannot unmarshal hardState")
	}

	return hs, nil
}

func (s *Storage) storeHardState(hs *raftpb.HardState) error {
	if hs == nil || raft.IsEmptyHardState(*hs) {
		return nil
	}

	buf, err := hs.Marshal()
	if err != nil {
		return errors.Wrap(err, "cannot marshal hardState")
	}

	return s.setValue(hardStateKey, buf)
}

func (s *Storage) getSnapshot() (raftpb.Snapshot, error) {
	var snap raftpb.Snapshot
	buf, err := s.getValue(snapshotDataKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return snap, nil
		} else {
			return snap, err
		}
	}

	if err := snap.Unmarshal(buf); err != nil {
		return snap, errors.Wrap(err, "cannot unmarshal snapshot")
	}

	return snap, nil
}

func (s *Storage) storeSnapshot(snap *raftpb.Snapshot) error {
	if snap == nil || raft.IsEmptySnap(*snap) {
		return nil
	}

	buf, err := snap.Marshal()
	if err != nil {
		return errors.Wrap(err, "cannot marshal snapshot")
	}

	// we set all snapshot parts in one txn.
	err = s.setValues([]kv{
		{snapshotIndexKey, uint64ToBytes(snap.Metadata.Index)},
		{snapshotTermKey, uint64ToBytes(snap.Metadata.Term)},
		{snapshotDataKey, buf},
	})

	return err
}

func (s *Storage) getSnapshotIndex() uint64 {
	b, err := s.getValue(snapshotIndexKey)
	if err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (s *Storage) getSnapshotTerm() uint64 {
	b, err := s.getValue(snapshotTermKey)
	if err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (s *Storage) storeRaftId(id uint64) error {
	return s.setValue(raftIdKey, uint64ToBytes(id))
}

func (s *Storage) getRaftId() uint64 {
	b, err := s.getValue(raftIdKey)
	if err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (s *Storage) storeGroupId(id uint64) error {
	return s.setValue(groupIdKey, uint64ToBytes(id))
}

func (s *Storage) getGroupId() uint64 {
	b, err := s.getValue(groupIdKey)
	if err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (s *Storage) storeCheckpoint(p uint64) error {
	return s.setValue(checkPointKey, uint64ToBytes(p))
}

func (s *Storage) getCheckpoint() uint64 {
	b, err := s.getValue(checkPointKey)
	if err != nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}
