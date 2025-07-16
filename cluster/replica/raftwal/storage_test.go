package raftwal

import (
	"crypto/rand"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"math"
	"os"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStorageTerm(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}}
	tests := []struct {
		i uint64

		werr   error
		wterm  uint64
		wpanic bool
	}{
		{2, raft.ErrCompacted, 0, false},
		{3, nil, 3, false},
		{4, nil, 4, false},
		{5, nil, 5, false},
		{6, raft.ErrUnavailable, 0, false},
	}

	var snap raftpb.Snapshot
	snap.Metadata.Index = 3
	snap.Metadata.Term = 3
	require.NoError(t, storage.Reset(ents))
	for i, tt := range tests {
		func() {
			defer func() {
				if r := recover(); r != nil {
					if !tt.wpanic {
						t.Errorf("%d: panic = %v, want %v", i, true, tt.wpanic)
					}
				}
			}()

			term, err := storage.Term(tt.i)
			if err != tt.werr {
				t.Errorf("#%d: err = %v, want %v", i, err, tt.werr)
			}
			if term != tt.wterm {
				t.Errorf("#%d: term = %d, want %d", i, term, tt.wterm)
			}
		}()
	}
}

func TestStorageEntries(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 6}}
	tests := []struct {
		lo, hi, maxsize uint64

		werr     error
		wentries []raftpb.Entry
	}{
		{2, 6, math.MaxUint64, raft.ErrCompacted, nil},
		// {3, 4, math.MaxUint64, raft.ErrCompacted, nil},
		{4, 5, math.MaxUint64, nil, []raftpb.Entry{{Index: 4, Term: 4}}},
		{4, 6, math.MaxUint64, nil, []raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}}},
		{4, 7, math.MaxUint64, nil, []raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 6}}},
		// even if maxsize is zero, the first entry should be returned
		{4, 7, 0, nil, []raftpb.Entry{{Index: 4, Term: 4}}},
		// limit to 2
		{4, 7, uint64(ents[1].Size() + ents[2].Size()), nil, []raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}}},
		// limit to 2
		{4, 7, uint64(ents[1].Size() + ents[2].Size() + ents[3].Size()/2), nil,
			[]raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}}},
		{4, 7, uint64(ents[1].Size() + ents[2].Size() + ents[3].Size() - 1), nil,
			[]raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}}},
		// all
		{4, 7, uint64(ents[1].Size() + ents[2].Size() + ents[3].Size()), nil,
			[]raftpb.Entry{{Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 6}}},
	}

	for i, tt := range tests {
		require.NoError(t, storage.Reset(ents))
		entries, err := storage.Entries(tt.lo, tt.hi, tt.maxsize)
		if err != tt.werr {
			t.Errorf("#%d: err = %v, want %v", i, err, tt.werr)
		}
		if !reflect.DeepEqual(entries, tt.wentries) {
			t.Errorf("#%d: entries = %v, want %v", i, entries, tt.wentries)
		}
	}
}

func TestStorageLastIndex(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}}
	require.NoError(t, storage.Reset(ents))

	last, err := storage.LastIndex()
	if err != nil {
		t.Errorf("err = %v, want nil", err)
	}
	if last != 5 {
		t.Errorf("term = %d, want %d", last, 5)
	}

	require.NoError(t, storage.Reset([]raftpb.Entry{{Index: 6, Term: 5}}))
	last, err = storage.LastIndex()
	if err != nil {
		t.Errorf("err = %v, want nil", err)
	}
	if last != 6 {
		t.Errorf("last = %d, want %d", last, 5)
	}
}

func TestStorageFirstIndex(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}}
	require.NoError(t, storage.Reset(ents))

	first, err := storage.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), first)

	require.NoError(t, storage.Reset([]raftpb.Entry{{Index: 2, Term: 2}}))
	first, err = storage.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(2), first)
}

func TestStorageCreateSnapshot(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}}
	cs := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	data := []byte("data")

	tests := []struct {
		i uint64

		werr  error
		wsnap raftpb.Snapshot
	}{
		{2, raft.ErrSnapOutOfDate, raftpb.Snapshot{}},
		{4, nil, raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 4, Term: 4, ConfState: *cs}}},
		{5, nil, raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 5, Term: 5, ConfState: *cs}}},
	}

	for i, tt := range tests {
		require.NoError(t, storage.Reset(ents))
		err := storage.CreateSnapshot(tt.i, cs, data)
		if err != tt.werr {
			t.Errorf("#%d: err = %v, want %v", i, err, tt.werr)
		}
		snap, err := storage.Snapshot()
		require.NoError(t, err)
		if !reflect.DeepEqual(snap, tt.wsnap) {
			t.Errorf("#%d: snap = %+v, want %+v", i, snap, tt.wsnap)
		}
	}
}

func TestStorageAppend(t *testing.T) {
	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	ents := []raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}}
	tests := []struct {
		entries []raftpb.Entry

		werr     error
		wentries []raftpb.Entry
	}{
		{
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}},
		},
		{
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 6}, {Index: 5, Term: 6}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 6}, {Index: 5, Term: 6}},
		},
		{
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 5}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 5}},
		},
		// truncate incoming entries, truncate the existing entries and append
		{
			[]raftpb.Entry{{Index: 2, Term: 3}, {Index: 3, Term: 3}, {Index: 4, Term: 5}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 5}},
		},
		// truncate the existing entries and append
		{
			[]raftpb.Entry{{Index: 4, Term: 5}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 5}},
		},
		// direct append
		{
			[]raftpb.Entry{{Index: 6, Term: 5}},
			nil,
			[]raftpb.Entry{{Index: 3, Term: 3}, {Index: 4, Term: 4}, {Index: 5, Term: 5}, {Index: 6, Term: 5}},
		},
	}

	for i, tt := range tests {
		require.NoError(t, storage.Reset(ents))
		err := storage.addEntriesAndTruncate(tt.entries)
		if err != tt.werr {
			t.Errorf("#%d: err = %v, want %v", i, err, tt.werr)
		}
		all, err := storage.getEntries(0, math.MaxUint64, math.MaxUint64)
		require.NoError(t, err)
		if !reflect.DeepEqual(all, tt.wentries) {
			t.Errorf("#%d: entries = %v, want %v", i, all, tt.wentries)
		}
	}
}

func TestMetaData(t *testing.T) {
	dir := t.TempDir()

	s, err := Init(dir)
	require.NoError(t, err)
	id := s.getRaftId()
	require.Zero(t, id)

	require.NoError(t, s.storeRaftId(10))
	id = s.getRaftId()
	require.Equal(t, uint64(10), id)

	require.NoError(t, s.storeGroupId(11))
	gid := s.getGroupId()
	require.Equal(t, uint64(11), gid)

	ck := s.getCheckpoint()
	require.Equal(t, uint64(0), ck)

	require.NoError(t, s.storeCheckpoint(12))
	ck = s.getCheckpoint()
	require.Equal(t, uint64(12), ck)

	hs, err := s.getHardState()
	require.NoError(t, err)
	require.Zero(t, hs)

	hs = raftpb.HardState{
		Term:   10,
		Vote:   20,
		Commit: 30,
	}
	require.NoError(t, s.storeHardState(&hs))

	hs1, err := s.getHardState()
	require.NoError(t, err)
	require.Equal(t, hs1, hs)

	sp, err := s.getSnapshot()
	require.NoError(t, err)
	require.Zero(t, sp)

	sp = raftpb.Snapshot{
		Data: []byte("foo"),
		Metadata: raftpb.SnapshotMetadata{
			Term:  200,
			Index: 12,
		},
	}
	require.NoError(t, s.storeSnapshot(&sp))

	sp1, err := s.getSnapshot()
	require.NoError(t, err)
	require.Equal(t, sp, sp1)
}

func TestEntry(t *testing.T) {
	dir := t.TempDir()
	s, err := Init(dir)
	require.NoError(t, err)
	fidx, err := s.firstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(1), fidx)
	lidx, err := s.lastIndex()
	require.NoError(t, err)
	require.Zero(t, lidx)

	e, err := s.seekEntry(2)
	require.Error(t, err)
	require.Nil(t, e)

	require.NoError(t, s.addEntries([]raftpb.Entry{{Index: 1, Term: 1, Data: []byte("abc")}}))
	entries, err := s.getEntries(0, 100, 10000)
	require.NoError(t, err)
	require.Equal(t, 1, len(entries))
	require.Equal(t, uint64(1), entries[0].Index)
	require.Equal(t, uint64(1), entries[0].Term)
	require.Equal(t, "abc", string(entries[0].Data))
}

func TestStorageOnlySnap(t *testing.T) {

	dir := t.TempDir()
	storage, err := Init(dir)
	require.NoError(t, err)
	t.Logf("Creating dir: %s\n", dir)
	buf := make([]byte, 128)
	_, _ = rand.Read(buf)
	N := uint64(1000)

	snap := &raftpb.Snapshot{}
	snap.Metadata.Index = N
	snap.Metadata.ConfState = raftpb.ConfState{}
	snap.Data = buf

	require.NoError(t, storage.storeSnapshot(snap))

	out, err := storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, N, out.Metadata.Index)

	fi, err := storage.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, N+1, fi)

	li, err := storage.LastIndex()
	require.NoError(t, err)
	require.Equal(t, N, li)

}

func TestStorageBig(t *testing.T) {

	dir := t.TempDir()

	storage, err := Init(dir)
	require.NoError(t, err)
	defer func(path string) {
		_ = os.RemoveAll(path)
	}(dir)

	ent := raftpb.Entry{
		Term: 1,
		Type: raftpb.EntryNormal,
	}
	addEntries := func(start, end uint64) {
		for idx := start; idx <= end; idx++ {
			ent.Index = idx
			require.NoError(t, storage.addEntriesAndTruncate([]raftpb.Entry{ent}))
			li, err := storage.LastIndex()
			require.NoError(t, err)
			require.Equal(t, idx, li)
		}
	}
	batchAddEntries := func(start, end uint64) {
		var es []raftpb.Entry
		for idx := start; idx <= end; idx++ {
			ent.Index = idx
			es = append(es, ent)
		}
		require.NoError(t, storage.addEntriesAndTruncate(es))
		li, err := storage.LastIndex()
		require.NoError(t, err)
		require.Equal(t, end, li)
	}

	N := uint64(100000)
	addEntries(1, N)
	num := storage.NumEntries()
	require.Equal(t, int(N), num)

	check := func(start, end uint64) {
		ents, err := storage.Entries(start, end, math.MaxInt64)
		require.NoError(t, err)
		require.Equal(t, int(end-start), len(ents))
		for i, e := range ents {
			require.Equal(t, start+uint64(i), e.Index)
		}
	}
	_, err = storage.Entries(0, 1, math.MaxInt64)
	require.Equal(t, raft.ErrCompacted, err)

	check(3, N)
	check(10000, 20000)
	check(20000, 33000)
	check(33000, 45000)
	check(45000, N)

	// Around file boundaries.
	check(1, N)
	check(30000, N)
	check(30001, N)
	check(60000, N)
	check(60001, N)
	check(60000, 90000)
	check(N, N+1)

	_, err = storage.Entries(N+1, N+10, math.MaxInt64)
	require.Error(t, raft.ErrUnavailable, err)

	// Jump back a few files.
	batchAddEntries(N/3, N)
	check(3, N)
	check(10000, 20000)
	check(20000, 33000)
	check(33000, 45000)
	check(45000, N)
	check(N, N+1)

	buf := make([]byte, 128)
	_, _ = rand.Read(buf)

	cs := &raftpb.ConfState{}
	require.NoError(t, storage.CreateSnapshot(N-100, cs, buf))
	fi, err := storage.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, N-100+1, fi)

	snap, err := storage.Snapshot()
	require.NoError(t, err)
	require.Equal(t, N-100, snap.Metadata.Index)
	require.Equal(t, buf, snap.Data)

	// Jumping back.
	ent.Index = N - 50
	require.NoError(t, storage.addEntriesAndTruncate([]raftpb.Entry{ent}))

	start := N - 100 + 1
	ents, err := storage.getEntries(start, math.MaxInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, 50, len(ents))
	for idx, ent := range ents {
		require.Equal(t, int(start)+idx, int(ent.Index))
	}

	ent.Index = N
	require.NoError(t, storage.addEntriesAndTruncate([]raftpb.Entry{ent}))
	ents, err = storage.getEntries(start, math.MaxInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, 51, len(ents))
	for idx, ent := range ents {
		if idx == 50 {
			require.Equal(t, N, ent.Index)
		} else {
			require.Equal(t, int(start)+idx, int(ent.Index))
		}
	}

	storage.ShutDown()
	ks, err := Init(dir)
	require.NoError(t, err)
	ents, err = ks.getEntries(start, math.MaxInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, 51, len(ents))
	for idx, ent := range ents {
		if idx == 50 {
			require.Equal(t, N, ent.Index)
		} else {
			require.Equal(t, int(start)+idx, int(ent.Index))
		}
	}

}
