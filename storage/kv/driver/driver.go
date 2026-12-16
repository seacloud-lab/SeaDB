package driver

import (
	"errors"
	"sync"

	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrBaseNotFound      = errors.New("base not found")
	ErrBaseExists        = errors.New("base exists")
	ErrCrossBaseReadBusy = errors.New("source base is busy")
)

type Driver interface {
	Start() error
	Stop()

	CreateBase(string, *TemplateInfo) (KVBase, error)
	OpenBase(string) (KVBase, error)
	DropBase(string) error

	ListBases() ([]string, error)
	IsTxConflict(error) bool
	Backup(string) error
}

type KVBase interface {
	Close()

	GetTemplateInfo() *TemplateInfo

	NewRTX() (RTX, error)
	NewWTX() (WTX, error)
	NewBatch() Batch
	NewSequence([]byte) (Sequence, error)

	Add([]byte, int64) error
	Size() (int64, error)

	UpdateBaseID(newBaseID string) error
}

type RTX interface {
	Close()
	Commit() error
	CommitIfNeeded(size int) error

	Get(key []byte) ([]byte, bool, error)
	// GetValues retrieves multiple values for the given keys.
	// Missing keys will leave the corresponding value as nil.
	// In practice, keys should be less than 100, as transaction may time out.
	// Also, an error for single key will cause the whole operation to fail.
	GetValues(keys [][]byte) ([][]byte, error)
	// GetPrefixValues retrieves multiple range values for the given prefix keys.
	GetPrefixValues(prefixes [][]byte) ([][][]byte, error)
	Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte]

	EstimateSize(prefix []byte) (int64, error)
}

type WTX interface {
	RTX

	Set(key, val []byte)
	Delete(key []byte)
	DeletePrefix(prefix []byte)
	ScanUniqueKey(prefix []byte) ([]byte, bool, error)
}

// CrossBaseReader reads a value in another base and protects it through commit.
// The caller must defer the release callback if one is returned.
type CrossBaseReader interface {
	GetFromBase(source KVBase, key []byte) (value []byte, found bool, release func(), err error)
}

// TxnCounters stages sequence and counter changes in the current write transaction.
type TxnCounters interface {
	NextSequence(key []byte) (uint64, error)
	// AddInt64 makes the transaction uncommittable on error so already staged rows cannot be left uncounted.
	AddInt64(key []byte, delta int64) error
}

// ExplicitTransaction is owned by the caller. It must not commit a segment on its own.
type ExplicitTransaction interface {
	DisableSegmentCommit()
}

// TxnAborter keeps the first error that makes a write transaction uncommittable.
type TxnAborter interface {
	Abort(error)
}

// InTxnAdder stages a counter delta in the current write transaction.
type InTxnAdder interface {
	AddInt64(key []byte, delta int64) error
}

// AfterCommitter runs a callback after the current transaction commits successfully.
// The first registration for an id wins.
type AfterCommitter interface {
	AfterCommit(id string, fn func())
}

// FixedSnapshotBase opens a read transaction whose read version is never renewed.
type FixedSnapshotBase interface {
	NewFixedRTX() (RTX, error)
}

// SegmentCommitPreparer checks the estimated size before registering a complete write.
// A true result means the current physical transaction was committed and replaced.
type SegmentCommitPreparer interface {
	PrepareSegment(size int, allowSplit bool) (bool, error)
}

// SegmentSnapshotReader reads pending writes without adding read conflicts or budget.
type SegmentSnapshotReader interface {
	GetSnapshotPrefixValues(prefixes [][]byte) ([][][]byte, error)
}

// SegmentPostCommitter owns one lazily initialized state per physical transaction.
// The callback runs once, after the confirmed segment has released its resources.
type SegmentPostCommitter interface {
	SegmentPostCommitState(init func() (any, func())) any
}

// SegmentState is owned by a single physical write transaction.
type SegmentState struct {
	mu        sync.Mutex
	state     any
	callback  func()
	committed bool
}

func (s *SegmentState) Get(init func() (any, func())) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.callback == nil {
		s.state, s.callback = init()
	}
	return s.state
}

func (s *SegmentState) CommitResult(err error) {
	s.mu.Lock()
	s.committed = err == nil
	s.mu.Unlock()
}

func (s *SegmentState) Close() {
	s.mu.Lock()
	callback, committed := s.callback, s.committed
	s.state, s.callback, s.committed = nil, nil, false
	s.mu.Unlock()
	if committed && callback != nil {
		callback()
	}
}

type Batch interface {
	Close()
	Set(key, val []byte)
	Delete(key []byte)
	Commit() error
	Error() error
}

type Sequence interface {
	Next() (uint64, error)
}

type BaseInfo struct {
	PKey    uint32        `json:"pkey,string"`
	TplInfo *TemplateInfo `json:"template_info,omitempty"`
}

type TemplateInfo struct {
	TemplateBaseName string `json:"template_base_name"`
}
