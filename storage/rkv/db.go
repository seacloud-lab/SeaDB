package rkv

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/dgraph-io/badger/v3"
	"github.com/dgraph-io/badger/v3/y"
	"github.com/dgraph-io/ristretto/z"

	"github.com/seafileltd/dtable-db/cluster/replica"
	pb "github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/seafileltd/dtable-db/storage/kvstore"
)

// DB is used to manage all transactions of a base. Each opened base is associated with an DB structure.
type DB struct {
	baseID string

	kvStore *kvstore.KvStore

	// Guards nextTs and readyToLead
	sync.Mutex

	nextTs uint64

	// readyToLead tells whether this DB struct is properly initialized
	// to be used in a raft leader node.
	// When this node becomes the leader, nextTs has to be (re-)initialized to
	// the latest commit ts for this base from raft log.
	// This is set to false when this node switch from leader to other roles.
	readyToLead bool

	// proposalLock is for ensuring that transactions get proposed to Raft
	// in the same order as their commit timestamps.
	proposalLock sync.Mutex

	// startTsMark is used to keep track of the minimum start ts of currently
	// running trasactions. It's passed to badger.DB.SetDiscardTs to help compaction
	// determine which versions of keys can be removed.
	startTsMark *y.WaterMark

	// Handle to the raft node this base belongs to.
	raftNode *replica.RaftNode

	// closer is used to stop watermarks.
	closer *z.Closer
}

// NewDB returns a properly initialized DB for the base.
func NewDB(baseID string) (*DB, error) {
	d := new(DB)
	d.baseID = baseID
	d.startTsMark = &y.WaterMark{Name: "dtable-db.StartTs"}
	d.closer = z.NewCloser(1)
	d.startTsMark.Init(d.closer)

	var err error
	d.kvStore, err = kvstore.GetKvStore(baseID, false, kvstore.RaftBadgerOption)
	if err != nil {
		return nil, err
	}

	if !isTest {
		d.raftNode = replica.GetRaftNode()
	}

	return d, nil

}

// Close rkv.DB's lifetime is always consistent with the basemanager.Base,
// so we need to make sure it's closed when the base is actually closed
func (d *DB) Close(waitClose bool) {
	d.closer.SignalAndWait()
	d.kvStore.Close(waitClose)
}

// NewTransaction creates a new transaction.
func (d *DB) NewTransaction(readOnly bool) (db.Txn, error) {
	txn := new(Txn)
	txn.db = d
	txn.pendingMutations = make(map[string]*pb.Mutation)
	txn.readOnly = readOnly

	isLeader := false
	d.Lock()
	if isTest {
		isLeader = true
		if !d.readyToLead {
			d.nextTs = raftNextTs
			d.readyToLead = true
		}
	} else {
		isLeader = d.raftNode.AmLeader()
		if !isLeader && !readOnly {
			d.Unlock()
			return nil, fmt.Errorf("non-leader nodes only support read-only transaction")
		}
		if isLeader && !d.readyToLead {
			cts, err := replica.GetLatestCommitTs(d.baseID)
			if err != nil {
				return nil, err
			}
			nextTs := cts + 1
			d.nextTs = nextTs
			d.readyToLead = true
		} else if !isLeader && d.readyToLead {
			d.readyToLead = false
		}
	}
	d.Unlock()

	var startTs uint64
	var err error
	if isLeader {
		startTs = d.nextTs - 1
	} else {
		if option.Raft.ReadAfterWrite {
			startTs, err = replica.GetLeaderCommitTs(d.baseID)
		} else {
			startTs, err = replica.GetLatestCommitTs(d.baseID)
		}
	}
	if err != nil {
		return nil, err
	}

	if !isTest {
		ctx := context.Background()
		if option.Raft.ReadAfterWrite {
			err := replica.WaitForTsApplied(ctx, d.baseID, startTs)
			if err != nil {
				return nil, err
			}
		}
	}
	d.startTsMark.Begin(startTs)
	txn.startTs = startTs

	if txn.readOnly {
		txn.storeTxn = d.kvStore.NewReadTxnAt(startTs)
	} else {
		txn.storeTxn = d.kvStore.NewWriteTxnAt(startTs)
	}
	return txn, nil
}

func (d *DB) MaxVersion() uint64 {
	return d.kvStore.MaxVersion()
}

func (d *DB) Flatten() error {
	return d.kvStore.Flatten()
}

func (d *DB) RunVLogGC() error {
	return d.kvStore.RunVLogGC()
}

func (d *DB) Backup(w io.Writer, since uint64) (uint64, error) {
	return d.kvStore.Backup(w, since)
}

func (d *DB) NewStream() *badger.Stream {
	txn, err := d.NewTransaction(true)
	if err != nil {
		return nil
	}
	defer txn.Discard()
	return d.kvStore.Stream(txn.ReadTs())
}
