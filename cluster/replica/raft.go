package replica

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/cluster/replica/raftwal"
	"github.com/seafileltd/dtable-db/storage/kvstore"

	"github.com/dgraph-io/badger/v3/y"
	"github.com/dgraph-io/ristretto/z"
	"github.com/dustin/go-humanize"
	"github.com/pingcap/failpoint"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	messageBatchSoftLimit = 10e6
	tickDur               = 100 * time.Millisecond
)
const (
	available   = 0
	unavailable = 1
)

var (
	snapshotAfterEntries int
)

type raftMsg struct {
	to   uint64
	data []byte
}

type RaftNode struct {
	// ID for this node, started from 1
	ID uint64
	// Node address is in ip:port format
	MyAddr string
	// peerAddr ID -> address
	peers map[uint64]string
	// Raft group id
	GroupId uint32

	// handle to Raft library
	Raft raft.Node
	// RAFT conf state.
	confState   *raftpb.ConfState
	raftContext *raftproto.RaftContext

	// Raft log and snapshot storage
	Storage *raftwal.Storage

	// channel for sending messages
	msgCh chan *raftMsg

	// channel for applying committed log entries
	applyCh chan []raftpb.Entry
	// notify applyCh goroutine clear channel.
	clearApplyCh chan struct{}

	// applied is used to keep track of applied Raft index.
	// this value will be updated when Raft main loop apply commit into the badger.
	applied y.WaterMark

	closer *z.Closer

	sync.RWMutex

	cfg *raft.Config

	baseCommittedWatermarks     map[string]*y.WaterMark
	baseCommittedWatermarkMutex sync.RWMutex
	baseAppliedWatermarks       map[string]*y.WaterMark
	baseAppliedWatermarkMutex   sync.RWMutex

	availableStatus int32

	// used for remove base async.
	removeBaseCh chan string
}

func NewRaftNode(rc *raftproto.RaftContext, closer *z.Closer, walDir string, peers map[uint64]string, raftLogger *log.Logger) *RaftNode {
	storage, err := raftwal.Init(walDir)
	if err != nil {
		log.Fatalf("init wal error: %v", err)
	}

	checkPoint, err := storage.Checkpoint()
	if err != nil {
		log.Fatalf("get checkpoint error: %v", err)
	}

	n := &RaftNode{
		ID:      rc.Id,
		GroupId: rc.Group,
		MyAddr:  rc.Addr,
		Storage: storage,
		cfg: &raft.Config{
			ID:                       rc.Id,
			ElectionTick:             20, // 2s
			HeartbeatTick:            1,  // 100ms
			Storage:                  storage,
			MaxInflightMsgs:          256,
			MaxSizePerMsg:            1024 << 10, // 1MB.
			MaxCommittedSizePerReady: 64 << 20,   // 64MB.
			// This option restricts only the leader to send proposals, that is,
			// to initiate write operations. Since the transaction layer only allows the leader to generate commit_ts,
			// if a follower can also generate commit_ts, it may disturb the order of timestamps.
			DisableProposalForwarding: true,
			PreVote:                   true,

			Applied: checkPoint,
			Logger:  raftLogger,
		},

		applied:      y.WaterMark{Name: "applied watermark"},
		raftContext:  rc,
		msgCh:        make(chan *raftMsg, 100),
		applyCh:      make(chan []raftpb.Entry, 1000),
		clearApplyCh: make(chan struct{}),
		peers:        make(map[uint64]string),
		removeBaseCh: make(chan string, 100),
		closer:       closer,

		baseCommittedWatermarks: make(map[string]*y.WaterMark),
		baseAppliedWatermarks:   make(map[string]*y.WaterMark),
	}

	n.applied.Init(nil)
	n.applied.SetDoneUntil(n.cfg.Applied)
	err = n.initBaseWatermark()
	if err != nil {
		log.Fatalf("init base watermark error: %v", err)
	}
	for id, p := range peers {
		n.peers[id] = p
	}
	return n
}

func (n *RaftNode) InitAndStart() {
	_, restart, err := n.hasExistingRaftLog()
	if err != nil {
		log.Fatalf("check past life error: %s", err)
	}

	if restart || Join {
		sp, err := n.Storage.Snapshot()
		if err != nil {
			log.Fatalf("get snapshot error: %v", err)
		}

		// we recover soft state from snapshot.
		n.setConfState(&sp.Metadata.ConfState)
		n.Raft = raft.RestartNode(n.cfg)

		log.Debugf("restart Raft node")
	} else {
		rpeers := make([]raft.Peer, len(n.peers))
		for i := 0; i < len(n.peers); i++ {
			rpeers[i] = raft.Peer{ID: uint64(i + 1)}
		}
		n.Raft = raft.StartNode(n.cfg, rpeers)

		log.Debugf("start new Raft node")
	}

	for id, addr := range n.peers {
		if id == n.ID {
			continue
		}
		err := n.addPeer(id, addr)
		if err != nil {
			log.Errorf("add peer error: %v", err)
		}
	}

	go n.processSendMessages()
	go n.checkpointAndSnapshot()
	go n.processApplyChannel()
	go n.processRemoveBase()

	go n.mainLoop()
}

// mainLoop the Raft Main loop
func (n *RaftNode) mainLoop() {
	defer n.closer.Done()

	ticker := time.NewTicker(tickDur)
	defer ticker.Stop()

	applied, _ := n.Storage.Checkpoint()
	var leader bool

	for {
		select {
		case <-n.closer.HasBeenClosed():
			log.Debugf("RaftNode done.")
			return
		case <-ticker.C:
			n.Raft.Tick()
		case rd := <-n.Raft.Ready():
			if rd.SoftState != nil {
				leader = rd.RaftState == raft.StateLeader
			}
			if leader {
				// Leader can send messages in parallel with writing to disk.
				for i := range rd.Messages {
					n.send(&rd.Messages[i])
				}
			}
			// install snapshot
			if !raft.IsEmptySnap(rd.Snapshot) {
				var snap raftproto.Snapshot
				err := proto.Unmarshal(rd.Snapshot.Data, &snap)
				if err != nil {
					log.Fatalf("install snapshot error: unmarshal error: %v", err)
				}

				if snap.Context.Group == n.raftContext.Group && snap.Context.Id != n.ID && snap.Context.Id == n.Raft.Status().Lead {
					atomic.StoreInt32(&n.availableStatus, unavailable)
					err := n.clearApplyChannel()
					if err != nil {
						log.Errorf("erorr while clear apply channle: %v", err)
					}
					for {
						err := n.installSnapshot(&snap)
						if err == nil {
							break
						} else {
							log.Warnf("install snapshot error: %v retrying", err)
						}
						time.Sleep(time.Second * 5)
					}
					atomic.StoreInt32(&n.availableStatus, available)
				}
			}
			count := 0
			for {
				if count > 2 {
					log.Fatalf("save WAL error, retry too many times")
				}
				err := func() error {
					failpoint.Inject("write_wal_error", func() {
						time.Sleep(1000 * time.Millisecond)
						failpoint.Return(fmt.Errorf("mock write wal error"))
					})

					failpoint.Inject("break_before_write_wal", func() {
						log.Fatalf("break_before_write_wal")
					})

					failpoint.Inject("random_break_before_write_wal", func() {
						rd := rand.New(rand.NewSource(time.Now().Unix()))
						time.Sleep(time.Duration(rd.Intn(1000)) * time.Millisecond * 4)
						log.Fatalf("random_break_before_write_wal")
					})

					failpoint.Inject("delay_write_wal", func() {
						time.Sleep(3 * time.Second)
					})

					return n.Storage.Save(&rd.HardState, rd.Entries, &rd.Snapshot)
				}()
				if err == nil {
					break
				} else {
					log.Errorf("save state error: %v , retrying", err)
				}
				count++
			}
			failpoint.Inject("break_after_write_wal", func() {
				if len(rd.Entries) > 0 {
					for _, entry := range rd.Entries {
						if entry.Type == raftpb.EntryNormal {
							var proposal raftproto.Proposal
							_ = proto.Unmarshal(entry.Data, &proposal)
							// we only crash by our own txn.
							if proposal.Mutations != nil {
								log.Fatalf("break_after_write_wal")
							}
						}
					}
				}
			})

			if rd.MustSync {
				for {
					err := n.Storage.Sync()
					if err == nil {
						break
					} else {
						log.Errorf("storgae sync error: %v", err)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}

			var normalEntries []raftpb.Entry
			for _, entry := range rd.CommittedEntries {
				n.applied.Begin(entry.Index)
				switch {
				case entry.Type == raftpb.EntryConfChange:
					err := n.applyConfChange(&entry)
					if err != nil {
						log.Errorf("apply conf change error: %v", err)
					}
					n.applied.Done(entry.Index)
					continue
				case len(entry.Data) == 0:
					n.applied.Done(entry.Index)
					continue
				case entry.Index < applied:
					n.applied.Done(entry.Index)
					continue
				default:
					normalEntries = append(normalEntries, entry)
				}
			}
			if len(normalEntries) > 0 {
				n.updateCommittedWatermark(normalEntries)
				n.applyCh <- normalEntries
			}

			if !leader {
				for i := range rd.Messages {
					n.send(&rd.Messages[i])
				}
			}
			n.Raft.Advance()
		}
	}
}

func (n *RaftNode) AmLeader() bool {
	if n == nil || n.Raft == nil {
		return false
	}

	r := n.Raft

	return r.Status().Lead == r.Status().ID
}

func (n *RaftNode) Available() bool {
	s := atomic.LoadInt32(&n.availableStatus)
	return s == available
}

func (n *RaftNode) setConfState(state *raftpb.ConfState) {
	n.Lock()
	defer n.Unlock()

	n.confState = state
}

func (n *RaftNode) getConfState() *raftpb.ConfState {
	n.RLock()
	defer n.RUnlock()

	return n.confState
}

func (n *RaftNode) addPeer(pid uint64, addr string) error {
	if pid == n.ID {
		return nil
	}

	if addr == n.MyAddr {
		log.Debugf("peerAddr %d claims same host as me\n", pid)
		n.setPeer(pid, addr)
	}
	_, err := peerManager.connectPeer(addr)

	if err != nil {
		return fmt.Errorf("could not connect to nodeId: %d, addr: %s", pid, addr)
	}
	n.setPeer(pid, addr)
	return nil
}

// setPeer sets the address of the peer with the given id. The address must not be empty.
func (n *RaftNode) setPeer(pid uint64, addr string) {
	if addr == "" {
		log.Fatalf("setPeer for peer %d has empty addr", pid)
	}
	n.Lock()
	defer n.Unlock()

	n.peers[pid] = addr
}

func (n *RaftNode) removePeer(pid uint64) {
	if pid == n.ID {
		return
	}
	n.Lock()
	defer n.Unlock()
	delete(n.peers, pid)
}

// peerAddr returns the address of the peer with the given id.
func (n *RaftNode) peerAddr(pid uint64) (string, bool) {
	n.RLock()
	defer n.RUnlock()

	addr, ok := n.peers[pid]

	return addr, ok
}

func (n *RaftNode) initBaseWatermark() error {
	appliedIdx := n.applied.DoneUntil()

	firstIdx, err := n.Storage.FirstIndex()
	if err != nil {
		return err
	}
	hd, err := n.Storage.HardState()
	if err != nil {
		return err
	}
	lastIdx := hd.Commit

	// There are no entries, we just return.
	if lastIdx == 0 {
		return nil
	}

	rsnap, err := n.Storage.Snapshot()
	if err != nil {
		return err
	}
	if appliedIdx > 0 {
		appliedTsMap, err := n.getLatestTsMap(firstIdx, appliedIdx, &rsnap)
		if err != nil {
			return err
		}

		for id, ts := range appliedTsMap {
			appliedWt := y.WaterMark{Name: fmt.Sprintf("%s applied-water-mark", id)}
			appliedWt.Init(nil)
			appliedWt.SetDoneUntil(ts)
			n.baseAppliedWatermarks[id] = &appliedWt

			commitWt := y.WaterMark{Name: fmt.Sprintf("%s commit-water-mark", id)}
			commitWt.Init(nil)
			commitWt.SetDoneUntil(ts)
			n.baseCommittedWatermarks[id] = &commitWt
		}
	}

	// when restart after the snapshot is just generated, if there are no new entries,
	// the applied index will be less than the first index.
	// That is not a valid access range. We should start from the first index
	if appliedIdx < firstIdx {
		appliedIdx = firstIdx
	}

	// Incremental get committed ts.
	committedTsMap, err := n.getLatestTsMap(appliedIdx, lastIdx, nil)
	if err != nil {
		return err
	}

	for id, ts := range committedTsMap {
		if wt, ok := n.baseCommittedWatermarks[id]; ok {
			wt.SetDoneUntil(ts)
		} else {
			wt := y.WaterMark{Name: fmt.Sprintf("%s commit-water-mark", id)}
			wt.Init(nil)
			wt.SetDoneUntil(ts)
			n.baseCommittedWatermarks[id] = &wt
		}
	}

	return nil
}

func (n *RaftNode) hasExistingRaftLog() (index uint64, restart bool, err error) {
	snap, err := n.Storage.Snapshot()
	if err != nil {
		return 0, false, err
	}

	if !raft.IsEmptySnap(snap) {
		index = snap.Metadata.Index
		restart = true
	}

	var hd raftpb.HardState
	hd, err = n.Storage.HardState()
	if err != nil {
		return 0, false, err
	}

	if !raft.IsEmptyHardState(hd) {
		restart = true
	}

	num := n.Storage.NumEntries()
	if num > 1 {
		restart = true
	}

	return index, restart, nil
}

// processApplyChannel should be running in a specialized goroutine.
// It will constantly consume proposals that have been committed and apply them to the storage engine
func (n *RaftNode) processApplyChannel() {
	n.closer.AddRunning(1)
	defer n.closer.Done()

	clear := func() {
		for {
			select {
			case entries, ok := <-n.applyCh:
				if !ok {
					return
				}
				for _, entry := range entries {
					n.applied.Done(entry.Index)
				}
			default:
				return
			}
		}
	}

	for {
		select {
		case <-n.clearApplyCh:
			clear()
		case entries, ok := <-n.applyCh:
			if !ok {
				return
			}
			for _, entry := range entries {
				count := 0
				for {
					if count > 2 {
						log.Fatalf("apply mutations error, retry too many times")
					}
					err := n.handleEntry(entry)
					if err != nil {
						log.Errorf("apply entry error: %v retrying", err)
					} else {
						break
					}
					count++
				}
			}
		case <-n.closer.HasBeenClosed():
			log.Debugf("Stopping apply messages.")
			return
		}
	}
}

func (n *RaftNode) clearApplyChannel() error {
	lastIndex := n.applied.LastIndex()
	n.clearApplyCh <- struct{}{}
	if err := n.applied.WaitForMark(context.Background(), lastIndex); err != nil {
		return fmt.Errorf("error wait clear apply channel: %v", err)
	}
	return nil
}

func (n *RaftNode) handleEntry(entry raftpb.Entry) error {
	var proposal raftproto.Proposal
	err := proto.Unmarshal(entry.Data, &proposal)
	if err != nil {
		log.Fatalf("unmarshal entry error: %v", err)
	}

	switch {
	case proposal.Mutations != nil:
		err := n.applyMutations(proposal.Mutations)
		if err != nil {
			return fmt.Errorf("apply mutations error: %w", err)
		}
	case proposal.Snapshot != nil:
		snap, err := n.Storage.Snapshot()
		if err != nil {
			return fmt.Errorf("get snapshot error %w", err)
		}
		if snap.Metadata.Index >= proposal.Snapshot.Index {
			log.Debugf("skip snapshot index: %d", snap.Metadata.Index)
			return nil
		}
		proposal.Snapshot.Context = n.raftContext
		data, _ := proto.Marshal(proposal.Snapshot)
		err = n.Storage.CreateSnapshot(proposal.Snapshot.Index, n.getConfState(), data)
		if err != nil {
			return fmt.Errorf("create snapshot error: %w", err)
		}
	case proposal.RemoveBase != nil:
		uuid := proposal.RemoveBase.Id
		n.removeBaseCh <- uuid
	}
	n.applied.Done(entry.Index)
	return nil
}

func (n *RaftNode) applyMutations(mutations *raftproto.Mutations) error {

	failpoint.Inject("apply_mutations_error", func() {
		failpoint.Return(fmt.Errorf("mock apply mutation error"))
	})

	wt := n.getBaseAppliedWatermark(mutations.BaseId)
	// The reason for this phenomenon is that the applied index is not saved immediately,
	// so some entries may be mistaken for not being applied,
	// so both appliedTS and commitTS may have repeated consumption, we can ignore it.
	if mutations.CommitTs <= wt.DoneUntil() {
		return nil
	}
	wt.Begin(mutations.CommitTs)
	defer wt.Done(mutations.CommitTs)
	kv, err := kvstore.GetKvStore(mutations.BaseId, true, kvstore.RaftBadgerOption)
	if kv != nil {
		defer kv.Close(false)
	}

	if err != nil {
		return err
	}

	txn := kv.NewWriteTxnAt(mutations.StartTs)

	for _, mutation := range mutations.Mutations {
		switch mutation.MutateType {
		case raftproto.Mutation_DEl:
			err := txn.Delete(mutation.Key)
			if err != nil {
				return err
			}
			log.Debugf("apply mutation: delete key: %s", string(mutation.Key))
		case raftproto.Mutation_SET:
			err := txn.Set(mutation.Key, mutation.Value)
			if err != nil {
				return err
			}
			log.Debugf("apply mutation: set key: %s", string(mutation.Key))
		}
	}

	return txn.CommitAt(mutations.CommitTs, nil)
}

func (n *RaftNode) applyConfChange(entry *raftpb.Entry) error {
	var cc raftpb.ConfChange
	if err := cc.Unmarshal(entry.Data); err != nil {
		return fmt.Errorf("unmarshalling confchange error: %w", err)
	}

	if cc.Type == raftpb.ConfChangeRemoveNode {
		n.removePeer(cc.NodeID)
		log.Debugf("confChange: peer removed id: %d", cc.NodeID)
	} else if len(cc.Context) > 0 {
		var rc raftproto.RaftContext
		err := proto.Unmarshal(cc.Context, &rc)
		if err == nil {
			err = n.addPeer(cc.NodeID, rc.Addr)
			if err != nil {
				return fmt.Errorf("add peer error: %w", err)
			}
			log.Debugf("confChange: peer added id: %d, addr: %s", cc.NodeID, rc.Addr)
		}
	}

	cs := n.Raft.ApplyConfChange(cc)
	n.setConfState(cs)
	return nil
}

func (n *RaftNode) updateCommittedWatermark(entries []raftpb.Entry) {
	for _, entry := range entries {
		var proposal raftproto.Proposal
		err := proto.Unmarshal(entry.Data, &proposal)
		if err != nil {
			log.Fatalf("unmarshal entries error: %v", err)
		}
		if proposal.Mutations == nil {
			continue
		}
		wt := n.getBaseCommittedWatermark(proposal.Mutations.BaseId)
		if proposal.Mutations.CommitTs <= wt.DoneUntil() {
			continue
		}
		wt.Begin(proposal.Mutations.CommitTs)
		wt.Done(proposal.Mutations.CommitTs)
	}
}

func (n *RaftNode) checkpointAndSnapshot() {
	n.closer.AddRunning(1)
	defer n.closer.Done()

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	snapshotAfterEntries := uint64(snapshotAfterEntries)

	for {
		select {
		case <-ticker.C:
			if err := n.updateCheckpointIndex(); err != nil {
				log.Errorf("updating checkpoint error: %v", err)
			}

			if !n.AmLeader() {
				continue
			}
			// If leader doesn't have a snapshot, we should create one immediately.
			snap, err := n.Storage.Snapshot()
			if err != nil {
				log.Errorf("getting snapshot from wal error: %v", err)
				continue
			}
			// If we don't have a snapshot, or if there are too many applied entries in Raft,
			// calculate a new snapshot.
			calculate := raft.IsEmptySnap(snap)
			applied := n.applied.DoneUntil()
			calculate = calculate || applied >= snap.Metadata.Index+snapshotAfterEntries

			if calculate {
				err = n.proposeSnapshot()
				if err != nil {
					log.Errorf("propose snapshot error: %v", err)
				}
			}
		case <-n.closer.HasBeenClosed():
			log.Debugf("Stopping checkpoint.")
			n.Raft.Stop()
			return
		}
	}
}

func (n *RaftNode) updateCheckpointIndex() error {
	return n.Storage.SaveCheckpoint(n.applied.DoneUntil())
}

func (n *RaftNode) processRemoveBase() {
	n.closer.AddRunning(1)
	defer n.closer.Done()

	for {
		select {
		case <-n.closer.HasBeenClosed():
			return
		case uuid := <-n.removeBaseCh:
			err := kvstore.RemoveKvStore(uuid)
			if err != nil {
				log.Errorf("raft failed to remove base %s: %v", uuid, err)
			}
		}
	}
}

func (n *RaftNode) getLeaderCommitTs(baseId string) (uint64, error) {
	leaderId := GetLeader()
	if leaderId == 0 {
		return 0, ErrCannotGetLeader
	}
	addr, has := n.peerAddr(leaderId)
	if !has {
		return 0, fmt.Errorf("unable to get leader addr %d", leaderId)
	}
	peer, err := peerManager.getPeer(addr)
	if err != nil {
		return 0, fmt.Errorf("unable to get leader connection addr: %s error: %s", addr, err)
	}
	c := raftproto.NewRaftClient(peer.getConn())

	tsRsp, err := c.CommitTs(n.closer.Ctx(), &raftproto.CommitTsRequest{Id: baseId})
	if err != nil {
		return 0, err
	}
	return tsRsp.CommitTs, nil
}

type msgStream struct {
	to       uint64
	peer     *Peer
	msgCh    chan []byte
	closer   *z.Closer
	raftNode *RaftNode
}

// processSendMessages sends messages with rpc.
func (n *RaftNode) processSendMessages() {
	n.closer.AddRunning(1)
	defer n.closer.Done()

	streams := make(map[uint64]*msgStream)
	for {
		select {
		case <-n.closer.HasBeenClosed():
			log.Debugf("Stopping process send messages.")
			for _, s := range streams {
				s.release()
			}
			return
		case msg, ok := <-n.msgCh:
			if !ok {
				return
			}
			if msg == nil {
				continue
			}
			buf := new(bytes.Buffer)
			err := binary.Write(buf, binary.LittleEndian, uint32(len(msg.data)))
			if err != nil {
				log.Fatalf("process send message error: could not write data length: %v", err)
			}
			buf.Write(msg.data)

			var stream *msgStream
			if s, ok := streams[msg.to]; ok {
				stream = s
			} else {
				stream, err = n.createMsgStream(msg.to)
				if err != nil {
					log.Errorf("create msg stream err: %v", err)
					continue
				}
				streams[msg.to] = stream
			}
			stream.msgCh <- buf.Bytes()
		}
	}
}

func (n *RaftNode) createMsgStream(to uint64) (*msgStream, error) {
	addr, has := n.peerAddr(to)
	if !has {
		return nil, fmt.Errorf("unable to send Msg: don't have address of peer id: %d", to)
	}
	peer, err := peerManager.getPeer(addr)
	if err != nil {
		return nil, fmt.Errorf("unable to send Msg: id: %d, addr: %s: %s", to, addr, err)
	}
	s := &msgStream{
		msgCh:    make(chan []byte, 100),
		to:       to,
		peer:     peer,
		raftNode: n,
		closer:   z.NewCloser(1),
	}
	go s.startStreamMsg()
	return s, nil
}

func (s *msgStream) startStreamMsg() {
	defer s.closer.Done()

	var stream raftproto.Raft_MessageClient
	for {
		select {
		case <-s.closer.HasBeenClosed():
			return
		case data, ok := <-s.msgCh:
			if !ok {
				return
			}
			batch := &raftproto.RaftBatch{
				Context: s.raftNode.raftContext,
				Data:    data,
			}
			s.pickMore(batch)
			if stream == nil {
				if !s.peer.isHealthy() {
					log.Errorf("unable to send Msg: id: %d, addr: %s: %s", s.to, s.peer.Addr, ErrUnhealthyConnection)
					continue
				}
				c := raftproto.NewRaftClient(s.peer.getConn())
				out, err := c.Message(s.closer.Ctx())
				if err != nil {
					log.Errorf("stream msg to %d error: %v", s.to, err)
					continue
				}
				stream = out
			}

			if err := stream.Send(batch); err != nil {
				switch {
				case status.Code(err) == codes.Unavailable:
					log.Errorf("reporting node: %d addr: %s as unreachable.", s.to, s.peer.Addr)
					s.raftNode.Raft.ReportUnreachable(s.to)
					s.peer.setUnhealthy()
				default:
				}
				// We don't need to do anything if we receive any error while sending message.
				// RAFT would automatically retry.
				log.Errorf("send msg to %d error: %s", s.to, err)
				stream = nil
			}
		}
	}
}

func (s *msgStream) release() {
	close(s.msgCh)
	s.closer.SignalAndWait()
}

func (s *msgStream) pickMore(batch *raftproto.RaftBatch) {
	for {
		if len(batch.Data) > messageBatchSoftLimit {
			return
		}
		select {
		case data, ok := <-s.msgCh:
			if !ok {
				return
			}
			batch.Data = append(batch.Data, data...)
		default:
			return
		}
	}
}

func (n *RaftNode) send(msg *raftpb.Message) {
	if msg.Type == raftpb.MsgSnap {
		msg.Snapshot.Metadata.ConfState = *n.getConfState()
	}

	failpoint.Inject("failed_to_append", func() {
		if msg.Type == raftpb.MsgApp {
			log.Fatalf("failed_to_append")
		}
	})

	data, err := msg.Marshal()
	if err != nil {
		log.Fatalf("Send msg error: marshal error: %v", err)
	}

	n.msgCh <- &raftMsg{to: msg.To, data: data}
}

// used for install Snapshot
type badgerWriter interface {
	Write(buf *z.Buffer) error
	Flush() error
}

// InstallSnapshot  Raft main loop will call this function if the node needs to install a snapshot.
func (n *RaftNode) installSnapshot(snap *raftproto.Snapshot) error {
	addr := snap.Context.GetAddr()

	p, err := peerManager.getPeer(addr)
	if err != nil {
		return fmt.Errorf("cannot find peer with addr %s: %w", addr, err)
	}
	c := raftproto.NewRaftClient(p.getConn())

	stream, err := c.StreamSnapshot(n.closer.Ctx())
	if err != nil {
		return err
	}
	msg := &raftproto.SnapshotMsg{
		Snap:     snap,
		Receiver: n.ID,
	}
	if err := stream.Send(msg); err != nil {
		return err
	}
	for _, baseSnap := range snap.BaseSnaps {
		err := writeSnapshotToKv(baseSnap, stream, n.closer.Ctx())
		if err != nil {
			return err
		}
		cWt := n.getBaseCommittedWatermark(baseSnap.Id)
		aWt := n.getBaseAppliedWatermark(baseSnap.Id)
		cWt.SetDoneUntil(baseSnap.SnapshotTs)
		aWt.SetDoneUntil(baseSnap.SnapshotTs)
	}
	n.applied.SetDoneUntil(snap.Index)
	return nil
}

func writeSnapshotToKv(baseSnap *raftproto.BaseSnap, stream raftproto.Raft_StreamSnapshotClient, ctx context.Context) error {
	var writer badgerWriter
	store, err := kvstore.GetKvStore(baseSnap.Id, true, kvstore.RaftBadgerOption)
	if err != nil {
		return fmt.Errorf("could not install snapshot: %w", err)
	}
	defer store.Close(false)

	if baseSnap.SinceTs == 0 {
		sw := store.StreamWriter()
		if err := sw.Prepare(); err != nil {
			return err
		}
		defer sw.Cancel()
		writer = sw
	} else {
		writer = store.NewManagedWriteBatch()
	}

	size := 0
	for {
		data, err := stream.Recv()
		if err != nil {
			return err
		}
		if data.Done {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		size += len(data.Data)

		buf := z.NewBufferSlice(data.Data)
		if err := writer.Write(buf); err != nil {
			return err
		}
	}

	if err := writer.Flush(); err != nil {
		return err
	}
	// Send an acknowledgement back to the leader.
	if err := stream.Send(&raftproto.SnapshotMsg{Done: true}); err != nil {
		return err
	}

	log.Debugf("installed kvstore %s snapsot finished with data size", humanize.IBytes(uint64(size)))
	return nil
}

func (n *RaftNode) proposeSnapshot() error {
	snap, err := n.calculateSnapshot()
	if err != nil {
		return fmt.Errorf("calculate snapshot error: %w", err)

	}
	if snap == nil {
		return nil
	}
	proposal := raftproto.Proposal{
		Snapshot: snap,
	}
	buffer, err := proto.Marshal(&proposal)
	if err != nil {
		return fmt.Errorf("marshal proposal error: %w", err)
	}
	return n.Raft.Propose(n.closer.Ctx(), buffer)
}

// calculateSnapshot it will only work on the leader.
// leader will calculate the snapshot index, and send to followers with a special proposal (it's not install snapshot!!)
// followers receive the proposal will create their own snapshot by the snapshot index without recalculation.
func (n *RaftNode) calculateSnapshot() (*raftproto.Snapshot, error) {
	first, err := n.Storage.FirstIndex()
	if err != nil {
		return nil, err
	}

	rsnap, err := n.Storage.Snapshot()
	if err != nil {
		return nil, err
	}

	appliedIndex := n.applied.DoneUntil()
	if int(appliedIndex-first) < 1 {
		return nil, nil
	}

	appliedTsMap, err := n.getLatestTsMap(first, appliedIndex, &rsnap)
	if err != nil {
		return nil, err
	}
	baseSnaps := make([]*raftproto.BaseSnap, 0)
	for baseId, ts := range appliedTsMap {
		baseSnaps = append(baseSnaps, &raftproto.BaseSnap{
			SnapshotTs: ts,
			Id:         baseId,
		})
	}
	result := &raftproto.Snapshot{
		Context:   n.raftContext,
		Index:     appliedIndex,
		BaseSnaps: baseSnaps,
	}

	return result, nil
}

func (n *RaftNode) getLatestTsMap(lo, hi uint64, rsnap *raftpb.Snapshot) (map[string]uint64, error) {
	baseCommitTsMap := make(map[string]uint64)
	// Trying to retrieve all entries at once might cause out-of-memory issues in
	// cases where the Raft log is too big to fit into memory. Instead of retrieving
	// all entries at once, retrieve it in batches of 64MB.
	for batchHi := hi; batchHi >= lo; {
		entries, err := n.Storage.Entries(lo, batchHi+1, 256<<20)
		if err != nil {
			return nil, err
		}
		// Exit early from the loop if no entries were found.
		if len(entries) == 0 {
			break
		}

		batchHi = entries[0].Index - 1

		for i := len(entries) - 1; i >= 0; i-- {
			entry := entries[i]
			if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
				continue
			}
			var proposal raftproto.Proposal
			if err := proto.Unmarshal(entry.Data, &proposal); err != nil {
				return nil, err
			}

			if proposal.Mutations != nil {
				// We get every base's max commit ts.
				// Since we traverse from back to front, we only record the first one we encounter.
				baseId := proposal.Mutations.GetBaseId()
				if _, ok := baseCommitTsMap[baseId]; ok {
					continue
				} else {
					baseCommitTsMap[baseId] = proposal.Mutations.GetCommitTs()
				}
			}

		}
	}

	if rsnap == nil {
		return baseCommitTsMap, nil
	}

	var snap raftproto.Snapshot
	if err := proto.Unmarshal(rsnap.Data, &snap); err != nil {
		return nil, err
	}
	baseSnaps := snap.GetBaseSnaps()
	for _, baseSnap := range baseSnaps {
		if _, ok := baseCommitTsMap[baseSnap.Id]; ok {
			continue
		}
		baseCommitTsMap[baseSnap.Id] = baseSnap.SnapshotTs
	}

	return baseCommitTsMap, nil
}

func (n *RaftNode) WaitForTsApplied(ctx context.Context, baseId string, ts uint64) error {
	wt := n.getBaseAppliedWatermark(baseId)
	return wt.WaitForMark(ctx, ts)
}

// getBaseCommittedWatermark
// We don't lock directly, but use read-write locks,
// because if the base doesn't exist in the map,
// we do double checks to ensure that there is only one watermark per base.
// And In most cases, we just get watermark from the watermark map, which can improve performance by only acquiring read locks.
func (n *RaftNode) getBaseCommittedWatermark(baseId string) *y.WaterMark {
	n.baseCommittedWatermarkMutex.RLock()
	if wt, ok := n.baseCommittedWatermarks[baseId]; ok {
		n.baseCommittedWatermarkMutex.RUnlock()
		return wt
	} else {
		n.baseCommittedWatermarkMutex.RUnlock()
		n.baseCommittedWatermarkMutex.Lock()
		defer n.baseCommittedWatermarkMutex.Unlock()
		// double check.
		if wt, ok := n.baseCommittedWatermarks[baseId]; ok {
			return wt
		} else {
			wt := y.WaterMark{Name: fmt.Sprintf("%s commit-water-mark", baseId)}
			wt.Init(nil)
			n.baseCommittedWatermarks[baseId] = &wt
			return &wt
		}
	}
}

func (n *RaftNode) getBaseAppliedWatermark(baseId string) *y.WaterMark {
	n.baseAppliedWatermarkMutex.RLock()
	if wt, ok := n.baseAppliedWatermarks[baseId]; ok {
		n.baseAppliedWatermarkMutex.RUnlock()
		return wt
	} else {
		n.baseAppliedWatermarkMutex.RUnlock()
		n.baseAppliedWatermarkMutex.Lock()
		defer n.baseAppliedWatermarkMutex.Unlock()
		// double check.
		if wt, ok := n.baseAppliedWatermarks[baseId]; ok {
			return wt
		} else {
			wt := y.WaterMark{Name: fmt.Sprintf("%s applied-water-mark", baseId)}
			wt.Init(nil)
			n.baseAppliedWatermarks[baseId] = &wt
			return &wt
		}
	}
}

// GetLatestCommitTs retrieves the latest commit ts for a base from raft log.
func (n *RaftNode) GetLatestCommitTs(baseId string) uint64 {
	wt := n.getBaseCommittedWatermark(baseId)
	return wt.DoneUntil()
}

// Propose try to commit a mutations.
// It will try 3 times and more timeouts are allocated each time.
// An error will be returned if all retries are timeout.
func (n *RaftNode) Propose(ctx context.Context, mutations *raftproto.Mutations) error {
	if !n.AmLeader() {
		lead := n.Raft.Status().Lead
		_, ok := n.peerAddr(lead)
		if !ok {
			return fmt.Errorf("only leader could Propose, but leader unreacheable")
		}
		return fmt.Errorf("only leader could Propose, current leader id: %d", lead)
	}

	proposal := raftproto.Proposal{
		Mutations: mutations,
	}
	buffer, _ := proto.Marshal(&proposal)

	wt := n.getBaseAppliedWatermark(mutations.BaseId)
	duration := time.Second
	for i := 0; i < 3; i++ {
		err := n.Raft.Propose(n.closer.Ctx(), buffer)
		if err != nil {
			return err
		}

		ctx, cancel := context.WithTimeout(ctx, duration)
		err = wt.WaitForMark(ctx, mutations.CommitTs)
		if err != nil {
			log.Debugf("%d propose timeout, retrying", i+1)
			// We reserve more time for each timeout.
			duration = duration << 1
		} else {
			cancel()

			failpoint.Inject("break_after_commit_success", func() {
				log.Fatalf("break_after_commit_success")
			})

			return nil
		}
		cancel()
	}
	return errors.New("propose error: commit_ts apply timeout")
}

func (n *RaftNode) ProposeRemoveBase(uuid string) error {
	if !n.AmLeader() {
		lead := n.Raft.Status().Lead
		_, ok := n.peerAddr(lead)
		if !ok {
			return fmt.Errorf("only leader could Propose, but leader unreacheable")
		}
		return fmt.Errorf("only leader could Propose, current leader id: %d", lead)
	}
	proposal := raftproto.Proposal{
		RemoveBase: &raftproto.RemoveBase{
			Id: uuid,
		},
	}
	buffer, _ := proto.Marshal(&proposal)

	err := n.Raft.Propose(n.closer.Ctx(), buffer)
	if err != nil {
		return err
	}

	return nil
}

// ProposeConfChange propose a group member change event.
func (n *RaftNode) ProposeConfChange(t raftpb.ConfChangeType, nodeID uint64, rc *raftproto.RaftContext) error {
	if !n.AmLeader() {
		lead := n.Raft.Status().Lead
		_, ok := n.peerAddr(lead)
		if !ok {
			return fmt.Errorf("only leader could Propose, but leader unreacheable")
		}
		return fmt.Errorf("only leader could Propose, current leader id: %d", lead)
	}

	ctxBts, err := proto.Marshal(rc)
	if err != nil {
		log.Fatalf("marshal raftConext error: %v", err)
	}

	cc := raftpb.ConfChange{
		NodeID:  nodeID,
		Type:    t,
		Context: ctxBts,
	}

	return n.Raft.ProposeConfChange(n.closer.Ctx(), cc)
}

func (n *RaftNode) getLeader() uint64 {
	return n.Raft.Status().Lead
}
