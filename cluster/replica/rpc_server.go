package replica

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/storage/kvstore"

	"github.com/dgraph-io/ristretto/z"
	"github.com/pingcap/failpoint"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrNoNode = status.Error(codes.Internal, "No raft node has been set up yet")
)

type raftServer struct {
	raftproto.UnimplementedRaftServer
}

func NewRaftServer() raftproto.RaftServer {
	return &raftServer{}
}

func (s *raftServer) Ping(context.Context, *raftproto.Data) (*raftproto.Data, error) {
	return &raftproto.Data{}, nil
}

func (s *raftServer) Heartbeat(_ *raftproto.Data, stream raftproto.Raft_HeartbeatServer) error {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()

	ctx := stream.Context()
	info := raftproto.HealthInfo{
		Ok: true,
	}
	for {
		select {
		case <-ctx.Done():
			{
				return ctx.Err()
			}
		case <-ticker.C:
			{
				if err := stream.Send(&info); err != nil {
					return err
				}
			}
		}
	}
}

func (s *raftServer) Message(server raftproto.Raft_MessageServer) error {
	ctx := server.Context()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var rc *raftproto.RaftContext
	for {
		batch, err := server.Recv()
		if err != nil {
			return err
		}
		node := raftNode
		if node == nil || node.Raft == nil {
			return ErrNoNode
		}

		if batch.Data == nil {
			continue
		}
		data := batch.Data
		if err := node.processMsg(ctx, data, rc); err != nil {
			log.Errorf("process message from group[%d] error: %v", node.GroupId, err)
			return err
		}
	}

}

func (n *RaftNode) processMsg(ctx context.Context, data []byte, rc *raftproto.RaftContext) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	for idx := 0; idx < len(data); {
		if len(data[idx:]) <= 4 {
			log.Fatalf("Slice left of size: %v. Expected at least 4.", len(data[idx:]))
		}

		sz := int(binary.LittleEndian.Uint32(data[idx : idx+4]))
		idx += 4
		msg := raftpb.Message{}
		if idx+sz > len(data) {
			return status.Error(codes.InvalidArgument, fmt.Sprintf(
				"Invalid query. Specified size %v overflows slice [%v,%v)\n",
				sz, idx, len(data)))
		}
		if err := msg.Unmarshal(data[idx : idx+sz]); err != nil {
			log.Fatalf("msg send receive error: unmarshal error: %v", err)
		}

		failpoint.Inject("ignore_MsgApp", func() {
			if msg.Type == raftpb.MsgApp {
				idx += sz
				failpoint.Continue()
			}
		})

		if err := n.Raft.Step(ctx, msg); err != nil {
			return status.Error(codes.Internal, errors.Wrapf(err, "error while Raft.Step from %#x", rc.GetId()).Error())
		}
		idx += sz
	}
	return nil
}

func (s *raftServer) StreamSnapshot(stream raftproto.Raft_StreamSnapshotServer) error {
	snap, err := stream.Recv()
	if err != nil {
		return err
	}

	node := raftNode

	if node == nil || node.Raft == nil {
		return ErrNoNode
	}
	if err := doStreamSnapshot(snap.Snap, stream); err != nil {
		log.Errorf("group[%d] streaming snapshot failed: %v", node.GroupId, err)
		node.Raft.ReportSnapshot(snap.Receiver, raft.SnapshotFailure)
		return err
	}

	return nil
}

func doStreamSnapshot(snap *raftproto.Snapshot, out raftproto.Raft_StreamSnapshotServer) error {
	// we have multi bases need to send, we do that one by one.
	for _, baseSnap := range snap.BaseSnaps {

		store, err := kvstore.GetKvStore(baseSnap.Id, true, kvstore.RaftBadgerOption)
		if err != nil {
			return status.Error(codes.Internal, fmt.Sprintf("Can not open badger Db %s err: %v", baseSnap.Id, err))
		}

		stream := store.Stream(baseSnap.SnapshotTs)
		stream.LogPrefix = "Sending Snapshot"
		stream.KeyToList = nil
		stream.Send = func(buf *z.Buffer) error {
			data := &raftproto.SnapshotData{Data: buf.Bytes()}
			return out.Send(data)
		}
		stream.SinceTs = baseSnap.SinceTs

		if err := stream.Orchestrate(out.Context()); err != nil {
			return status.Error(codes.Internal, errors.Wrapf(err, "error while stream snapshot").Error())
		}

		done := &raftproto.SnapshotData{
			Done: true,
		}

		if err := out.Send(done); err != nil {
			return err
		}

		ack, err := out.Recv()
		if err != nil {
			return err
		}

		log.Debugf("kvstore %s received snapshot stream with done: %v", baseSnap.Id, ack.Done)
		store.Close(false)
	}
	return nil
}

func (s *raftServer) CommitTs(ctx context.Context, request *raftproto.CommitTsRequest) (*raftproto.CommitTsResponse, error) {
	if !raftNode.AmLeader() {
		return nil, status.Error(codes.Internal, "target node is not leader")
	}
	ts := raftNode.GetLatestCommitTs(request.Id)
	return &raftproto.CommitTsResponse{CommitTs: ts}, nil
}
