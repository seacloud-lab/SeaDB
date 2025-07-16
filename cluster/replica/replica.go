package replica

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/etcd/raft/v3/raftpb"
	"google.golang.org/grpc"
)

var (
	Join bool

	rpcServer raftproto.RaftServer

	raftNode            *RaftNode
	raftCloser          *z.Closer
	ErrRaftNotAvailable = errors.New("the raft node is not available now")
	ErrNotAllowed       = errors.New("this should be processed by leader")
	ErrCannotGetLeader  = errors.New("could not get leader")
)

func Init(_snapshotAfterEntries int) {
	initPeerManager()
	raftCloser = z.NewCloser(1)
	snapshotAfterEntries = _snapshotAfterEntries

	rpcServer = NewRaftServer()
}

func StartServer(raftId uint64, peers map[uint64]string, grpcServer *grpc.Server, walDir string, raftLogDir string, logLevel string) {

	rc := &raftproto.RaftContext{
		Id:    raftId,
		Group: 0,
		Addr:  peers[raftId],
	}

	logger, err := initRaftLogger(path.Join(raftLogDir, "raft_log"), logLevel)
	if err != nil {
		log.Fatalf("could not init raft logger: %v", err)
	}

	raftNode = NewRaftNode(rc, raftCloser, walDir, peers, logger)
	raftNode.InitAndStart()

	raftproto.RegisterRaftServer(grpcServer, rpcServer)
}

func initRaftLogger(dir string, loglevel string) (*log.Logger, error) {
	name := filepath.Join(dir, "raft.log")
	err := os.MkdirAll(dir, os.ModePerm)
	if err != nil {
		return nil, err
	}

	file, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0666)
	if err != nil {
		if os.IsNotExist(err) {
			file, err = os.Create(name)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to open %s: %w", name, err)
	}

	logger := log.New()
	logger.SetOutput(file)
	level, err := log.ParseLevel(loglevel)
	if err != nil {
		return nil, fmt.Errorf("failed to set log level: %w", err)
	}
	logger.SetLevel(level)
	return logger, nil
}

func ShoutDown() {
	raftCloser.SignalAndWait()

	shutdownPeerManager()
}

func Propose(ctx context.Context, mutations *raftproto.Mutations) error {
	if !raftNode.Available() {
		return ErrRaftNotAvailable
	}
	return raftNode.Propose(ctx, mutations)
}

func ProposeRemoveBase(uuid string) error {
	if !raftNode.Available() {
		return ErrRaftNotAvailable
	}
	return raftNode.ProposeRemoveBase(uuid)
}

func WaitForTsApplied(ctx context.Context, baseId string, ts uint64) error {
	if !raftNode.Available() {
		return ErrRaftNotAvailable
	}
	return raftNode.WaitForTsApplied(ctx, baseId, ts)
}

func GetLatestCommitTs(baseId string) (uint64, error) {
	if !raftNode.Available() {
		return 0, ErrRaftNotAvailable
	}
	return raftNode.GetLatestCommitTs(baseId), nil
}

func GetLeaderCommitTs(baseId string) (uint64, error) {
	if !raftNode.Available() {
		return 0, ErrRaftNotAvailable
	}
	return raftNode.getLeaderCommitTs(baseId)
}

func GetRaftNode() *RaftNode {
	return raftNode
}

func AmLeader() bool {
	if !option.Raft.EnableReplica {
		return true
	}
	return raftNode.AmLeader()
}

func ProposeAddNode(nodeId uint64, addr string) error {
	if !raftNode.Available() {
		return ErrRaftNotAvailable
	}

	rc := &raftproto.RaftContext{
		Id:    nodeId,
		Group: 0,
		Addr:  addr,
	}
	return raftNode.ProposeConfChange(raftpb.ConfChangeAddNode, nodeId, rc)
}

func ProposeRemoveNode(nodeId uint64) error {
	if !raftNode.Available() {
		return ErrRaftNotAvailable
	}
	return raftNode.ProposeConfChange(raftpb.ConfChangeRemoveNode, nodeId, &raftproto.RaftContext{})
}

func GetLeader() uint64 {
	if raftNode == nil {
		return 0
	}
	return raftNode.getLeader()
}
