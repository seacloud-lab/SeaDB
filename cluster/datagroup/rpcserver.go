package datagroup

import (
	"compress/zlib"
	"context"
	"fmt"
	"net"
	"runtime/debug"
	"strings"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/clusterpb"
	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/kvstore"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	grpcServerCloser *z.Closer
	grpcServer       *grpc.Server
)

func serveDataGroupRPC(ln net.Listener) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("data group server goroutine crashed: %v\n%s", err, debug.Stack())
		}
		grpcServerCloser.Done()
	}()

	clusterpb.RegisterMigrationServer(grpcServer, new(migrationServer))
	err := grpcServer.Serve(ln)
	if err != nil {
		log.Errorf("failed to serve data group server: %v", err)
	}
}

type migrationServer struct {
	clusterpb.UnimplementedMigrationServer
}

func (s *migrationServer) Ping(ctx context.Context, req *clusterpb.PingRequest) (*clusterpb.PingResponse, error) {
	var rsp clusterpb.PingResponse
	return &rsp, nil
}

func (s *migrationServer) ListPartitionBases(ctx context.Context, req *clusterpb.ListPartitionBasesRequest) (*clusterpb.ListPartitionBasesResponse, error) {

	if !replica.AmLeader() {
		return &clusterpb.ListPartitionBasesResponse{
			ErrNotLeader: true,
		}, nil
	}

	migration, err := etcd.GetMigration(ctx, req.PartitionId)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get migration %s: %v", req.PartitionId, err))
	} else if migration == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s not found", req.PartitionId))
	} else if migration.From != option.Cluster.DataGroupID {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s does not match data group %d", req.PartitionId, option.Cluster.DataGroupID))
	}

	// Lock the partition to prevent any future modifications, then wait for
	// the currently running write requests to finish.
	if req.Lock {
		ctx, cancel := context.WithCancel(autoReleaseCloser.Ctx())
		err := partition.LockPartition(req.PartitionId, cancel)
		if err != nil {
			return nil, status.Error(codes.NotFound, fmt.Sprint(err))
		}
		autoReleaseCloser.AddRunning(1)
		go autoRelease(ctx, req.PartitionId, migration.To)
	}

	ids, err := bm.GetBaseList()
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get base list: %v", err))
	}

	var rsp clusterpb.ListPartitionBasesResponse
	for _, id := range ids {
		if strings.HasPrefix(id, req.PartitionId) {
			rsp.BaseIds = append(rsp.BaseIds, id)
		}
	}

	return &rsp, nil
}

func (s *migrationServer) UnlockPartition(ctx context.Context, req *clusterpb.UnlockPartitionRequest) (*clusterpb.UnlockPartitionResponse, error) {

	migration, err := etcd.GetMigration(ctx, req.PartitionId)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get migration %s: %v", req.PartitionId, err))
	} else if migration == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s not found", req.PartitionId))
	} else if migration.From != option.Cluster.DataGroupID {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s does not match data group %d", req.PartitionId, option.Cluster.DataGroupID))
	}

	err = partition.UnlockPartition(req.PartitionId)
	if err != nil {
		return nil, status.Error(codes.NotFound, fmt.Sprint(err))
	}

	var rsp clusterpb.UnlockPartitionResponse
	return &rsp, nil
}

func (s *migrationServer) UpdatePartitionAssign(ctx context.Context, req *clusterpb.UpdatePartitionAssignRequest) (*clusterpb.UpdatePartitionAssignResponse, error) {
	if !replica.AmLeader() {
		return &clusterpb.UpdatePartitionAssignResponse{
			ErrNotLeader: true,
		}, nil
	}

	migration, err := etcd.GetMigration(ctx, req.PartitionId)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get migration %s: %v", req.PartitionId, err))
	} else if migration == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s not found", req.PartitionId))
	} else if migration.From != option.Cluster.DataGroupID {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("migration %s does not match data group %d", req.PartitionId, option.Cluster.DataGroupID))
	}

	p := partition.GetPartition(req.PartitionId)

	// If the partition is unlocked, we return an error and retry migration.
	if p == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("partition %s not found", req.PartitionId))
	} else if !p.ReadOnly {
		return nil, status.Error(codes.Aborted, fmt.Sprintf("partition %s is unlocked", req.PartitionId))
	}

	err = etcd.CloseMigration(ctx, migration)
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to close migration %s: %v", req.PartitionId, err))
	}

	// After deleting the migration key in etcd, the migration is guaranteed to
	// be success. We print a log here and clean up the partition.
	log.Infof("partition %s has been migrated to data group %d", req.PartitionId, migration.To)

	// bm.BackupBase() requires the partition exists, so we defer the deletion.
	defer partition.DeletePartition(req.PartitionId)

	ids, err := bm.GetBaseList()
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get base list: %v", err))
	}
	for _, id := range ids {
		if strings.HasPrefix(id, req.PartitionId) {
			// The base is backed up here to prevent accidentally losing data
			// during migration.
			if option.Backup.DtableStorageServerUrl != "" {
				if err := bm.BackupBase(id); err != nil {
					log.Errorf("failed to back up base %s when updating partition assign: %v", id, err)
					continue
				}
			}
			if err := kvstore.RemoveKvStore(id); err != nil {
				log.Errorf("failed to remove base %s when updating partition assign: %v", id, err)
			}
			if err := metabase.RemoveBase(id); err != nil {
				log.Errorf("failed to remove base %s in metabase when updating partition assign: %v", id, err)
			}
		}
	}

	var rsp clusterpb.UpdatePartitionAssignResponse
	return &rsp, nil
}

func (s *migrationServer) SyncBase(req *clusterpb.SyncBaseRequest, stream clusterpb.Migration_SyncBaseServer) error {
	if !replica.AmLeader() {
		return stream.Send(&clusterpb.SyncBaseResponse{
			ErrNotLeader: true,
		})
	}

	w := newStreamWriter(stream)
	z, _ := zlib.NewWriterLevel(w, zlib.BestSpeed)

	base, err := bm.GetBase(req.BaseId, false)
	if err != nil {
		return status.Error(codes.Internal, fmt.Sprintf("failed to get base %s: %v", req.BaseId, err))
	}
	defer base.Close(true)

	_, err = base.Backup(z, req.SinceTs)
	if err != nil {
		return status.Error(codes.Internal, fmt.Sprintf("failed to back up base %s: %v", req.BaseId, err))
	}

	err = z.Close()
	if err != nil {
		return status.Error(codes.Internal, fmt.Sprintf("failed to flush zlib writer: %v", err))
	}

	err = w.Flush()
	if err != nil {
		return status.Error(codes.Internal, fmt.Sprintf("failed to flush stream writer: %v", err))
	}

	return nil
}

type streamWriter struct {
	Stream clusterpb.Migration_SyncBaseServer

	buf []byte
}

func newStreamWriter(stream clusterpb.Migration_SyncBaseServer) *streamWriter {
	return &streamWriter{Stream: stream}
}

func (w *streamWriter) Write(data []byte) (int, error) {
	w.buf = append(w.buf, data...)

	var n int
	for len(w.buf) >= 1<<20 {
		rsp := &clusterpb.SyncBaseResponse{Data: w.buf[:1<<20]}
		err := w.Stream.Send(rsp)
		if err != nil {
			return 0, fmt.Errorf("failed to send response: %w", err)
		}
		w.buf = w.buf[1<<20:]
		n += 1 << 20
	}

	return n, nil
}

func (w *streamWriter) Flush() error {
	rsp := &clusterpb.SyncBaseResponse{Data: w.buf}
	err := w.Stream.Send(rsp)
	if err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}
	w.buf = w.buf[:0]
	return nil
}

// autoRelease releases read-only partition lock when the remote is offline.
func autoRelease(ctx context.Context, id string, groupID int) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("auto release goroutine crashed: %v\n%s", err, debug.Stack())
		}
		autoReleaseCloser.Done()
	}()

	var (
		errCount int
		err      error
		conn     *RpcConn
	)
	for errCount < 3 {
		timer := time.NewTimer(time.Second * 10)
		select {
		case <-timer.C:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return
		}

		if conn == nil {
			conn, err = newRpcConn(ctx, groupID)
			if err != nil {
				errCount++
				continue
			}
			defer conn.close()
		}

		err = conn.ping()
		if err != nil {
			errCount++
			continue
		}

		errCount = 0
	}

	partition.UnlockPartition(id)
}

func serveRepairRPC(ln net.Listener) error {
	clusterpb.RegisterRecoveryServer(grpcServer, new(recoveryServer))
	err := grpcServer.Serve(ln)
	if err != nil {
		return fmt.Errorf("failed to serve gRPC server: %w", err)
	}
	return nil
}

type recoveryServer struct {
	clusterpb.UnimplementedRecoveryServer
}

func (s *recoveryServer) ListLocalBases(ctx context.Context, req *clusterpb.ListLocalBasesRequest) (*clusterpb.ListLocalBasesResponse, error) {
	ids, err := bm.GetBaseList()
	if err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get base list: %v", err))
	}

	var rsp clusterpb.ListLocalBasesResponse
	for _, id := range ids {
		base, err := bm.GetBase(id, false)
		if err != nil {
			return nil, status.Error(codes.Internal, fmt.Sprintf("failed to get base %s: %v", id, err))
		}
		rsp.Bases = append(rsp.Bases, &clusterpb.ListLocalBasesResponse_Base{
			BaseId: id,
			MaxTs:  base.MaxVersion(),
		})
		base.Close(true)
	}

	return &rsp, nil
}
