package datagroup

import (
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/clusterpb"
	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	ErrMigrateTerminate = errors.New("target data group leader change")
)

type RpcConn struct {
	ctx  context.Context
	conn *grpc.ClientConn
}

func newRpcConn(ctx context.Context, id int) (*RpcConn, error) {
	group, err := etcd.GetDataGroup(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get data group %d: %w", id, err)
	} else if group == nil {
		return nil, fmt.Errorf("data group %d not found", id)
	}

	addr, err := group.GetLeaderAddr(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("failed to get data group addr: %w", err)
	}
	var conn *grpc.ClientConn

	if option.RPC.EnableTLS {
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(option.Others.ClientCred))
		if err != nil {
			return nil, fmt.Errorf("failed to dial grpc server: %w", err)
		}
	} else {
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("failed to dial grpc server: %w", err)
		}
	}

	return &RpcConn{ctx: ctx, conn: conn}, nil
}

func (conn *RpcConn) close() {
	conn.conn.Close()
}

func (conn *RpcConn) ping() error {
	ctx, cancel := context.WithTimeout(conn.ctx, DefaultTimeout)
	defer cancel()

	req := &clusterpb.PingRequest{}
	_, err := clusterpb.NewMigrationClient(conn.conn).Ping(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to call rpc: %w", err)
	}

	return nil
}

// listPartitionBases returns base ids of a remote partition.
func (conn *RpcConn) listPartitionBases(id string, lock bool) ([]string, error) {
	ctx, cancel := context.WithTimeout(conn.ctx, DefaultTimeout)
	defer cancel()

	req := &clusterpb.ListPartitionBasesRequest{PartitionId: id, Lock: lock}
	rsp, err := clusterpb.NewMigrationClient(conn.conn).ListPartitionBases(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to call rpc: %w", err)
	}

	if rsp.ErrNotLeader {
		return nil, ErrMigrateTerminate
	}

	return rsp.BaseIds, nil
}

func (conn *RpcConn) unlockPartition(id string) {
	ctx, cancel := context.WithTimeout(conn.ctx, DefaultTimeout)
	defer cancel()

	req := &clusterpb.UnlockPartitionRequest{PartitionId: id}
	clusterpb.NewMigrationClient(conn.conn).UnlockPartition(ctx, req)
}

// updatePartitionAssign notifies the end of partition migration and updates
// the partition assignment.
func (conn *RpcConn) updatePartitionAssign(id string) error {
	ctx, cancel := context.WithTimeout(conn.ctx, DefaultTimeout)
	defer cancel()

	req := &clusterpb.UpdatePartitionAssignRequest{PartitionId: id}
	rsp, err := clusterpb.NewMigrationClient(conn.conn).UpdatePartitionAssign(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to call rpc: %w", err)
	}

	if rsp.ErrNotLeader {
		return ErrMigrateTerminate
	}

	return nil
}

// syncBase returns a backup file of the base synced from remote if no error.
func (conn *RpcConn) syncBase(id string, since_ts uint64) (*os.File, error) {
	ctx, cancel := context.WithCancel(conn.ctx)
	defer cancel()
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	defer timer.Stop()

	req := &clusterpb.SyncBaseRequest{BaseId: id, SinceTs: since_ts}
	stream, err := clusterpb.NewMigrationClient(conn.conn).SyncBase(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to call rpc: %w", err)
	}

	r := newStreamReader(stream, timer)
	z, err := zlib.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("failed to open zlib reader: %w", err)
	}

	file, err := os.CreateTemp(tmpDir, "sync-base.*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp file: %w", err)
	}

	_, err = io.Copy(file, z)
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, fmt.Errorf("failed to copy stream data: %w", err)
	}

	err = z.Close()
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, fmt.Errorf("failed to close zlib reader: %w", err)
	}

	_, err = file.Seek(0, io.SeekStart)
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, fmt.Errorf("failed to seek temp file: %w", err)
	}

	return file, nil
}

type streamReader struct {
	Stream clusterpb.Migration_SyncBaseClient
	Timer  *time.Timer

	buf []byte
}

func newStreamReader(stream clusterpb.Migration_SyncBaseClient, timer *time.Timer) *streamReader {
	return &streamReader{Stream: stream, Timer: timer}
}

func (r *streamReader) Read(data []byte) (int, error) {
	if len(r.buf) == 0 {
		r.Timer.Reset(DefaultTimeout)
		rsp, err := r.Stream.Recv()
		if errors.Is(err, io.EOF) {
			return 0, err
		} else if err != nil {
			return 0, fmt.Errorf("failed to receive stream base response: %w", err)
		}
		if rsp.ErrNotLeader {
			return 0, ErrMigrateTerminate
		}
		r.buf = rsp.Data
	}

	n := copy(data, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}
