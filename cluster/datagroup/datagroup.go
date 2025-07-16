package datagroup

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
)

const (
	// DefaultTimeout is the timeout limit for rpc calls.
	DefaultTimeout = time.Second * 10
)

var (
	tmpDir string

	backgroundHeartbeatCloser *z.Closer
	backgroundAggregateCloser *z.Closer
	backgroundMigrateCloser   *z.Closer
	autoReleaseCloser         *z.Closer
)

func Init() error {
	if !partition.ClusterEnabled() {
		return nil
	}

	err := etcd.Init(option.Cluster.EtcdEndpoints)
	if err != nil {
		return fmt.Errorf("failed to init etcd client: %w", err)
	}

	tmpDir = filepath.Join(option.Storage.DataDir, "tmp")
	err = os.MkdirAll(tmpDir, 0777)
	if err != nil {
		return fmt.Errorf("failed to create temp dir: %w", err)
	}

	ids, err := etcd.ListPartitionIDs(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list partition ids: %w", err)
	}
	partition.AddPartitions(ids[option.Cluster.DataGroupID]...)

	group, err := etcd.GetDataGroup(context.Background(), option.Cluster.DataGroupID)
	if err != nil {
		return fmt.Errorf("failed to get data group: %w", err)
	} else if group == nil {
		return fmt.Errorf("data group %d not found", option.Cluster.DataGroupID)
	}

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", group.RpcPort))
	if err != nil {
		return fmt.Errorf("failed to listen peer address: %w", err)
	}

	if option.RPC.EnableTLS {
		grpcServer = grpc.NewServer(grpc.Creds(option.Others.ServerCred))
	} else {
		grpcServer = grpc.NewServer()
	}

	grpcServerCloser = z.NewCloser(1)

	err = InitReplica(grpcServer)
	if err != nil {
		return fmt.Errorf("failed to start raft node: %w", err)
	}

	go serveDataGroupRPC(ln)

	autoReleaseCloser = z.NewCloser(0)

	backgroundMigrateCloser = z.NewCloser(1)
	go backgroundMigrate()

	backgroundAggregateCloser = z.NewCloser(1)
	go backgroundAggregate()

	backgroundHeartbeatCloser = z.NewCloser(1)
	go backgroundHeartbeat()

	return nil
}

func Shutdown() {
	if option.Raft.EnableReplica {
		replica.ShoutDown()
	}

	if !partition.ClusterEnabled() {
		return
	}
	etcd.Close()

	grpcServer.GracefulStop()
	grpcServerCloser.Signal()
	autoReleaseCloser.Signal()
	backgroundMigrateCloser.Signal()
	backgroundAggregateCloser.Signal()
	backgroundHeartbeatCloser.Signal()
	grpcServerCloser.Wait()
	autoReleaseCloser.Wait()
	backgroundMigrateCloser.Wait()
	backgroundAggregateCloser.Wait()
	backgroundHeartbeatCloser.Wait()
}

// InitRepair is the init method for repair mode. It only serves RPC that
// requested by db-cluster-manager, communication between data groups is
// disabled.
func InitRepair() error {
	if !partition.ClusterEnabled() {
		return fmt.Errorf("cluster is disable in the config file")
	}

	err := etcd.Init(option.Cluster.EtcdEndpoints)
	if err != nil {
		return fmt.Errorf("failed to init etcd client: %w", err)
	}
	defer func() {
		etcd.Close()
	}()

	group, err := etcd.GetDataGroup(context.Background(), option.Cluster.DataGroupID)
	if err != nil {
		return fmt.Errorf("failed to get data group: %w", err)
	} else if group == nil {
		return fmt.Errorf("data group %d not found", option.Cluster.DataGroupID)
	}
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", group.RpcPort))
	if err != nil {
		return fmt.Errorf("failed to listen peer address: %w", err)
	}

	if option.RPC.EnableTLS {
		grpcServer = grpc.NewServer(grpc.Creds(option.Others.ServerCred))
	} else {
		grpcServer = grpc.NewServer()
	}

	err = serveRepairRPC(ln)
	if err != nil {
		return fmt.Errorf("failed to serve RPC: %w", err)
	}

	return nil
}

// backgroundHeartbeat sends heartbeats every second.
func backgroundHeartbeat() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background heartbeat goroutine crashed: %v\n%s", err, debug.Stack())
		}
		backgroundHeartbeatCloser.Done()
	}()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var t time.Time
	for {
		select {
		case t = <-ticker.C:
		case <-backgroundHeartbeatCloser.HasBeenClosed():
			return
		}

		err := etcd.PutDataGroupHeartbeat(backgroundHeartbeatCloser.Ctx(), option.Cluster.DataGroupID, replica.AmLeader(), t)
		if err != nil {
			log.Warnf("failed to put data group heartbeat: %v", err)
		}
	}
}

func backgroundAggregate() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background aggregate goroutine crashed: %v\n%s", err, debug.Stack())
		}
		backgroundAggregateCloser.Done()
	}()

	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
		case <-backgroundAggregateCloser.HasBeenClosed():
			return
		}
		if !replica.AmLeader() {
			continue
		}
		err := aggregatePartitionStats(backgroundAggregateCloser.Ctx())
		if err != nil {
			log.Errorf("failed to aggregate partition stats: %v", err)
		}
	}
}

func aggregatePartitionStats(ctx context.Context) error {
	var bases []*metabase.BaseStat
	for offset := 0; ; offset += 1000 {
		list, err := metabase.ListBases("rows", 1, offset, 1000)
		if err != nil {
			return fmt.Errorf("failed to list bases: %w", err)
		} else if list == nil || len(list.List) == 0 {
			break
		}
		bases = append(bases, list.List...)
	}

	// group base stats to partition stats
	stats := make(map[string]etcd.PartitionStats)
	for _, base := range bases {
		if len(base.ID) < 4 {
			continue
		}
		s := stats[base.ID[:4]]
		s.ArchivedBases++
		s.ArchivedRows += int64(base.Rows)
		s.ArchivedSize += int64(base.Storage)
		stats[base.ID[:4]] = s
	}

	// filter with current assigned partitions.
	ids := partition.ListPartitionIDs()
	for key := range stats {
		if _, ok := ids[key]; !ok {
			delete(stats, key)
		}
	}

	err := etcd.PutPartitionStats(ctx, stats)
	if err != nil {
		return fmt.Errorf("failed to put partition stats: %w", err)
	}

	return nil
}

// backgroundMigrate checks pending migrations.
func backgroundMigrate() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background migration goroutine crashed: %v\n%s", err, debug.Stack())
		}
		backgroundMigrateCloser.Done()
	}()

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
		case <-backgroundMigrateCloser.HasBeenClosed():
			return
		}

		// only leader could do migrate
		if !replica.AmLeader() {
			continue
		}

		migrations, err := etcd.ListMigrations(backgroundMigrateCloser.Ctx())
		if err != nil {
			log.Errorf("failed to migrate partitions: %v", err)
			continue
		}

		for _, migration := range migrations {
			if migration.To != option.Cluster.DataGroupID {
				continue
			}

			select {
			case <-backgroundMigrateCloser.HasBeenClosed():
				return
			default:
			}

			log.Infof("begin to migrate partition %s", migration.ID)

			err := migratePartition(backgroundMigrateCloser.Ctx(), migration)
			if err != nil {
				log.Errorf("failed to migrate partition %s from %d: %v", migration.ID, migration.From, err)
				continue
			}

			log.Infof("succeed to migrate partition %s", migration.ID)
		}
	}
}

// migratePartition does the partition migration. It allows retry after failures
func migratePartition(ctx context.Context, migration etcd.Migration) error {
	conn, err := newRpcConn(ctx, migration.From)
	if err != nil {
		return fmt.Errorf("failed to create rpc conn: %w", err)
	}
	defer conn.close()

	// First, we stream all partition bases without lock.
	baseIDs, err := conn.listPartitionBases(migration.ID, false)
	if err != nil {
		return fmt.Errorf("failed to list partition bases: %w", err)
	}

	for _, baseID := range baseIDs {
		err = migrateBase(conn, baseID)
		if err != nil {
			return fmt.Errorf("failed to migrate base %s: %w", baseID, err)
		}
	}

	// Then, we stream all bases again, but lock out all modifications.
	// With previous streaming, we hope it won't take a long time.
	baseIDs, err = conn.listPartitionBases(migration.ID, true)
	if err != nil {
		conn.unlockPartition(migration.ID)
		return fmt.Errorf("failed to list partition bases: %w", err)
	}

	for _, baseID := range baseIDs {
		err = migrateBase(conn, baseID)
		if err != nil {
			conn.unlockPartition(migration.ID)
			return fmt.Errorf("failed to migrate base %s: %w", baseID, err)
		}
		err = metabase.UpdateBaseStats(baseID, "")
		if err != nil {
			return fmt.Errorf("failed to update base stats: %w", err)
		}
	}

	// Finally, we update the partition assignment on both local and remote.
	partition.AddPartitions(migration.ID)

	err = conn.updatePartitionAssign(migration.ID)
	if err != nil {
		conn.unlockPartition(migration.ID)
		return fmt.Errorf("failed to update partition assign: %w", err)
	}

	return nil
}

func migrateBase(conn *RpcConn, baseID string) error {
	var version uint64
	base, err := bm.GetBase(baseID, false)
	if errors.Is(err, bm.ErrBaseNotExist) {
		version = 0
	} else if err != nil {
		return fmt.Errorf("failed to get base %s: %w", baseID, err)
	} else {
		version = base.MaxVersion()
		base.Close(true)
	}

	file, err := conn.syncBase(baseID, version)
	if err != nil {
		return fmt.Errorf("failed to sync base %s: %w", baseID, err)
	}
	defer os.Remove(file.Name())
	defer file.Close()

	err = bm.Load(file, baseID, version == 0)
	if err != nil {
		return fmt.Errorf("failed to load base %s: %w", baseID, err)
	}

	return nil
}

func InitReplica(grpcServer *grpc.Server) error {
	if !option.Raft.EnableReplica {
		return nil
	}

	checkGroup := func(g *etcd.DataGroup) bool {
		if !g.Replicated {
			return false
		}

		if _, ok := g.AccessHosts[option.Raft.RaftId]; ok {
			return true
		}

		return false
	}

	var group *etcd.DataGroup

	firstLog := true

	for {
		var err error
		group, err = etcd.GetDataGroup(context.Background(), option.Cluster.DataGroupID)
		if err != nil {
			return fmt.Errorf("failed to get data group: %w", err)
		} else if group == nil {
			return fmt.Errorf("data group %d not found", option.Cluster.DataGroupID)
		}

		// we enable raft, but etcd group is incorrect, we wait for update
		if checkGroup(group) {
			break
		}
		if firstLog {
			log.Info("waiting for etcd config")
			firstLog = false
		}
		time.Sleep(time.Second * 1)
	}

	replica.Init(option.Raft.SnapshotAfterEntries)

	peers := make(map[uint64]string)

	for i, p := range group.AccessHosts {
		peers[uint64(i)] = fmt.Sprintf("%s:%d", p, group.RpcPort)
	}
	replica.StartServer(uint64(option.Raft.RaftId), peers, grpcServer, option.Raft.WalDir, option.General.LogDir,
		option.General.LogLevel)

	return nil

}
