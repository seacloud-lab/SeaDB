package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"go.etcd.io/etcd/client/pkg/v3/logutil"
	etcdclient "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	DefaultTimeout = time.Second * 10

	concurrent = 128

	heartBeatInterval = time.Second
)

var (
	cli *etcdclient.Client

	// we cannot know whether disconnected with etcd by go-etcd watcher,
	// so we establish a session so that we can know when there is a problem with the network of etcd.
	curSession   *concurrency.Session
	sessionMutex sync.Mutex

	// the NewSession will be blocked and won't return if the connection is unavailable,
	// so we use a custom context to control the timeout of NewSession.
	sessionCtx    context.Context
	sessionCancel context.CancelFunc
	etcdCloser    *z.Closer
)

func Init(endpoints []string) error {
	conf := logutil.DefaultZapLoggerConfig
	conf.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)

	var err error
	cli, err = etcdclient.New(etcdclient.Config{
		Endpoints:   endpoints,
		DialTimeout: DefaultTimeout,
		LogConfig:   &conf,
	})
	if err != nil {
		return fmt.Errorf("failed to create etcd client: %w", err)
	}
	// We use timer to control timeout cancellation instead of
	// ContextWithTimeout because the latter will exit the normal session after timeout.
	sessionCtx, sessionCancel = context.WithCancel(context.Background())
	timer := time.AfterFunc(DefaultTimeout, func() { sessionCancel() })
	curSession, err = concurrency.NewSession(
		cli, concurrency.WithTTL(3), concurrency.WithContext(sessionCtx),
	)
	timer.Stop()
	if err != nil {
		sessionCancel()
		if errors.Is(err, context.Canceled) {
			return fmt.Errorf("failed to establish a session to the etcd: connection timeout: %w", err)
		}
		return fmt.Errorf("failed to establish a session to the etcd: %w", err)
	}
	etcdCloser = z.NewCloser(1)
	go maintainSession()
	return nil
}

func Close() {
	etcdCloser.SignalAndWait()
}

// maintainSession
// when the network disconnected, the old session will be invalid,
// we need to create a new session.
func maintainSession() {
	defer etcdCloser.Done()
	for {
		select {
		case <-etcdCloser.HasBeenClosed():
			sessionCancel()
			return
		case <-curSession.Done():
			// cancel current context
			sessionCancel()
			log.Info("trying to reconnect etcd")
			_ = curSession.Close()

			// crate new ctx with cancel
			sessionCtx, sessionCancel = context.WithCancel(context.Background())
			timer := time.AfterFunc(DefaultTimeout, func() { sessionCancel() })
			newSession, err := concurrency.NewSession(
				cli, concurrency.WithTTL(3), concurrency.WithContext(sessionCtx),
			)
			timer.Stop()

			if err != nil {
				sessionCancel()
				if errors.Is(err, context.Canceled) {
					log.Errorf("failed to establish a session to the etcd: connection timeout: %v", err)
				} else {
					log.Errorf("failed to establish a session to the etcd: %s", err)
				}
				time.Sleep(3 * time.Second)
				continue
			}
			log.Info("reconnect etcd success")
			sessionMutex.Lock()
			curSession = newSession
			sessionMutex.Unlock()
		}
	}
}

type DataGroup struct {
	ID          int            `json:"-"`
	Replicated  bool           `json:"replicated"`
	AccessHost  string         `json:"access_host"`
	AccessHosts map[int]string `json:"access_hosts"`
	ApiPort     int            `json:"api_port"`
	RpcPort     int            `json:"rpc_port"`
	Retiring    bool           `json:"retiring"`

	// used for round-robin
	c int64
	// accessHosts use a slice for round-robin, we cache it in dataGroup, avoid duplicate slice assignments
	accessHosts []string
	hostsMutex  sync.Mutex
}

// GetLeaderAddr always tries to get target dataGroup's leader addr
func (g *DataGroup) GetLeaderAddr(ctx context.Context, rpcPort bool) (string, error) {
	if !g.Replicated {
		if rpcPort {
			return net.JoinHostPort(g.AccessHost, strconv.Itoa(g.RpcPort)), nil
		} else {
			return net.JoinHostPort(g.AccessHost, strconv.Itoa(g.ApiPort)), nil
		}
	}

	leaderId, err := GetDataGroupLeader(ctx, g.ID)
	if err != nil {
		return "", fmt.Errorf("failed to get leader: %w", err)
	}

	_, ok := g.AccessHosts[leaderId]
	if leaderId < 1 || !ok {
		return "", fmt.Errorf("failed to get leader, id is %d and hosts are: %v", leaderId, g.AccessHosts)
	}

	if rpcPort {
		return net.JoinHostPort(g.AccessHosts[leaderId], strconv.Itoa(g.RpcPort)), nil
	}
	return net.JoinHostPort(g.AccessHosts[leaderId], strconv.Itoa(g.ApiPort)), nil
}

// GetDataGroupLeader tries to get leader id of target dataGroup.
// If no leader is alive an error will be returned.
func GetDataGroupLeader(ctx context.Context, groupId int) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := fmt.Sprintf("db-data-group-hb/%d/", groupId)
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return 0, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	} else if len(rsp.Kvs) == 0 {
		return 0, fmt.Errorf("datagroup %d not found", groupId)
	}
	var leaderHb time.Time
	var leaderId int

	for _, kv := range rsp.Kvs {
		var raftId int
		if _, err := fmt.Sscanf(string(kv.Key), prefix+"%d", &raftId); err != nil {
			return 0, fmt.Errorf("failed to parse id in %s: %w", kv.Key, err)
		}
		var hbInfo HbInfo
		err = json.Unmarshal(kv.Value, &hbInfo)
		if err != nil {
			return 0, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}
		// skip outdated heartbeats.
		if time.Since(hbInfo.LastHeartbeat) > 4*heartBeatInterval {
			continue
		}
		if hbInfo.IsLeader {
			// if we found multiple leader heartbeat, we choose the newest one.
			if hbInfo.LastHeartbeat.Before(leaderHb) {
				continue
			}
			leaderId = raftId
			leaderHb = hbInfo.LastHeartbeat
		}
	}

	if leaderId != 0 {
		return leaderId, nil
	}

	return 0, fmt.Errorf("goup %d has non-leader alive", groupId)
}

// GetAddr returns the address to access a data group. If replication is enabled, it selects the node in a round-robin way.
func (g *DataGroup) GetAddr(rpcPort bool) (string, error) {
	if !g.Replicated {
		if rpcPort {
			return net.JoinHostPort(g.AccessHost, strconv.Itoa(g.RpcPort)), nil
		}
		return net.JoinHostPort(g.AccessHost, strconv.Itoa(g.ApiPort)), nil
	}

	if len(g.AccessHosts) < 1 {
		return "", fmt.Errorf("invalid accesshosts")
	}

	// we cache access_hosts, this should happen only once because access_hosts is immutable,
	// even if etcd config change, the corresponding dataGroup object will be replaced.
	if len(g.accessHosts) != len(g.AccessHosts) {
		g.hostsMutex.Lock()
		if len(g.accessHosts) != len(g.AccessHosts) {
			g.accessHosts = make([]string, len(g.AccessHosts))
			i := 0
			for _, host := range g.AccessHosts {
				g.accessHosts[i] = host
				i++
			}
		}
		g.hostsMutex.Unlock()
	}

	c := atomic.AddInt64(&g.c, 1)
	c %= int64(len(g.AccessHosts))

	if rpcPort {
		return net.JoinHostPort(g.accessHosts[c], strconv.Itoa(g.RpcPort)), nil
	}
	return net.JoinHostPort(g.accessHosts[c], strconv.Itoa(g.ApiPort)), nil
}

type ErrEvent struct {
	Err error
}

type DataGroupEvent struct {
	DataGroup
	ErrEvent
	Valid       bool
	ItemUpdated bool
}

// GetDataGroup returns the data group structure, or nil if it not exists.
func GetDataGroup(ctx context.Context, id int) (*DataGroup, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	key := fmt.Sprintf("db-data-group-info/%d", id)
	rsp, err := cli.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", key, err)
	} else if len(rsp.Kvs) == 0 {
		return nil, nil
	}

	var group DataGroup
	err = json.Unmarshal(rsp.Kvs[0].Value, &group)
	if err != nil {
		return nil, fmt.Errorf("failed to parse value in %s: %w", key, err)
	}
	group.ID = id

	return &group, nil
}

// ListDataGroups returns all data groups from etcd server.
func ListDataGroups(ctx context.Context) ([]*DataGroup, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "db-data-group-info/"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	var groups []*DataGroup
	for _, kv := range rsp.Kvs {
		var group DataGroup
		if _, err := fmt.Sscanf(string(kv.Key), prefix+"%d", &group.ID); err != nil {
			return nil, fmt.Errorf("failed to parse id in %s: %w", kv.Key, err)
		}
		if err := json.Unmarshal(kv.Value, &group); err != nil {
			return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}
		groups = append(groups, &group)
	}

	return groups, nil
}

func WatchDataGroups(ctx context.Context) <-chan *DataGroupEvent {
	prefix := "db-data-group-info/"
	watcher := etcdclient.NewWatcher(cli)
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	rspCh := watcher.Watch(etcdclient.WithRequireLeader(ctx), prefix, etcdclient.WithPrefix())
	timer.Stop()

	groupCh := make(chan *DataGroupEvent)
	go watchDataGroups(ctx, cancel, watcher, rspCh, groupCh)

	return groupCh
}

func WatchDataGroup(ctx context.Context, id int) <-chan *DataGroupEvent {
	key := fmt.Sprintf("db-data-group-info/%d", id)
	watcher := etcdclient.NewWatcher(cli)
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	rspCh := watcher.Watch(etcdclient.WithRequireLeader(ctx), key)
	timer.Stop()

	groupCh := make(chan *DataGroupEvent)
	go watchDataGroups(ctx, cancel, watcher, rspCh, groupCh)

	return groupCh
}

func watchDataGroups(ctx context.Context, cancel context.CancelFunc, watcher etcdclient.Watcher, rspCh etcdclient.WatchChan, groupCh chan *DataGroupEvent) {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("watch data groups goroutine crashed: %v\n%s", err, debug.Stack())
		}
		close(groupCh)
		cancel()
		watcher.Close()
	}()

	prefix := "db-data-group-info/"
	sessionMutex.Lock()
	session := curSession
	sessionMutex.Unlock()
	for {
		select {
		case <-ctx.Done():
			return

		case rsp := <-rspCh:
			if rsp.Err() != nil || len(rsp.Events) == 0 {
				return
			}

			for _, event := range rsp.Events {
				var group DataGroupEvent
				if event.Type == etcdclient.EventTypePut {
					group.ItemUpdated = true
					if err := json.Unmarshal(event.Kv.Value, &group.DataGroup); err != nil {
						log.Errorf("malformed value in %q: %v", event.Kv.Key, err)
						continue
					}
				}
				if _, err := fmt.Sscanf(string(event.Kv.Key), prefix+"%d", &group.ID); err != nil {
					log.Errorf("malformed key in %q: %v", event.Kv.Key, err)
					continue
				}
				group.Valid = true
				groupCh <- &group
			}
		case <-session.Done():
			var group DataGroupEvent
			group.Err = fmt.Errorf("connection to the etcd has been closed")
			groupCh <- &group
			return
		}
	}
}

type GroupHb struct {
	LastHb       int64
	HbInfo       map[int]HbInfo
	IsReplicated bool
}

// ListDataGroupHeartbeats returns all data group heartbeats from etcd server.
func ListDataGroupHeartbeats(ctx context.Context) (map[int]*GroupHb, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "db-data-group-hb/"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}
	var ghb = make(map[int]*GroupHb)

	for _, kv := range rsp.Kvs {
		key := string(kv.Key)
		var groupID int
		var raftID int

		var hbInfo HbInfo
		err = json.Unmarshal(kv.Value, &hbInfo)
		if err != nil {
			return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}
		if _, err := fmt.Sscanf(key, prefix+"%d", &groupID); err != nil {
			return nil, fmt.Errorf("failed to parse id in %s: %w", kv.Key, err)
		}

		// this is multi raft node group.
		if _, err := fmt.Sscanf(key, prefix+"%d/%d", &groupID, &raftID); err == nil {
			if group, ok := ghb[groupID]; !ok {
				group = &GroupHb{
					HbInfo:       make(map[int]HbInfo),
					IsReplicated: true,
				}
				group.HbInfo[raftID] = hbInfo
				ghb[groupID] = group

			} else {
				group.HbInfo[raftID] = hbInfo
			}
			continue
		}

		// exists multi node data group, we ignore this.
		if _, ok := ghb[groupID]; ok {
			continue
		}

		ghb[groupID] = &GroupHb{
			IsReplicated: false,
			LastHb:       hbInfo.LastHeartbeat.Unix(),
		}
	}

	return ghb, nil
}

// PutDataGroups creates or updates the data groups in etcd server.
func PutDataGroups(ctx context.Context, groups []*DataGroup) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	var ops []etcdclient.Op
	for _, group := range groups {
		key := fmt.Sprintf("db-data-group-info/%d", group.ID)
		val, err := json.Marshal(group)
		if err != nil {
			return fmt.Errorf("failed to marshal data group: %w", err)
		}
		ops = append(ops, etcdclient.OpPut(key, string(val)))
	}

	_, err := cli.Txn(ctx).Then(ops...).Commit()
	if err != nil {
		return fmt.Errorf("failed to put data groups to etcd: %w", err)
	}

	return nil
}

type HbInfo struct {
	LastHeartbeat time.Time `json:"last_heartbeat"`
	IsLeader      bool      `json:"is_leader"`
}

// PutDataGroupHeartbeat updates the data group heartbeat in etcd server.
// If the data group info key dose not exist, no update is performed.
func PutDataGroupHeartbeat(ctx context.Context, id int, isLeader bool, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	infoKey := fmt.Sprintf("db-data-group-info/%d", id)
	var hbKey string
	if option.Raft.EnableReplica {
		hbKey = fmt.Sprintf("db-data-group-hb/%d/%d", id, option.Raft.RaftId)
	} else {
		hbKey = fmt.Sprintf("db-data-group-hb/%d", id)
	}

	hb := &HbInfo{
		LastHeartbeat: now,
		IsLeader:      isLeader,
	}
	val, err := json.Marshal(hb)
	if err != nil {
		return fmt.Errorf("failed to put %q to etcd: %w", hbKey, err)
	}
	_, err = cli.Txn(ctx).If(
		etcdclient.Compare(etcdclient.CreateRevision(infoKey), ">", 0),
	).Then(
		etcdclient.OpPut(hbKey, string(val)),
	).Commit()
	if err != nil {
		return fmt.Errorf("failed to put %q to etcd: %w", hbKey, err)
	}

	return nil
}

// DelDataGroup deletes info and heartbeat key of the data group in etcd server.
func DelDataGroup(ctx context.Context, id int) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	infoKey := fmt.Sprintf("db-data-group-info/%d", id)
	hbKey := fmt.Sprintf("db-data-group-hb/%d", id)
	_, err := cli.Txn(ctx).Then(
		etcdclient.OpDelete(infoKey),
		etcdclient.OpDelete(hbKey),
	).Commit()
	if err != nil {
		return fmt.Errorf("failed to delete %q and %q from etcd: %w", infoKey, hbKey, err)
	}

	return nil
}

type Partition struct {
	ID          string
	DataGroupID int
	PartitionStats
}

type PartitionStats struct {
	ArchivedBases int64 `json:"archived_bases"`
	ArchivedRows  int64 `json:"archived_rows"`
	ArchivedSize  int64 `json:"archived_size"`
}

type PartitionEvent struct {
	Partition
	ErrEvent
	Valid       bool
	ItemUpdated bool
}

// ListPartitions returns all partitions with assigns and stats.
func ListPartitions(ctx context.Context) ([]Partition, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	var partitions []Partition
	index := make(map[string]int)

	prefix := "db-partition-assign/"
	// There are 65536 keys under the "db-partition-assign/" prefix (0x0000 ~
	// 0xFFFF), which etcd server may take seconds to process the request. To
	// avoid slow request warnings, we break the request into 16 sub-requests.
	for i := 0x0; i <= 0xF; i++ {
		key := fmt.Sprintf("%s%x", prefix, i)
		rsp, err := cli.Get(ctx, key, etcdclient.WithPrefix())
		if err != nil {
			return nil, fmt.Errorf("failed to get %q from etcd: %w", key, err)
		}

		for _, kv := range rsp.Kvs {
			var partition Partition
			if _, err := fmt.Sscanf(string(kv.Key), prefix+"%s", &partition.ID); err != nil {
				return nil, fmt.Errorf("failed to parse id in %s: %w", kv.Key, err)
			}
			if _, err := fmt.Sscanf(string(kv.Value), "%d", &partition.DataGroupID); err != nil {
				return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Value, err)
			}
			partitions = append(partitions, partition)
			index[partition.ID] = len(partitions) - 1
		}
	}

	prefix = "db-partition-stats/"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	for _, kv := range rsp.Kvs {
		var stats PartitionStats
		id := strings.TrimPrefix(string(kv.Key), prefix)
		err = json.Unmarshal(kv.Value, &stats)
		if err != nil {
			return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}

		if i, ok := index[id]; ok {
			partitions[i].PartitionStats = stats
		}
	}

	return partitions, nil
}

// ListPartitionIDs returns partition ids which grouped by assigned data group
// id.
func ListPartitionIDs(ctx context.Context) (map[int][]string, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	ids := make(map[int][]string)

	prefix := "db-partition-assign/"
	// There are 65536 keys under the "db-partition-assign/" prefix (0x0000 ~
	// 0xFFFF), which etcd server may take seconds to process the request. To
	// avoid slow request warnings, we break the request into 16 sub-requests.
	for i := 0x0; i <= 0xF; i++ {
		key := fmt.Sprintf("%s%x", prefix, i)
		rsp, err := cli.Get(ctx, key, etcdclient.WithPrefix())
		if err != nil {
			return nil, fmt.Errorf("failed to get %q from etcd: %w", key, err)
		}

		for _, kv := range rsp.Kvs {
			var partition Partition
			if _, err := fmt.Sscanf(string(kv.Key), prefix+"%s", &partition.ID); err != nil {
				return nil, fmt.Errorf("failed to parse id in %s: %w", kv.Key, err)
			}
			if _, err := fmt.Sscanf(string(kv.Value), "%d", &partition.DataGroupID); err != nil {
				return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Value, err)
			}
			ids[partition.DataGroupID] = append(ids[partition.DataGroupID], partition.ID)
		}
	}

	return ids, nil
}

func WatchPartitions(ctx context.Context) <-chan PartitionEvent {
	prefix := "db-partition-assign/"
	watcher := etcdclient.NewWatcher(cli)
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	rspCh := watcher.Watch(etcdclient.WithRequireLeader(ctx), prefix, etcdclient.WithPrefix())
	timer.Stop()

	partitionsCh := make(chan PartitionEvent)
	go watchPartitions(ctx, cancel, watcher, rspCh, partitionsCh)

	return partitionsCh
}

func watchPartitions(ctx context.Context, cancel context.CancelFunc, watcher etcdclient.Watcher, rspCh etcdclient.WatchChan, partitionCh chan PartitionEvent) {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("watch partitions goroutine crashed: %v\n%s", err, debug.Stack())
		}
		close(partitionCh)
		cancel()
		watcher.Close()
	}()

	prefix := "db-partition-assign/"

	sessionMutex.Lock()
	session := curSession
	sessionMutex.Unlock()

	for {
		select {
		case <-ctx.Done():
			return

		case rsp := <-rspCh:
			if rsp.Err() != nil || len(rsp.Events) == 0 {
				return
			}

			for _, event := range rsp.Events {
				var partition PartitionEvent
				if event.Type == etcdclient.EventTypePut {
					partition.ItemUpdated = true
					if _, err := fmt.Sscanf(string(event.Kv.Value), "%d", &partition.DataGroupID); err != nil {
						log.Errorf("malformed value in %q: %v", event.Kv.Value, err)
						continue
					}
				}
				if _, err := fmt.Sscanf(string(event.Kv.Key), prefix+"%s", &partition.ID); err != nil {
					log.Errorf("malformed key in %q: %v", event.Kv.Key, err)
					continue
				}
				partition.Valid = true
				partitionCh <- partition
			}
		case <-session.Done():
			var partition PartitionEvent
			partition.Err = fmt.Errorf("connection to the etcd has been closed")
			partitionCh <- partition
			return
		}
	}
}

// PutPartitionAssigns creates or updates partition assigns in etcd server.
func PutPartitionAssigns(ctx context.Context, partitions []Partition) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(concurrent)

	for _, partition := range partitions {
		id, groupID := partition.ID, partition.DataGroupID
		eg.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
			defer cancel()

			key := "db-partition-assign/" + id
			val := strconv.Itoa(groupID)
			_, err := cli.Put(ctx, key, val)
			if err != nil {
				return fmt.Errorf("failed to put %q to etcd: %w", key, err)
			}

			return nil
		})
		if ctx.Err() != nil {
			break
		}
	}

	return eg.Wait()
}

// DelAllPartitionAssigns clears all partition assigns in etcd server.
func DelAllPartitionAssigns(ctx context.Context) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(concurrent)

	for i := 0; i < 1<<16; i++ {
		key := fmt.Sprintf("db-partition-assign/%04x", i)
		eg.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
			defer cancel()

			_, err := cli.Delete(ctx, key)
			if err != nil {
				return fmt.Errorf("failed to del %q from etcd: %w", key, err)
			}

			return nil
		})
		if ctx.Err() != nil {
			break
		}
	}

	return eg.Wait()
}

// PutPartitionStats creates or updates partition stats in etcd server.
func PutPartitionStats(ctx context.Context, stats map[string]PartitionStats) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(concurrent)

	for id, stat := range stats {
		id, stat := id, stat
		eg.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
			defer cancel()

			key := "db-partition-stats/" + id
			val, err := json.Marshal(stat)
			if err != nil {
				return fmt.Errorf("failed to marshal partition stats: %w", err)
			}
			_, err = cli.Put(ctx, key, string(val))
			if err != nil {
				return fmt.Errorf("failed to put %q to etcd: %w", key, err)
			}

			return nil
		})
		if ctx.Err() != nil {
			break
		}
	}

	return eg.Wait()
}

type Migration struct {
	ID   string `json:"-"`
	From int    `json:"from"`
	To   int    `json:"to"`
}

// GetMigration returns the migration structure, or nil if it not exists.
func GetMigration(ctx context.Context, id string) (*Migration, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	key := "db-partition-migrate/" + id
	rsp, err := cli.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", key, err)
	} else if len(rsp.Kvs) == 0 {
		return nil, nil
	}

	kv := rsp.Kvs[0]
	var migration Migration
	err = json.Unmarshal(kv.Value, &migration)
	if err != nil {
		return nil, fmt.Errorf("failed to parse value in %s: %w", key, err)
	}
	migration.ID = id

	return &migration, nil
}

// ListMigrations returns all migrations from etcd server.
func ListMigrations(ctx context.Context) (map[string]Migration, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "db-partition-migrate/"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	migrations := make(map[string]Migration)
	for _, kv := range rsp.Kvs {
		var migration Migration
		err := json.Unmarshal(kv.Value, &migration)
		if err != nil {
			return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}
		migration.ID = strings.TrimPrefix(string(kv.Key), prefix)

		migrations[migration.ID] = migration
	}

	return migrations, nil
}

// CountMigrations returns the count of all migrations from etcd server.
func CountMigrations(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "db-partition-migrate/"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix(), etcdclient.WithCountOnly())
	if err != nil {
		return 0, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	return rsp.Count, nil
}

// PutMigrations creates or updates migrations in etcd server.
func PutMigrations(ctx context.Context, migrations []Migration) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(concurrent)

	for _, migration := range migrations {
		migration := migration
		eg.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
			defer cancel()

			key := "db-partition-migrate/" + migration.ID
			val, err := json.Marshal(migration)
			if err != nil {
				return fmt.Errorf("failed to marshal partition stats: %w", err)
			}
			_, err = cli.Put(ctx, key, string(val))
			if err != nil {
				return fmt.Errorf("failed to put %q to etcd: %w", key, err)
			}

			return nil
		})
		if ctx.Err() != nil {
			break
		}
	}

	return eg.Wait()
}

// RemoveAllMigrations deletes all existing migrations in etcd server.
func RemoveAllMigrations(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "db-partition-migrate/"
	_, err := cli.Delete(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return fmt.Errorf("failed to del %q from etcd: %w", prefix, err)
	}

	return nil
}

// CloseMigration deletes the migration and updates partition assigns in a
// single transaction.
func CloseMigration(ctx context.Context, migration *Migration) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	migrationKey := fmt.Sprintf("db-partition-migrate/%s", migration.ID)
	assignmentKey := fmt.Sprintf("db-partition-assign/%s", migration.ID)
	assignmentVal := strconv.Itoa(migration.To)
	_, err := cli.Txn(ctx).Then(
		etcdclient.OpDelete(migrationKey),
		etcdclient.OpPut(assignmentKey, assignmentVal),
	).Commit()
	if err != nil {
		return fmt.Errorf("failed to del %q from etcd: %w", migrationKey, err)
	}

	return nil
}

type DtableServerInfo struct {
	LocalNodeUrl string `json:"local_node_url"`
	Id           string
}

func ListDtableServerNodes(ctx context.Context) ([]DtableServerInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "dtable-server-"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	result := make([]DtableServerInfo, len(rsp.Kvs))
	for i, kv := range rsp.Kvs {
		var info DtableServerInfo
		err := json.Unmarshal(kv.Value, &info)
		if err != nil {
			return nil, fmt.Errorf("failed to parse value in %s: %w", kv.Key, err)
		}
		info.Id = string(kv.Key)
		result[i] = info
	}

	return result, nil
}

type DtableServerInfoEvent struct {
	DtableServerInfo
	ErrEvent
	Valid       bool
	ItemUpdated bool
}

func WatchDtableServerNodes(ctx context.Context) <-chan DtableServerInfoEvent {
	prefix := "dtable-server-"
	watcher := etcdclient.NewWatcher(cli)
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	rspCh := watcher.Watch(etcdclient.WithRequireLeader(ctx), prefix, etcdclient.WithPrefix())
	timer.Stop()

	ch := make(chan DtableServerInfoEvent)
	go watchDtableServerNodes(ctx, cancel, watcher, rspCh, ch)

	return ch
}

func watchDtableServerNodes(ctx context.Context, cancel context.CancelFunc, watcher etcdclient.Watcher, rspCh etcdclient.WatchChan, watchCh chan DtableServerInfoEvent) {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("watch data groups goroutine crashed: %v\n%s", err, debug.Stack())
		}
		close(watchCh)
		cancel()
		watcher.Close()
	}()
	sessionMutex.Lock()
	session := curSession
	sessionMutex.Unlock()

	for {
		select {
		case <-ctx.Done():
			return

		case rsp := <-rspCh:
			if rsp.Err() != nil || len(rsp.Events) == 0 {
				return
			}

			for _, event := range rsp.Events {
				var info DtableServerInfoEvent
				if event.Type == etcdclient.EventTypePut {
					info.ItemUpdated = true
					if err := json.Unmarshal(event.Kv.Value, &info.DtableServerInfo); err != nil {
						log.Errorf("malformed value in %q: %v", event.Kv.Key, err)
						continue
					}
				}
				info.Id = string(event.Kv.Key)
				info.Valid = true
				watchCh <- info
			}
		case <-session.Done():
			var info DtableServerInfoEvent
			info.Err = fmt.Errorf("connection to the etcd has been closed")
			watchCh <- info
			return
		}
	}
}

type DtableServerAssign struct {
	AssignId string
	ServerId string
}

func ListDtableServerAssigns(ctx context.Context) ([]DtableServerAssign, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	prefix := "assign-"
	rsp, err := cli.Get(ctx, prefix, etcdclient.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("failed to get %q from etcd: %w", prefix, err)
	}

	result := make([]DtableServerAssign, len(rsp.Kvs))
	for i, kv := range rsp.Kvs {
		result[i] = DtableServerAssign{
			AssignId: string(kv.Key),
			ServerId: string(kv.Value),
		}
	}
	return result, nil
}

type DtableServerAssignEvent struct {
	ErrEvent
	DtableServerAssign
	Valid       bool
	ItemUpdated bool
}

func WatchDtableServerAssigns(ctx context.Context) <-chan DtableServerAssignEvent {
	prefix := "assign-"
	watcher := etcdclient.NewWatcher(cli)
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(DefaultTimeout, func() { cancel() })
	rspCh := watcher.Watch(etcdclient.WithRequireLeader(ctx), prefix, etcdclient.WithPrefix())
	timer.Stop()

	ch := make(chan DtableServerAssignEvent)
	go watchDtableServerAssigns(ctx, cancel, watcher, rspCh, ch)

	return ch
}

func watchDtableServerAssigns(ctx context.Context, cancel context.CancelFunc, watcher etcdclient.Watcher, rspCh etcdclient.WatchChan, watchCh chan DtableServerAssignEvent) {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("watch data groups goroutine crashed: %v\n%s", err, debug.Stack())
		}
		close(watchCh)
		cancel()
		watcher.Close()
	}()
	sessionMutex.Lock()
	session := curSession
	sessionMutex.Unlock()

	for {
		select {
		case <-ctx.Done():
			return

		case rsp := <-rspCh:
			if rsp.Err() != nil || len(rsp.Events) == 0 {
				return
			}

			for _, event := range rsp.Events {
				var e DtableServerAssignEvent
				if event.Type == etcdclient.EventTypePut {
					e.ItemUpdated = true
					e.ServerId = string(event.Kv.Value)
				}
				e.AssignId = string(event.Kv.Key)
				e.Valid = true
				watchCh <- e
			}
		case <-session.Done():
			var info DtableServerAssignEvent
			info.Err = fmt.Errorf("connection to the etcd has been closed")
			watchCh <- info
			return
		}
	}
}
