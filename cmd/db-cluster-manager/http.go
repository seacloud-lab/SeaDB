package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"sort"
	"strconv"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cmd"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

var (
	tokenVerifier *utils.TokenVerifier

	ErrMigrationBusy     = errors.New("need to wait for all migrations to complete")
	ErrDataGroupNotFound = errors.New("data group not found")
)

func newServer(host string, port int) *http.Server {
	server := http.Server{
		Addr:    net.JoinHostPort(host, strconv.Itoa(port)),
		Handler: newHanlder(),
	}
	return &server
}

func newHanlder() *mux.Router {
	r := mux.NewRouter()

	r.Methods("GET").Path(`/api/v1/cluster/info{stash:\/?}`).Handler(appHandler(getClusterInfoCB))
	r.Methods("POST").Path(`/api/v1/cluster/data-groups{stash:\/?}`).Handler(appHandler(modDataGroupCB))
	r.Methods("POST").Path(`/api/v1/cluster/clean-data-groups{stash:\/?}`).Handler(appHandler(cleanDataGroupsCB))
	r.Methods("POST").Path(`/api/v1/cluster/balance-partitions{stash:\/?}`).Handler(appHandler(balancePartitionsCB))

	r.Use(authorizeAdminMiddleware)

	return r
}

func authorizeAdminMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := utils.GetAuthorizationToken(r.Header)
		user, err := tokenVerifier.Verify(token, "")
		if err != nil || !user.IsDBAdmin {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error_message":"invalid token"}`))
			return
		}

		next.ServeHTTP(w, r)
	})
}

type ClusterInfoResponse struct {
	ClusterStats map[int]*GroupStats `json:"cluster_stats"`
}

func getClusterInfoCB(w http.ResponseWriter, r *http.Request) *appError {
	stats, err := showClusterStats(r.Context())
	if err != nil {
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	var rsp ClusterInfoResponse
	rsp.ClusterStats = stats
	w.Write(cmd.EncodeJSON(rsp))
	return nil
}

type GroupStats struct {
	*etcd.DataGroup
	LastHeartbeat  int64               `json:"last_heartbeat"`
	LastHeartbeats map[int]etcd.HbInfo `json:"last_heartbeats"`
	PartitionCount int64               `json:"partition_count"`
	BaseCount      int64               `json:"base_count,string"`
	RowCount       int64               `json:"row_count,string"`
	StorageSize    int64               `json:"storage_size,string"`
}

func showClusterStats(ctx context.Context) (map[int]*GroupStats, error) {
	cluster := make(map[int]*GroupStats)

	groups, err := etcd.ListDataGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list data groups: %w", err)
	}
	for _, group := range groups {
		cluster[group.ID] = &GroupStats{DataGroup: group}
	}

	hb, err := etcd.ListDataGroupHeartbeats(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list data group heartbeats: %w", err)
	}
	for groupID, groupHb := range hb {
		if stats, ok := cluster[groupID]; ok {
			if groupHb.IsReplicated {
				stats.LastHeartbeats = groupHb.HbInfo
			} else {
				stats.LastHeartbeat = groupHb.LastHb
			}
		}
	}

	ids, err := etcd.ListPartitionIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list partition ids: %w", err)
	}
	for groupID, partitionIDs := range ids {
		cluster[groupID].PartitionCount = int64(len(partitionIDs))
	}

	partitions, err := etcd.ListPartitions(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list partitions: %w", err)
	}
	for _, partition := range partitions {
		if stats, ok := cluster[partition.DataGroupID]; ok {
			stats.BaseCount += partition.ArchivedBases
			stats.RowCount += partition.ArchivedRows
			stats.StorageSize += partition.ArchivedSize
		}
	}

	return cluster, nil
}

type ModDataGroupRequest struct {
	Create []DataGroup `json:"create"`
	Update []DataGroup `json:"update"`
	Retire []int       `json:"retire"`
}

type DataGroup struct {
	ID          int            `json:"id"`
	Replicated  *bool          `json:"replicated"`
	AccessHost  string         `json:"access_host"`
	AccessHosts map[int]string `json:"access_hosts"`
	ApiPort     int            `json:"api_port"`
	RpcPort     int            `json:"rpc_port"`
}

type ModDataGroupResponse struct {
	Success bool `json:"success"`
}

func modDataGroupCB(w http.ResponseWriter, r *http.Request) *appError {
	req := ModDataGroupRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	err = modDataGroup(r.Context(), req)
	if err != nil {
		switch {
		case
			errors.Is(err, ErrMigrationBusy),
			errors.Is(err, ErrDataGroupNotFound):

			return &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}

		default:
			return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}

		}
	}

	rsp := ModDataGroupResponse{Success: true}
	w.Write(cmd.EncodeJSON(rsp))
	return nil
}

func modDataGroup(ctx context.Context, req ModDataGroupRequest) error {
	num, err := etcd.CountMigrations(ctx)
	if err != nil {
		return fmt.Errorf("failed to count migrations: %w", err)
	} else if num != 0 {
		return ErrMigrationBusy
	}

	oldGroups, err := etcd.ListDataGroups(ctx)
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	}
	index := make(map[int]*etcd.DataGroup)
	for _, group := range oldGroups {
		index[group.ID] = group
	}

	var newGroups []*etcd.DataGroup
	for _, group := range req.Create {
		newGroups = append(newGroups, &etcd.DataGroup{
			ID:          group.ID,
			AccessHost:  group.AccessHost,
			AccessHosts: group.AccessHosts,
			Replicated:  *group.Replicated,
			ApiPort:     group.ApiPort,
			RpcPort:     group.RpcPort,
			Retiring:    false,
		})
	}

	for _, group := range req.Update {
		g, ok := index[group.ID]
		if !ok {
			err := fmt.Errorf("data group %d not found while updating: %w", group.ID, ErrDataGroupNotFound)
			return err
		}
		if len(group.AccessHost) != 0 {
			g.AccessHost = group.AccessHost
		}
		if len(group.AccessHosts) != 0 {
			g.AccessHosts = group.AccessHosts
		}
		if group.ApiPort != 0 {
			g.ApiPort = group.ApiPort
		}
		if group.RpcPort != 0 {
			g.RpcPort = group.RpcPort
		}

		newGroups = append(newGroups, g)
	}

	for _, group := range req.Retire {
		g, ok := index[group]
		if !ok {
			continue
		}
		g.Retiring = true
		newGroups = append(newGroups, g)
	}

	err = etcd.PutDataGroups(ctx, newGroups)
	if err != nil {
		return fmt.Errorf("failed to batch mod data groups: %w", err)
	}

	return nil
}

type CleanDataGroupsResponse struct {
	Success bool `json:"success"`
}

func cleanDataGroupsCB(w http.ResponseWriter, r *http.Request) *appError {
	err := cleanDataGroups()
	if err != nil {
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp := CleanDataGroupsResponse{Success: true}
	w.Write(cmd.EncodeJSON(rsp))
	return nil
}

// cleanDataGroups checks all retiring data groups, and deletes those which has
// completed migrations.
func cleanDataGroups() error {
	groups, err := etcd.ListDataGroups(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	}
	ids, err := etcd.ListPartitionIDs(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list partition ids: %w", err)
	}
	migrations, err := etcd.ListMigrations(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list migrations: %w", err)
	}

	var removed []int
	for _, group := range groups {
		if !group.Retiring {
			continue
		}

		if _, ok := ids[group.ID]; ok {
			continue
		}

		var migrating bool
		for _, migration := range migrations {
			if migration.From == group.ID {
				migrating = true
				break
			}
		}
		if migrating {
			continue
		}

		err := etcd.DelDataGroup(context.Background(), group.ID)
		if err != nil {
			return fmt.Errorf("failed to del data group %d: %w", group.ID, err)
		}

		removed = append(removed, group.ID)
	}

	if len(removed) > 0 {
		log.Printf("removing data group %v", removed)
	}

	return nil
}

type BalancePartitionsResponse struct {
	Success bool `json:"success"`
}

func balancePartitionsCB(w http.ResponseWriter, r *http.Request) *appError {
	err := assignBases()
	if err != nil {
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp := BalancePartitionsResponse{Success: true}
	w.Write(cmd.EncodeJSON(rsp))
	return nil
}

// assignBases reassigns bases to each data group and schedules migrations.
func assignBases() error {
	num, err := etcd.CountMigrations(context.Background())
	if err != nil {
		return fmt.Errorf("failed to count migrations: %w", err)
	} else if num != 0 {
		return fmt.Errorf("waiting existing migrations to finish")
	}

	groups, err := etcd.ListDataGroups(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	}
	var activeGroups []*etcd.DataGroup
	for _, group := range groups {
		if !group.Retiring {
			activeGroups = append(activeGroups, group)
		}
	}
	if len(activeGroups) == 0 {
		return fmt.Errorf("waiting at least one data group to join")
	}

	partitions, err := etcd.ListPartitions(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list partitions: %w", err)
	} else if len(partitions) != 1<<16 {
		return fmt.Errorf("partitions are not initialized correctly")
	}

	migrations := schedulePartitions(partitions, activeGroups)
	err = etcd.PutMigrations(context.Background(), migrations)
	if err != nil {
		return fmt.Errorf("failed to put migrations: %w", err)
	}

	if len(migrations) > 0 {
		log.Printf("scheduled %d partitions", len(migrations))
	}

	return nil
}

// schedulePartitions balances partitions between data groups, and returns
// scheduled migrations. It does following steps:
//  1. looking for joined or left data groups, scheduling partitions to or off
//     the data groups
//  2. rebalancing total row count between data groups
func schedulePartitions(partitions []etcd.Partition, groups []*etcd.DataGroup) []etcd.Migration {
	var (
		// curr is the current distribution of partitions. It maps data group
		// id to its partitions.
		curr = make(map[int][]*etcd.Partition)

		joined = make(map[int]struct{})
		left   = make(map[int]struct{})
		stayed = make(map[int]struct{})
	)

	for i := range partitions {
		gid := partitions[i].DataGroupID
		curr[gid] = append(curr[gid], &partitions[i])
	}

	for i := range groups {
		gid := groups[i].ID
		if _, ok := curr[gid]; ok {
			stayed[gid] = struct{}{}
		} else {
			joined[gid] = struct{}{}
		}
	}
	for gid := range curr {
		if _, ok := stayed[gid]; !ok {
			left[gid] = struct{}{}
		}
	}

	// next is the wanted distribution of partitions.
	var next map[int][]*etcd.Partition
	if len(joined) == 0 && len(left) == 0 {
		next = curr
	} else {
		next = distributePartitions(curr, joined, left, stayed, len(partitions), len(groups))
	}

	rebalancePartitions(next)

	var migrations []etcd.Migration
	for gid := range next {
		for _, partition := range next[gid] {
			if partition.DataGroupID != gid {
				migrations = append(migrations, etcd.Migration{
					ID:   partition.ID,
					From: partition.DataGroupID,
					To:   gid,
				})
			}
		}
	}

	return migrations
}

func distributePartitions(curr map[int][]*etcd.Partition, joined, left, stayed map[int]struct{}, partitionCount, groupCount int) map[int][]*etcd.Partition {
	// next is the planned distribution of partitions. Same as curr.
	var next = make(map[int][]*etcd.Partition)

	// Partitions in left data groups are joined togehter and shuffled.
	var pool []*etcd.Partition
	for gid := range left {
		pool = append(pool, curr[gid]...)
	}
	rand.Shuffle(len(pool), func(i, j int) {
		pool[i], pool[j] = pool[j], pool[i]
	})

	var i int
	q := partitionCount / groupCount
	r := partitionCount % groupCount

	// Partitions in stayed data groups should be stable if possible.
	for gid := range stayed {
		n := q
		if i < r {
			n++
		}
		i++

		if n <= len(curr[gid]) {
			next[gid] = append(next[gid], curr[gid][:n]...)
			pool = append(pool, curr[gid][n:]...)
			continue
		}

		m := n - len(curr[gid])
		next[gid] = append(next[gid], curr[gid]...)
		next[gid] = append(next[gid], pool[:m]...)
		pool = pool[m:]
	}

	for gid := range joined {
		n := q
		if i < r {
			n++
		}
		i++

		next[gid] = append(next[gid], pool[:n]...)
		pool = pool[n:]
	}

	return next
}

func rebalancePartitions(next map[int][]*etcd.Partition) {
	for {
		var (
			maxGroupID   int
			minGroupID   int
			maxGroupRows int64
			minGroupRows int64
		)

		for gid := range next {
			var groupRows int64
			for _, partition := range next[gid] {
				groupRows += partition.ArchivedRows
			}
			if maxGroupID == 0 || groupRows > maxGroupRows {
				maxGroupID = gid
				maxGroupRows = groupRows
			}
			if minGroupID == 0 || groupRows < minGroupRows {
				minGroupID = gid
				minGroupRows = groupRows
			}
		}

		if maxGroupRows-minGroupRows <= minGroupRows/10 {
			return
		}

		// Partitions from the max group are reverse sorted by archived rows.
		maxGroup := next[maxGroupID]
		sort.Slice(maxGroup, func(i, j int) bool {
			return maxGroup[i].ArchivedRows > maxGroup[j].ArchivedRows
		})

		// Then, we select the max partition (less than 50% of difference).
		var index int = -1
		for i, partition := range maxGroup {
			if partition.ArchivedRows < (maxGroupRows-minGroupRows)/2 {
				index = i
				break
			}
		}
		if index < 0 {
			return
		}

		// And move the partition from the max group to the min group.
		next[minGroupID] = append(next[minGroupID], maxGroup[index])
		next[maxGroupID] = append(maxGroup[:index], maxGroup[index+1:]...)
	}
}
