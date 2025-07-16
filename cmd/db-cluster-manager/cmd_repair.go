package main

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/utils"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	repairCmd = &cobra.Command{
		Use:   "repair",
		Short: "Repair command restores etcd keys for an existing dtable-db cluster",
		Run:   runRepair,
	}
)

func runRepair(cmd *cobra.Command, args []string) {
	err := initClusterManager()
	if err != nil {
		log.Fatal(err)
	}

	log.Print("repairing dtable-db cluster")

	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupLogOutput(log.StandardLogger(), conf.General.LogDir, "db-cluster-manager.log")
		if err != nil {
			log.Errorf("failed to rotate log: %v", err)
		}
	})

	err = repairPartitions()
	if err != nil {
		log.Fatalf("failed to repair partitions: %v", err)
	}

	log.Print("succeeded to repair dtable-db cluster")
	fmt.Println("succeeded to repair dtable-db cluster, please restart cluster-manager")
}

func repairPartitions() error {
	groups, err := etcd.ListDataGroups(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	} else if len(groups) == 0 {
		return fmt.Errorf("there must be at least one data group")
	}

	infos := collectBaseInfos(groups)
	partitions, err := restorePartitionAssigns(infos, groups)
	if err != nil {
		return fmt.Errorf("failed to restore partitions: %w", err)
	}

	// All partition assignment is deleted before putting new assignment to
	// avoid a mix of old and new assignment.
	err = etcd.DelAllPartitionAssigns(context.Background())
	if err != nil {
		return fmt.Errorf("failed to delete partition assigns: %w", err)
	}
	err = etcd.PutPartitionAssigns(context.Background(), partitions)
	if err != nil {
		return fmt.Errorf("failed to put partition assigns: %w", err)
	}

	return nil
}

type BaseInfo struct {
	ID      string
	Version uint64
}

// collectBaseInfos returns a map structure that connects the data group id to
// a list of base infos.
func collectBaseInfos(groups []*etcd.DataGroup) map[int][]BaseInfo {
	infos := make(map[int][]BaseInfo, len(groups))
	// Loop forever until base infos of every group are collected.
	for i := 0; ; i++ {
		if len(infos) == len(groups) {
			break
		} else if i == len(groups) {
			time.Sleep(time.Second * 5)
			i = 0
		}

		group := groups[i]
		if _, ok := infos[group.ID]; ok {
			continue
		}

		bases, err := listLocalBases(group)
		if err != nil {
			log.Errorf("failed to list local bases from data group %d: %v", group.ID, err)
			continue
		}

		infos[group.ID] = bases
	}
	return infos
}

func restorePartitionAssigns(infos map[int][]BaseInfo, groups []*etcd.DataGroup) ([]etcd.Partition, error) {
	items, err := encodeBaseItems(infos)
	if err != nil {
		return nil, err
	}

	partitions, unassignedIDs, err := partitionAssignsFromBaseItems(items)
	if err != nil {
		return nil, err
	}

	partitions = append(partitions, spreadPartitions(unassignedIDs, groups)...)
	return partitions, nil
}

// BaseItem conbines the base id, group id, and max version of a base.
// It is designed to improve readability.
type BaseItem struct {
	Key     string // Key is equal to "{BaseID}/{GroupID}"
	BaseID  string
	GroupID int
	Version uint64
}

// encodeBaseItems converts BaseInfos to BaseItems. The output BaseItem slice
// is sorted by the Key attribute.
func encodeBaseItems(infos map[int][]BaseInfo) ([]BaseItem, error) {
	var items []BaseItem
	for k, v := range infos {
		for _, info := range v {
			items = append(items, BaseItem{
				Key:     fmt.Sprintf("%s/%d", info.ID, k),
				BaseID:  info.ID,
				GroupID: k,
				Version: info.Version,
			})
		}
	}

	sort.Slice(items, func(i, j int) bool {
		return items[i].Key < items[j].Key
	})

	for i := 0; i < len(items)-1; i++ {
		if items[i].Key == items[i+1].Key {
			return nil, fmt.Errorf("duplicate base id %s from group %d", items[i].BaseID, items[i].GroupID)
		}
	}

	return items, nil
}

// partitionAssignsFromBaseItems calculates partition assignment from existing
// bases as well as unassigned partition ids.
func partitionAssignsFromBaseItems(items []BaseItem) ([]etcd.Partition, []int, error) {
	var (
		// i: the index of current partition id
		// j, k: the begin/end index of current partition on items
		i, j, k       int
		unassignedIDs []int
		errorMsgs     []string
		partitions    []etcd.Partition
	)
	for ; i < 1<<16; i++ {
		partitionID := fmt.Sprintf("%04x", i)
		if j >= len(items) || !strings.HasPrefix(items[j].Key, partitionID) {
			unassignedIDs = append(unassignedIDs, i)
			continue
		}

		for k = j; k < len(items); k++ {
			if !strings.HasPrefix(items[k].Key, partitionID) {
				break
			}
		}

		groupID, msgs := findSupersetID(items[j:k])
		partitions = append(partitions, etcd.Partition{
			ID: partitionID, DataGroupID: groupID,
		})
		errorMsgs = append(errorMsgs, msgs...)

		j = k
	}
	if len(errorMsgs) > 0 {
		msg := strings.Join(errorMsgs, "\n")
		return nil, nil, fmt.Errorf("unable to auto repair partition assignments. please manually fix the conflicts below first.\n%s", msg)
	}
	return partitions, unassignedIDs, nil
}

// findSupersetID takes all BaseItems of a partition, and gives the superset
// data group id if exists. Otherwise errors are returned by the string slice.
func findSupersetID(items []BaseItem) (int, []string) {
	var (
		basesCount    int
		basesPerGroup = make(map[int]int)
	)
	for i, item := range items {
		if i == 0 || items[i-1].BaseID != items[i].BaseID {
			basesCount++
		}
		basesPerGroup[item.GroupID]++
	}

	var (
		supersetID int
		errorMsgs  []string
	)
	for groupID, count := range basesPerGroup {
		if count == basesCount {
			supersetID = groupID
			break
		}
	}
	if supersetID == 0 {
		msg := fmt.Sprintf("no data group is found to contain all bases in partition %s", items[0].BaseID[:4])
		return 0, append(errorMsgs, msg)
	}

	// After the supersetID was found, we have to ensure the superset holds the
	// latest version.
	// Therefore, items are divided by base. The latest version of a base group
	// is compared to the superset version.
	var (
		latestID        int
		latestVersion   uint64
		supersetVersion uint64
	)
	for i, item := range items {
		if i > 0 && items[i-1].BaseID != items[i].BaseID {
			if latestVersion > supersetVersion {
				msg := fmt.Sprintf("base %s in data group %d has newer version. but data group %d contains more bases than data group %d for partition %s.", items[i-1].BaseID, latestID, supersetID, latestID, items[i-1].BaseID[:4])
				errorMsgs = append(errorMsgs, msg)
			}
			latestID = 0
			latestVersion = 0
			supersetVersion = 0
		}

		if latestVersion < item.Version {
			latestID = item.GroupID
			latestVersion = item.Version
		}
		if item.GroupID == supersetID {
			supersetVersion = item.Version
		}
	}
	if latestVersion > supersetVersion {
		msg := fmt.Sprintf("base %s in data group %d has newer version. but data group %d contains more bases than data group %d for partition %s.", items[len(items)-1].BaseID, latestID, supersetID, latestID, items[len(items)-1].BaseID[:4])
		errorMsgs = append(errorMsgs, msg)
	}

	return supersetID, errorMsgs
}

// spreadPartitions spreads partition ids over data groups evenly.
func spreadPartitions(ids []int, groups []*etcd.DataGroup) []etcd.Partition {
	rand.Shuffle(len(ids), func(i, j int) {
		ids[i], ids[j] = ids[j], ids[i]
	})

	var partitions []etcd.Partition
	for i, id := range ids {
		j := i % len(groups)
		partitions = append(partitions, etcd.Partition{
			ID:          fmt.Sprintf("%04x", id),
			DataGroupID: groups[j].ID,
		})
	}

	return partitions
}
