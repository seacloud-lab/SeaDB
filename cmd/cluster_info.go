package cmd

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	log "github.com/sirupsen/logrus"
)

// cache is the in-memory cache of shard info.
// All accesses to cache should be protected by cache.mutex.
type ClusterInfoCache struct {
	mutex      sync.RWMutex
	groups     map[int]*etcd.DataGroup
	partitions map[string]int
}

var cache ClusterInfoCache

func InitSyncInfo(enableDb bool) {
	if enableDb {
		go syncDbShardInfo()
	}
}

func syncDbShardInfo() {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("sync shard info goroutine crashed: %v\n%s", err, debug.Stack())
		}
	}()

	for {
		err := syncDbShard()
		if err != nil {
			log.Errorf("failed to sync dtable-db shard: %v", err)
			log.Info("clearing cluster map for dtable-db")
			cache.mutex.Lock()
			cache.groups = make(map[int]*etcd.DataGroup, 0)
			cache.partitions = make(map[string]int, 0)
			cache.mutex.Unlock()
		}

		time.Sleep(time.Minute)
	}
}

func syncDbShard() error {
	ctx := context.Background()
	groupCh := etcd.WatchDataGroups(ctx)
	partitionsCh := etcd.WatchPartitions(ctx)

	// We initialize the cache after watching, so that we won't miss any
	// changes during the first sync.
	groups, err := etcd.ListDataGroups(ctx)
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	}
	partitions, err := etcd.ListPartitions(ctx)
	if err != nil {
		return fmt.Errorf("failed to list partitions: %w", err)
	}

	cache.mutex.Lock()
	cache.groups = make(map[int]*etcd.DataGroup, len(groups))
	for _, group := range groups {
		cache.groups[group.ID] = group
	}
	cache.partitions = make(map[string]int, len(partitions))
	for _, partition := range partitions {
		cache.partitions[partition.ID] = partition.DataGroupID
	}
	cache.mutex.Unlock()

	for {
		select {
		case event, ok := <-groupCh:
			if !ok {
				return nil
			}
			if event.Err != nil {
				return event.Err
			}
			if !event.Valid {
				return nil
			}

			cache.mutex.Lock()
			if event.ItemUpdated {
				cache.groups[event.ID] = &event.DataGroup
			} else {
				delete(cache.groups, event.ID)
			}
			cache.mutex.Unlock()

		case event, ok := <-partitionsCh:
			if !ok {
				return nil
			}
			if event.Err != nil {
				return event.Err
			}
			if !event.Valid {
				return nil
			}

			cache.mutex.Lock()
			if event.ItemUpdated {
				cache.partitions[event.ID] = event.DataGroupID
			} else {
				delete(cache.partitions, event.ID)
			}
			cache.mutex.Unlock()
		}
	}
}

func GetDataGroup(uuid string) (*etcd.DataGroup, error) {
	cache.mutex.RLock()
	groupID := cache.partitions[uuid[:4]]
	group, ok := cache.groups[groupID]
	cache.mutex.RUnlock()
	if !ok {
		return nil, fmt.Errorf("group %d not found for base %s", groupID, uuid)
	}

	return group, nil
}

func GetOneGroup() *etcd.DataGroup {
	cache.mutex.RLock()
	defer cache.mutex.RUnlock()
	for _, group := range cache.groups {
		return group
	}
	return nil
}

func GetGroupHosts() (map[int]string, error) {
	hosts := make(map[int]string)
	cache.mutex.RLock()
	for _, group := range cache.groups {
		addr, err := group.GetAddr(false)
		if err != nil {
			return nil, fmt.Errorf("failed to get data group addr: %w", err)
		}
		hosts[group.ID] = addr
	}
	cache.mutex.RUnlock()
	return hosts, nil
}
