package partition

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/utils"
)

var (
	// partitions manage information of assigned partitions for current data
	// group.
	partitionsMutex sync.RWMutex
	partitions      = make(map[string]*Partition)
)

type Partition struct {
	// If the partition is read-only, no modification is allowed on bases in
	// the partition.
	ReadOnly bool

	// wg waits all modifying goroutines to finish.
	wg sync.WaitGroup

	// cancel stops automatic releasing goroutine of a locked partition.
	cancel context.CancelFunc
}

// ListPartitionIDs returns all partition IDs in a map.
func ListPartitionIDs() map[string]struct{} {
	partitionsMutex.RLock()
	defer partitionsMutex.RUnlock()

	ids := make(map[string]struct{})
	for id := range partitions {
		ids[id] = struct{}{}
	}
	return ids
}

// GetPartition returns the partition with the given ID. Nil if not found.
func GetPartition(id string) *Partition {
	partitionsMutex.RLock()
	defer partitionsMutex.RUnlock()

	return partitions[id]
}

// ClusterEnabled returns true if dtable db cluster is enabled.
func ClusterEnabled() bool {
	return option.Cluster.ClusterEnabled && option.Cluster.DataGroupID > 0
}

// CheckBaseAssigned returns true if the base is assigned to current data group.
func CheckBaseAssigned(uuid string) bool {
	if !ClusterEnabled() || uuid == utils.MetabaseUUID {
		return true
	}

	if len(uuid) < 4 {
		return false
	}

	partitionsMutex.RLock()
	_, ok := partitions[uuid[:4]]
	partitionsMutex.RUnlock()

	return ok
}

// CheckPartitionLock prevents writing operations on read-only partitions.
// An error will be returned if the partition is read-only.
// Nil will be returned if dtable db cluster is disabled.
// Otherwise, a WaitGroup will be returned and Done() must be called after the
// writing operation finished.
func CheckPartitionLock(uuid string) (*sync.WaitGroup, error) {
	// The metabase is excluded from migration, thus it skips locking check.
	if !ClusterEnabled() || uuid == utils.MetabaseUUID || len(uuid) < 4 {
		return nil, nil
	}

	partitionsMutex.RLock()
	defer partitionsMutex.RUnlock()

	partition := partitions[uuid[:4]]
	if partition == nil {
		return nil, fmt.Errorf("partition %s not found", uuid[:4])
	} else if partition.ReadOnly {
		return nil, fmt.Errorf("base is marked as read-only")
	}

	partition.wg.Add(1)
	return &partition.wg, nil
}

func AddPartitions(ids ...string) {
	partitionsMutex.Lock()
	for _, id := range ids {
		partitions[id] = new(Partition)
	}
	partitionsMutex.Unlock()
}

// LockPartition sets the partition as read-only and waits for current
// modifying operations to finish.
// cancel function will be called when the partition is unlocked or deleted.
func LockPartition(id string, cancel context.CancelFunc) error {
	partitionsMutex.Lock()
	partition := partitions[id]
	if partition == nil {
		partitionsMutex.Unlock()
		return fmt.Errorf("partition %s not found", id)
	}

	if partition.cancel != nil {
		partition.cancel()
	}
	partition.ReadOnly = true
	partition.cancel = cancel
	partitionsMutex.Unlock()

	partition.wg.Wait()

	return nil
}

// UnlockPartition sets the partition as writable.
func UnlockPartition(id string) error {
	partitionsMutex.Lock()
	defer partitionsMutex.Unlock()

	partition := partitions[id]
	if partition == nil {
		return fmt.Errorf("partition %s not found", id)
	}

	if partition.cancel != nil {
		partition.cancel()
	}
	partition.ReadOnly = false
	partition.cancel = nil

	return nil
}

// DeletePartition deletes the partition.
func DeletePartition(id string) {
	partitionsMutex.Lock()
	defer partitionsMutex.Unlock()

	partition := partitions[id]
	if partition == nil {
		return
	}

	if partition.cancel != nil {
		partition.cancel()
	}
	partition.ReadOnly = false
	partition.cancel = nil
	delete(partitions, id)
}
