package cluster

import (
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cluster/etcd"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	closer *z.Closer = z.NewCloser(0)

	cluster struct {
		mutex    sync.RWMutex
		nodes    []int
		prefixes map[string]int
	}
)

func Start() error {
	closer.AddRunning(1)
	go watchAssigns()
	return nil
}

func Stop() {
	closer.SignalAndWait()
}

func watchAssigns() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("watchAssigns crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		err := updateAssigns()
		if err != nil {
			log.Errorf("failed to update assigns: %v", err)
		}

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
}

func updateAssigns() error {
	for {
		assigns, rev, err := etcd.ListAssigns(closer.Ctx())
		if err != nil {
			return fmt.Errorf("failed to list assigns: %w", err)
		}

		cluster.mutex.Lock()
		cluster.nodes = nil
		cluster.prefixes = make(map[string]int)
		for _, assign := range assigns {
			cluster.nodes = append(cluster.nodes, assign.NodeID)
			cluster.prefixes[assign.Prefix] = assign.NodeID
		}
		slices.Sort(cluster.nodes)
		cluster.nodes = slices.Compact(cluster.nodes)
		cluster.mutex.Unlock()

		select {
		case <-closer.HasBeenClosed():
			return nil
		case event := <-etcd.WatchAssigns(closer.Ctx(), rev):
			if event.Err != nil {
				return fmt.Errorf("failed to watch assigns: %w", event.Err)
			}
		}
	}
}

func GetNodeID(baseID string) (int, error) {
	cluster.mutex.RLock()
	defer cluster.mutex.RUnlock()

	if len(baseID) < 2 {
		return 0, fmt.Errorf("invalid base id")
	}
	id, ok := cluster.prefixes[baseID[:2]]
	if !ok {
		return 0, fmt.Errorf("prefix %v not found", baseID[:2])
	}

	return id, nil
}

func GetRandNodeID() (int, error) {
	cluster.mutex.RLock()
	defer cluster.mutex.RUnlock()

	if len(cluster.nodes) == 0 {
		return 0, fmt.Errorf("no alive member")
	}

	i := rand.IntN(len(cluster.nodes))
	return cluster.nodes[i], nil
}
