package cluster

import (
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/haiwen/goutils/clusterkit"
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
	go syncAssigns()
	return nil
}

func Stop() {
	closer.SignalAndWait()
}

func syncAssigns() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("syncAssigns crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		err := watchAssigns()
		if err != nil {
			log.Errorf("failed to watch assigns: %v", err)
		}

		// Reset the cluster information when it goes out of sync.
		cluster.mutex.Lock()
		cluster.nodes = nil
		cluster.prefixes = make(map[string]int)
		cluster.mutex.Unlock()

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
}

func watchAssigns() error {
	rev, err := updateAssigns()
	if err != nil {
		return err
	}
	it := clusterkit.WatchAssigns(closer.Ctx(), rev)
	for range it.Range() {
		_, err = updateAssigns()
		if err != nil {
			return err
		}
	}
	return it.Error()
}

func updateAssigns() (int64, error) {
	assigns, rev, err := clusterkit.ListAssigns(closer.Ctx())
	if err != nil {
		return 0, fmt.Errorf("failed to list assigns: %w", err)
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

	return rev, nil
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
