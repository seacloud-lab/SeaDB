package cluster

import (
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"

	"github.com/dgraph-io/ristretto/z"
	"github.com/haiwen/goutils/clusterkit"
	log "github.com/sirupsen/logrus"
)

var (
	closer = z.NewCloser(0)

	cluster struct {
		mutex    sync.RWMutex
		prefixes map[string]int
	}
)

func Start() error {
	closer.AddRunning(2)
	go keepHeartbeat()
	go syncAssigns()
	return nil
}

func Stop() {
	closer.SignalAndWait()
}

func keepHeartbeat() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("keepHeartbeat crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		err := clusterkit.KeepHeartbeat(closer.Ctx(), option.Cluster.NodeID)
		if err != nil {
			log.Errorf("failed keep heartbeat: %v", err)
		}

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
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
	cluster.prefixes = make(map[string]int)
	for _, assign := range assigns {
		cluster.prefixes[assign.Prefix] = assign.NodeID
	}
	cluster.mutex.Unlock()

	return rev, nil
}

func BaseAssigned(baseID string) bool {
	if !option.Cluster.Enable {
		return true
	}
	if len(baseID) < 2 {
		return false
	}

	cluster.mutex.RLock()
	id, ok := cluster.prefixes[baseID[:2]]
	cluster.mutex.RUnlock()
	return ok && id == option.Cluster.NodeID
}
