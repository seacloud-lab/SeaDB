package cluster

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/seafileltd/sea-db/cluster/etcd"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	log "github.com/sirupsen/logrus"
)

var (
	closer = z.NewCloser(0)
)

func Start() error {
	closer.AddRunning(1)
	go keepHeartbeat()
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
		err := updateHeartbeat()
		if err != nil {
			log.Errorf("failed to update heartbeat: %v", err)
		}

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
}

func updateHeartbeat() error {
	err := etcd.SetHeartbeat(closer.Ctx(), option.Cluster.NodeID)
	if err != nil {
		return fmt.Errorf("failed to set heartbeat: %w", err)
	}
	return nil
}
