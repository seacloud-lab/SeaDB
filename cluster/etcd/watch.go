package etcd

import (
	"context"
	"fmt"
	"math"
	"time"

	etcd "go.etcd.io/etcd/client/v3"
)

type WatchEvent struct {
	Err error
}

func WatchClusterNodes(ctx context.Context, rev int64) <-chan WatchEvent {
	ctx, cancel := context.WithCancel(ctx)
	ctx = etcd.WithRequireLeader(ctx)

	key := fmt.Sprintf("%s/cluster/nodes", namespace)
	watcher := client.Watch(
		ctx, key,
		etcd.WithRev(rev+1),
		etcd.WithProgressNotify(),
	)

	events := make(chan WatchEvent)
	go watchUpdates(ctx, cancel, watcher, events)

	return events
}

func WatchAssigns(ctx context.Context, rev int64) <-chan WatchEvent {
	ctx, cancel := context.WithCancel(ctx)
	ctx = etcd.WithRequireLeader(ctx)

	prefix := fmt.Sprintf("%s/assign/", namespace)
	watcher := client.Watch(
		ctx, prefix,
		etcd.WithPrefix(),
		etcd.WithRev(rev+1),
		etcd.WithProgressNotify(),
	)

	events := make(chan WatchEvent)
	go watchUpdates(ctx, cancel, watcher, events)

	return events
}

func watchUpdates(ctx context.Context, cancel context.CancelFunc, watcher etcd.WatchChan, events chan<- WatchEvent) {
	defer cancel()
	defer close(events)

	timer := time.NewTimer(time.Duration(math.MaxInt64))
	defer timer.Stop()

	var event WatchEvent
	for {
		select {
		case <-ctx.Done():
			return

		case rsp := <-watcher:
			err := rsp.Err()

			// progress notifications may have no events
			if err == nil && len(rsp.Events) == 0 {
				continue
			}

			event = WatchEvent{
				Err: err,
			}

			timer.Reset(time.Second * 3)

		case <-timer.C:
			select {
			case <-ctx.Done():
				return
			case events <- event:
			}
		}
	}
}
