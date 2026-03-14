package cluster

import (
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/cluster/etcd"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	closer *z.Closer = z.NewCloser(0)
)

func Start() error {
	closer.AddRunning(1)
	go watchCluster()
	return nil
}

func Stop() {
	closer.SignalAndWait()
}

func watchCluster() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("watchCluster crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			// do nothing
		}

		err := updateAssigns()
		if err != nil {
			log.Errorf("failed to update assigns: %v", err)
		}
	}
}

// updateAssigns rebalances the 256 two-hex-digit prefixes across the currently alive nodes.
func updateAssigns() error {
	// fetch heartbeats and cluster nodes
	hbs, err := etcd.ListHeartbeats(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to list heartbeats: %w", err)
	}
	cluster, _, err := etcd.GetClusterNodes(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to get cluster nodes: %w", err)
	}

	// filter expired heartbeats and deleted nodes
	cutoff := time.Now().Add(-60 * time.Second)
	var alive []int
	for _, hb := range hbs {
		if time.Unix(hb.Last, 0).Before(cutoff) {
			continue
		}
		i := slices.IndexFunc(cluster.Nodes,
			func(node etcd.ClusterNode) bool { return node.ID == hb.NodeID },
		)
		if i >= 0 && cluster.Nodes[i].DeletedAt != 0 {
			continue
		}
		alive = append(alive, hb.NodeID)
	}
	if len(alive) == 0 {
		// nothing to do when no alive nodes
		return nil
	}

	// fetch current assignments
	assigns, _, err := etcd.ListAssigns(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to list assigns: %w", err)
	}

	hash := make(map[string]int)
	for _, assign := range assigns {
		hash[assign.Prefix] = assign.NodeID
	}
	// Node IDs should be sorted to keep the distribute result steady.
	slices.Sort(alive)
	hash = distribute(alive, hash)

	if len(hash) > 0 {
		var updates []etcd.Assign
		for k, v := range hash {
			updates = append(updates, etcd.Assign{
				Prefix: k, NodeID: v,
			})
		}
		err := etcd.SetAssigns(updates)
		if err != nil {
			return fmt.Errorf("failed to set assigns: %w", err)
		}
		log.Info("cluster assigns updated")
	}

	return nil
}

func distribute(curNodeIds []int, curAssignMap map[string]int) map[string]int {
	fullAssigns := make(map[string]struct{})
	for i := 0; i < 1<<8; i++ {
		fullAssigns[fmt.Sprintf("%02x", i)] = struct{}{}
	}

	curNodeMap := make(map[int]struct{})
	for _, node := range curNodeIds {
		curNodeMap[node] = struct{}{}
	}

	// alive nodeId -> assign list
	curNodeAssignMap := make(map[int][]string)
	for assign, nodeId := range curAssignMap {
		if _, ok := curNodeMap[nodeId]; !ok {
			// not alive
			continue
		}
		if list, ok := curNodeAssignMap[nodeId]; ok {
			curNodeAssignMap[nodeId] = append(list, assign)
		} else {
			list = []string{assign}
			curNodeAssignMap[nodeId] = list
		}
	}

	pool := make([]string, 0)
	for id := range fullAssigns {
		// not assign to any node
		node, ok := curAssignMap[id]
		if !ok {
			pool = append(pool, id)
			continue
		}
		// the node is not available
		if _, ok := curNodeMap[node]; !ok {
			pool = append(pool, id)
		}
	}

	average := len(fullAssigns) / len(curNodeIds)
	remainder := len(fullAssigns) % len(curNodeIds)
	i := 0
	NodeAssignResult := make(map[int][]string)

	// make all nodes not exceed the average
	for _, nodeId := range curNodeIds {
		n := average
		if i < remainder {
			n++
		}
		i++
		list := curNodeAssignMap[nodeId]
		if len(list) > n {
			pool = append(pool, list[n:]...)
			curNodeAssignMap[nodeId] = list[:n]
		}
	}

	// there is no need to distribute
	if len(pool) == 0 {
		return nil
	}

	rand.Shuffle(len(pool), func(i, j int) {
		pool[i], pool[j] = pool[j], pool[i]
	})

	i = 0
	for _, nodeId := range curNodeIds {
		n := average
		if i < remainder {
			n++
		}
		i++

		list := curNodeAssignMap[nodeId]
		if n == len(list) {
			continue
		}
		// n > len (list) has been guaranteed before
		m := n - len(list)
		NodeAssignResult[nodeId] = append(list, pool[:m]...)
		pool = pool[m:]
	}

	updatedAssigns := make(map[string]int)
	for node, partitions := range NodeAssignResult {
		for _, partition := range partitions {
			if nodeId, ok := curAssignMap[partition]; ok {
				if nodeId != node {
					updatedAssigns[partition] = node
				}
			} else {
				updatedAssigns[partition] = node
			}
		}
	}

	return updatedAssigns
}
