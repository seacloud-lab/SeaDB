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
// - Filters out expired heartbeats (older than 60s).
// - Computes a fair distribution (either floor or floor+1 per node).
// - Collects surplus prefixes into a pool and distributes to nodes with deficits.
func updateAssigns() error {
	// 1) fetch heartbeats and cluster nodes
	hbs, err := etcd.ListHeartbeats(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to list heartbeats: %w", err)
	}
	cluster, _, err := etcd.GetClusterNodes(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to get cluster nodes: %w", err)
	}

	// 2) filter expired heartbeats and deleted nodes
	cutoff := time.Now().Add(-60 * time.Second)
	alive := make(map[int]struct{})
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
		alive[hb.NodeID] = struct{}{}
	}
	if len(alive) == 0 {
		// nothing to do when no alive nodes
		return nil
	}

	// 3) fetch current assignments
	assigns, _, err := etcd.ListAssigns(closer.Ctx())
	if err != nil {
		return fmt.Errorf("failed to list assigns: %w", err)
	}

	// 4) build convenient maps:
	// nodes: map[nodeID][]prefix
	// prefixToNode: map[prefix]nodeID
	nodes := make(map[int][]string)
	prefixToNode := make(map[string]int)
	for _, as := range assigns {
		nodes[as.NodeID] = append(nodes[as.NodeID], as.Prefix)
		prefixToNode[as.Prefix] = as.NodeID
	}

	// 5) build initial pool
	var pool []string
	for id, pfx := range nodes {
		if _, alived := alive[id]; !alived {
			pool = append(pool, pfx...)
		}
	}
	for i := range 256 {
		pfx := fmt.Sprintf("%02x", i)
		if _, assigned := prefixToNode[pfx]; !assigned {
			pool = append(pool, pfx)
		}
	}

	// 6) ensure all alive nodes exist in nodes map
	var nodeIDs []int
	for id := range alive {
		if _, ok := nodes[id]; !ok {
			nodes[id] = nil
		}
		nodeIDs = append(nodeIDs, id)
	}
	// Sort nodeIDs to make distribution deterministic (map iteration order is random).
	slices.Sort(nodeIDs)

	// 7) compute desired distribution: base count and remainder
	total := 256
	numNodes := len(nodeIDs)
	base := total / numNodes
	rem := total % numNodes

	// 8) collect surplus prefixes (move to pool) and record deficits
	deficits := make(map[int]int, numNodes)
	for _, id := range nodeIDs {
		want := base
		if rem > 0 {
			want++
			rem--
		}
		current := len(nodes[id])
		if current > want {
			// Move surplus prefixes into pool. Keep the first 'want' prefixes for stability.
			// Taking suffixes as surplus improves stability of retained prefixes.
			surplus := nodes[id][want:]
			nodes[id] = nodes[id][:want]
			pool = append(pool, surplus...)
		} else if current < want {
			deficits[id] = want - current
		}
	}

	// 9) now pool should contain exactly the total number of prefixes to distribute.
	if len(pool) == 0 && len(deficits) == 0 {
		return nil
	}
	// Shuffle pool to randomize distribution among nodes with deficits.
	rand.Shuffle(len(pool), func(i, j int) {
		pool[i], pool[j] = pool[j], pool[i]
	})

	// 10) verify we have enough prefixes to satisfy deficits (safety check)
	totalNeed := 0
	for _, n := range deficits {
		totalNeed += n
	}
	if totalNeed > len(pool) {
		return fmt.Errorf("not enough prefixes to satisfy deficits: need=%d pool=%d", totalNeed, len(pool))
	}

	// 11) assign prefixes from pool to nodes with deficits
	var (
		updates []etcd.Assign
		poolIdx int
	)
	for _, id := range nodeIDs {
		need := deficits[id]
		if need == 0 {
			continue
		}
		if poolIdx+need > len(pool) {
			need = len(pool) - poolIdx
		}
		chunk := pool[poolIdx : poolIdx+need]
		poolIdx += need

		nodes[id] = append(nodes[id], chunk...)
		for _, prefix := range chunk {
			updates = append(updates, etcd.Assign{
				NodeID: id,
				Prefix: prefix,
			})
		}
	}

	if len(updates) > 0 {
		err := etcd.SetAssigns(updates)
		if err != nil {
			return fmt.Errorf("failed to set assigns: %w", err)
		}
		log.Info("cluster assigns updated")
	}

	return nil
}
