package main

import (
	"context"
	"fmt"
	"math/rand"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/utils"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	initCmd = &cobra.Command{
		Use:   "init",
		Short: "Init command initializes etcd keys for a new dtable-db cluster",
		Run:   runInit,
	}
)

func runInit(cmd *cobra.Command, args []string) {
	err := initClusterManager()
	if err != nil {
		log.Fatal(err)
	}

	log.Print("initializing dtable-db cluster")

	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupLogOutput(log.StandardLogger(), conf.General.LogDir, "db-cluster-manager.log")
		if err != nil {
			log.Errorf("failed to rotate log: %v", err)
		}
	})

	err = initPartitions()
	if err != nil {
		log.Fatalf("failed to inilialize partitions: %v", err)
	}

	log.Print("succeeded to initialize dtable-db cluster")
}

// initPartitions initializes partition keys in etcd.
func initPartitions() error {
	err := etcd.RemoveAllMigrations(context.Background())
	if err != nil {
		return fmt.Errorf("failed to remove all migrations: %w", err)
	}

	groups, err := etcd.ListDataGroups(context.Background())
	if err != nil {
		return fmt.Errorf("failed to list data groups: %w", err)
	}
	var activeGroups []*etcd.DataGroup
	for _, group := range groups {
		if !group.Retiring {
			activeGroups = append(activeGroups, group)
		}
	}
	if len(activeGroups) == 0 {
		return fmt.Errorf("require at least one data group to join")
	}

	partitions := make([]etcd.Partition, 1<<16)
	for i := 0; i < 1<<16; i++ {
		partitions[i].ID = fmt.Sprintf("%04x", i)
	}

	p := partitions
	rand.Shuffle(len(p), func(i, j int) {
		p[i], p[j] = p[j], p[i]
	})

	// Partitions are distributed to data groups in a round-robin fashion.
	// For example if there are 7 partitions and 3 data groups, it will be
	// [3] [2] [2], not [3] [3] [1]
	q := len(p) / len(activeGroups)
	r := len(p) % len(activeGroups)
	for i := range activeGroups {
		n := q
		if i < r {
			n++
		}

		for j := range p[:n] {
			p[j].DataGroupID = activeGroups[i].ID
		}
		p = p[n:]
	}

	err = etcd.PutPartitionAssigns(context.Background(), partitions)
	if err != nil {
		return fmt.Errorf("failed to put partition assigns: %w", err)
	}

	return nil
}
