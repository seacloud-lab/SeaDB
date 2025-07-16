package main

import (
	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/utils"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	rootCmd = &cobra.Command{
		Use:   "db-cluster-manager",
		Short: "DB Cluster Manager controls bases assignments in a dtable-db cluster",
		Run:   runRoot,
	}
)

func runRoot(cmd *cobra.Command, args []string) {
	err := initClusterManager()
	if err != nil {
		log.Fatal(err)
	}

	log.Print("dtable-db cluster manager started")

	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupLogOutput(log.StandardLogger(), conf.General.LogDir, "db-cluster-manager.log")
		if err != nil {
			log.Errorf("failed to rotate log: %v", err)
		}
	})

	server := newServer(conf.General.Host, conf.General.Port)
	err = server.ListenAndServe()
	if err != nil {
		log.Printf("failed to serve http: %v", err)
	}
	etcd.Close()
}
