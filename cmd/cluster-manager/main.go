package main

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/seafileltd/sea-db/cmd/cluster-manager/cluster"
	"github.com/seafileltd/sea-db/cmd/cluster-manager/config"
	"github.com/seafileltd/sea-db/cmd/cluster-manager/logger"
	"github.com/seafileltd/sea-db/cmd/cluster-manager/server"

	"github.com/haiwen/goutils/clusterkit"
	log "github.com/sirupsen/logrus"
)

func main() {
	err := config.Load()

	logger.Init()
	if e := logger.Open(); e != nil {
		err = e
	}
	if err != nil {
		log.Error(err)
		os.Exit(1)
	}

	log.Info("starting SeaDB Cluster Manager")
	err = start()
	if err != nil {
		log.Error(err)
		os.Exit(1)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	log.Info("shutting down")
	stop()
}

func start() error {
	var err error

	err = logger.Start()
	if err != nil {
		return err
	}
	err = clusterkit.Open(config.Env.EtcdEndpoints, config.Env.EtcdPrefix)
	if err != nil {
		return err
	}
	err = cluster.Start()
	if err != nil {
		return err
	}
	err = server.Start()
	if err != nil {
		return err
	}

	return nil
}

func stop() {
	server.Stop()
	cluster.Stop()
	clusterkit.Close()
}
