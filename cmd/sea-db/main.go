package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/cluster"
	"github.com/seafileltd/sea-db/cmd/sea-db/logger"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/sqltxn"
	"github.com/seafileltd/sea-db/utils"

	_ "github.com/go-sql-driver/mysql"
	"github.com/haiwen/goutils/clusterkit"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	rootCmd = &cobra.Command{
		Use:   "sea-db",
		Short: "Start sea-db server",
		Run:   runRoot,
	}

	initCmd = &cobra.Command{
		Use:   "init",
		Short: "Initialize SeaDB and create the root user",
		Args:  cobra.NoArgs,
		RunE:  initialize,
	}

	restoreCmd = &cobra.Command{
		Use:   "restore",
		Short: "Restore a backup archive",
		Args:  cobra.NoArgs,
		RunE:  restore,
	}
)

func init() {
	cobra.EnableCommandSorting = false
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	restoreCmd.Flags().String("file", "", "path to a local backup archive")
	restoreCmd.Flags().String("s3", "", "backup archive name relative to the configured S3 prefix")

	rootCmd.AddCommand(initCmd)
	rootCmd.AddCommand(restoreCmd)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func runRoot(cmd *cobra.Command, args []string) {
	err := option.Load()

	logger.Init()
	if e := logger.Open(); e != nil {
		err = e
	}
	if err != nil {
		log.Error(err)
		os.Exit(1)
	}

	log.Info("starting SeaDB")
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
		return fmt.Errorf("failed to initialize logger: %v", err)
	}
	if option.Cluster.Enable {
		err = clusterkit.Open(option.Cluster.Endpoints, option.Cluster.Prefix)
		if err != nil {
			return fmt.Errorf("failed to initialize etcd: %w", err)
		}
		err = cluster.Start()
		if err != nil {
			return fmt.Errorf("failed to initialize cluster: %w", err)
		}
	}
	optimizer.Init(*option.SQL)
	err = execute.Init(option.Storage.DataDir)
	if err != nil {
		return fmt.Errorf("failed to initialize execute: %v", err)
	}

	err = kv.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize kv: %v", err)
	}

	err = basemanager.Init(false)
	if err != nil {
		return fmt.Errorf("failed to initialize basemanager: %v", err)
	}

	err = metabase.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize metabase: %v", err)
	}

	StartCleanupData()

	err = auth.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize auth: %w", err)
	}

	worker.Init()
	if option.Redis.Host != "" {
		service.ConfigureAutomationPublisher(worker.EnqueueAutomationBatches)
	}
	sqltxn.Init()
	err = service.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize service: %v", err)
	}

	return nil
}

func stop() {
	// Main goroutine will block until the shutdown signal received. After that,
	// several steps are taken to act graceful shutdown:
	// 1. cancel all outbound http requests and heavy writing operations
	// 2. wait existing inbound http requests finished, and close http server
	// 3. shutdown background tasks in some components
	// 4. shutdown all opening instances in metabase and basemanager
	utils.HttpReqCancel()

	service.Shutdown()
	sqltxn.Shutdown()
	ShutDownCleanupData()

	worker.Shutdown()
	execute.Shutdown()

	metabase.Shutdown()
	// basemanager.Shutdown and kv.Shutdown must be the last to be called.
	basemanager.Shutdown()
	kv.Shutdown()

	if option.Cluster.Enable {
		cluster.Stop()
		clusterkit.Close()
	}
}

func initialize(cmd *cobra.Command, args []string) error {
	password := os.Getenv("SEADB_ROOT_PASSWORD")
	if password == "" {
		return fmt.Errorf("SEADB_ROOT_PASSWORD must be specified")
	}

	err := option.Load()
	if err != nil {
		return fmt.Errorf("failed to load options: %w", err)
	}
	optimizer.Init(*option.SQL)
	err = execute.Init(option.Storage.DataDir)
	if err != nil {
		return fmt.Errorf("failed to initialize execute: %w", err)
	}
	defer execute.Shutdown()

	err = kv.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize kv: %w", err)
	}
	defer kv.Shutdown()

	err = basemanager.Init(false)
	if err != nil {
		return fmt.Errorf("failed to initialize basemanager: %w", err)
	}
	defer basemanager.Shutdown()

	err = metabase.SetupMetabase()
	if err != nil {
		return fmt.Errorf("failed to initialize metabase: %w", err)
	}
	defer metabase.Shutdown()

	err = auth.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize auth: %w", err)
	}

	_, _, err = auth.AddAdminUser(cmd.Context(), "root", password)
	if err != nil {
		return fmt.Errorf("failed to create root user: %w", err)
	}
	log.Infof("Initialized SeaDB and created the root user successfully")
	return nil
}
