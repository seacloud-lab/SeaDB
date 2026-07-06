package main

import (
	"context"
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
	"github.com/seafileltd/sea-db/storage/fkv"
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

	addAdminCmd = &cobra.Command{
		Use:   "add-admin",
		Short: "Add a new admin user",
		Run:   addAdmin,
	}
	adminUser     string
	adminPassword string
)

func init() {
	cobra.EnableCommandSorting = false
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	rootCmd.AddCommand(addAdminCmd)

	addAdminCmd.Flags().StringVarP(&adminUser, "user", "u", "", "Admin username")
	addAdminCmd.Flags().StringVarP(&adminPassword, "password", "p", "", "Admin password")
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

	err = fkv.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize fdb: %v", err)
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
	ShutDownCleanupData()

	worker.Shutdown()
	execute.Shutdown()

	metabase.Shutdown()
	// basemanager.Shutdown and fkv.Shutdown must be the last to be called.
	basemanager.Shutdown()
	fkv.Shutdown()

	if option.Cluster.Enable {
		cluster.Stop()
		clusterkit.Close()
	}
}

func addAdmin(cmd *cobra.Command, args []string) {
	if adminUser == "" {
		log.Fatalf("username is required")
	}
	if adminPassword == "" {
		log.Fatalf("password is required")
	}

	err := option.Load()
	if err != nil {
		log.Fatalf("Failed to load options: %v", err)
	}
	optimizer.Init(*option.SQL)
	err = execute.Init(option.Storage.DataDir)
	if err != nil {
		log.Fatalf("failed to initialize execute: %v", err)
	}

	err = fkv.Init()
	if err != nil {
		log.Fatalf("failed to initialize fdb: %v", err)
	}

	err = basemanager.Init(false)
	if err != nil {
		log.Fatalf("failed to initialize basemanager: %v", err)
	}

	err = metabase.Init()
	if err != nil {
		log.Fatalf("failed to initialize metabase: %v", err)
	}

	err = auth.Init()
	if err != nil {
		log.Fatalf("Failed to initialize auth: %v", err)
	}

	username, _, err := auth.AddAdminUser(context.Background(), adminUser, adminPassword)
	if err != nil {
		log.Fatalf("Failed to add admin user: %v", err)
	}
	log.Infof("Create admin user %s successful", username)
}
