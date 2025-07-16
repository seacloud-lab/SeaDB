package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker"
	"github.com/seafileltd/dtable-db/engine/execute"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/kvstore"
	"github.com/seafileltd/dtable-db/storage/sqltxn"
	"github.com/seafileltd/dtable-db/utils"

	_ "github.com/go-sql-driver/mysql"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

var (
	configPath string

	rootCmd = &cobra.Command{
		Use:   "dtable-db",
		Short: "Start dtable-db server",
		Run:   runRoot,
	}

	repairCmd = &cobra.Command{
		Use:   "repair",
		Short: "Run dtable-db under repair mode (only when instructed)",
		Run:   runRepair,
	}
)

func init() {
	cobra.EnableCommandSorting = false
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	rootCmd.AddCommand(repairCmd)
	rootCmd.PersistentFlags().StringVarP(&configPath, "config", "c", "", "config file")
	rootCmd.PersistentFlags().BoolVarP(&replica.Join, "join", "j", false, "join a cluster")

	log.SetFormatter(utils.NewLogFormatter("dtable-db", utils.MainLog))
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func runRoot(cmd *cobra.Command, args []string) {
	if configPath == "" {
		log.Fatal("dtable config path must be specified.")
	}
	_, err := os.Stat(configPath)
	if os.IsNotExist(err) {
		log.Fatalf("dtable config path %s doesn't exist: %v.", configPath, err)
	}

	err = option.LoadOptions(configPath)
	if err != nil {
		log.Fatalf("Failed to load options: %v", err)
	}

	err = setupDtableDB()
	if err != nil {
		log.Fatalf("Failed to setup dtable-db: %v", err)
	}

	// In multi-replica environment, we need to get the configuration from etcd before any data operation,
	// so we initialize datagroup first.
	err = datagroup.Init()
	if err != nil {
		log.Fatalf("Failed to initialize datagroup: %v", err)
	}

	optimizer.Init(*option.SQL)
	err = execute.Init(option.Storage.DataDir)
	if err != nil {
		log.Fatalf("Failed to initialize execute: %v", err)
	}

	kvstore.Init(option.Storage.DataDir)

	err = basemanager.Init(false, opLogDB)
	if err != nil {
		log.Fatalf("Failed to initialize basemanager: %v", err)
	}

	err = waitReplicaReady()
	if err != nil {
		log.Fatalf("Failed to initialize replica: %v", err)
	}

	err = metabase.Init()
	if err != nil {
		log.Fatalf("Failed to initialize metabase: %v", err)
	}

	sqltxn.Init()

	StartCleanupData()

	autoDumpHeapProfiles()

	worker.Init()
	service.Init()

	log.Info("Dtable DB started.")

	server := service.NewServer()
	serverClosed := make(chan struct{})
	go waitShutdownSignals(server, serverClosed)
	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupMainLogOutput(log.StandardLogger(), option.General.LogDir, "dtable-db.log")
		if err != nil {
			log.Fatalf("failed to rotate log: %v", err)
		}
		err = utils.SetupLogOutput(service.AccessLog, option.General.LogDir, "dtable-db-access.log")
		if err != nil {
			log.Fatalf("failed to rotate access log: %v", err)
		}
		err = utils.SetupLogOutput(service.SlowLog, option.General.LogDir, "dtable-db-slow.log")
		if err != nil {
			log.Fatalf("failed to rotate slow log: %v", err)
		}
	})

	// ListenAndServe will block the main goroutine until the shutdown signal
	// received. After that, several steps are taken to act graceful shutdown:
	// 1. cancel all outbound http requests and heavy writing operations
	// 2. wait existing inbound http requests finished, and close http server
	// 3. shutdown background tasks in some components
	// 4. shutdown all opening instances in metabase and basemanager
	err = server.ListenAndServe()
	if err == http.ErrServerClosed {
		<-serverClosed
	}

	datagroup.Shutdown()
	sqltxn.Shutdown()
	execute.Shutdown()
	worker.Shutdown()

	ShutDownCleanupData()
	metabase.Shutdown()
	// basemanager.Shutdown and kvstore.Shutdown must be the last to be called.
	basemanager.Shutdown()
	kvstore.Shutdown()
	opLogDB.Close()
	if err != nil {
		log.Infof("dtable db server exiting: %v", err)
	} else {
		log.Info("dtable db server exiting")
	}
}

func runRepair(cmd *cobra.Command, args []string) {
	if configPath == "" {
		log.Fatal("dtable config path must be specified.")
	}
	_, err := os.Stat(configPath)
	if os.IsNotExist(err) {
		log.Fatalf("dtable config path %s doesn't exist: %v.", configPath, err)
	}

	err = option.LoadOptions(configPath)
	if err != nil {
		log.Fatalf("Failed to load options: %v", err)
	}

	err = setupDtableDB()
	if err != nil {
		log.Fatalf("Failed to setup dtable-db: %v", err)
	}

	log.Info("dtable-db running under repair mode")

	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupMainLogOutput(log.StandardLogger(), option.General.LogDir, "dtable-db.log")
		if err != nil {
			log.Fatalf("failed to rotate log: %v", err)
		}
		err = utils.SetupLogOutput(service.AccessLog, option.General.LogDir, "dtable-db-access.log")
		if err != nil {
			log.Fatalf("failed to rotate access log: %v", err)
		}
		err = utils.SetupLogOutput(service.SlowLog, option.General.LogDir, "dtable-db-slow.log")
		if err != nil {
			log.Fatalf("failed to rotate slow log: %v", err)
		}
	})

	err = datagroup.InitRepair()
	if err != nil {
		log.Fatal(err)
	}
}

var opLogDB *sql.DB

func setupDtableDB() error {
	// setup loggers first
	if option.General.LogDir == "" {
		option.General.LogDir = filepath.Dir(configPath)
	}
	setupLoggers()

	if option.Storage.DataDir == "" {
		return fmt.Errorf("data_dir must be specified in the config file")
	}
	dataDir, err := filepath.Abs(option.Storage.DataDir)
	if err != nil {
		return fmt.Errorf("failed to get absolute path of data_dir: %w", err)
	}
	option.Storage.DataDir = dataDir

	if option.General.PrivateKey == "" {
		return fmt.Errorf("private_key must be specified in the config file")
	}

	if option.Others.DatabaseHost == "" {
		return fmt.Errorf("database host must be specified in the config file")
	}
	if option.Others.DatabaseUser == "" {
		return fmt.Errorf("database user must be specified in the config file")
	}
	if option.Others.DatabaseName == "" {
		return fmt.Errorf("database name must be specified in the config file")
	}
	dsn := fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/%s",
		option.Others.DatabaseUser,
		option.Others.DatabasePassword,
		option.Others.DatabaseHost,
		option.Others.DatabasePort,
		option.Others.DatabaseName,
	)

	opLogDB, err = sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()
	err = opLogDB.PingContext(ctx)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	opLogDB.SetConnMaxLifetime(5 * time.Minute)
	opLogDB.SetMaxOpenConns(8)
	opLogDB.SetMaxIdleConns(8)
	return nil
}

func setupLoggers() {
	err := utils.SetupMainLogOutput(log.StandardLogger(), option.General.LogDir, "dtable-db.log")
	if err != nil {
		log.Fatalf("failed to setup log: %v", err)
	}

	level, err := log.ParseLevel(option.General.LogLevel)
	if err != nil {
		log.Info("use the default log level: info")
		log.SetLevel(log.InfoLevel)
	} else {
		log.SetLevel(level)
	}

	err = utils.SetupLogOutput(service.AccessLog, option.General.LogDir, "dtable-db-access.log")
	if err != nil {
		log.Fatalf("failed to setup access log: %v", err)
	}
	err = utils.SetupLogOutput(service.SlowLog, option.General.LogDir, "dtable-db-slow.log")
	if err != nil {
		log.Fatalf("failed to setup slow log: %v", err)
	}
}

func waitShutdownSignals(server *http.Server, serverClosed chan struct{}) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	log.Info("Received interrupt or terminate signal. Closing http server.")

	// Cancel all outgoing HTTP requests and write transactions to avoid slow
	// operations that block the server shutdown.
	utils.HttpReqCancel()
	service.StopAllQueryReq()

	// Wait for the server to finish handling all the requests. It will prevent
	// the race condition between accessing bases and closing bases.
	server.Shutdown(context.Background())
	close(serverClosed)
}

func waitReplicaReady() error {
	// we should ensure raft was ready.
	if !option.Raft.EnableReplica {
		return nil
	}
	for i := 0; i < 30; i++ {
		if replica.GetLeader() >= 1 {
			return nil
		}
		time.Sleep(1 * time.Second)
	}
	return fmt.Errorf("get raft leader timeout")
}

func autoDumpHeapProfiles() {
	if !option.Profile.EnableProfiling {
		return
	}
	if !option.Profile.EnableAutoHeapProfiling {
		return
	}

	// We collect memory stats from the proc filesystem, thus we make checks
	// here.
	_, err := os.ReadDir("/proc")
	if os.IsNotExist(err) {
		return
	}

	go backgroundHeapProfileDumper()
}

func backgroundHeapProfileDumper() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background heap profile dumper crashed: %v\n%s", err, debug.Stack())
		}
	}()

	timer := time.NewTicker(time.Minute)
	defer timer.Stop()

	for {
		<-timer.C

		stats, err := utils.ReadMemoryStats()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to read memory stats: %v", err)
			return
		}

		if stats.RSS*100/stats.MemTotal < option.Profile.AutoHeapProfilingPressure {
			continue
		}

		req, err := http.NewRequest(http.MethodGet, "", nil)
		if err != nil {
			log.Errorf("background heap profile dumper: failed to create request: %v", err)
			return
		}
		rsp := httptest.NewRecorder()
		pprof.Handler("heap").ServeHTTP(rsp, req)
		if rsp.Code != http.StatusOK {
			log.Errorf("background heap profile dumper: failed to get heap profile: status %v", rsp.Code)
			return
		}

		file, err := createProfileFile()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to create file: %v", err)
			return
		}
		_, err = io.Copy(file, rsp.Body)
		if err != nil {
			log.Errorf("background heap profile dumper: failed to write file: %v", err)
			return
		}
		err = file.Close()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to close file: %v", err)
			return
		}
	}
}

func createProfileFile() (*os.File, error) {
	dir := filepath.Join(option.General.LogDir, "profiles")
	err := os.MkdirAll(dir, 0777)
	if err != nil {
		return nil, fmt.Errorf("failed to create dir: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read dir: %w", err)
	}
	var profiles []string
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "heap_profile") {
			continue
		}
		profiles = append(profiles, entry.Name())
	}

	// keep recent 60 profiles
	const maxProfiles int = 60
	if len(profiles) >= maxProfiles {
		sort.Slice(profiles, func(i, j int) bool {
			return profiles[i] < profiles[j]
		})
		for _, profile := range profiles[:len(profiles)-maxProfiles+1] {
			err = os.RemoveAll(filepath.Join(dir, profile))
			if err != nil {
				return nil, fmt.Errorf("failed to remove file: %w", err)
			}
		}
	}

	filename := time.Now().Format("heap_profile_2006_01_02_15_04_05.prof")
	file, err := os.Create(filepath.Join(dir, filename))
	if err != nil {
		return nil, fmt.Errorf("failed to create file: %w", err)
	}

	return file, nil
}
