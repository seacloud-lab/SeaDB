package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/storage/kvstore"
	"github.com/seafileltd/dtable-db/storage/rkv"
	"github.com/seafileltd/dtable-db/utils"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gopkg.in/ini.v1"
)

const (
	baseID = "0af07864-02ac-4608-8aef-71aac07a4154"
)

var (
	db             *rkv.DB
	configFilename string

	rootCmd = &cobra.Command{
		Use:   "raft",
		Short: "a raft server instance",
		Run:   runRoot,
	}
)

func init() {
	cobra.EnableCommandSorting = true
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	rootCmd.PersistentFlags().StringVarP(&configFilename, "config", "c", "", "config file")
	rootCmd.PersistentFlags().BoolVarP(&replica.Join, "join", "j", false, "join a cluster")

	log.SetFormatter(utils.NewLogFormatter("dtable-rkv", utils.MainLog))
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func runRoot(cmd *cobra.Command, args []string) {
	defer func() {
		if err := recover(); err != nil {
			log.Fatalf("raft node crashed: %v\n%s", err, debug.Stack())
		}
	}()

	err := initRaftConfig()
	if err != nil {
		panic(err)
	}

	kvstore.Init(config.Storage.DataDir)
	store, err := kvstore.GetKvStore(baseID, true, kvstore.RaftBadgerOption)
	if err != nil {
		log.Fatalf("failed to get kvstore: %v", err)
	}
	store.Close(true)

	replica.Init(config.Raft.SnapshotAfterEntries)

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", config.Raft.Port))
	if err != nil {
		log.Fatalf("failed to listen peer address: %v", err)
	}

	grpcServer := grpc.NewServer()

	peers := make(map[uint64]string)
	for i, p := range strings.Split(config.Raft.Peers, ";") {
		peers[uint64(i+1)] = p
	}

	replica.StartServer(uint64(config.Raft.MyId), peers,
		grpcServer, config.Raft.WalDir, config.General.LogDir, config.General.LogLevel)

	go func() {
		err := grpcServer.Serve(ln)
		if err != nil {
			log.Errorf("failed to serve data group server: %v", err)
		}
	}()

	db, err = rkv.NewDB(baseID)
	if err != nil {
		log.Fatalf("failed to create DB: %v", err)
	}

	serverClosed := make(chan struct{})
	server := createHttpServer("0.0.0.0", config.Raft.HttpPort)

	go waitShutdownSignals(server, serverClosed)

	err = server.ListenAndServe()
	if err == http.ErrServerClosed {
		<-serverClosed
	}
	db.Close(false)
	replica.ShoutDown()

	kvstore.Shutdown()
	grpcServer.GracefulStop()
}
func waitShutdownSignals(server *http.Server, serverClosed chan struct{}) {
	signals := make(chan os.Signal, 1)

	signal.Notify(signals, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)
	<-signals

	log.Info("Received interrupt or terminate signal. Closing http server.")

	// Wait for the server to finish handling all the requests. It will prevent
	// the race condition between accessing bases and closing bases.
	server.Shutdown(context.Background())

	close(serverClosed)
}

func initRaftConfig() error {
	if configFilename == "" {
		return fmt.Errorf("config file must be specified")
	}

	opts := ini.LoadOptions{
		IgnoreInlineComment:         true,
		UnescapeValueDoubleQuotes:   true,
		UnescapeValueCommentSymbols: true,
	}
	file, err := ini.LoadSources(opts, configFilename)
	if err != nil {
		return fmt.Errorf("failed to load config file %q: %w", configFilename, err)
	}
	config.Raft.SnapshotAfterEntries = 10000
	config.Raft.MyId = 1
	config.Raft.Peers = "127.0.0.1:8080;127.0.0.1:80801;127.0.0.1:8082"
	config.Raft.Port = 8080
	config.Raft.HttpPort = 8090
	config.Raft.WalDir = filepath.Join(filepath.Dir(configFilename), "wal")

	config.General.LogDir = filepath.Dir(configFilename)
	config.General.LogLevel = "debug"

	config.Storage.DataDir = filepath.Join(filepath.Dir(configFilename), "db")
	err = file.MapTo(&config)
	if err != nil {
		return fmt.Errorf("failed to parse config file %q: %w", configFilename, err)
	}

	// Redirect logger right after the config file is parsed.
	err = redirectLogOutput(log.StandardLogger(), "db.log", config.General.LogLevel)
	if err != nil {
		return fmt.Errorf("failed to redirect log output: %w", err)
	}

	option.Raft.ReadAfterWrite = config.Raft.ReadAfterWrite

	return nil
}
