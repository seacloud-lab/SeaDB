package main

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cmd"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/docker/go-units"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gopkg.in/ini.v1"
)

var (
	// filename provides the location of config file.
	filename string

	rootCmd = &cobra.Command{
		Use:   "inner-proxy",
		Short: "An reverse proxy for dtable-db cluster and db-cluster-manager",
		Run:   runRoot,
	}
)

func init() {
	cobra.EnableCommandSorting = false
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	rootCmd.PersistentFlags().StringVarP(&filename, "config", "c", "", "config file")

	log.SetFormatter(utils.NewLogFormatter("dtable-inner-proxy", utils.MainLog))
	accessLog.SetFormatter(utils.NewLogFormatter("dtable-inner-proxy-access", utils.AccessLog))
	accessLog.SetOutput(io.Discard)
	slowLog.SetFormatter(utils.NewLogFormatter("dtable-inner-proxy-access", utils.AccessLog))
	slowLog.SetOutput(io.Discard)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func runRoot(_ *cobra.Command, args []string) {
	err := initInnerProxy()
	if err != nil {
		log.Fatal(err)
	}

	log.Print("dtable-inner-proxy started")

	cmd.InitSyncInfo(conf.DbConfig.ClusterMode)
	go utils.WaitLogRotateSignal(func() {
		err := utils.SetupLogOutput(log.StandardLogger(), conf.General.LogDir, "dtable-inner-proxy.log")
		if err != nil {
			log.Errorf("failed to rotate log: %v", err)
		}
		err = utils.SetupLogOutput(accessLog, conf.General.LogDir, "dtable-inner-proxy-access.log")
		if err != nil {
			log.Errorf("failed to rotate access log: %v", err)
		}
		err = utils.SetupLogOutput(slowLog, conf.General.LogDir, "dtable-inner-proxy-slow.log")
		if err != nil {
			log.Errorf("failed to rotate slow log: %v", err)
		}
	})

	server := newServer(conf.General.Host, conf.General.Port)
	err = server.ListenAndServe()
	if err != nil {
		log.Fatalf("failed to serve http: %v", err)
	}
	closeInnerProxy()
}

func initInnerProxy() error {
	if filename == "" {
		return fmt.Errorf("config file must be specified")
	}

	opts := ini.LoadOptions{
		IgnoreInlineComment:         true,
		UnescapeValueDoubleQuotes:   true,
		UnescapeValueCommentSymbols: true,
		InsensitiveSections:         true,
		InsensitiveKeys:             false,
	}
	file, err := ini.LoadSources(opts, filename)
	if err != nil {
		return fmt.Errorf("failed to load config file %q: %w", filename, err)
	}

	// Provide default values for config options.
	conf.General.SlowQueryThreshold = 1000
	conf.General.Host = "0.0.0.0"
	conf.General.Port = 7778
	conf.General.MaxMetadataCacheSize = 1024

	err = file.MapTo(&conf)
	if err != nil {
		return fmt.Errorf("failed to parse config file %q: %w", filename, err)
	}
	processHumanConfig(file)

	if os.Getenv("LOG_DIR") != "" {
		conf.General.LogDir = os.Getenv("LOG_DIR")
	}

	level, err := log.ParseLevel(conf.General.LogLevel)
	if err != nil {
		log.Info("use the default log level: info")
		log.SetLevel(log.InfoLevel)
	} else {
		log.SetLevel(level)
	}

	// Redirect logger right after the config file is parsed.
	err = utils.SetupMainLogOutput(log.StandardLogger(), conf.General.LogDir, "dtable-inner-proxy.log")
	if err != nil {
		return fmt.Errorf("failed to redirect log output: %w", err)
	}
	err = utils.SetupLogOutput(accessLog, conf.General.LogDir, "dtable-inner-proxy-access.log")
	if err != nil {
		return fmt.Errorf("failed to redirect access log output: %w", err)
	}
	err = utils.SetupLogOutput(slowLog, conf.General.LogDir, "dtable-inner-proxy-slow.log")
	if err != nil {
		return fmt.Errorf("failed to redirect slow log output: %w", err)
	}

	// Validate the config file.
	if conf.DbConfig.ClusterMode {
		if len(conf.Cluster.EtcdEndpoints) == 0 {
			return fmt.Errorf("etcd_endpoints must be specified in config")
		}
		err = etcd.Init(conf.Cluster.EtcdEndpoints)
		if err != nil {
			return fmt.Errorf("failed to init etcd: %w", err)
		}
	}

	if !conf.DbConfig.ClusterMode {
		conf.DbConfig.url, err = url.Parse(conf.DbConfig.DBURL)
		if err != nil {
			return fmt.Errorf("invalid dtable-db address: %s", conf.DbConfig.DBURL)
		}
	}

	if conf.DbConfig.ClusterManager != "" {
		conf.DbConfig.clusterManagerUrl, err = url.Parse(conf.DbConfig.ClusterManager)
		if err != nil {
			return fmt.Errorf("invalid dtable-db cluster manager address: %s", conf.DbConfig.ClusterManager)
		}
	}

	return nil
}

func closeInnerProxy() {
	if conf.DbConfig.ClusterMode {
		etcd.Close()
	}
}

func processHumanConfig(file *ini.File) {
	if section, err := file.GetSection("general"); err == nil {
		if key, err := section.GetKey("slow_query_threshold"); err == nil {
			if val, err := utils.ParseHumanDuration(key, time.Millisecond); err == nil {
				conf.General.SlowQueryThreshold = int64(val)
			}
		}
		if key, err := section.GetKey("max_metadata_cache_size"); err == nil {
			if val, err := utils.ParseHumanSize(key, units.MiB); err == nil {
				conf.General.MaxMetadataCacheSize = int64(val)
			}
		}
	}
}
