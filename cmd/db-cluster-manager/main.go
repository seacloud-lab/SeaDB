package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/utils"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"gopkg.in/ini.v1"
)

var (
	// filename provides the location of config file.
	filename string
)

func init() {
	cobra.EnableCommandSorting = false
	rootCmd.CompletionOptions.DisableDefaultCmd = true

	rootCmd.AddCommand(initCmd)
	rootCmd.AddCommand(repairCmd)
	rootCmd.PersistentFlags().StringVarP(&filename, "config", "c", "", "config file")

	log.SetFormatter(utils.NewLogFormatter("cluster-manager", utils.MainLog))
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}

func initClusterManager() error {
	if filename == "" {
		return fmt.Errorf("config file must be specified")
	}

	// Provide default values for config options.
	conf.General.Host = "0.0.0.0"
	conf.General.Port = 7779

	opts := ini.LoadOptions{
		InsensitiveSections:       true,
		UnescapeValueDoubleQuotes: true,
	}
	file, err := ini.LoadSources(opts, filename)
	if err != nil {
		return fmt.Errorf("failed to load config file %q: %w", filename, err)
	}
	err = file.MapTo(&conf)
	if err != nil {
		return fmt.Errorf("failed to parse config file %q: %w", filename, err)
	}

	if os.Getenv("LOG_DIR") != "" {
		conf.General.LogDir = os.Getenv("LOG_DIR")
	}
	dtableServerConfig := filepath.Join(filepath.Dir(filename), "dtable_server_config.json")
	if os.Getenv("DTABLE_SERVER_CONFIG") != "" {
		dtableServerConfig = os.Getenv("DTABLE_SERVER_CONFIG")
	}

	data, err := os.ReadFile(dtableServerConfig)
	if err != nil {
		return fmt.Errorf("failed to read dtable server config: %w", err)
	}
	err = json.Unmarshal(data, &dsConf)
	if err != nil {
		return fmt.Errorf("failed to parse dtable server config: %w", err)
	}

	if conf.General.LogDir == "" {
		conf.General.LogDir = filepath.Dir(filename)
	}
	level, err := log.ParseLevel(conf.General.LogLevel)
	if err != nil {
		log.Info("use the default log level: info")
		log.SetLevel(log.InfoLevel)
	} else {
		log.SetLevel(level)
	}

	// Logger redirection should be done before any other validations.
	err = utils.SetupMainLogOutput(log.StandardLogger(), conf.General.LogDir, "db-cluster-manager.log")
	if err != nil {
		return fmt.Errorf("failed to redirect log output: %w", err)
	}

	// Validate the config file.
	if len(conf.Cluster.EtcdEndpoints) == 0 {
		return fmt.Errorf("etcd_endpoints must be specified in config")
	}

	err = etcd.Init(conf.Cluster.EtcdEndpoints)
	if err != nil {
		return fmt.Errorf("failed to init etcd: %w", err)
	}

	tokenVerifier = utils.NewTokenVerifier(dsConf.Key)

	return nil
}
