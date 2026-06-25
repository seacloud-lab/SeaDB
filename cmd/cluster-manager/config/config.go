package config

import (
	"fmt"

	"github.com/kelseyhightower/envconfig"
)

var (
	Env envConfig
)

type envConfig struct {
	Host        string `envconfig:"SEADB_CLUSTER_MANAGER_HOST" default:"0.0.0.0"`
	Port        string `envconfig:"SEADB_CLUSTER_MANAGER_PORT" default:"8890"`
	LogDir      string `envconfig:"SEADB_LOG_DIR"`
	LogLevel    string `envconfig:"SEADB_CLUSTER_MANAGER_LOG_LEVEL" default:"info"`
	LogToStdout bool   `envconfig:"LOG_TO_STDOUT"`

	EtcdEndpoints []string `envconfig:"SEADB_ETCD_ENDPOINTS"`
	EtcdPrefix    string   `envconfig:"SEADB_ETCD_PREFIX" default:"/seadb"`
}

func Load() error {
	err := envconfig.Process("", &Env)
	if err != nil {
		return fmt.Errorf("failed to parse configuration from env: %w", err)
	}

	if Env.LogDir == "" {
		return fmt.Errorf("SEADB_LOG_DIR must be specified")
	}

	return nil
}
