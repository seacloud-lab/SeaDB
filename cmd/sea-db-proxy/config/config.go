package config

import (
	"fmt"
	"net/url"

	"github.com/kelseyhightower/envconfig"
)

var (
	Env envConfig

	Var struct {
		ClusterManagerUrl *url.URL
	}
)

type envConfig struct {
	Host        string `envconfig:"SEADB_PROXY_HOST" default:"0.0.0.0"`
	Port        string `envconfig:"SEADB_PROXY_PORT" default:"8888"`
	LogDir      string `envconfig:"SEADB_LOG_DIR"`
	LogLevel    string `envconfig:"SEADB_PROXY_LOG_LEVEL" default:"info"`
	LogToStdout bool   `envconfig:"LOG_TO_STDOUT"`

	EtcdEndpoints []string `envconfig:"SEADB_ETCD_ENDPOINTS"`
	EtcdPrefix    string   `envconfig:"SEADB_ETCD_PREFIX" default:"/seadb"`

	ClusterManagerUrl string `envconfig:"SEADB_CLUSTER_MANAGER_URL"`
}

func Load() error {
	err := envconfig.Process("", &Env)
	if err != nil {
		return fmt.Errorf("failed to parse configuration from env: %w", err)
	}

	if Env.LogDir == "" {
		return fmt.Errorf("SEADB_LOG_DIR must be specified")
	}
	if Env.ClusterManagerUrl == "" {
		return fmt.Errorf("SEADB_CLUSTER_MANAGER_URL must be specified")
	}

	uri, err := url.Parse(Env.ClusterManagerUrl)
	if err != nil {
		return fmt.Errorf("failed to parse SEADB_CLUSTER_MANAGER_URL: %w", err)
	}
	Var.ClusterManagerUrl = uri

	return nil
}
