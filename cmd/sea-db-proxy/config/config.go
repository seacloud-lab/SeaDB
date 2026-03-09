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
	Host     string `envconfig:"HOST" default:"0.0.0.0"`
	Port     string `envconfig:"PORT" default:"8888"`
	LogDir   string `envconfig:"LOG_DIR"`
	LogLevel string `envconfig:"LOG_LEVEL" default:"info"`

	EtcdEndpoints []string `envconfig:"ETCD_ENDPOINTS"`
	EtcdPrefix    string   `envconfig:"ETCD_PREFIX" default:"/seadb"`

	ClusterManagerUrl string `envconfig:"CLUSTER_MANAGER_URL"`
}

func Load() error {
	err := envconfig.Process("", &Env)
	if err != nil {
		return fmt.Errorf("failed to parse configuration from env: %w", err)
	}

	if Env.LogDir == "" {
		return fmt.Errorf("LOG_DIR must be specified")
	}

	if Env.ClusterManagerUrl != "" {
		uri, err := url.Parse(Env.ClusterManagerUrl)
		if err != nil {
			return fmt.Errorf("failed to parse cluster_manager_url: %w", err)
		}
		Var.ClusterManagerUrl = uri
	}

	return nil
}
