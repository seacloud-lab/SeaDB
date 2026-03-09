package config

import (
	"fmt"

	"github.com/kelseyhightower/envconfig"
)

var (
	Env envConfig
)

type envConfig struct {
	Host     string `envconfig:"HOST" default:"0.0.0.0"`
	Port     string `envconfig:"PORT" default:"8890"`
	LogDir   string `envconfig:"LOG_DIR"`
	LogLevel string `envconfig:"LOG_LEVEL" default:"info"`

	EtcdEndpoints []string `envconfig:"ETCD_ENDPOINTS"`
	EtcdPrefix    string   `envconfig:"ETCD_PREFIX" default:"/seadb"`
}

func Load() error {
	err := envconfig.Process("", &Env)
	if err != nil {
		return fmt.Errorf("failed to parse configuration from env: %w", err)
	}

	if Env.LogDir == "" {
		return fmt.Errorf("LOG_DIR must be specified")
	}

	return nil
}
