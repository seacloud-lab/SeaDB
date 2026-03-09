package etcd

import (
	"fmt"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/logutil"
	etcd "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	timeout time.Duration = time.Second * 10
)

var (
	client    *etcd.Client
	namespace string
)

func Start(endpoints []string, prefix string) error {
	var err error

	conf := logutil.DefaultZapLoggerConfig
	conf.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)

	client, err = etcd.New(etcd.Config{
		Endpoints:   endpoints,
		DialTimeout: timeout,
		LogConfig:   &conf,
	})
	if err != nil {
		return fmt.Errorf("failed to create etcd client: %w", err)
	}
	namespace = prefix

	return nil
}

func Stop() {
	client.Close()
}
