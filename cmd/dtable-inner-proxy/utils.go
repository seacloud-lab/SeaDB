package main

import (
	"net/url"

	"github.com/seafileltd/dtable-db/cmd"
	"github.com/seafileltd/dtable-db/utils"
)

type appError = utils.AppError
type appHandler = cmd.AppHandler
type ResponseWriter = cmd.ResponseWriter

var (
	conf Config

	proxies = cmd.NewProxyPool()
)

type Config struct {
	General    GeneralConfig  `ini:"general"`
	Cluster    ClusterConfig  `ini:"cluster"`
	DbConfig   DtableDbConfig `ini:"dtable-db"`
	PrivateKey string         `ini:"jwt_private_key"`
}

type GeneralConfig struct {
	LogDir               string `ini:"log_dir"`
	LogLevel             string `ini:"log_level"`
	Host                 string `ini:"host"`
	Port                 int    `ini:"port"`
	SlowQueryThreshold   int64  `ini:"slow_query_threshold"`
	MaxMetadataCacheSize int64  `ini:"max_metadata_cache_size"` // unit is MB
}

type DbConfig struct {
	DatabaseHost     string
	DatabaseUser     string
	DatabasePassword string
	DatabaseName     string
	DatabasePort     int
}

type DtableDbConfig struct {
	ClusterMode       bool   `ini:"cluster_mode"`
	DBURL             string `ini:"inner_dtable_db_url"`
	url               *url.URL
	ClusterManager    string `ini:"cluster_manager"`
	clusterManagerUrl *url.URL
}

type ClusterConfig struct {
	EtcdEndpoints []string `ini:"etcd_endpoints"`
}

type HttpClientError struct {
	Msg  string
	Code int
}

func newHttpClientError(msg string, code int) *HttpClientError {
	return &HttpClientError{Msg: msg, Code: code}
}

func (err *HttpClientError) Error() string {
	return err.Msg
}
