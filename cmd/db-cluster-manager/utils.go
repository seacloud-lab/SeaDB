package main

import (
	"github.com/seafileltd/dtable-db/cmd"
	"github.com/seafileltd/dtable-db/utils"
)

type appError = utils.AppError
type appHandler = cmd.AppHandler

var (
	conf   DTableDBConfig
	dsConf DTableServerConfig
)

type DTableDBConfig struct {
	General GeneralConfig `ini:"general"`
	Cluster ClusterConfig `ini:"cluster"`
	Rpc     RpcConfig     `ini:"rpc"`
}

type GeneralConfig struct {
	Host     string `ini:"host"`
	Port     int    `ini:"port"`
	LogDir   string `ini:"log_dir"`
	LogLevel string `ini:"log_level"`
}

type RpcConfig struct {
	EnableTls  bool   `ini:"enable_tls"`
	TlsPemPath string `ini:"tls_pem_path"`
}

type ClusterConfig struct {
	EtcdEndpoints []string `ini:"etcd_endpoints"`
}

type DTableServerConfig struct {
	Key string `json:"private_key"`
}
