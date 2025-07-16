package option

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/docker/go-units"
	"github.com/seafileltd/dtable-db/utils"

	"google.golang.org/grpc/credentials"
	"gopkg.in/ini.v1"
)

var (
	config Config

	General     = &config.General
	Profile     = &config.Profile
	Storage     = &config.Storage
	DTableCache = &config.DTableCache
	SQL         = &config.SQL
	Backup      = &config.Backup
	Cluster     = &config.Cluster
	Raft        = &config.Raft
	Metrics     = &config.Metrics
	RPC         = &config.RPC

	Others OtherConfig
)

type Config struct {
	General struct {
		Host     string `ini:"host"`
		Port     uint32 `ini:"port"`
		LogDir   string `ini:"log_dir"`
		LogLevel string `ini:"log_level"`

		SlowQueryThreshold          int    `ini:"slow_query_threshold"` // unit: millisecond
		RowUpdateLimit              int    `ini:"row_update_limit"`
		GlobalRowUpdateLimit        int    `ini:"global_row_update_limit"`
		DevMod                      bool   `ini:"dev_mod"`
		TransactionTimeout          int    `ini:"transaction_timeout"` // unit: second
		QueryPerMinuteLimit         int64  `ini:"query_per_minute_limit"`
		OpLogDeleteRestoreThreshold int    `ini:"op_log_delete_restore_threshold"`
		PrivateKey                  string `ini:"jwt_private_key"`
	} `ini:"general"`

	Profile struct {
		EnableProfiling           bool   `ini:"enable_profiling"`
		ProfPassword              string `ini:"password"`
		EnableAutoHeapProfiling   bool   `ini:"enable_auto_heap_profiling"`
		AutoHeapProfilingPressure int    `ini:"auto_heap_profiling_pressure"`
	} `ini:"profile"`

	Storage struct {
		DataDir            string `ini:"data_dir"`
		StorageCleanupTime string `ini:"cleanup_at"`
	} `ini:"storage"`

	DTableCache struct {
		DTableServerUrl string `ini:"dtable_server_url"`
		TotalCacheSize  int    `ini:"total_cache_size"` // unit: MB
	} `ini:"dtable cache"`

	SQL SQLConfig `ini:"sql"`

	Backup struct {
		DtableStorageServerUrl string `ini:"dtable_storage_server_url"`
		BackupInterval         int    `ini:"backup_interval"` // unit: second
		KeepDays               int    `ini:"keep_days"`
		KeepFrequencyDays      int    `ini:"keep_frequency_days"`
		NumOfBackup            int    `ini:"keep_backup_num"`
		BackupAt               string `ini:"backup_at"`
	} `ini:"backup"`

	Cluster struct {
		ClusterEnabled bool     `ini:"enabled"`
		DataGroupID    int      `ini:"data_group_id"`
		EtcdEndpoints  []string `ini:"etcd_endpoints"`
	} `ini:"cluster"`

	Raft struct {
		SnapshotAfterEntries int      `ini:"snapshot_after_entries"`
		WalDir               string   `ini:"wal_dir"`
		Peers                []string `ini:"peers"`
		RaftId               int      `ini:"my_id"`
		RaftPort             int      `ini:"port"`
		EnableReplica        bool     `ini:"enable"`
		ReadAfterWrite       bool     `ini:"read_after_write"`
	} `ini:"raft"`

	Metrics struct {
		EnableMetricsBasicAuth bool   `ini:"enable_basic_auth"`
		MetricsAuthUsername    string `ini:"username"`
		MetricsAuthPassword    string `ini:"password"`
		MetricsInterval        int    `ini:"interval"` // unit: second
	} `ini:"metrics"`

	RPC struct {
		EnableTLS  bool   `ini:"enable_tls"`
		TLSKeyPath string `ini:"tls_key_path"`
		TLSPemPath string `ini:"tls_pem_path"`
	} `ini:"rpc"`
}

type OtherConfig struct {
	Env              string
	DatabaseHost     string
	DatabaseUser     string
	DatabasePassword string
	DatabaseName     string
	DatabasePort     int

	ClientCred credentials.TransportCredentials
	ServerCred credentials.TransportCredentials
}

type SQLConfig struct {
	DefaultResultRows   int     `ini:"default_result_rows"`
	ResultRowsHardLimit int     `ini:"result_rows_hard_limit"`
	ExecCostHardLimit   float64 `ini:"exec_cost_hard_limit"`
}

func InitDefaultOptions() {
	config.General.Host = "0.0.0.0"
	config.General.Port = 7777
	config.General.LogLevel = "info"
	config.General.SlowQueryThreshold = 1000
	config.General.RowUpdateLimit = 5000
	config.General.GlobalRowUpdateLimit = 30000
	config.General.DevMod = false
	config.General.TransactionTimeout = 300
	config.General.QueryPerMinuteLimit = 50000
	config.DTableCache.TotalCacheSize = 2000
	config.SQL = GetDefaultSQLOptions()
	config.Backup.NumOfBackup = 0
	config.Backup.KeepDays = 0
	config.Backup.KeepFrequencyDays = 0
	config.Cluster.ClusterEnabled = false
	config.Cluster.DataGroupID = 0
	config.Cluster.EtcdEndpoints = []string{"127.0.0.1:2379"}
	config.Raft.ReadAfterWrite = false
	config.Profile.AutoHeapProfilingPressure = 50
	config.Metrics.EnableMetricsBasicAuth = false
	config.Metrics.MetricsInterval = 5
	config.General.OpLogDeleteRestoreThreshold = 50
	config.RPC.EnableTLS = false
	config.Storage.StorageCleanupTime = "00:00"
	Others.Env = "production"
	Others.DatabasePort = 3306
}

func GetDefaultSQLOptions() SQLConfig {
	var sql SQLConfig
	sql.DefaultResultRows = 100
	sql.ResultRowsHardLimit = 10000
	sql.ExecCostHardLimit = 5000000
	return sql
}

func LoadOptions(name string) error {
	InitDefaultOptions()

	opts := ini.LoadOptions{
		InsensitiveSections:       true,
		UnescapeValueDoubleQuotes: true,
	}
	file, err := ini.LoadSources(opts, name)
	if err != nil {
		return fmt.Errorf("failed to load dtable.conf: %v", err)
	}
	err = file.MapTo(&config)
	if err != nil {
		return fmt.Errorf("failed to parse dtable.conf: %v", err)
	}

	processHumanConfig(file, &config)

	if os.Getenv("LOG_DIR") != "" {
		config.General.LogDir = os.Getenv("LOG_DIR")
	}

	// validate storage section
	_, err = time.Parse("15:04", config.Storage.StorageCleanupTime)
	if err != nil {
		config.Storage.StorageCleanupTime = "00:00"
	}

	// validate sql section
	if config.SQL.ExecCostHardLimit < 0 {
		config.SQL.ExecCostHardLimit = 0
	}

	// validate backup section
	config.Backup.DtableStorageServerUrl = strings.TrimSuffix(config.Backup.DtableStorageServerUrl, "/")
	if config.Backup.KeepDays <= 0 && config.Backup.NumOfBackup <= 0 {
		config.Backup.NumOfBackup = 3
	}
	if config.Backup.KeepFrequencyDays > config.Backup.KeepDays {
		return fmt.Errorf("invalid backup config: keep_frequency_days should less than keep_days")
	}
	// backup_at and backup_interval are mutually exclusive
	if config.Backup.BackupInterval != 0 && config.Backup.BackupAt != "" {
		return errors.New("option error: backup_at and backup_interval are mutually exclusive")
	}
	// if neither backup_at and backup_interval are specified, we set default backup_at value.
	if config.Backup.BackupInterval == 0 && config.Backup.BackupAt == "" {
		config.Backup.BackupAt = "02:00"
	}
	_, err = time.Parse("15:04", config.Backup.BackupAt)
	if err != nil {
		config.Backup.BackupAt = "02:00"
	}

	// validate cluster section
	if config.Cluster.DataGroupID < 0 {
		config.Cluster.DataGroupID = 0
	}

	// validate raft section
	if config.Raft.SnapshotAfterEntries < 0 {
		config.Raft.SnapshotAfterEntries = 10000
	}
	if config.Raft.RaftId < 0 {
		config.Raft.RaftId = 1
	}
	if config.Raft.RaftPort < 0 {
		config.Raft.RaftPort = 8080
	}

	// validate rpc section
	if config.RPC.EnableTLS {
		if config.RPC.TLSPemPath == "" || config.RPC.TLSKeyPath == "" {
			return fmt.Errorf("option error: enable rpc tls but tls_key_path and tls_pem_path is not configured")
		}
		cliCred, err := credentials.NewClientTLSFromFile(config.RPC.TLSPemPath, "")
		if err != nil {
			return fmt.Errorf("get client credentials from file err: %w", err)
		}
		Others.ClientCred = cliCred
		serverCred, err := credentials.NewServerTLSFromFile(config.RPC.TLSPemPath, config.RPC.TLSKeyPath)
		if err != nil {
			return fmt.Errorf("get server credentials from file err: %w", err)
		}
		Others.ServerCred = serverCred
	}

	// validate profile section
	if config.Profile.EnableProfiling {
		if config.Profile.ProfPassword == "" {
			return fmt.Errorf("enable profiling but not provided password")
		}
	}

	return nil
}

func processHumanConfig(file *ini.File, conf *Config) {
	if section, err := file.GetSection("general"); err == nil {
		if key, err := section.GetKey("slow_query_threshold"); err == nil {
			if val, err := utils.ParseHumanDuration(key, time.Millisecond); err == nil {
				conf.General.SlowQueryThreshold = val
			}

		}
		if key, err := section.GetKey("transaction_timeout"); err == nil {
			if val, err := utils.ParseHumanDuration(key, time.Second); err == nil {
				conf.General.TransactionTimeout = val
			}
		}
	}

	if section, err := file.GetSection("dtable cache"); err == nil {
		if key, err := section.GetKey("total_cache_size"); err == nil {
			if val, err := utils.ParseHumanSize(key, units.MiB); err == nil {
				conf.DTableCache.TotalCacheSize = val
			}
		}
	}

	if section, err := file.GetSection("backup"); err == nil {
		if key, err := section.GetKey("backup_interval"); err == nil {
			if val, err := utils.ParseHumanDuration(key, time.Second); err == nil {
				conf.Backup.BackupInterval = val
			}
		}
	}

	if section, err := file.GetSection("metrics"); err == nil {
		if key, err := section.GetKey("interval"); err == nil {
			if val, err := utils.ParseHumanDuration(key, time.Second); err == nil {
				conf.Metrics.MetricsInterval = val
			}
		}
	}

}
