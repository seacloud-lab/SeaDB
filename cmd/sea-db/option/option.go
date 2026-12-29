package option

import (
	"errors"
	"fmt"
	"math"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/seafileltd/sea-db/utils"

	"github.com/kelseyhightower/envconfig"
)

var (
	config Config

	General      = &config.General
	Profile      = &config.Profile
	Storage      = &config.Storage
	SQL          = &config.SQL
	Backup       = &config.Backup
	PebbleBackup = &config.PebbleBackup
	Metrics      = &config.Metrics
	Cluster      = &config.Cluster
	Testing      = &config.Testing
	Auth         = &config.Auth
	Redis        = &config.Redis

	Others OtherConfig
)

type Config struct {
	General struct {
		Host        string `envconfig:"SEADB_HOST" default:"0.0.0.0"`
		Port        uint32 `envconfig:"SEADB_PORT" default:"8888"`
		LogDir      string `envconfig:"SEADB_LOG_DIR"`
		LogLevel    string `envconfig:"SEADB_LOG_LEVEL" default:"info"`
		LogToStdout bool   `envconfig:"LOG_TO_STDOUT"`

		SlowQueryThreshold         int    // unit: millisecond
		SlowQueryThresholdDuration string `envconfig:"SEADB_SLOW_QUERY_THRESHOLD" default:"1000ms"`
		DevMod                     bool   `envconfig:"SEADB_DEV_MOD"`
		TransactionTimeout         int    // unit: second
		TransactionTimeoutDuration string `envconfig:"SEADB_TRANSACTION_TIMEOUT" default:"300s"`
		QueryPerMinuteLimit        int64  `envconfig:"SEADB_QUERY_PER_MINUTE_LIMIT" default:"50000"`
		RequestTimeout             int    // unit: second
		RequestTimeoutDuration     string `envconfig:"SEADB_REQUEST_TIMEOUT" default:"30s"`

		// The five-minute per-base read quota checks completed query time at admission.
		// Admitted queries retain the existing request timeout setting and are charged their
		// full elapsed time on completion, even when usage exceeds the window budget.
		EnableQueryRateLimit  bool    `envconfig:"SEADB_ENABLE_QUERY_RATE_LIMIT" default:"false"`
		QueryRateLimitPercent float64 `envconfig:"SEADB_QUERY_RATE_LIMIT_PERCENT" default:"0.25"`
	}

	Profile struct {
		EnableProfiling           bool   `envconfig:"SEADB_ENABLE_PROFILING"`
		ProfPassword              string `envconfig:"SEADB_PROFILING_PASSWORD"`
		EnableAutoHeapProfiling   bool   `envconfig:"SEADB_ENABLE_AUTO_HEAP_PROFILING"`
		AutoHeapProfilingPressure int    `envconfig:"SEADB_AUTO_HEAP_PROFILING_PRESSURE" default:"50"`
	}

	Storage struct {
		Backend            string `envconfig:"SEADB_STORAGE_BACKEND" default:"pebble"`
		DataDir            string `envconfig:"SEADB_DATA_DIR"`
		KeyPrefix          string `envconfig:"SEADB_KEY_PREFIX"`
		FDBClusterFile     string `envconfig:"SEADB_FDB_CLUSTER_FILE"`
		StorageCleanupTime string `envconfig:"SEADB_STORAGE_CLEANUP_TIME" default:"00:00"`
		UpdateBaseStatsAt  string `envconfig:"SEADB_UPDATE_BASE_STATS_AT" default:"01:00"`
	}

	SQL SQLConfig

	Backup struct {
		DtableStorageServerUrl string `envconfig:"SEADB_STORAGE_SERVER_URL"`
		BackupInterval         int    // unit: second
		BackupIntervalDuration string `envconfig:"SEADB_BACKUP_INTERVAL"`
		KeepDays               int    `envconfig:"SEADB_KEEP_DAYS"`
		KeepFrequencyDays      int    `envconfig:"SEADB_KEEP_FREQUENCY_DAYS"`
		NumOfBackup            int    `envconfig:"SEADB_KEEP_BACKUP_NUM"`
		BackupAt               string `envconfig:"SEADB_BACKUP_AT"`
	}

	PebbleBackup struct {
		Enable             bool   `envconfig:"SEADB_PEBBLE_BACKUP_ENABLE"`
		BackupAt           string `envconfig:"SEADB_PEBBLE_BACKUP_AT"`
		KeepDays           int    `envconfig:"SEADB_PEBBLE_BACKUP_KEEP_DAYS"`
		Storage            string `envconfig:"SEADB_PEBBLE_BACKUP_STORAGE" default:"local"`
		LocalDir           string `envconfig:"SEADB_PEBBLE_BACKUP_LOCAL_DIR"`
		S3Prefix           string `envconfig:"SEADB_PEBBLE_BACKUP_S3_PREFIX"`
		S3Host             string `envconfig:"SEADB_PEBBLE_BACKUP_S3_HOST"`
		S3AWSRegion        string `envconfig:"SEADB_PEBBLE_BACKUP_S3_AWS_REGION"`
		S3UseHTTPS         string `envconfig:"SEADB_PEBBLE_BACKUP_S3_USE_HTTPS"`
		S3Bucket           string `envconfig:"SEADB_PEBBLE_BACKUP_S3_BUCKET"`
		S3PathStyleRequest string `envconfig:"SEADB_PEBBLE_BACKUP_S3_PATH_STYLE_REQUEST"`
		S3KeyID            string `envconfig:"SEADB_PEBBLE_BACKUP_S3_KEY_ID"`
		S3Key              string `envconfig:"SEADB_PEBBLE_BACKUP_S3_KEY"`
		S3UseV4Signature   string `envconfig:"SEADB_PEBBLE_BACKUP_S3_USE_V4_SIGNATURE"`
		S3SSECKey          string `envconfig:"SEADB_PEBBLE_BACKUP_S3_SSE_C_KEY"`
		S3PartSize         uint64 `envconfig:"SEADB_PEBBLE_BACKUP_S3_PART_SIZE"`
	}

	Metrics struct {
		EnableMetricsBasicAuth  bool   `envconfig:"SEADB_METRICS_ENABLE_BASIC_AUTH"`
		MetricsAuthUsername     string `envconfig:"SEADB_METRICS_USERNAME"`
		MetricsAuthPassword     string `envconfig:"SEADB_METRICS_PASSWORD"`
		MetricsInterval         int
		MetricsIntervalDuration string `envconfig:"SEADB_METRICS_INTERVAL" default:"5s"`
	}

	Cluster struct {
		Enable    bool     `envconfig:"SEADB_CLUSTER_ENABLE"`
		NodeID    int      `envconfig:"SEADB_CLUSTER_NODE_ID"`
		Endpoints []string `envconfig:"SEADB_CLUSTER_ETCD_ENDPOINTS"`
		Prefix    string   `envconfig:"SEADB_CLUSTER_ETCD_PREFIX" default:"/seadb"`
	}

	Testing struct {
		DisableAuthorization bool
	}

	Auth struct {
		PrivateKey string `envconfig:"JWT_PRIVATE_KEY"`
	}

	Redis struct {
		Host     string `envconfig:"SEADB_REDIS_HOST"`
		Port     string `envconfig:"SEADB_REDIS_PORT" default:"6379"`
		Password string `envconfig:"SEADB_REDIS_PASSWORD"`
	}
}

type OtherConfig struct {
	Env string
}

type SQLConfig struct {
	DefaultResultRows   int     `envconfig:"SEADB_DEFAULT_RESULT_ROWS" default:"100"`
	ResultRowsHardLimit int     `envconfig:"SEADB_RESULT_ROWS_HARD_LIMIT" default:"10000"`
	ExecCostHardLimit   float64 `envconfig:"SEADB_EXEC_COST_HARD_LIMIT" default:"5000000"`
	HashJoinMemLimit    int64   `envconfig:"SEADB_HASH_JOIN_MEM_LIMIT" default:"1073741824"`
}

func GetDefaultSQLOptions() SQLConfig {
	var sql SQLConfig
	sql.DefaultResultRows = 100
	sql.ResultRowsHardLimit = 10000
	sql.ExecCostHardLimit = 5000000
	sql.HashJoinMemLimit = 1 << 30
	return sql
}

func Load() error {
	Others.Env = "production"

	err := envconfig.Process("", &config)
	if err != nil {
		return fmt.Errorf("failed to parse configuration from env: %w", err)
	}

	processHumanConfig(&config)

	// validate general section
	if General.LogDir == "" {
		return fmt.Errorf("invalid configuration: SEADB_LOG_DIR must be specified")
	}

	if General.EnableQueryRateLimit {
		percent := General.QueryRateLimitPercent
		if math.IsNaN(percent) || percent <= 0 || percent > 1 {
			return fmt.Errorf("invalid configuration: SEADB_QUERY_RATE_LIMIT_PERCENT must be in (0, 1], got %g", percent)
		}
	}

	// validate storage section
	if Storage.Backend != "fdb" && Storage.Backend != "pebble" {
		return fmt.Errorf("invalid configuration: SEADB_STORAGE_BACKEND must be fdb or pebble")
	}
	if Storage.DataDir == "" {
		return fmt.Errorf("invalid configuration: SEADB_DATA_DIR must be specified")
	}
	dataDir, err := filepath.Abs(Storage.DataDir)
	if err != nil {
		return fmt.Errorf("failed to get absolute path of data_dir: %w", err)
	}
	Storage.DataDir = dataDir
	_, err = time.Parse("15:04", config.Storage.StorageCleanupTime)
	if err != nil {
		config.Storage.StorageCleanupTime = "00:00"
	}

	_, err = time.Parse("15:04", config.Storage.UpdateBaseStatsAt)
	if err != nil {
		config.Storage.UpdateBaseStatsAt = "01:00"
	}

	// validate sql section
	if config.SQL.ExecCostHardLimit < 0 {
		config.SQL.ExecCostHardLimit = 0
	}
	if config.SQL.HashJoinMemLimit < 0 {
		config.SQL.HashJoinMemLimit = 0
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

	// validate Pebble backup section
	if config.PebbleBackup.Enable {
		if config.Storage.Backend != "pebble" {
			return errors.New("option error: Pebble backup requires SEADB_STORAGE_BACKEND=pebble")
		}
		if config.PebbleBackup.BackupAt == "" {
			return errors.New("option error: SEADB_PEBBLE_BACKUP_AT must be specified when Pebble backup is enabled")
		}
		if _, err := time.Parse("15:04", config.PebbleBackup.BackupAt); err != nil {
			return fmt.Errorf("option error: invalid SEADB_PEBBLE_BACKUP_AT: %w", err)
		}
		if config.PebbleBackup.KeepDays < 0 {
			return errors.New("option error: SEADB_PEBBLE_BACKUP_KEEP_DAYS must not be negative")
		}
		if config.PebbleBackup.KeepDays == 0 {
			config.PebbleBackup.KeepDays = 3
		}
		switch config.PebbleBackup.Storage {
		case "local":
			if config.PebbleBackup.LocalDir == "" {
				return errors.New("option error: SEADB_PEBBLE_BACKUP_LOCAL_DIR must be specified for local Pebble backups")
			}
		case "s3":
			if config.PebbleBackup.S3Bucket == "" {
				return errors.New("option error: SEADB_PEBBLE_BACKUP_S3_BUCKET must be specified for S3 Pebble backups")
			}
			if config.PebbleBackup.S3KeyID == "" {
				return errors.New("option error: SEADB_PEBBLE_BACKUP_S3_KEY_ID must be specified for S3 Pebble backups")
			}
			if config.PebbleBackup.S3Key == "" {
				return errors.New("option error: SEADB_PEBBLE_BACKUP_S3_KEY must be specified for S3 Pebble backups")
			}
			if config.PebbleBackup.S3PartSize > 0 {
				config.PebbleBackup.S3PartSize = config.PebbleBackup.S3PartSize * 1024 * 1024
			}
		default:
			return errors.New("option error: SEADB_PEBBLE_BACKUP_STORAGE must be local or s3")
		}
	}

	// validate profile section
	if config.Profile.EnableProfiling {
		if config.Profile.ProfPassword == "" {
			return fmt.Errorf("enable profiling but not provided password")
		}
	}

	// validate cluster section
	if config.Cluster.Enable {
		if config.Cluster.NodeID == 0 {
			return fmt.Errorf("invalid configuration: SEADB_CLUSTER_NODE_ID must be specified")
		}
		if len(config.Cluster.Endpoints) == 0 {
			return fmt.Errorf("invalid configuration: SEADB_CLUSTER_ETCD_ENDPOINTS must be specified")
		}
	}

	if config.Auth.PrivateKey == "" {
		return fmt.Errorf("invalid configuration: JWT_PRIVATE_KEY must be specified")
	}

	// Redis is optional; its port is only used when a host is configured.
	Redis.Host = strings.TrimSpace(Redis.Host)
	if Redis.Host != "" {
		if strings.IndexFunc(Redis.Host, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
			return errors.New("invalid configuration: SEADB_REDIS_HOST must be a hostname or IP address")
		}
		if strings.ContainsAny(Redis.Host, "[]/@?#\\") {
			return errors.New("invalid configuration: SEADB_REDIS_HOST must be a hostname or unbracketed IP address")
		}
		if strings.ContainsAny(Redis.Host, ":%") {
			if _, err := netip.ParseAddr(Redis.Host); err != nil {
				return errors.New("invalid configuration: SEADB_REDIS_HOST must be a hostname or IP address without a port")
			}
		}
		if port, err := strconv.ParseUint(Redis.Port, 10, 16); err != nil || port == 0 {
			return errors.New("invalid configuration: SEADB_REDIS_PORT must be between 1 and 65535")
		}
	}

	return nil
}

func processHumanConfig(conf *Config) {
	if val, err := utils.ParseHumanDuration(conf.General.SlowQueryThresholdDuration, time.Millisecond); err == nil {
		conf.General.SlowQueryThreshold = val
	} else {
		conf.General.SlowQueryThreshold = 1000
	}

	if val, err := utils.ParseHumanDuration(conf.General.TransactionTimeoutDuration, time.Second); err == nil {
		conf.General.TransactionTimeout = val
	} else {
		conf.General.TransactionTimeout = 300
	}

	if val, err := utils.ParseHumanDuration(conf.General.RequestTimeoutDuration, time.Second); err == nil {
		conf.General.RequestTimeout = val
	} else {
		conf.General.RequestTimeout = 30
	}

	if val, err := utils.ParseHumanDuration(conf.Backup.BackupIntervalDuration, time.Second); err == nil {
		conf.Backup.BackupInterval = val
	}

	if val, err := utils.ParseHumanDuration(conf.Metrics.MetricsIntervalDuration, time.Second); err == nil {
		conf.Metrics.MetricsInterval = val
	} else {
		conf.Metrics.MetricsInterval = 5
	}
}
