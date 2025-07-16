package option

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/seafileltd/dtable-db/utils"
	assert1 "github.com/stretchr/testify/assert"
	"gopkg.in/ini.v1"
)

func TestMain(m *testing.M) {
	os.Setenv("SEATABLE_MYSQL_DB_PASSWORD", "pwd")
}

func TestHumanConfig(t *testing.T) {
	f, _ := ini.Load(&bytes.Buffer{})
	s, _ := f.NewSection("test")
	key, _ := s.NewKey("interval", "10s")
	d, _ := utils.ParseHumanDuration(key, time.Second)
	assert1.Equal(t, 10, d)

	key, _ = s.NewKey("interval", "10s")
	d, _ = utils.ParseHumanDuration(key, time.Millisecond)
	assert1.Equal(t, 10*1000, d)

	key, _ = s.NewKey("interval", "10m")
	d, _ = utils.ParseHumanDuration(key, time.Minute)
	assert1.Equal(t, 10, d)

	key, _ = s.NewKey("interval", "10m")
	d, _ = utils.ParseHumanDuration(key, time.Second)
	assert1.Equal(t, 10*60, d)

	key, _ = s.NewKey("big_size", "10GB")
	size, _ := utils.ParseHumanSize(key, units.GiB)
	assert1.Equal(t, 10, size)

	key, _ = s.NewKey("big_size", "10MB")
	size, _ = utils.ParseHumanSize(key, units.MiB)
	assert1.Equal(t, 10, size)

	key, _ = s.NewKey("big_size", "500m")
	size, _ = utils.ParseHumanSize(key, units.MiB)
	assert1.Equal(t, 500, size)

	key, _ = s.NewKey("big_size", "200g")
	size, _ = utils.ParseHumanSize(key, units.MiB)
	assert1.Equal(t, 200*1024, size)

	key, _ = s.NewKey("big_size", "1024")
	size, _ = utils.ParseHumanSize(key, units.MiB)
	assert1.Equal(t, 1024, size)
}

func TestHumanConfigFile(t *testing.T) {
	f, _ := ini.Load(&bytes.Buffer{})
	general, _ := f.NewSection("general")
	general.NewKey("slow_query_threshold", "10s")
	general.NewKey("transaction_timeout", "5m")

	dtableCache, _ := f.NewSection("dtable cache")
	dtableCache.NewKey("total_cache_size", "2GB")

	backup, _ := f.NewSection("backup")
	backup.NewKey("backup_interval", "10h")

	metrics, _ := f.NewSection("metrics")
	metrics.NewKey("interval", "15m")
	conf := &Config{}
	processHumanConfig(f, conf)

	assert1.Equal(t, 10*1000, conf.General.SlowQueryThreshold)
	assert1.Equal(t, 5*60, conf.General.TransactionTimeout)
	assert1.Equal(t, 2*1024, conf.DTableCache.TotalCacheSize)
	assert1.Equal(t, 10*3600, conf.Backup.BackupInterval)
	assert1.Equal(t, 15*60, conf.Metrics.MetricsInterval)
}

func TestOldConfigFile(t *testing.T) {
	f, _ := ini.Load(&bytes.Buffer{})
	general, _ := f.NewSection("general")
	general.NewKey("slow_query_threshold", "1000")
	general.NewKey("transaction_timeout", "300")

	dtableCache, _ := f.NewSection("dtable cache")
	dtableCache.NewKey("total_cache_size", "2048")

	backup, _ := f.NewSection("backup")
	backup.NewKey("backup_interval", "86400")

	metrics, _ := f.NewSection("metrics")
	metrics.NewKey("interval", "60")
	conf := &Config{}
	processHumanConfig(f, conf)

	assert1.Equal(t, 1000, conf.General.SlowQueryThreshold)
	assert1.Equal(t, 300, conf.General.TransactionTimeout)
	assert1.Equal(t, 2048, conf.DTableCache.TotalCacheSize)
	assert1.Equal(t, 86400, conf.Backup.BackupInterval)
	assert1.Equal(t, 60, conf.Metrics.MetricsInterval)
}

func TestInvalidConfig(t *testing.T) {
	InitDefaultOptions()

	f, _ := ini.Load(&bytes.Buffer{})
	general, _ := f.NewSection("general")
	general.NewKey("slow_query_threshold", "10000mm")
	general.NewKey("transaction_timeout", "300xx")

	dtableCache, _ := f.NewSection("dtable cache")
	dtableCache.NewKey("total_cache_size", "eee")

	backup, _ := f.NewSection("backup")
	backup.NewKey("backup_interval", "86400xb")

	metrics, _ := f.NewSection("metrics")
	metrics.NewKey("interval", "60D")
	processHumanConfig(f, &config)

	// use default
	assert1.Equal(t, 1000, config.General.SlowQueryThreshold)
	assert1.Equal(t, 300, config.General.TransactionTimeout)
	assert1.Equal(t, 2000, config.DTableCache.TotalCacheSize)
	assert1.Equal(t, 0, config.Backup.BackupInterval)
	assert1.Equal(t, 5, config.Metrics.MetricsInterval)
}

func TestDefaultOptions(t *testing.T) {
	t.Cleanup(resetConfig)

	err := LoadOptions("testdata/case1/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, config.General.Host == "0.0.0.0")
	assert(t, config.General.Port == 7777)
	assert(t, config.General.LogLevel == "info")
	assert(t, config.General.SlowQueryThreshold == 1000)
	assert(t, config.General.RowUpdateLimit == 5000)
	assert(t, config.General.GlobalRowUpdateLimit == 30000)
	assert(t, config.General.QueryPerMinuteLimit == 50000)

	assert(t, config.DTableCache.TotalCacheSize == 2000*1024*1024/8)

	assert(t, config.Storage.StorageCleanupTime == "00:00")

	assert(t, config.SQL.DefaultResultRows == 100)
	assert(t, config.SQL.ResultRowsHardLimit == 10000)
	assert(t, config.SQL.ExecCostHardLimit == 5000000)

	assert(t, slices.Equal(config.Cluster.EtcdEndpoints, []string{"127.0.0.1:2379"}))

	assert(t, config.Backup.BackupAt == "02:00")
	assert(t, config.Backup.NumOfBackup == 3)

	assert(t, config.Metrics.EnableMetricsBasicAuth == false)
	assert(t, config.Metrics.MetricsInterval == 5)
}

func TestUpcaseSection(t *testing.T) {
	t.Cleanup(resetConfig)

	err := LoadOptions("testdata/case2/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, config.General.Host == "127.0.0.1")
}

func TestDTableServer(t *testing.T) {
	t.Cleanup(resetConfig)

	err := LoadOptions("testdata/case3/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, Others.DatabaseHost == "127.0.0.1")

	resetConfig()

	err = LoadOptions("testdata/case4/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, Others.DatabaseHost == "127.0.0.2")
}

func TestEnvs(t *testing.T) {
	t.Run("LOG_DIR", testLogDir)
	t.Run("DTABLE_SERVER_CONFIG", testDTableServerConfig)
}

func testLogDir(t *testing.T) {
	t.Cleanup(resetConfig)

	t.Setenv("LOG_DIR", "testdata/log")

	err := LoadOptions("testdata/case5/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, config.General.LogDir == "testdata/log")
}

func testDTableServerConfig(t *testing.T) {
	t.Cleanup(resetConfig)

	t.Setenv("DTABLE_SERVER_CONFIG", "testdata/case4/dtable_server_config.json")

	err := LoadOptions("testdata/case3/config.ini")
	if err != nil {
		t.Fatal(err)
	}

	assert(t, Others.DatabaseHost == "127.0.0.2")
}

func resetConfig() {
	config = Config{}
	Others = OtherConfig{}
}

func assert(t *testing.T, checks ...bool) {
	for _, check := range checks {
		if !check {
			t.Helper()
			t.Fatal(errors.New("assertion failed"))
		}
	}
}
