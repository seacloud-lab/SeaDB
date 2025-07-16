package main

var (
	config Config
)

type Config struct {
	General GeneralConfig `ini:"general"`
	Raft    RaftConfig    `ini:"raft"`
	Storage StorageConfig `ini:"storage"`
}
type GeneralConfig struct {
	LogDir   string `ini:"log_dir"`
	LogLevel string `ini:"log_level"`
}
type RaftConfig struct {
	SnapshotAfterEntries int    `ini:"snapshot_after_entries"`
	Peers                string `ini:"peers"`
	MyId                 int    `ini:"my_id"`
	WalDir               string `ini:"wal_dir"`
	Port                 int    `ini:"port"`
	HttpPort             int    `ini:"http_port"`
	ReadAfterWrite       bool   `ini:"read_after_write"`
}
type StorageConfig struct {
	DataDir string `ini:"data_dir"`
}
