package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/utils"
	"gopkg.in/yaml.v3"
)

// DefaultTimeout applies to requests when the configuration omits a timeout.
const DefaultTimeout = 30 * time.Second

var (
	active          Config
	errActiveConfig = errors.New("config is not initialized")
)

// Duration preserves human-readable timeout values in YAML.
type Duration time.Duration

// Duration returns the underlying time.Duration value.
func (d Duration) Duration() time.Duration {
	return time.Duration(d)
}

// MarshalYAML encodes the duration with Go duration syntax.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

// UnmarshalYAML decodes a duration encoded with Go duration syntax.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	var raw string
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("timeout must be a duration: %w", err)
	}

	value, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid timeout %q: %w", raw, err)
	}
	*d = Duration(value)
	return nil
}

// Config stores connection and login metadata.
type Config struct {
	Server          string   `yaml:"server,omitempty"`
	Timeout         Duration `yaml:"timeout,omitempty"`
	CredentialStore string   `yaml:"credential_store,omitempty"`
	Username        string   `yaml:"username,omitempty"`
	KeyID           string   `yaml:"key_id,omitempty"`
}

func (c *Config) applyDefaults() {
	if c.Timeout == 0 {
		c.Timeout = Duration(DefaultTimeout)
	}
	if c.CredentialStore == "" {
		c.CredentialStore = credential.StoreKeyring
	}
}

func (c Config) normalizeAndValidate() (Config, error) {
	if c.Server != "" {
		server, err := api.NormalizeServer(c.Server)
		if err != nil {
			return Config{}, err
		}
		c.Server = server
	}
	if c.Timeout.Duration() <= 0 {
		return Config{}, errors.New("timeout must be greater than zero")
	}
	if err := credential.ValidateStoreType(c.CredentialStore); err != nil {
		return Config{}, err
	}
	if (c.Username == "") != (c.KeyID == "") {
		return Config{}, errors.New("username and key_id must either both be set or both be empty")
	}
	if c.LoggedIn() && c.Server == "" {
		return Config{}, errors.New("server is required when login information is present")
	}
	return c, nil
}

// LoggedIn reports whether complete login metadata is present.
func (c Config) LoggedIn() bool {
	return c.Username != "" && c.KeyID != ""
}

// DefaultPath returns the operating system's user-level CLI configuration path.
func DefaultPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("resolve user config directory: %w", err)
	}
	return resolvePath(filepath.Join(configDir, "seadb-cli", "seadb_cli.yaml"))
}

// Path returns the path selected by SEADB_CONFIG, or the default path when the
// variable is unset.
func Path() (string, error) {
	path := os.Getenv("SEADB_CONFIG")
	if path == "" {
		return DefaultPath()
	}
	return resolvePath(path)
}

// Initialize loads the process-wide configuration during CLI startup. A load
// failure is reported by Active instead of here, so commands that never read
// the configuration keep working with an unusable config file.
func Initialize(path string) (Config, error) {
	active, errActiveConfig = load(path)
	return active, errActiveConfig
}

// Active returns the configuration initialized during CLI startup.
func Active() (*Config, error) {
	if errActiveConfig != nil {
		return nil, errActiveConfig
	}
	return &active, nil
}

// Load reads the active YAML configuration and applies defaults for absent fields.
func Load() (Config, error) {
	path, err := Path()
	if err != nil {
		return Config{}, err
	}
	return load(path)
}

// LoadDefault reads the default YAML configuration, ignoring SEADB_CONFIG.
func LoadDefault() (Config, error) {
	path, err := DefaultPath()
	if err != nil {
		return Config{}, err
	}
	return load(path)
}

func load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		cfg := Config{}
		cfg.applyDefaults()
		return cfg, nil
	}
	if err != nil {
		return Config{}, fmt.Errorf("read config file: %w", err)
	}

	// Apply defaults before decoding so explicit zero values remain invalid.
	cfg := Config{}
	cfg.applyDefaults()
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	// Treat empty and comment-only files as default configuration.
	if err := decoder.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("parse config file: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Config{}, errors.New("parse config file: multiple YAML documents are not supported")
		}
		return Config{}, fmt.Errorf("parse config file: %w", err)
	}
	cfg, err = cfg.normalizeAndValidate()
	if err != nil {
		return Config{}, fmt.Errorf("validate config file: %w", err)
	}
	return cfg, nil
}

// Save validates and atomically replaces the active configuration file. When
// the CLI has initialized its process-wide configuration, Save updates it too.
func Save(cfg Config) error {
	path, err := Path()
	if err != nil {
		return err
	}

	cfg, err = cfg.normalizeAndValidate()
	if err != nil {
		return err
	}

	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("encode config file: %w", err)
	}
	if err := utils.WriteFileAtomic(path, data); err != nil {
		return fmt.Errorf("save config file: %w", err)
	}
	if errActiveConfig == nil {
		active = cfg
	}
	return nil
}

func resolvePath(path string) (string, error) {
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve config path: %w", err)
	}
	return absolutePath, nil
}
