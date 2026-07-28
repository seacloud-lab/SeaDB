package login

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/zalando/go-keyring"
	"gopkg.in/yaml.v3"
)

const (
	DefaultTimeout = 30 * time.Second

	StoreKeyring StoreType = "keyring"
	StoreFile    StoreType = "file"
)

// ErrCredentialNotFound indicates that no credential is stored for the current login identity.
var ErrCredentialNotFound = errors.New("login credential not found")

// DefaultConfigPath returns the operating system's user-level CLI configuration path.
func DefaultConfigPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("resolve user config directory: %w", err)
	}
	return filepath.Join(configDir, "seadb-cli", "seadb_cli.yaml"), nil
}

// StoreType identifies the configured credential backend.
type StoreType string

// ParseStoreType validates a credential backend name.
func ParseStoreType(raw string) (StoreType, error) {
	switch StoreType(raw) {
	case StoreKeyring:
		return StoreKeyring, nil
	case StoreFile:
		return StoreFile, nil
	default:
		return "", fmt.Errorf("credential_store must be %q or %q", StoreKeyring, StoreFile)
	}
}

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
	Server          string    `yaml:"server,omitempty"`
	Timeout         Duration  `yaml:"timeout,omitempty"`
	CredentialStore StoreType `yaml:"credential_store,omitempty"`
	Username        string    `yaml:"username,omitempty"`
	KeyID           string    `yaml:"key_id,omitempty"`
}

// ConfigUpdate contains only settings explicitly selected by set-config.
type ConfigUpdate struct {
	Server          *string
	Timeout         *time.Duration
	CredentialStore *StoreType
}

func (c *Config) applyDefaults() {
	if c.Timeout == 0 {
		c.Timeout = Duration(DefaultTimeout)
	}
	if c.CredentialStore == "" {
		c.CredentialStore = StoreKeyring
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
	if _, err := ParseStoreType(string(c.CredentialStore)); err != nil {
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

func (c Config) timeoutOr(override *time.Duration) time.Duration {
	if override != nil {
		return *override
	}
	return c.Timeout.Duration()
}

func (c *Config) clearLogin() {
	c.Username = ""
	c.KeyID = ""
}

// ConfigStore loads and atomically saves the CLI configuration.
type ConfigStore struct {
	path string
}

// CredentialStore persists an encoded API key for one server and user identity.
// Get returns ErrCredentialNotFound when no credential is stored.
type CredentialStore interface {
	Get() (string, error)
	Set(encoded string) error
	Delete() error
}

type keyringStore struct {
	service  string
	username string
}

type fileStore struct {
	path     string
	server   string
	username string
}

type fileCredential struct {
	Server   string `json:"server"`
	Username string `json:"username"`
	Encoded  string `json:"encoded"`
}

// NewConfigStore resolves the path used by configuration and credential identity.
func NewConfigStore(path string) (*ConfigStore, error) {
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	return &ConfigStore{path: absolutePath}, nil
}

// Path returns the resolved configuration path.
func (s *ConfigStore) Path() string {
	return s.path
}

// Load reads one YAML document and applies defaults for absent fields.
func (s *ConfigStore) Load() (Config, error) {
	data, err := os.ReadFile(s.path)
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

// Save validates and atomically replaces the configuration.
func (s *ConfigStore) Save(cfg Config) error {
	cfg.applyDefaults()
	cfg, err := cfg.normalizeAndValidate()
	if err != nil {
		return err
	}

	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("encode config file: %w", err)
	}

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, ".config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary config file: %w", err)
	}
	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	if err := preserveExistingMode(tempFile, s.path); err != nil {
		tempFile.Close()
		return fmt.Errorf("preserve config file permissions: %w", err)
	}
	if _, err := tempFile.Write(data); err != nil {
		tempFile.Close()
		return fmt.Errorf("write temporary config file: %w", err)
	}
	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close temporary config file: %w", err)
	}
	if err := os.Rename(tempPath, s.path); err != nil {
		return fmt.Errorf("replace config file: %w", err)
	}
	return nil
}

// NewCredentialStore selects the configured credential backend.
func NewCredentialStore(
	storeType StoreType,
	configPath string,
	server string,
	username string,
) (CredentialStore, error) {
	switch storeType {
	case StoreKeyring:
		return newKeyringStore(configPath, server, username), nil
	case StoreFile:
		return newFileStore(configPath, server, username), nil
	default:
		return nil, fmt.Errorf("unsupported credential store %q", storeType)
	}
}

func newKeyringStore(configPath, server, username string) *keyringStore {
	location := sha256.Sum256([]byte(configPath + "\x00" + server))
	return &keyringStore{
		service:  fmt.Sprintf("seadb-cli:%x", location),
		username: username,
	}
}

func (s *keyringStore) Get() (string, error) {
	encoded, err := keyring.Get(s.service, s.username)
	if err != nil {
		return "", translateKeyringError(err)
	}
	return encoded, nil
}

func (s *keyringStore) Set(encoded string) error {
	if err := keyring.Set(s.service, s.username, encoded); err != nil {
		return translateKeyringError(err)
	}
	return nil
}

func (s *keyringStore) Delete() error {
	err := keyring.Delete(s.service, s.username)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil
	}
	if err != nil {
		return translateKeyringError(err)
	}
	return nil
}

func translateKeyringError(err error) error {
	if errors.Is(err, keyring.ErrNotFound) {
		return ErrCredentialNotFound
	}
	if errors.Is(err, keyring.ErrSetDataTooBig) {
		return err
	}

	message := strings.ToLower(err.Error())
	switch runtime.GOOS {
	case "darwin":
		return fmt.Errorf("macOS Keychain is locked or access was denied; open Keychain Access, unlock the login keychain, allow access, and retry: %w", err)
	case "linux":
		switch {
		case strings.Contains(message, "unlock"), strings.Contains(message, "collection"):
			return fmt.Errorf("the login keyring is missing or locked; create or unlock it with a keyring manager such as Seahorse, then retry: %w", err)
		case strings.Contains(message, "dbus"),
			strings.Contains(message, "d-bus"),
			strings.Contains(message, "secret service"),
			strings.Contains(message, "org.freedesktop.secrets"),
			strings.Contains(message, "session bus"):
			return fmt.Errorf("the Linux Secret Service is unavailable; start a user D-Bus session and a Secret Service provider such as GNOME Keyring, then retry: %w", err)
		}
	}
	return err
}

func newFileStore(configPath, server, username string) *fileStore {
	return &fileStore{
		path:     configPath + ".credentials",
		server:   server,
		username: username,
	}
}

func (s *fileStore) Get() (string, error) {
	file, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrCredentialNotFound
	}
	if err != nil {
		return "", fmt.Errorf("open credential file: %w", err)
	}
	defer file.Close()

	value := fileCredential{}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return "", fmt.Errorf("parse credential file: %w", err)
	}
	if err := ensureCredentialEOF(decoder); err != nil {
		return "", err
	}
	if value.Server != s.server || value.Username != s.username {
		return "", errors.New("credential file does not match the configured server and username")
	}
	if value.Encoded == "" {
		return "", errors.New("credential file contains an empty API key")
	}
	return value.Encoded, nil
}

func (s *fileStore) Set(encoded string) error {
	if encoded == "" {
		return errors.New("encoded API key is required")
	}

	data, err := json.Marshal(fileCredential{
		Server:   s.server,
		Username: s.username,
		Encoded:  encoded,
	})
	if err != nil {
		return fmt.Errorf("encode credential file: %w", err)
	}

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create credential directory: %w", err)
	}
	tempFile, err := os.CreateTemp(dir, ".credentials-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary credential file: %w", err)
	}
	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	if err := preserveExistingMode(tempFile, s.path); err != nil {
		tempFile.Close()
		return fmt.Errorf("preserve credential file permissions: %w", err)
	}
	if _, err := tempFile.Write(data); err != nil {
		tempFile.Close()
		return fmt.Errorf("write temporary credential file: %w", err)
	}
	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close temporary credential file: %w", err)
	}
	if err := os.Rename(tempPath, s.path); err != nil {
		return fmt.Errorf("replace credential file: %w", err)
	}
	return nil
}

func (s *fileStore) Delete() error {
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete credential file: %w", err)
	}
	return nil
}

func preserveExistingMode(file *os.File, path string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return file.Chmod(info.Mode().Perm())
}

func ensureCredentialEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("credential file contains multiple JSON values")
		}
		return fmt.Errorf("parse credential file: %w", err)
	}
	return nil
}
