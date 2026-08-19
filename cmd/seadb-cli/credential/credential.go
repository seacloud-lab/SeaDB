package credential

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/utils"
	"github.com/zalando/go-keyring"
)

// Supported credential backends.
const (
	StoreKeyring = "keyring"
	StoreFile    = "file"
)

// ErrNotFound indicates that no credential is stored for the current login identity.
var ErrNotFound = errors.New("login credential not found")

var (
	activeStore    Store
	errActiveStore = errors.New("credential store is not initialized")
)

// Store persists encoded API keys in one credential backend.
type Store interface {
	Get(server, username string) (string, error)
	Set(server, username, encoded string) error
	Delete(server, username string) error
}

type keyringStore struct {
	configPath string
}

type fileStore struct {
	path string
}

type fileCredential struct {
	Server   string `json:"server"`
	Username string `json:"username"`
	Encoded  string `json:"encoded"`
}

// ValidateStoreType checks whether a credential backend is supported.
func ValidateStoreType(storeType string) error {
	switch storeType {
	case StoreKeyring, StoreFile:
		return nil
	default:
		return fmt.Errorf("credential_store must be %q or %q", StoreKeyring, StoreFile)
	}
}

// Initialize creates the process-wide credential store. A failure is reported
// by Get, Set, and Delete, matching how the configuration reports its own.
func Initialize(storeType, configPath string) {
	activeStore, errActiveStore = NewStore(storeType, configPath)
}

func initializedStore() (Store, error) {
	if errActiveStore != nil {
		return nil, errActiveStore
	}
	return activeStore, nil
}

// Get loads the encoded API key for one server and user identity.
func Get(server, username string) (string, error) {
	store, err := initializedStore()
	if err != nil {
		return "", err
	}
	return store.Get(server, username)
}

// Set persists the encoded API key for one server and user identity.
func Set(server, username, encoded string) error {
	store, err := initializedStore()
	if err != nil {
		return err
	}
	return store.Set(server, username, encoded)
}

// Delete removes the encoded API key for one server and user identity.
func Delete(server, username string) error {
	store, err := initializedStore()
	if err != nil {
		return err
	}
	return store.Delete(server, username)
}

// NewStore builds the credential backend selected by the configuration.
func NewStore(storeType, configPath string) (Store, error) {
	switch storeType {
	case StoreKeyring:
		return newKeyringStore(configPath), nil
	case StoreFile:
		return newFileStore(configPath), nil
	default:
		return nil, fmt.Errorf("unsupported credential store %q", storeType)
	}
}

func newKeyringStore(configPath string) *keyringStore {
	return &keyringStore{configPath: configPath}
}

func (s *keyringStore) service(server string) string {
	location := sha256.Sum256([]byte(s.configPath + "\x00" + server))
	return fmt.Sprintf("seadb-cli:%x", location)
}

func (s *keyringStore) Get(server, username string) (string, error) {
	encoded, err := keyring.Get(s.service(server), username)
	if errors.Is(err, keyring.ErrNotFound) {
		return "", ErrNotFound
	}
	return encoded, err
}

func (s *keyringStore) Set(server, username, encoded string) error {
	return keyring.Set(s.service(server), username, encoded)
}

func (s *keyringStore) Delete(server, username string) error {
	err := keyring.Delete(s.service(server), username)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil
	}
	return err
}

func newFileStore(configPath string) *fileStore {
	return &fileStore{
		path: strings.TrimSuffix(configPath, filepath.Ext(configPath)) + ".credentials",
	}
}

func (s *fileStore) Get(server, username string) (string, error) {
	file, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrNotFound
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
	if err := ensureEOF(decoder); err != nil {
		return "", err
	}
	if value.Server != server || value.Username != username {
		return "", errors.New("credential file does not match the configured server and username")
	}
	if value.Encoded == "" {
		return "", errors.New("credential file contains an empty API key")
	}
	return value.Encoded, nil
}

func (s *fileStore) Set(server, username, encoded string) error {
	if encoded == "" {
		return errors.New("encoded API key is required")
	}

	data, err := json.Marshal(fileCredential{
		Server:   server,
		Username: username,
		Encoded:  encoded,
	})
	if err != nil {
		return fmt.Errorf("encode credential file: %w", err)
	}

	if err := utils.WriteFileAtomic(s.path, data); err != nil {
		return fmt.Errorf("save credential file: %w", err)
	}
	return nil
}

// Delete ignores the identity because the file backend keeps a single credential
// per configuration path, so removing the file clears whichever identity it held.
func (s *fileStore) Delete(_, _ string) error {
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete credential file: %w", err)
	}
	return nil
}

func ensureEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("credential file contains multiple JSON values")
		}
		return fmt.Errorf("parse credential file: %w", err)
	}
	return nil
}
