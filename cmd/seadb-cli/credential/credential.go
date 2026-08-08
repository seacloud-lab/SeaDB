package credential

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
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

// store persists the encoded API key of one login identity in a single backend.
type store interface {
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

// ValidateStoreType checks whether a credential backend is supported.
func ValidateStoreType(storeType string) error {
	switch storeType {
	case StoreKeyring, StoreFile:
		return nil
	default:
		return fmt.Errorf("credential_store must be %q or %q", StoreKeyring, StoreFile)
	}
}

// Get loads the encoded API key for one server and user identity, and returns
// ErrNotFound when the backend holds no credential for them.
func Get(storeType, configPath, server, username string) (string, error) {
	credentialStore, err := newStore(storeType, configPath, server, username)
	if err != nil {
		return "", err
	}
	return credentialStore.Get()
}

// Set persists the encoded API key for one server and user identity.
func Set(storeType, configPath, server, username, encoded string) error {
	credentialStore, err := newStore(storeType, configPath, server, username)
	if err != nil {
		return err
	}
	return credentialStore.Set(encoded)
}

// Delete removes the encoded API key for one server and user identity.
func Delete(storeType, configPath, server, username string) error {
	credentialStore, err := newStore(storeType, configPath, server, username)
	if err != nil {
		return err
	}
	return credentialStore.Delete()
}

func newStore(storeType, configPath, server, username string) (store, error) {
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
		return ErrNotFound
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

	if err := utils.WriteFileAtomic(s.path, data); err != nil {
		return fmt.Errorf("save credential file: %w", err)
	}
	return nil
}

func (s *fileStore) Delete() error {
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
