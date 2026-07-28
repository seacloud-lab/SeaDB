package login

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"golang.org/x/term"
)

const loginKeyLifetime = 30 * 24 * time.Hour

// Service owns configuration, login, logout, and authenticated sessions.
type Service struct {
	configStore *ConfigStore
	prompt      prompter
	out         io.Writer
}

// Session contains one authenticated CLI session.
type Session struct {
	Client  *api.Client
	Encoded string
	KeyID   string

	service         *Service
	config          Config
	credentialStore CredentialStore
}

// APIKey is the credential returned by SeaDB login.
type APIKey struct {
	KeyID      string `json:"key_id"`
	Encoded    string `json:"encoded"`
	KeyName    string `json:"key_name"`
	CreateTime int64  `json:"creation"`
	ExpireTime int64  `json:"expiration"`
}

type createAPIKeyRequest struct {
	KeyName    string `json:"key_name"`
	ExpireTime int64  `json:"expire_time"`
}

type prompter interface {
	Interactive() bool
	ReadLine(label string) (string, error)
	ReadPassword(label string) (string, error)
}

type terminalPrompter struct {
	reader *bufio.Reader
	output io.Writer
	fd     int
}

// NewService creates the login service with its terminal adapters.
func NewService(configStore *ConfigStore, input io.Reader, output io.Writer) *Service {
	return &Service{
		configStore: configStore,
		prompt:      newTerminalPrompter(input, output),
		out:         output,
	}
}

// SetConfig updates connection settings after validating changed values.
func (s *Service) SetConfig(
	ctx context.Context,
	update ConfigUpdate,
) error {
	cfg, err := s.configStore.Load()
	if err != nil {
		return err
	}
	next := cfg
	if update.Server != nil {
		next.Server = *update.Server
	}
	if update.Timeout != nil {
		next.Timeout = Duration(*update.Timeout)
	}
	if update.CredentialStore != nil {
		next.CredentialStore = *update.CredentialStore
	}

	if cfg.LoggedIn() {
		switch {
		case next.Server != cfg.Server:
			return errors.New("log out before changing the server")
		case next.CredentialStore != cfg.CredentialStore:
			return errors.New("log out before changing the credential store")
		}
	}

	if update.Server != nil {
		client, err := api.NewClient(next.Server, next.Timeout.Duration())
		if err != nil {
			return err
		}
		if err := client.Ping(ctx); err != nil {
			return err
		}
	}
	if err := s.configStore.Save(next); err != nil {
		return fmt.Errorf("save configuration: %w", err)
	}
	fmt.Fprintln(s.out, "OK: configuration updated")
	return nil
}

// Login creates one API key and persists local state after the server responds.
func (s *Service) Login(ctx context.Context, serverOption *string, timeoutOption *time.Duration) error {
	// Reject non-interactive use before writing configuration.
	if !s.prompt.Interactive() {
		return errors.New("login requires an interactive terminal")
	}
	cfg, err := s.configStore.Load()
	if err != nil {
		return err
	}
	if err := s.clearMissingLogin(&cfg); err != nil {
		return err
	}

	server := cfg.Server
	if serverOption != nil {
		server = *serverOption
	}
	if server == "" {
		server, err = s.prompt.ReadLine("Server URL: ")
		if err != nil {
			return fmt.Errorf("read server URL: %w", err)
		}
	}
	server, err = api.NormalizeServer(server)
	if err != nil {
		return err
	}

	client, err := api.NewClient(server, cfg.timeoutOr(timeoutOption))
	if err != nil {
		return err
	}
	if err := client.Ping(ctx); err != nil {
		return err
	}

	cfg.Server = server
	if err := s.configStore.Save(cfg); err != nil {
		return fmt.Errorf("save connection configuration: %w", err)
	}

	username, err := s.prompt.ReadLine("Username: ")
	if err != nil {
		return fmt.Errorf("read username: %w", err)
	}
	username = strings.TrimSpace(username)
	if username == "" {
		return errors.New("username is required")
	}
	apiKey, err := s.createLoginAPIKey(ctx, client, username)
	if err != nil {
		return err
	}

	cfg.Username = username
	if err := s.persistLogin(ctx, client, cfg, apiKey); err != nil {
		return err
	}

	fmt.Fprintf(s.out, "OK: logged in as %s\n", username)
	return nil
}

func (s *Service) persistLogin(
	ctx context.Context,
	client *api.Client,
	cfg Config,
	apiKey APIKey,
) error {
	credentialStore, err := s.credentialStore(cfg)
	if err != nil {
		return s.revokeNewAPIKey(ctx, client, apiKey, err)
	}
	if err := credentialStore.Set(apiKey.Encoded); err != nil {
		storeErr := fmt.Errorf("store login credential: %w", err)
		if deleteErr := credentialStore.Delete(); deleteErr != nil {
			storeErr = errors.Join(storeErr, fmt.Errorf("remove partial login credential: %w", deleteErr))
		}
		return s.revokeNewAPIKey(ctx, client, apiKey, storeErr)
	}

	cfg.KeyID = apiKey.KeyID
	if err := s.configStore.Save(cfg); err != nil {
		saveErr := fmt.Errorf("save login state: %w", err)
		if deleteErr := credentialStore.Delete(); deleteErr != nil {
			saveErr = errors.Join(saveErr, fmt.Errorf("remove saved login credential: %w", deleteErr))
		}
		return s.revokeNewAPIKey(ctx, client, apiKey, saveErr)
	}
	return nil
}

func (s *Service) createLoginAPIKey(
	ctx context.Context,
	client *api.Client,
	username string,
) (APIKey, error) {
	password, err := s.prompt.ReadPassword("Password: ")
	if err != nil {
		return APIKey{}, fmt.Errorf("read password: %w", err)
	}
	if password == "" {
		return APIKey{}, errors.New("password is required")
	}

	hostname, err := os.Hostname()
	if err != nil {
		return APIKey{}, fmt.Errorf("resolve hostname: %w", err)
	}
	return CreateAPIKey(
		ctx,
		client,
		username,
		password,
		"seadb-cli-login@"+hostname,
		time.Now().Add(loginKeyLifetime).Unix(),
	)
}

func (s *Service) credentialStore(cfg Config) (CredentialStore, error) {
	return NewCredentialStore(
		cfg.CredentialStore,
		s.configStore.Path(),
		cfg.Server,
		cfg.Username,
	)
}

func (s *Service) alternateCredential(
	cfg Config,
) (CredentialStore, string, bool) {
	storeType := StoreFile
	if cfg.CredentialStore == StoreFile {
		storeType = StoreKeyring
	}
	store, err := NewCredentialStore(
		storeType,
		s.configStore.Path(),
		cfg.Server,
		cfg.Username,
	)
	if err != nil {
		return nil, "", false
	}
	encoded, err := store.Get()
	if err != nil {
		return nil, "", false
	}
	return store, encoded, true
}

// LoadSession loads the current API key for an authenticated command.
func (s *Service) LoadSession(
	timeoutOption *time.Duration,
) (*Session, error) {
	cfg, err := s.configStore.Load()
	if err != nil {
		return nil, err
	}
	if !cfg.LoggedIn() {
		return nil, errors.New("not logged in; run seadb-cli login")
	}

	credentialStore, err := s.credentialStore(cfg)
	if err != nil {
		return nil, err
	}
	encoded, err := credentialStore.Get()
	if err != nil {
		return nil, s.discardUnusableLogin(&cfg, credentialStore, err)
	}

	client, err := api.NewClient(cfg.Server, cfg.timeoutOr(timeoutOption))
	if err != nil {
		return nil, err
	}
	return &Session{
		Client:          client,
		Encoded:         encoded,
		KeyID:           cfg.KeyID,
		service:         s,
		config:          cfg,
		credentialStore: credentialStore,
	}, nil
}

// discardUnusableLogin clears an unusable credential and its login metadata.
func (s *Service) discardUnusableLogin(
	cfg *Config,
	credentialStore CredentialStore,
	cause error,
) error {
	keyID := cfg.KeyID
	cause = credentialUseError(cause)
	stores := []CredentialStore{credentialStore}
	if alternate, _, ok := s.alternateCredential(*cfg); ok {
		stores = append(stores, alternate)
	}
	if err := s.clearLocalLogin(cfg, stores...); err != nil {
		return errors.Join(
			fmt.Errorf(
				"%w; API key %s stays active in SeaDB until it expires",
				cause,
				keyID,
			),
			err,
		)
	}
	return fmt.Errorf(
		"%w; cleared the local login state, and API key %s stays active in SeaDB until it expires, so delete it there if it is no longer needed, then run seadb-cli login",
		cause,
		keyID,
	)
}

func (s *Service) clearMissingLogin(cfg *Config) error {
	if !cfg.LoggedIn() {
		return nil
	}

	credentialStore, err := s.credentialStore(*cfg)
	if err != nil {
		return err
	}
	_, credentialErr := credentialStore.Get()
	if credentialErr == nil {
		return fmt.Errorf("already logged in as %s; run seadb-cli logout first", cfg.Username)
	}
	// Report the server key before clearing its local identifier.
	fmt.Fprintf(
		s.out,
		"Note: %v; API key %s stays active in SeaDB until it expires, so delete it there if it is no longer needed\n",
		credentialUseError(credentialErr),
		cfg.KeyID,
	)

	stores := []CredentialStore{credentialStore}
	if alternate, _, ok := s.alternateCredential(*cfg); ok {
		stores = append(stores, alternate)
	}
	if err := s.clearLocalLogin(cfg, stores...); err != nil {
		return fmt.Errorf("clear stale login state: %w", err)
	}
	return nil
}

func credentialUseError(err error) error {
	if errors.Is(err, ErrCredentialNotFound) {
		return err
	}
	return fmt.Errorf("read login credential: %w", err)
}

func (s *Service) revokeNewAPIKey(
	ctx context.Context,
	client *api.Client,
	apiKey APIKey,
	originalErr error,
) error {
	if err := DeleteAPIKeys(ctx, client, apiKey.Encoded, []string{apiKey.KeyID}); err != nil {
		return errors.Join(originalErr, fmt.Errorf("revoke new login API key: %w", err))
	}
	return originalErr
}

// CreateAPIKey authenticates with Basic Auth and returns a new key.
func CreateAPIKey(
	ctx context.Context,
	client *api.Client,
	username string,
	password string,
	keyName string,
	expireTime int64,
) (APIKey, error) {
	request := createAPIKeyRequest{
		KeyName:    keyName,
		ExpireTime: expireTime,
	}

	response := APIKey{}
	if err := client.DoJSON(
		ctx,
		http.MethodPost,
		"/api/v1/users/api_keys",
		basicAuthorization(username, password),
		request,
		&response,
	); err != nil {
		return APIKey{}, fmt.Errorf("create login API key: %w", err)
	}
	if response.KeyID == "" || response.Encoded == "" {
		return APIKey{}, errors.New("create login API key: response is missing key_id or encoded")
	}
	return response, nil
}

func basicAuthorization(username, password string) string {
	payload := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return "Basic " + payload
}

func newTerminalPrompter(input io.Reader, output io.Writer) *terminalPrompter {
	fd := -1
	if descriptor, ok := input.(interface{ Fd() uintptr }); ok {
		fd = int(descriptor.Fd())
	}
	return &terminalPrompter{
		reader: bufio.NewReader(input),
		output: output,
		fd:     fd,
	}
}

func (p *terminalPrompter) Interactive() bool {
	return p.fd >= 0 && term.IsTerminal(p.fd)
}

func (p *terminalPrompter) ReadLine(label string) (string, error) {
	if _, err := fmt.Fprint(p.output, label); err != nil {
		return "", err
	}
	value, err := p.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(value), nil
}

func (p *terminalPrompter) ReadPassword(label string) (string, error) {
	if _, err := fmt.Fprint(p.output, label); err != nil {
		return "", err
	}
	value, err := term.ReadPassword(p.fd)
	if _, writeErr := fmt.Fprintln(p.output); err == nil && writeErr != nil {
		return "", writeErr
	}
	if err != nil {
		return "", err
	}
	return string(value), nil
}
