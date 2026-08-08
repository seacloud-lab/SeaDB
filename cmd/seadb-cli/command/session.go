package command

import (
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
)

// Session contains one authenticated CLI session.
type Session struct {
	Client  *api.Client
	Encoded string
	KeyID   string

	config     config.Config
	configPath string
	storeType  string
}

// LoadSession reads the stored credential and builds the API client that an
// authenticated command needs.
func LoadSession(timeoutOption *time.Duration) (*Session, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	if !cfg.LoggedIn() {
		return nil, errors.New("not logged in; run seadb-cli login")
	}

	configPath, err := config.Path()
	if err != nil {
		return nil, err
	}
	encoded, err := credential.Get(
		cfg.CredentialStore,
		configPath,
		cfg.Server,
		cfg.Username,
	)
	if err != nil {
		return nil, discardUnusableLogin(&cfg, configPath, cfg.CredentialStore, err)
	}

	client, err := api.NewClient(cfg.Server, configuredTimeout(cfg, timeoutOption))
	if err != nil {
		return nil, err
	}
	return &Session{
		Client:     client,
		Encoded:    encoded,
		KeyID:      cfg.KeyID,
		config:     cfg,
		configPath: configPath,
		storeType:  cfg.CredentialStore,
	}, nil
}

// DiscardLogin clears the login metadata and credential of this session without
// reloading configuration.
func (s *Session) DiscardLogin() error {
	return clearLocalLogin(&s.config, s.configPath, s.storeType)
}

// DiscardRejectedLogin clears a credential rejected by SeaDB.
func DiscardRejectedLogin(session *Session, rejected error) error {
	if err := session.DiscardLogin(); err != nil {
		return errors.Join(
			fmt.Errorf("login API key %s is invalid: %w", session.KeyID, rejected),
			fmt.Errorf("clear the local login state: %w", err),
		)
	}
	return fmt.Errorf(
		"login API key %s is invalid, so the local login state was cleared; run seadb-cli login: %w",
		session.KeyID,
		rejected,
	)
}

// alternateCredential looks for a credential left in the backend that the
// configuration no longer selects.
func alternateCredential(
	cfg config.Config,
	configPath string,
) (string, string, bool) {
	storeType := credential.StoreFile
	if cfg.CredentialStore == credential.StoreFile {
		storeType = credential.StoreKeyring
	}
	encoded, err := credential.Get(
		storeType,
		configPath,
		cfg.Server,
		cfg.Username,
	)
	if err != nil {
		return "", "", false
	}
	return storeType, encoded, true
}

// discardUnusableLogin clears an unreadable credential from every backend that
// holds one, along with the login metadata.
func discardUnusableLogin(
	cfg *config.Config,
	configPath string,
	storeType string,
	cause error,
) error {
	keyID := cfg.KeyID
	cause = credentialUseError(cause)
	storeTypes := []string{storeType}
	if alternateType, _, ok := alternateCredential(*cfg, configPath); ok {
		storeTypes = append(storeTypes, alternateType)
	}
	if err := clearLocalLogin(cfg, configPath, storeTypes...); err != nil {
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

func credentialUseError(err error) error {
	if errors.Is(err, credential.ErrNotFound) {
		return err
	}
	return fmt.Errorf("read login credential: %w", err)
}

func clearLocalLogin(cfg *config.Config, configPath string, storeTypes ...string) error {
	// Clear metadata first so deletion failures cannot preserve the login.
	username := cfg.Username
	server := cfg.Server
	if err := clearLoginIdentity(cfg); err != nil {
		return fmt.Errorf("clear login configuration: %w", err)
	}

	var deleteErrs []error
	for _, storeType := range storeTypes {
		if err := credential.Delete(storeType, configPath, server, username); err != nil {
			deleteErrs = append(deleteErrs, err)
		}
	}
	if err := errors.Join(deleteErrs...); err != nil {
		return fmt.Errorf(
			"cleared the local login identity, but at least one stored credential has to be removed manually: %w",
			err,
		)
	}
	return nil
}

func clearLoginIdentity(cfg *config.Config) error {
	// Avoid creating a configuration file when no login metadata exists.
	if !cfg.LoggedIn() {
		return nil
	}
	cfg.Username = ""
	cfg.KeyID = ""
	return config.Save(*cfg)
}
