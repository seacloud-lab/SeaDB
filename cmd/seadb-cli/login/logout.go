package login

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
)

type deleteAPIKeysRequest struct {
	IDs []string `json:"ids"`
}

type deleteAPIKeysResponse struct {
	DeletedIDs []string `json:"deleted_ids"`
}

// Logout revokes the current API key and always clears the local login state.
func (s *Service) Logout(ctx context.Context, timeoutOption *time.Duration) error {
	cfg, err := s.configStore.Load()
	if err != nil {
		return err
	}
	if !cfg.LoggedIn() {
		fmt.Fprintln(s.out, "OK: not logged in")
		return nil
	}

	credentialStore, err := s.credentialStore(cfg)
	if err != nil {
		return err
	}
	keyID := cfg.KeyID
	stores := []CredentialStore{credentialStore}
	encoded, credentialErr := credentialStore.Get()
	var revokeErr error
	if credentialErr == nil {
		revokeErr = s.revokeLoginKey(ctx, cfg, encoded, timeoutOption)
	} else if alternate, alternateEncoded, ok := s.alternateCredential(cfg); ok {
		stores = append(stores, alternate)
		revokeErr = s.revokeLoginKey(ctx, cfg, alternateEncoded, timeoutOption)
	} else {
		revokeErr = fmt.Errorf(
			"%w, so no revocation could be authorized",
			credentialUseError(credentialErr),
		)
	}
	if clearErr := s.clearLocalLogin(&cfg, stores...); clearErr != nil {
		if revokeErr != nil {
			revokeErr = fmt.Errorf("API key %s stays active in SeaDB: %w", keyID, revokeErr)
		}
		return errors.Join(revokeErr, clearErr)
	}
	if revokeErr != nil {
		return fmt.Errorf(
			"cleared the local login state, but API key %s stays active in SeaDB; delete it there or wait for it to expire: %w",
			keyID,
			revokeErr,
		)
	}
	fmt.Fprintln(s.out, "OK: logged out")
	return nil
}

func (s *Service) revokeLoginKey(
	ctx context.Context,
	cfg Config,
	encoded string,
	timeoutOption *time.Duration,
) error {
	client, err := api.NewClient(cfg.Server, cfg.timeoutOr(timeoutOption))
	if err != nil {
		return err
	}
	if err := DeleteAPIKeys(ctx, client, encoded, []string{cfg.KeyID}); err != nil {
		if !api.IsInvalidAPIKey(err) {
			return err
		}
		fmt.Fprintf(
			s.out,
			"SeaDB reported API key %s as invalid, so it no longer needs to be revoked\n",
			cfg.KeyID,
		)
	}
	return nil
}

// DiscardLogin clears a rejected credential without reloading configuration.
func (s *Session) DiscardLogin() error {
	return s.service.clearLocalLogin(&s.config, s.credentialStore)
}

func (s *Service) clearLocalLogin(cfg *Config, credentialStores ...CredentialStore) error {
	// Clear metadata first so deletion failures cannot preserve the login.
	if err := s.clearLoginIdentity(cfg); err != nil {
		return fmt.Errorf("clear login configuration: %w", err)
	}

	var deleteErrs []error
	for _, credentialStore := range credentialStores {
		if err := credentialStore.Delete(); err != nil {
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

func (s *Service) clearLoginIdentity(cfg *Config) error {
	// Avoid creating a configuration file when no login metadata exists.
	if !cfg.LoggedIn() {
		return nil
	}
	cfg.clearLogin()
	return s.configStore.Save(*cfg)
}

// DeleteAPIKeys revokes API keys using the current API key.
func DeleteAPIKeys(
	ctx context.Context,
	client *api.Client,
	encoded string,
	keyIDs []string,
) error {
	request := deleteAPIKeysRequest{
		IDs: keyIDs,
	}
	response := deleteAPIKeysResponse{}
	if err := client.DoJSON(
		ctx,
		http.MethodDelete,
		"/api/v1/users/api_keys",
		api.APIKeyAuthorization(encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("delete API key: %w", err)
	}
	// SeaDB returns HTTP 200 even when a requested key does not exist.
	for _, keyID := range keyIDs {
		if !slices.Contains(response.DeletedIDs, keyID) {
			return fmt.Errorf("delete API key: SeaDB did not delete %q", keyID)
		}
	}
	return nil
}
