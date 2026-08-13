package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
	"github.com/spf13/cobra"
)

func newLogoutCommand(options *ConnectionOptions, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:   "logout",
		Short: "Revoke the current API key and clear login state",
		Args:  RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			timeout, err := ValidateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runLogout(command.Context(), output, timeout)
		},
	}
	AddTimeoutOption(command, options)
	return command
}

// runLogout clears the local login state before revoking the server API key.
func runLogout(ctx context.Context, output io.Writer, timeoutOption *time.Duration) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if !cfg.LoggedIn() {
		fmt.Fprintln(output, "OK: not logged in")
		return nil
	}

	if err := initializeCredentialStore(cfg); err != nil {
		return err
	}
	// Keep the key ID because the local cleanup clears it from cfg.
	keyID := cfg.KeyID
	encoded, credentialErr := credential.Get()
	client, clientErr := api.NewClient(cfg.Server, configuredTimeout(cfg, timeoutOption))
	if clientErr == nil {
		client.KeyID = keyID
		client.Encoded = encoded
	}

	localErr := clearLocalLogin(&cfg)
	var revokeErr error
	switch {
	case credentialErr != nil:
		revokeErr = fmt.Errorf(
			"read login credential: %w; API key %s was not revoked",
			credentialErr,
			keyID,
		)
	case clientErr != nil:
		revokeErr = fmt.Errorf("%w; API key %s was not revoked", clientErr, keyID)
	default:
		revokeErr = revokeLoginKey(ctx, output, client)
	}
	if err := errors.Join(localErr, revokeErr); err != nil {
		return err
	}
	fmt.Fprintln(output, "OK: logged out")
	return nil
}

func revokeLoginKey(
	ctx context.Context,
	output io.Writer,
	client *api.Client,
) error {
	if err := api.DeleteAPIKey(ctx, client); err != nil {
		if !api.IsInvalidAPIKey(err) {
			return err
		}
		fmt.Fprintf(
			output,
			"SeaDB reported API key %s as invalid, so it no longer needs to be revoked\n",
			client.KeyID,
		)
	}
	return nil
}

func clearLocalLogin(cfg *config.Config) error {
	return errors.Join(clearLoginIdentity(cfg), credential.Delete())
}

func clearLoginIdentity(cfg *config.Config) error {
	cfg.Username = ""
	cfg.KeyID = ""
	if err := config.Save(*cfg); err != nil {
		return fmt.Errorf("clear login configuration: %w", err)
	}
	return nil
}
