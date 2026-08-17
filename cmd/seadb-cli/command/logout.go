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

// runLogout attempts server revocation and local cleanup even when either one fails.
func runLogout(ctx context.Context, output io.Writer, timeoutOption *time.Duration) error {
	cfg, err := config.Active()
	if err != nil {
		return err
	}
	if !cfg.LoggedIn() {
		fmt.Fprintln(output, "OK: not logged in")
		return nil
	}

	// Keep the key ID because local cleanup updates the active configuration.
	keyID := cfg.KeyID
	revokeErr := revokeLoginKey(ctx, output, *cfg, timeoutOption)
	localErr := clearLocalLogin(cfg)
	if revokeErr != nil {
		revokeErr = fmt.Errorf(
			"%w; API key %s was not revoked and must be deleted manually",
			revokeErr,
			keyID,
		)
	}
	if err := errors.Join(revokeErr, localErr); err != nil {
		return err
	}
	fmt.Fprintln(output, "OK: logged out")
	return nil
}

// revokeLoginKey reports why the server still holds the API key; the caller adds
// the manual-cleanup instruction.
func revokeLoginKey(
	ctx context.Context,
	output io.Writer,
	cfg config.Config,
	timeoutOption *time.Duration,
) error {
	encoded, err := credential.Get(cfg.Server, cfg.Username)
	if err != nil {
		return fmt.Errorf("read login credential: %w", err)
	}
	client, err := api.NewClient(cfg.Server, configuredTimeout(cfg, timeoutOption))
	if err != nil {
		return err
	}
	client.KeyID = cfg.KeyID
	client.Encoded = encoded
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
	credentialErr := credential.Delete(cfg.Server, cfg.Username)
	if credentialErr != nil {
		credentialErr = fmt.Errorf("clear login credential: %w", credentialErr)
	}
	next := *cfg
	next.Username = ""
	next.KeyID = ""
	configErr := config.Save(next)
	if configErr != nil {
		configErr = fmt.Errorf("clear login configuration: %w", configErr)
	}
	return errors.Join(credentialErr, configErr)
}
