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

// runLogout revokes the current API key and clears the local login state even
// when the revocation fails.
func runLogout(ctx context.Context, output io.Writer, timeoutOption *time.Duration) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if !cfg.LoggedIn() {
		fmt.Fprintln(output, "OK: not logged in")
		return nil
	}

	configPath, err := config.Path()
	if err != nil {
		return err
	}
	keyID := cfg.KeyID
	storeTypes := []string{cfg.CredentialStore}
	encoded, credentialErr := credential.Get(
		cfg.CredentialStore,
		configPath,
		cfg.Server,
		cfg.Username,
	)
	var revokeErr error
	if credentialErr == nil {
		revokeErr = revokeLoginKey(ctx, output, cfg, encoded, timeoutOption)
	} else if alternateType, alternateEncoded, ok := alternateCredential(cfg, configPath); ok {
		storeTypes = append(storeTypes, alternateType)
		revokeErr = revokeLoginKey(ctx, output, cfg, alternateEncoded, timeoutOption)
	} else {
		revokeErr = fmt.Errorf(
			"%w, so no revocation could be authorized",
			credentialUseError(credentialErr),
		)
	}
	if clearErr := clearLocalLogin(&cfg, configPath, storeTypes...); clearErr != nil {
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
	fmt.Fprintln(output, "OK: logged out")
	return nil
}

func revokeLoginKey(
	ctx context.Context,
	output io.Writer,
	cfg config.Config,
	encoded string,
	timeoutOption *time.Duration,
) error {
	client, err := api.NewClient(cfg.Server, configuredTimeout(cfg, timeoutOption))
	if err != nil {
		return err
	}
	if err := api.DeleteAPIKeys(ctx, client, encoded, []string{cfg.KeyID}); err != nil {
		if !api.IsInvalidAPIKey(err) {
			return err
		}
		fmt.Fprintf(
			output,
			"SeaDB reported API key %s as invalid, so it no longer needs to be revoked\n",
			cfg.KeyID,
		)
	}
	return nil
}
