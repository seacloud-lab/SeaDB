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

type configUpdate struct {
	server          *string
	timeout         *time.Duration
	credentialStore *string
}

func newSetConfigCommand(options *ConnectionOptions, output io.Writer) *cobra.Command {
	var credentialStore string
	command := &cobra.Command{
		Use:   "set-config",
		Short: "Update the SeaDB connection configuration",
		Args:  RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if !command.Flags().Changed("server") &&
				!command.Flags().Changed("timeout") &&
				!command.Flags().Changed("credential-store") {
				return NewUsageError(errors.New("at least one configuration option is required"))
			}
			server, err := validateServerOption(command, options)
			if err != nil {
				return err
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			var validatedCredentialStore *string
			if command.Flags().Changed("credential-store") {
				if err := credential.ValidateStoreType(credentialStore); err != nil {
					return NewUsageError(err)
				}
				validatedCredentialStore = &credentialStore
			}
			return runSetConfig(
				command.Context(),
				output,
				configUpdate{
					server:          server,
					timeout:         timeout,
					credentialStore: validatedCredentialStore,
				},
			)
		},
	}
	command.Flags().StringVarP(
		&credentialStore,
		"credential-store",
		"c",
		"",
		"credential storage mode: keyring or file",
	)
	addServerOption(command, options)
	addTimeoutOption(command, options)
	return command
}

func runSetConfig(ctx context.Context, output io.Writer, update configUpdate) error {
	cfg, err := config.Active()
	if err != nil {
		return err
	}
	next := *cfg
	if update.server != nil {
		next.Server = *update.server
	}
	if update.timeout != nil {
		next.Timeout = config.Duration(*update.timeout)
	}
	if update.credentialStore != nil {
		next.CredentialStore = *update.credentialStore
	}

	if cfg.LoggedIn() {
		switch {
		case next.Server != cfg.Server:
			return errors.New("log out before changing the server")
		case next.CredentialStore != cfg.CredentialStore:
			return errors.New("log out before changing the credential store")
		}
	}

	if update.server != nil {
		client, err := api.NewClient(next.Server, next.Timeout.Duration())
		if err != nil {
			return err
		}
		if err := client.Ping(ctx); err != nil {
			return err
		}
	}
	if err := config.Save(next); err != nil {
		return fmt.Errorf("save configuration: %w", err)
	}
	fmt.Fprintln(output, "OK: configuration updated")
	return nil
}
