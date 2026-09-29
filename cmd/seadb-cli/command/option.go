package command

import (
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
	"github.com/spf13/cobra"
)

// ConnectionOptions holds shared connection flag values.
type ConnectionOptions struct {
	Server  string
	Timeout time.Duration
}

// addTimeoutOption binds the timeout flag to set-config, the only command that
// changes it. Every other command reads the configured value.
func addTimeoutOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().DurationVarP(&options.Timeout, "timeout", "t", 0, "HTTP request timeout")
}

// addServerOption binds the server flag to the commands allowed to change it.
func addServerOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().StringVarP(&options.Server, "server", "s", "", "SeaDB server URL")
}

// validateServerOption normalizes the server flag and reports an unset flag as nil.
func validateServerOption(
	command *cobra.Command,
	options *ConnectionOptions,
) (*string, error) {
	if !command.Flags().Changed("server") {
		return nil, nil
	}
	normalized, err := api.NormalizeServer(options.Server)
	if err != nil {
		return nil, NewUsageError(err)
	}
	return &normalized, nil
}

// validateTimeoutOption rejects a non-positive timeout flag and reports an unset flag as nil.
func validateTimeoutOption(
	command *cobra.Command,
	options *ConnectionOptions,
) (*time.Duration, error) {
	if !command.Flags().Changed("timeout") {
		return nil, nil
	}
	if options.Timeout <= 0 {
		return nil, NewUsageError(errors.New("timeout must be greater than zero"))
	}
	timeout := options.Timeout
	return &timeout, nil
}

func loadClient(withTimeout bool) (*api.Client, error) {
	cfg, err := config.Active()
	if err != nil {
		return nil, err
	}
	if !cfg.LoggedIn() {
		return nil, errors.New("not logged in; run seadb-cli login")
	}
	encoded, err := credential.Get(cfg.Server, cfg.Username)
	if err != nil {
		return nil, fmt.Errorf("read login credential: %w", err)
	}
	var client *api.Client
	if withTimeout {
		client, err = api.NewClient(cfg.Server, cfg.Timeout.Duration())
	} else {
		client, err = api.NewClientWithoutTimeout(cfg.Server)
	}
	if err != nil {
		return nil, err
	}
	client.KeyID = cfg.KeyID
	client.Encoded = encoded
	return client, nil
}

// LoadClient builds the authenticated API client for one command invocation.
func LoadClient() (*api.Client, error) {
	return loadClient(true)
}

// LoadClientWithoutTimeout builds the authenticated API client without an HTTP timeout.
func LoadClientWithoutTimeout() (*api.Client, error) {
	return loadClient(false)
}
