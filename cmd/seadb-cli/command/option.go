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

// AddTimeoutOption binds the request timeout flag to the commands that send requests.
func AddTimeoutOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().DurationVarP(&options.Timeout, "timeout", "t", 0, "HTTP request timeout")
}

// addServerOption binds the server flag to the commands allowed to change it.
func addServerOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().StringVarP(&options.Server, "server", "s", "", "SeaDB server URL")
}

func validateConnectionOptions(
	command *cobra.Command,
	options *ConnectionOptions,
) (*string, *time.Duration, error) {
	var server *string
	if command.Flags().Changed("server") {
		normalized, err := api.NormalizeServer(options.Server)
		if err != nil {
			return nil, nil, NewUsageError(err)
		}
		server = &normalized
	}
	timeout, err := ValidateTimeoutOption(command, options)
	if err != nil {
		return nil, nil, err
	}
	return server, timeout, nil
}

// ValidateTimeoutOption rejects a non-positive timeout flag and reports an unset flag as nil.
func ValidateTimeoutOption(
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

func configuredTimeout(cfg config.Config, override *time.Duration) time.Duration {
	if override != nil {
		return *override
	}
	return cfg.Timeout.Duration()
}

func loadClient(timeoutOption *time.Duration, withTimeout bool) (*api.Client, error) {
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
		client, err = api.NewClient(cfg.Server, configuredTimeout(*cfg, timeoutOption))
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
func LoadClient(timeoutOption *time.Duration) (*api.Client, error) {
	return loadClient(timeoutOption, true)
}

// LoadClientWithoutTimeout builds the authenticated API client without an HTTP timeout.
func LoadClientWithoutTimeout() (*api.Client, error) {
	return loadClient(nil, false)
}
