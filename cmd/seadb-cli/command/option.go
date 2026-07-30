package command

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
	"github.com/spf13/cobra"
)

// ConnectionOptions holds shared connection flag values.
type ConnectionOptions struct {
	Server  string
	Timeout time.Duration
}

// UsageError marks command-line validation failures.
type UsageError struct {
	Err error
}

func (e *UsageError) Error() string {
	return e.Err.Error()
}

func (e *UsageError) Unwrap() error {
	return e.Err
}

// CommandService provides operations used by CLI commands.
type CommandService interface {
	SetConfig(
		ctx context.Context,
		update login.ConfigUpdate,
	) error
	Login(
		ctx context.Context,
		server *string,
		timeout *time.Duration,
	) error
	Logout(
		ctx context.Context,
		timeout *time.Duration,
	) error
	Install(force bool) error
	Uninstall() error
	LoadSession(
		timeout *time.Duration,
	) (*login.Session, error)
}

// addTimeoutOption binds the request timeout flag to the commands that send requests.
func addTimeoutOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().DurationVarP(&options.Timeout, "timeout", "t", 0, "HTTP request timeout")
}

// addServerOption binds the server flag to the commands allowed to change it.
func addServerOption(command *cobra.Command, options *ConnectionOptions) {
	command.Flags().StringVarP(&options.Server, "server", "s", "", "SeaDB server URL")
}

// NewUsageError wraps err as a command-line validation failure.
func NewUsageError(err error) error {
	return &UsageError{Err: err}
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
	timeout, err := validateTimeoutOption(command, options)
	if err != nil {
		return nil, nil, err
	}
	return server, timeout, nil
}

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

func requireNoArgs(_ *cobra.Command, args []string) error {
	if len(args) != 0 {
		return NewUsageError(fmt.Errorf("accepts no arguments, received %d", len(args)))
	}
	return nil
}
