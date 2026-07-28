package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/command"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
	"github.com/spf13/cobra"
)

func main() {
	os.Exit(Execute(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// Execute runs the CLI and maps command failures to the documented exit codes.
func Execute(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	configStore, err := newConfigStoreFromEnvironment()
	if err != nil {
		writeError(stderr, err)
		return 1
	}

	loginService := login.NewService(configStore, stdin, stdout)
	options := &command.ConnectionOptions{}
	root := newRootCommand(options, loginService, stdin, stdout)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)

	err = command.ValidateCommandPath(root, args)
	if err == nil {
		err = root.Execute()
	}
	if err != nil {
		writeError(stderr, err)
		var usageErr *command.UsageError
		if errors.As(err, &usageErr) {
			return 2
		}
		return 1
	}
	return 0
}

func newRootCommand(
	options *command.ConnectionOptions,
	loginService *login.Service,
	stdin io.Reader,
	stdout io.Writer,
) *cobra.Command {
	root := &cobra.Command{
		Use:           "seadb-cli",
		Short:         "Command-line client for SeaDB",
		SilenceErrors: true,
		SilenceUsage:  true,
		// Reject arguments left at the root after Cobra parsing.
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				return command.NewUsageError(
					fmt.Errorf("unknown command %q for %q", args[0], cmd.CommandPath()),
				)
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return command.NewUsageError(err)
	})
	root.AddCommand(command.NewCommands(options, loginService, stdin, stdout)...)
	command.AddBuiltinCommands(root)
	return root
}

func newConfigStoreFromEnvironment() (*login.ConfigStore, error) {
	path := os.Getenv("SEADB_CONFIG")
	if path == "" {
		var err error
		path, err = login.DefaultConfigPath()
		if err != nil {
			return nil, err
		}
	}
	return login.NewConfigStore(path)
}

func writeError(writer io.Writer, err error) {
	fmt.Fprintf(writer, "Error: %v\n", err)
}
