package main

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/command"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/command/sql"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
	"github.com/spf13/cobra"
)

func main() {
	os.Exit(Execute(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// Execute runs the CLI and returns 0 on success, 2 for usage errors, and 1 for
// every other failure.
func Execute(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	configPath, err := config.Path()
	if err != nil {
		writeError(stderr, err)
		return 1
	}

	initializeRuntimeState(configPath)

	options := &command.ConnectionOptions{}
	root := newRootCommand(options, stdin, stdout)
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

// initializeRuntimeState loads the configuration and credential store shared by
// every command. A load failure is reported by config.Active.
func initializeRuntimeState(configPath string) {
	cfg, err := config.Initialize(configPath)
	if err != nil {
		return
	}
	credential.Initialize(cfg.CredentialStore, configPath)
}

func newRootCommand(
	options *command.ConnectionOptions,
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
	root.AddCommand(command.NewCommands(options, stdin, stdout)...)
	root.AddCommand(sql.NewCommand(options, stdin, stdout))
	command.AddBuiltinCommands(root)
	return root
}

func writeError(writer io.Writer, err error) {
	fmt.Fprintf(writer, "Error: %v\n", err)
}
