package command

import (
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"
)

const completionCommandName = "completion"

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

// NewUsageError wraps err as a command-line validation failure.
func NewUsageError(err error) error {
	return &UsageError{Err: err}
}

// NewCommands builds the commands implemented directly in this package.
func NewCommands(options *ConnectionOptions, input io.Reader, output io.Writer) []*cobra.Command {
	return []*cobra.Command{
		newSetConfigCommand(options, output),
		newLoginCommand(options, input, output),
		newLogoutCommand(options, output),
		newInstallCommand(output),
		newUninstallCommand(output),
		newBaseCommand(options, input, output),
		newExportCommand(options, output),
		newImportCommand(options, output),
	}
}

// AddBuiltinCommands registers help and completion with usage validation.
func AddBuiltinCommands(root *cobra.Command) {
	root.SetHelpCommand(newHelpCommand())
	root.InitDefaultHelpCmd()
	root.InitDefaultCompletionCmd()

	for _, child := range root.Commands() {
		if child.Name() != completionCommandName {
			continue
		}
		// Cobra skips argument validation when a command has no run function.
		child.RunE = func(command *cobra.Command, _ []string) error {
			return command.Help()
		}
		useUsageErrors(child)
	}
}

// ValidateCommandPath rejects unknown commands before Cobra handles help flags.
func ValidateCommandPath(root *cobra.Command, args []string) error {
	if len(args) == 0 {
		return nil
	}
	name := args[0]
	// Leave flags and hidden completion commands to Cobra.
	if strings.HasPrefix(name, "-") || strings.HasPrefix(name, "__") {
		return nil
	}
	for _, child := range root.Commands() {
		if child.Name() == name || child.HasAlias(name) {
			return nil
		}
	}
	return NewUsageError(fmt.Errorf("unknown command %q for %q", name, root.CommandPath()))
}

// RequireNoArgs classifies unexpected positional arguments as a usage error.
func RequireNoArgs(_ *cobra.Command, args []string) error {
	if len(args) != 0 {
		return NewUsageError(fmt.Errorf("accepts no arguments, received %d", len(args)))
	}
	return nil
}

// requireExactArgs classifies Cobra's exact-argument validation as a usage error.
func requireExactArgs(count int) cobra.PositionalArgs {
	validate := cobra.ExactArgs(count)
	return func(command *cobra.Command, args []string) error {
		if err := validate(command, args); err != nil {
			return NewUsageError(err)
		}
		return nil
	}
}

func newHelpCommand() *cobra.Command {
	return &cobra.Command{
		Use:               "help [command]",
		Short:             "Help about any command",
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			target, remaining, err := command.Root().Find(args)
			if err != nil || target == nil || len(remaining) > 0 {
				return NewUsageError(
					fmt.Errorf("unknown help topic %q", strings.Join(args, " ")),
				)
			}
			target.InitDefaultHelpFlag()
			return target.Help()
		},
	}
}

func useUsageErrors(command *cobra.Command) {
	if validate := command.Args; validate != nil {
		command.Args = func(command *cobra.Command, args []string) error {
			if err := validate(command, args); err != nil {
				return NewUsageError(err)
			}
			return nil
		}
	}
	for _, child := range command.Commands() {
		useUsageErrors(child)
	}
}
