package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

const completionCommandName = "completion"

// NewCommands builds every command below the seadb-cli root.
func NewCommands(options *ConnectionOptions, service CommandService, input io.Reader, output io.Writer) []*cobra.Command {
	return []*cobra.Command{
		newSetConfigCommand(options, service),
		newLoginCommand(options, service),
		newLogoutCommand(options, service),
		newInstallCommand(service),
		newUninstallCommand(service),
		newSQLCommand(options, service, input, output),
		newBaseCommand(options, service, input, output),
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

func newSetConfigCommand(options *ConnectionOptions, service CommandService) *cobra.Command {
	var credentialStore string
	command := &cobra.Command{
		Use:   "set-config",
		Short: "Update the SeaDB connection configuration",
		Args:  requireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if !command.Flags().Changed("server") &&
				!command.Flags().Changed("timeout") &&
				!command.Flags().Changed("credential-store") {
				return NewUsageError(errors.New("at least one configuration option is required"))
			}
			server, timeout, err := validateConnectionOptions(command, options)
			if err != nil {
				return err
			}
			var parsedCredentialStore *login.StoreType
			if command.Flags().Changed("credential-store") {
				storeType, err := login.ParseStoreType(credentialStore)
				if err != nil {
					return NewUsageError(err)
				}
				parsedCredentialStore = &storeType
			}
			return service.SetConfig(
				command.Context(),
				login.ConfigUpdate{
					Server:          server,
					Timeout:         timeout,
					CredentialStore: parsedCredentialStore,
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

func newLoginCommand(options *ConnectionOptions, service CommandService) *cobra.Command {
	command := &cobra.Command{
		Use:   "login",
		Short: "Log in and save a SeaDB API key",
		Args:  requireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			server, timeout, err := validateConnectionOptions(command, options)
			if err != nil {
				return err
			}
			return service.Login(
				command.Context(),
				server,
				timeout,
			)
		},
	}
	addServerOption(command, options)
	addTimeoutOption(command, options)
	return command
}

func newLogoutCommand(options *ConnectionOptions, service CommandService) *cobra.Command {
	command := &cobra.Command{
		Use:   "logout",
		Short: "Revoke the current API key and clear login state",
		Args:  requireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return service.Logout(
				command.Context(),
				timeout,
			)
		},
	}
	addTimeoutOption(command, options)
	return command
}

func newInstallCommand(service CommandService) *cobra.Command {
	var force bool
	command := &cobra.Command{
		Use:   "install",
		Short: "Install seadb-cli for the current user",
		Args:  requireNoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return service.Install(force)
		},
	}
	command.Flags().BoolVarP(&force, "force", "f", false, "replace an existing installed executable")
	return command
}

func newUninstallCommand(service CommandService) *cobra.Command {
	return &cobra.Command{
		Use:   "uninstall",
		Short: "Uninstall seadb-cli for the current user",
		Args:  requireNoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return service.Uninstall()
		},
	}
}

func newSQLCommand(options *ConnectionOptions, service CommandService, input io.Reader, output io.Writer) *cobra.Command {
	var baseID string
	var statement string
	command := &cobra.Command{
		Use:   "sql",
		Short: "Execute one SQL statement against a SeaDB base",
		Args:  requireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseID == "" {
				return NewUsageError(errors.New("--base is required"))
			}
			parsedBaseID, err := uuid.Parse(baseID)
			if err != nil {
				return NewUsageError(fmt.Errorf("invalid base UUID %q: %w", baseID, err))
			}
			sql, err := readSQL(input, statement, command.Flags().Changed("execute"))
			if err != nil {
				return NewUsageError(err)
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runSQL(
				command.Context(),
				service,
				output,
				parsedBaseID.String(),
				sql,
				timeout,
			)
		},
	}
	command.Flags().StringVarP(&baseID, "base", "b", "", "target base UUID")
	command.Flags().StringVarP(&statement, "execute", "e", "", "SQL statement to execute")
	addTimeoutOption(command, options)
	return command
}

func runSQL(ctx context.Context, service CommandService, output io.Writer, baseID string, sql string, timeout *time.Duration) error {
	session, err := service.LoadSession(timeout)
	if err != nil {
		return err
	}

	response, err := session.Client.Query(ctx, session.Encoded, baseID, sql)
	if err != nil {
		if api.IsInvalidAPIKey(err) {
			return discardRejectedLogin(session, err)
		}
		return err
	}
	return writeQuery(output, response)
}

// discardRejectedLogin clears a credential rejected by SeaDB.
func discardRejectedLogin(session *login.Session, rejected error) error {
	if err := session.DiscardLogin(); err != nil {
		return errors.Join(
			fmt.Errorf("login API key %s is invalid: %w", session.KeyID, rejected),
			fmt.Errorf("clear the local login state: %w", err),
		)
	}
	return fmt.Errorf(
		"login API key %s is invalid, so the local login state was cleared; run seadb-cli login: %w",
		session.KeyID,
		rejected,
	)
}

func readSQL(input io.Reader, statement string, statementChanged bool) (string, error) {
	if statementChanged {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			return "", errors.New("--execute requires a SQL statement")
		}
		return statement, nil
	}

	if descriptor, ok := input.(interface{ Fd() uintptr }); ok &&
		term.IsTerminal(int(descriptor.Fd())) {
		return "", errors.New("SQL statement is required via --execute/-e or stdin")
	}
	data, err := io.ReadAll(input)
	if err != nil {
		return "", fmt.Errorf("read SQL from stdin: %w", err)
	}
	sql := strings.TrimSpace(string(data))
	if sql == "" {
		return "", errors.New("SQL statement is required via --execute/-e or stdin")
	}
	return sql, nil
}
