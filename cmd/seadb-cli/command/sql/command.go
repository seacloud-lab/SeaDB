package sql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/google/uuid"
	clicommand "github.com/seafileltd/sea-db/cmd/seadb-cli/command"
	"github.com/spf13/cobra"
)

// NewCommand builds the SQL command.
func NewCommand(input io.Reader, output io.Writer) *cobra.Command {
	var baseID string
	var statement string
	var template bool
	command := &cobra.Command{
		Use:   "sql",
		Short: "Execute SQL or open an interactive SQL terminal",
		Long: "Execute SQL against a SeaDB base. Without --execute, terminal input opens an\n" +
			"interactive prompt; piped input is read until EOF and executed once.\n" +
			"At the prompt, end each statement with ';'; a statement may span lines.\n" +
			"Use exit, quit, or Ctrl+D to leave.",
		Args: clicommand.RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if command.Flags().Changed("base") && command.Flags().Changed("template") {
				return clicommand.NewUsageError(errors.New("--base and --template cannot be used together"))
			}
			targetBaseID := "template"
			if !template {
				if baseID == "" {
					return clicommand.NewUsageError(errors.New("--base or --template is required"))
				}
				parsedBaseID, err := uuid.Parse(baseID)
				if err != nil {
					return clicommand.NewUsageError(fmt.Errorf("invalid base UUID %q: %w", baseID, err))
				}
				targetBaseID = parsedBaseID.String()
			}
			statementChanged := command.Flags().Changed("execute")
			if !statementChanged && isTerminalInput(input) {
				client, err := clicommand.LoadClient()
				if err != nil {
					return err
				}
				return runInteractiveSQL(command.Context(), input, output, command.ErrOrStderr(), client, targetBaseID)
			}
			statement, err := readSQL(input, statement, statementChanged)
			if err != nil {
				return clicommand.NewUsageError(err)
			}
			return runSQL(command.Context(), output, targetBaseID, statement)
		},
	}
	command.Flags().StringVarP(&baseID, "base", "b", "", "target base UUID")
	command.Flags().BoolVar(&template, "template", false, "manage template tables (mutually exclusive with --base)")
	command.Flags().StringVarP(&statement, "execute", "e", "", "SQL statement to execute")
	return command
}

func runSQL(ctx context.Context, output io.Writer, baseID string, statement string) error {
	client, err := clicommand.LoadClient()
	if err != nil {
		return err
	}

	response, err := client.Query(ctx, baseID, statement)
	if err != nil {
		return err
	}
	return writeQuery(output, response)
}

func readSQL(input io.Reader, statement string, statementChanged bool) (string, error) {
	if statementChanged {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			return "", errors.New("--execute requires a SQL statement")
		}
		return statement, nil
	}

	data, err := io.ReadAll(input)
	if err != nil {
		return "", fmt.Errorf("read SQL from stdin: %w", err)
	}
	statement = strings.TrimSpace(string(data))
	if statement == "" {
		return "", errors.New("SQL statement is required via --execute/-e or stdin")
	}
	return statement, nil
}
