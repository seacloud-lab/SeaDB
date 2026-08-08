package sql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	clicommand "github.com/seafileltd/sea-db/cmd/seadb-cli/command"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

// NewCommand builds the SQL command.
func NewCommand(options *clicommand.ConnectionOptions, input io.Reader, output io.Writer) *cobra.Command {
	var baseID string
	var statement string
	command := &cobra.Command{
		Use:   "sql",
		Short: "Execute one SQL statement against a SeaDB base",
		Args:  clicommand.RequireNoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseID == "" {
				return clicommand.NewUsageError(errors.New("--base is required"))
			}
			parsedBaseID, err := uuid.Parse(baseID)
			if err != nil {
				return clicommand.NewUsageError(fmt.Errorf("invalid base UUID %q: %w", baseID, err))
			}
			statement, err := readSQL(input, statement, command.Flags().Changed("execute"))
			if err != nil {
				return clicommand.NewUsageError(err)
			}
			timeout, err := clicommand.ValidateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runSQL(
				command.Context(),
				output,
				parsedBaseID.String(),
				statement,
				timeout,
			)
		},
	}
	command.Flags().StringVarP(&baseID, "base", "b", "", "target base UUID")
	command.Flags().StringVarP(&statement, "execute", "e", "", "SQL statement to execute")
	clicommand.AddTimeoutOption(command, options)
	return command
}

func runSQL(
	ctx context.Context,
	output io.Writer,
	baseID string,
	statement string,
	timeout *time.Duration,
) error {
	session, err := clicommand.LoadSession(timeout)
	if err != nil {
		return err
	}

	response, err := session.Client.Query(ctx, session.Encoded, baseID, statement)
	if err != nil {
		if api.IsInvalidAPIKey(err) {
			return clicommand.DiscardRejectedLogin(session, err)
		}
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

	if descriptor, ok := input.(interface{ Fd() uintptr }); ok &&
		term.IsTerminal(int(descriptor.Fd())) {
		return "", errors.New("SQL statement is required via --execute/-e or stdin")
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
