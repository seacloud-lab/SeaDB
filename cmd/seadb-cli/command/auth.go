package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/spf13/cobra"
)

func newAuthCommand(output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "auth",
		Short:             "Create scoped SeaDB authorization tokens",
		ValidArgsFunction: cobra.NoFileCompletions,
		Args:              rejectUnknownSubcommand,
		RunE: func(command *cobra.Command, _ []string) error {
			return command.Help()
		},
	}
	command.AddCommand(newAuthCreateTokenCommand(output))
	return command
}

func newAuthCreateTokenCommand(output io.Writer) *cobra.Command {
	var tables []string
	var permissions []string
	command := &cobra.Command{
		Use:               "create-token <base-uuid>",
		Short:             "Create a base-scoped JWT token",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseID, err := parseBaseID(args[0])
			if err != nil {
				return err
			}
			tables, err := validateUniqueValues("--table", tables)
			if err != nil {
				return err
			}
			if len(tables) == 0 {
				return NewUsageError(errors.New("at least one --table is required"))
			}
			permissions, err := validatePermissions(permissions)
			if err != nil {
				return err
			}
			if len(permissions) == 0 {
				return NewUsageError(errors.New("at least one --permission is required"))
			}
			return runAuthCreateToken(command.Context(), output, baseID, tables, permissions)
		},
	}
	// Table patterns may contain commas, so repeated flags must not be split on them.
	command.Flags().StringArrayVarP(&tables, "table", "t", nil, "allowed table name or wildcard pattern")
	command.Flags().StringArrayVarP(
		&permissions,
		"permission",
		"p",
		nil,
		"permission: read, read-write, or all",
	)
	return command
}

func runAuthCreateToken(
	ctx context.Context,
	output io.Writer,
	baseID string,
	tables []string,
	permissions []string,
) error {
	return runClient(func(client *api.Client) error {
		token, err := client.CreateJWTToken(ctx, baseID, tables, permissions)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(output, token)
		return err
	})
}

func validatePermissions(permissions []string) ([]string, error) {
	validated, err := validateUniqueValues("--permission", permissions)
	if err != nil {
		return nil, err
	}
	for _, permission := range validated {
		if permission != api.PermissionRead &&
			permission != api.PermissionReadWrite &&
			permission != api.PermissionAll {
			return nil, NewUsageError(fmt.Errorf("invalid permission %q", permission))
		}
	}
	return validated, nil
}

func validateUniqueValues(option string, values []string) ([]string, error) {
	validated := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			return nil, NewUsageError(fmt.Errorf("%s value must not be empty", option))
		}
		if slices.Contains(validated, value) {
			return nil, NewUsageError(fmt.Errorf("duplicate %s value %q", option, value))
		}
		validated = append(validated, value)
	}
	return validated, nil
}
