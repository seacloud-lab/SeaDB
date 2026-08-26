package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/spf13/cobra"
)

const userListPageSize = 100

func newUserCommand(input io.Reader, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "user",
		Short:             "Manage SeaDB users",
		ValidArgsFunction: cobra.NoFileCompletions,
		Args:              rejectUnknownSubcommand,
		RunE: func(command *cobra.Command, _ []string) error {
			return command.Help()
		},
	}
	command.AddCommand(
		newUserCreateCommand(input, output),
		newUserListCommand(output),
		newUserSetPasswordCommand(input, output),
		newUserSetRoleCommand(output),
		newUserDeleteCommand(input, output),
	)
	return command
}

func newUserCreateCommand(input io.Reader, output io.Writer) *cobra.Command {
	var password string
	var roles []string
	command := &cobra.Command{
		Use:               "create <username>",
		Short:             "Create a SeaDB user",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			username, err := requireUsername(args[0])
			if err != nil {
				return err
			}
			roles, err := validateRoles(roles)
			if err != nil {
				return err
			}
			password, err := readUserPassword(input, output, password)
			if err != nil {
				return err
			}
			return runUserCreate(command.Context(), output, username, password, roles)
		},
	}
	addUserPasswordOption(command, &password)
	command.Flags().StringArrayVarP(&roles, "role", "r", nil, "user role: admin or default_role")
	return command
}

func newUserListCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "list",
		Short:             "List SeaDB users",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			return runUserList(command.Context(), output)
		},
	}
}

func newUserSetPasswordCommand(input io.Reader, output io.Writer) *cobra.Command {
	var password string
	command := &cobra.Command{
		Use:               "set-password <username>",
		Short:             "Set a SeaDB user password",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			username, err := requireUsername(args[0])
			if err != nil {
				return err
			}
			password, err := readUserPassword(input, output, password)
			if err != nil {
				return err
			}
			return runUserSetPassword(command.Context(), output, username, password)
		},
	}
	addUserPasswordOption(command, &password)
	return command
}

func newUserSetRoleCommand(output io.Writer) *cobra.Command {
	var roles []string
	command := &cobra.Command{
		Use:               "set-role <username>",
		Short:             "Replace a SeaDB user's roles",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			username, err := requireUsername(args[0])
			if err != nil {
				return err
			}
			roles, err := validateRoles(roles)
			if err != nil {
				return err
			}
			if len(roles) == 0 {
				return NewUsageError(errors.New("at least one --role is required"))
			}
			return runUserSetRole(command.Context(), output, username, roles)
		},
	}
	command.Flags().StringArrayVarP(&roles, "role", "r", nil, "user role: admin or default_role")
	return command
}

func newUserDeleteCommand(input io.Reader, output io.Writer) *cobra.Command {
	var yes bool
	command := &cobra.Command{
		Use:               "delete <username>",
		Short:             "Delete a SeaDB user",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			username, err := requireUsername(args[0])
			if err != nil {
				return err
			}
			if !yes {
				confirmed, err := confirmDeletion(input, output, "user", username)
				if err != nil {
					return err
				}
				if !confirmed {
					return writeStatus(output, "OK: user deletion canceled")
				}
			}
			return runUserDelete(command.Context(), output, username)
		},
	}
	command.Flags().BoolVarP(&yes, "yes", "y", false, "delete without interactive confirmation")
	return command
}

// addUserPasswordOption keeps the flag name distinct from login's --password,
// because this value sets another account's password.
func addUserPasswordOption(command *cobra.Command, password *string) {
	command.Flags().StringVarP(password, "pwd", "p", "", "new user password")
}

func runUserCreate(
	ctx context.Context,
	output io.Writer,
	username string,
	password string,
	roles []string,
) error {
	return runClient(func(client *api.Client) error {
		user, err := client.CreateUser(ctx, username, password, roles)
		if err != nil {
			return err
		}
		return writeUserList(output, []api.User{user})
	})
}

func runUserList(ctx context.Context, output io.Writer) error {
	return runClient(func(client *api.Client) error {
		users, err := listAllUsers(ctx, client)
		if err != nil {
			return err
		}
		return writeUserList(output, users)
	})
}

func runUserSetPassword(
	ctx context.Context,
	output io.Writer,
	username string,
	password string,
) error {
	return runClient(func(client *api.Client) error {
		if err := client.UpdateUser(ctx, username, password, nil); err != nil {
			return err
		}
		return writeStatus(output, "OK: user password updated")
	})
}

func runUserSetRole(
	ctx context.Context,
	output io.Writer,
	username string,
	roles []string,
) error {
	return runClient(func(client *api.Client) error {
		if err := client.UpdateUser(ctx, username, "", roles); err != nil {
			return err
		}
		return writeStatus(output, "OK: user roles updated")
	})
}

func runUserDelete(ctx context.Context, output io.Writer, username string) error {
	return runClient(func(client *api.Client) error {
		if err := client.DeleteUser(ctx, username); err != nil {
			return err
		}
		return writeStatus(output, "OK: user deleted")
	})
}

func listAllUsers(ctx context.Context, client *api.Client) ([]api.User, error) {
	var users []api.User
	for offset := 0; ; {
		page, err := client.ListUsersPage(ctx, offset, userListPageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return users, nil
		}
		users = append(users, page...)
		offset += len(page)
	}
}

func writeUserList(writer io.Writer, users []api.User) error {
	if len(users) == 0 {
		return writeStatus(writer, "OK: no users")
	}
	rows := make([]table.Row, 0, len(users))
	for _, user := range users {
		rows = append(rows, table.Row{user.UserName, strings.Join(user.Roles, ",")})
	}
	return WriteTable(writer, table.Row{"USERNAME", "ROLES"}, rows)
}

func validateRoles(roles []string) ([]string, error) {
	validated, err := validateUniqueValues("--role", roles)
	if err != nil {
		return nil, err
	}
	for _, role := range validated {
		if role != api.RoleAdmin && role != api.RoleDefault {
			return nil, NewUsageError(fmt.Errorf("invalid user role %q", role))
		}
	}
	return validated, nil
}

func requireUsername(raw string) (string, error) {
	if raw == "" {
		return "", NewUsageError(errors.New("username is required"))
	}
	return raw, nil
}

func readUserPassword(input io.Reader, output io.Writer, passwordOption string) (string, error) {
	if passwordOption != "" {
		return passwordOption, nil
	}
	prompt := newTerminalPrompter(input, output)
	if !prompt.Interactive() {
		return "", NewUsageError(errors.New("password is required via --pwd when stdin is not interactive"))
	}
	password, err := prompt.ReadPassword("Password: ")
	if err != nil {
		return "", fmt.Errorf("read password: %w", err)
	}
	if password == "" {
		return "", NewUsageError(errors.New("password is required"))
	}
	return password, nil
}
