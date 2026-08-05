package command

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

const (
	baseListScopeMine = "mine"
	baseListScopeAll  = "all"

	// Use an explicit page size because /api/v1/bases defaults to 10 rows.
	allBaseListPageSize = 100
)

func newBaseCommand(options *ConnectionOptions, service CommandService, input io.Reader, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "base",
		Short:             "Manage SeaDB bases",
		ValidArgsFunction: cobra.NoFileCompletions,
		// Cobra falls back to the parent when no subcommand matches.
		Args: func(command *cobra.Command, args []string) error {
			if len(args) > 0 {
				return NewUsageError(
					fmt.Errorf("unknown command %q for %q", args[0], command.CommandPath()),
				)
			}
			return nil
		},
		RunE: func(command *cobra.Command, _ []string) error {
			return command.Help()
		},
	}

	command.AddCommand(
		newBaseCreateCommand(options, service, output),
		newBaseListCommand(options, service, output),
		newBaseStatsCommand(options, service, output),
		newBaseMetadataCommand(options, service, output),
		newBaseDeleteCommand(options, service, input, output),
		newBaseSetOwnerCommand(options, service, output),
	)
	return command
}

func newBaseCreateCommand(options *ConnectionOptions, service CommandService, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "create",
		Short:             "Create a SeaDB base",
		Args:              requireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runBaseCreate(command.Context(), service, output, timeout)
		},
	}
	addTimeoutOption(command, options)
	return command
}

func newBaseListCommand(options *ConnectionOptions, service CommandService, output io.Writer) *cobra.Command {
	scope := baseListScopeMine
	command := &cobra.Command{
		Use:               "list",
		Short:             "List SeaDB bases",
		Args:              requireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if scope != baseListScopeMine && scope != baseListScopeAll {
				return NewUsageError(fmt.Errorf("invalid base list scope %q", scope))
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runBaseList(command.Context(), service, output, scope, timeout)
		},
	}
	command.Flags().StringVarP(&scope, "scope", "s", baseListScopeMine, "base list scope: mine or all")
	addTimeoutOption(command, options)
	return command
}

func newBaseStatsCommand(options *ConnectionOptions, service CommandService, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "stats <uuid>",
		Short:             "Show base statistics as JSON",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseID, err := parseBaseID(args[0])
			if err != nil {
				return err
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runBaseStats(command.Context(), service, output, baseID, timeout)
		},
	}
	addTimeoutOption(command, options)
	return command
}

func newBaseMetadataCommand(options *ConnectionOptions, service CommandService, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "metadata <uuid>",
		Short:             "Show base metadata as JSON",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseID, err := parseBaseID(args[0])
			if err != nil {
				return err
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runBaseMetadata(command.Context(), service, output, baseID, timeout)
		},
	}
	addTimeoutOption(command, options)
	return command
}

func newBaseDeleteCommand(options *ConnectionOptions, service CommandService, input io.Reader, output io.Writer) *cobra.Command {
	var yes bool
	command := &cobra.Command{
		Use:               "delete <uuid>",
		Short:             "Delete a SeaDB base",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseID, err := parseBaseID(args[0])
			if err != nil {
				return err
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			if !yes {
				confirmed, err := confirmBaseDelete(input, output, baseID)
				if err != nil {
					return err
				}
				if !confirmed {
					return writeStatus(output, "OK: base deletion canceled")
				}
			}
			return runBaseDelete(command.Context(), service, output, baseID, timeout)
		},
	}
	command.Flags().BoolVarP(&yes, "yes", "y", false, "delete without interactive confirmation")
	addTimeoutOption(command, options)
	return command
}

func newBaseSetOwnerCommand(options *ConnectionOptions, service CommandService, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "set-owner <uuid> <username>",
		Short:             "Set a base owner",
		Args:              requireExactArgs(2),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseID, err := parseBaseID(args[0])
			if err != nil {
				return err
			}
			// Preserve the username exactly; the server owns identity validation.
			username := args[1]
			if username == "" {
				return NewUsageError(errors.New("username is required"))
			}
			timeout, err := validateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runBaseSetOwner(command.Context(), service, output, baseID, username, timeout)
		},
	}
	addTimeoutOption(command, options)
	return command
}

func runBaseCreate(ctx context.Context, service CommandService, output io.Writer, timeout *time.Duration) error {
	baseID := uuid.New().String()
	return runBaseSession(service, timeout, func(session *login.Session) error {
		if err := session.Client.CreateBase(ctx, session.Encoded, baseID); err != nil {
			return err
		}
		_, err := fmt.Fprintln(output, baseID)
		return err
	})
}

func runBaseList(ctx context.Context, service CommandService, output io.Writer, scope string, timeout *time.Duration) error {
	return runBaseSession(service, timeout, func(session *login.Session) error {
		if scope == baseListScopeAll {
			bases, err := listAllBases(ctx, session)
			if err != nil {
				return err
			}
			return writeAllBaseList(output, bases)
		}

		bases, err := session.Client.ListUserBases(ctx, session.Encoded)
		if err != nil {
			return err
		}
		return writeUserBaseList(output, bases)
	})
}

func runBaseStats(ctx context.Context, service CommandService, output io.Writer, baseID string, timeout *time.Duration) error {
	return runBaseSession(service, timeout, func(session *login.Session) error {
		data, err := session.Client.BaseStats(ctx, session.Encoded, baseID)
		if err != nil {
			return err
		}
		return writeRawJSON(output, data)
	})
}

func runBaseMetadata(ctx context.Context, service CommandService, output io.Writer, baseID string, timeout *time.Duration) error {
	return runBaseSession(service, timeout, func(session *login.Session) error {
		data, err := session.Client.BaseMetadata(ctx, session.Encoded, baseID)
		if err != nil {
			return err
		}
		return writeRawJSON(output, data)
	})
}

func runBaseDelete(ctx context.Context, service CommandService, output io.Writer, baseID string, timeout *time.Duration) error {
	return runBaseSession(service, timeout, func(session *login.Session) error {
		if err := session.Client.DeleteBase(ctx, session.Encoded, baseID); err != nil {
			return err
		}
		return writeStatus(output, "OK: base deleted")
	})
}

func runBaseSetOwner(
	ctx context.Context,
	service CommandService,
	output io.Writer,
	baseID string,
	username string,
	timeout *time.Duration,
) error {
	return runBaseSession(service, timeout, func(session *login.Session) error {
		if err := session.Client.SetBaseOwner(ctx, session.Encoded, baseID, username); err != nil {
			return err
		}
		return writeStatus(output, "OK: base owner updated")
	})
}

// runBaseSession keeps base commands aligned with SQL's invalid-key cleanup.
func runBaseSession(service CommandService, timeout *time.Duration, run func(*login.Session) error) error {
	session, err := service.LoadSession(timeout)
	if err != nil {
		return err
	}
	if err := run(session); err != nil {
		if api.IsInvalidAPIKey(err) {
			return discardRejectedLogin(session, err)
		}
		return err
	}
	return nil
}

// listAllBases follows the paged admin endpoint until it returns an empty page.
func listAllBases(ctx context.Context, session *login.Session) ([]api.BaseStat, error) {
	var bases []api.BaseStat
	for offset := 0; ; {
		page, err := session.Client.ListAllBasesPage(ctx, session.Encoded, offset, allBaseListPageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return bases, nil
		}
		bases = append(bases, page...)
		// Advance by the returned count because the server may cap the requested limit.
		offset += len(page)
	}
}

func writeUserBaseList(writer io.Writer, bases []string) error {
	if len(bases) == 0 {
		return writeStatus(writer, "OK: no bases")
	}
	rows := make([]table.Row, 0, len(bases))
	for _, baseID := range bases {
		rows = append(rows, table.Row{baseID})
	}
	return writeTable(writer, table.Row{"BASE ID"}, rows)
}

func writeAllBaseList(writer io.Writer, bases []api.BaseStat) error {
	if len(bases) == 0 {
		return writeStatus(writer, "OK: no bases")
	}
	rows := make([]table.Row, 0, len(bases))
	for _, base := range bases {
		rows = append(rows, table.Row{
			base.ID,
			strconv.FormatFloat(base.Storage, 'f', -1, 64),
			strconv.FormatFloat(base.Rows, 'f', -1, 64),
		})
	}
	return writeTable(writer, table.Row{"BASE ID", "STORAGE", "ROWS"}, rows)
}

// writeRawJSON preserves endpoint-specific JSON without coupling the CLI to either schema.
func writeRawJSON(writer io.Writer, data json.RawMessage) error {
	_, err := fmt.Fprintln(writer, string(data))
	return err
}

func writeStatus(writer io.Writer, message string) error {
	_, err := fmt.Fprintln(writer, message)
	return err
}

// parseBaseID normalizes accepted UUID text to the canonical lowercase route form.
func parseBaseID(raw string) (string, error) {
	baseID, err := uuid.Parse(raw)
	if err != nil {
		return "", NewUsageError(fmt.Errorf("invalid base UUID %q: %w", raw, err))
	}
	return baseID.String(), nil
}

// confirmBaseDelete requires explicit terminal confirmation unless --yes was set.
func confirmBaseDelete(input io.Reader, output io.Writer, baseID string) (bool, error) {
	descriptor, ok := input.(interface{ Fd() uintptr })
	if !ok || !term.IsTerminal(int(descriptor.Fd())) {
		return false, NewUsageError(errors.New("base delete requires --yes when stdin is not interactive"))
	}

	if _, err := fmt.Fprintf(output, "Delete base %s? [y/N]: ", baseID); err != nil {
		return false, err
	}
	line, err := bufio.NewReader(input).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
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
