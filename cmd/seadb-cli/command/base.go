package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/utils"
	"github.com/spf13/cobra"
)

const (
	baseListScopeMine = "mine"
	baseListScopeAll  = "all"

	// /api/v1/bases falls back to 10 bases per page when limit is omitted.
	allBaseListPageSize = 100
)

func newBaseCommand(input io.Reader, output io.Writer) *cobra.Command {
	command := &cobra.Command{
		Use:               "base",
		Short:             "Manage SeaDB bases",
		ValidArgsFunction: cobra.NoFileCompletions,
		Args:              rejectUnknownSubcommand,
		RunE: func(command *cobra.Command, _ []string) error {
			return command.Help()
		},
	}

	command.AddCommand(
		newBaseCreateCommand(output),
		newBaseListCommand(output),
		newBaseStatsCommand(output),
		newBaseMetadataCommand(output),
		newBaseDeleteCommand(input, output),
		newBaseSetOwnerCommand(output),
		newBaseSetIDCommand(output),
		newBaseSetNameCommand(output),
	)
	return command
}

func newBaseCreateCommand(output io.Writer) *cobra.Command {
	var baseName string
	command := &cobra.Command{
		Use:               "create",
		Short:             "Create a SeaDB base",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseName != "" {
				if err := utils.ValidateBaseName(baseName); err != nil {
					return NewUsageError(err)
				}
			}
			return runBaseCreate(command.Context(), output, baseName)
		},
	}
	command.Flags().StringVarP(&baseName, "name", "n", "", "base name")
	return command
}

func newBaseListCommand(output io.Writer) *cobra.Command {
	scope := baseListScopeMine
	command := &cobra.Command{
		Use:               "list",
		Short:             "List SeaDB bases",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if scope != baseListScopeMine && scope != baseListScopeAll {
				return NewUsageError(fmt.Errorf("invalid base list scope %q", scope))
			}
			return runBaseList(command.Context(), output, scope)
		},
	}
	command.Flags().StringVarP(&scope, "scope", "s", baseListScopeMine, "base list scope: mine or all")
	return command
}

func newBaseStatsCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "stats <base>",
		Short:             "Show base statistics as JSON",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			return runBaseStats(command.Context(), output, baseRef)
		},
	}
}

func newBaseMetadataCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "metadata <base>",
		Short:             "Show base metadata as JSON",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			return runBaseMetadata(command.Context(), output, baseRef)
		},
	}
}

func newBaseDeleteCommand(input io.Reader, output io.Writer) *cobra.Command {
	var yes bool
	command := &cobra.Command{
		Use:               "delete <base>",
		Short:             "Delete a SeaDB base",
		Args:              requireExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			if !yes {
				confirmed, err := confirmDeletion(input, output, "base", baseRef)
				if err != nil {
					return err
				}
				if !confirmed {
					return writeStatus(output, "OK: base deletion canceled")
				}
			}
			return runBaseDelete(command.Context(), output, baseRef)
		},
	}
	command.Flags().BoolVarP(&yes, "yes", "y", false, "delete without interactive confirmation")
	return command
}

func newBaseSetOwnerCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "set-owner <base> <username>",
		Short:             "Set a base owner",
		Args:              requireExactArgs(2),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			// Preserve the username exactly; the server owns identity validation.
			username := args[1]
			if username == "" {
				return NewUsageError(errors.New("username is required"))
			}
			return runBaseSetOwner(command.Context(), output, baseRef, username)
		},
	}
}

func newBaseSetIDCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "set-id <base> <new-uuid>",
		Short:             "Set a base id",
		Args:              requireExactArgs(2),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			newBaseID, err := parseBaseID(args[1])
			if err != nil {
				return err
			}

			if strings.EqualFold(baseRef, newBaseID) {
				return NewUsageError(errors.New("new base id must be different from current base id"))
			}
			return runBaseSetID(command.Context(), output, baseRef, newBaseID)
		},
	}
}

func newBaseSetNameCommand(output io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:               "set-name <base> <name>",
		Short:             "Set a base name",
		Args:              requireExactArgs(2),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, args []string) error {
			baseRef, err := parseBaseRef(args[0])
			if err != nil {
				return err
			}
			name := args[1]
			if err := utils.ValidateBaseName(name); err != nil {
				return NewUsageError(err)
			}
			return runBaseSetName(command.Context(), output, baseRef, name)
		},
	}
}

func runBaseCreate(ctx context.Context, output io.Writer, baseName string) error {
	baseID := uuid.New().String()
	return runClient(func(client *api.Client) error {
		if baseName != "" {
			if err := client.CreateBaseWithName(ctx, baseID, baseName); err != nil {
				return err
			}
		} else if err := client.CreateBase(ctx, baseID); err != nil {
			return err
		}
		_, err := fmt.Fprintln(output, baseID)
		return err
	})
}

func runBaseList(ctx context.Context, output io.Writer, scope string) error {
	return runClient(func(client *api.Client) error {
		if scope == baseListScopeAll {
			bases, err := listAllBases(ctx, client)
			if err != nil {
				return err
			}
			return writeAllBaseList(output, bases)
		}

		bases, err := client.ListUserBases(ctx)
		if err != nil {
			return err
		}
		return writeUserBaseList(output, bases)
	})
}

func runBaseStats(ctx context.Context, output io.Writer, baseRef string) error {
	return runClient(func(client *api.Client) error {
		data, err := client.BaseStats(ctx, baseRef)
		if err != nil {
			return err
		}
		return writeRawJSON(output, data)
	})
}

func runBaseMetadata(ctx context.Context, output io.Writer, baseRef string) error {
	return runClient(func(client *api.Client) error {
		data, err := client.BaseMetadata(ctx, baseRef)
		if err != nil {
			return err
		}
		return writeRawJSON(output, data)
	})
}

func runBaseDelete(ctx context.Context, output io.Writer, baseRef string) error {
	return runClient(func(client *api.Client) error {
		if err := client.DeleteBase(ctx, baseRef); err != nil {
			return err
		}
		return writeStatus(output, "OK: base deleted")
	})
}

func runBaseSetOwner(ctx context.Context, output io.Writer, baseRef string, username string) error {
	return runClient(func(client *api.Client) error {
		if err := client.SetBaseOwner(ctx, baseRef, username); err != nil {
			return err
		}
		return writeStatus(output, "OK: base owner updated")
	})
}

func runBaseSetID(ctx context.Context, output io.Writer, baseRef string, newBaseID string) error {
	return runClient(func(client *api.Client) error {
		if err := client.SetBaseID(ctx, baseRef, newBaseID); err != nil {
			return err
		}
		return writeStatus(output, "OK: base id updated")
	})
}

func runBaseSetName(ctx context.Context, output io.Writer, baseRef string, baseName string) error {
	return runClient(func(client *api.Client) error {
		if err := client.SetBaseName(ctx, baseRef, baseName); err != nil {
			return err
		}
		return writeStatus(output, "OK: base name updated")
	})
}

// listAllBases follows the paged admin endpoint until it returns an empty page.
func listAllBases(ctx context.Context, client *api.Client) ([]api.BaseStat, error) {
	var bases []api.BaseStat
	for offset := 0; ; {
		page, err := client.ListAllBasesPage(ctx, offset, allBaseListPageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return bases, nil
		}
		bases = append(bases, page...)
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
	return WriteTable(writer, table.Row{"BASE ID"}, rows)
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
	return WriteTable(writer, table.Row{"BASE ID", "STORAGE", "ROWS"}, rows)
}

// writeRawJSON prints an API response whose schema the CLI does not decode.
func writeRawJSON(writer io.Writer, data json.RawMessage) error {
	_, err := fmt.Fprintln(writer, string(data))
	return err
}

func writeStatus(writer io.Writer, message string) error {
	_, err := fmt.Fprintln(writer, message)
	return err
}

// parseBaseRef normalizes valid UUID text to canonical form, or validates that the
// base name conforms to the base name whitelist.
func parseBaseRef(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", NewUsageError(errors.New("base reference is required"))
	}

	if raw == "template" {
		return raw, nil
	}

	baseID, err := uuid.Parse(raw)
	if err == nil {
		return baseID.String(), nil
	}

	return raw, nil
}

// parseBaseID normalizes accepted UUID text to the canonical lowercase route form.
func parseBaseID(raw string) (string, error) {
	baseID, err := uuid.Parse(raw)
	if err != nil {
		return "", NewUsageError(fmt.Errorf("invalid base UUID %q: %w", raw, err))
	}
	return baseID.String(), nil
}
