package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/spf13/cobra"
)

// newExportCommand builds the export command, which writes one base to a dump
// file named after the base ID in the output directory.
func newExportCommand(output io.Writer) *cobra.Command {
	var baseID string
	var outputDir string

	command := &cobra.Command{
		Use:               "export",
		Short:             "Export a base to a dump file",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseID == "" {
				return NewUsageError(errors.New("--base is required"))
			}
			if outputDir == "" {
				return NewUsageError(errors.New("--output is required"))
			}

			baseID, err := parseBaseID(baseID)
			if err != nil {
				return err
			}
			return runExport(command.Context(), output, baseID, outputDir)
		},
	}
	command.Flags().StringVarP(&baseID, "base", "b", "", "target base UUID")
	command.Flags().StringVarP(&outputDir, "output", "o", "", "output directory for the dump file")
	return command
}

func runExport(ctx context.Context, output io.Writer, baseID string, outputDir string) error {
	if err := os.MkdirAll(outputDir, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	path := filepath.Join(outputDir, baseID+".dump")
	tFile, err := os.CreateTemp(outputDir, "."+baseID+".dump.*")
	if err != nil {
		return fmt.Errorf("failed to create temporary file: %w", err)
	}
	tempPath := tFile.Name()

	success := false
	defer func() {
		if !success {
			os.Remove(tempPath)
		}
	}()

	if err := runClient(func(client *api.Client) error {
		return client.ExportBase(ctx, baseID, tFile)
	}); err != nil {
		tFile.Close()
		return err
	}
	if err := tFile.Close(); err != nil {
		return fmt.Errorf("failed to close temp file: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	success = true

	if _, err := fmt.Fprintln(output, path); err != nil {
		return err
	}
	return nil
}
