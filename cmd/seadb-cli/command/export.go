package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
)

// newExportCommand builds the export command, which writes one base to a dump
// file named after the base ID in the output directory.
func newExportCommand(options *ConnectionOptions, output io.Writer) *cobra.Command {
	var baseID string
	var outputDir string

	command := &cobra.Command{
		Use:               "export",
		Short:             "Export a SeaDB base to a dump file",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseID == "" {
				return NewUsageError(errors.New("--base-id is required"))
			}
			if outputDir == "" {
				return NewUsageError(errors.New("--output is required"))
			}

			baseID, err := parseBaseID(baseID)
			if err != nil {
				return err
			}
			timeout, err := ValidateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runExport(command.Context(), output, parsedBaseID.String(), outputDir, timeout)
		},
	}
	command.Flags().StringVar(&baseID, "base-id", "", "source base id")
	command.Flags().StringVar(&outputDir, "output", "", "output directory for the dump file")
	AddTimeoutOption(command, options)
	return command
}

func runExport(ctx context.Context, output io.Writer, baseID string, outputDir string, timeout *time.Duration) error {
	client, err := LoadClient(timeout)
	if err != nil {
		return err
	}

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

	if err := client.ExportBase(ctx, baseID, tFile); err != nil {
		tFile.Close()
		return err
	}
	if err := tFile.Close(); err != nil {
		return fmt.Errorf("failed to close temp file: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	if _, err := fmt.Fprintln(output, path); err != nil {
		return err
	}
	return nil
}
