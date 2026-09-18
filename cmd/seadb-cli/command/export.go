package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
)

// newExportCommand builds the export command, which writes one base to a dump
// file named after the baseRef in the output directory.
func newExportCommand(output io.Writer) *cobra.Command {
	var baseRef string
	var outputDir string

	command := &cobra.Command{
		Use:               "export",
		Short:             "Export a base to a dump file",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if baseRef == "" {
				return NewUsageError(errors.New("--base is required"))
			}
			baseRef, err := parseBaseRef(baseRef)
			if err != nil {
				return err
			}
			if outputDir == "" {
				return NewUsageError(errors.New("--output is required"))
			}

			return runExport(command.Context(), output, baseRef, outputDir)
		},
	}
	command.Flags().StringVarP(&baseRef, "base", "b", "", "target base UUID or name")
	command.Flags().StringVarP(&outputDir, "output", "o", "", "output directory for the dump file")
	return command
}

func runExport(ctx context.Context, output io.Writer, baseRef string, outputDir string) error {
	client, err := LoadClientWithoutTimeout()
	if err != nil {
		return err
	}

	if err := os.MkdirAll(outputDir, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	fileName := strings.ReplaceAll(baseRef, " ", "_")
	fileName = strings.ReplaceAll(fileName, "/", "_")
	path := filepath.Join(outputDir, fileName+".dump")
	tFile, err := os.CreateTemp(outputDir, "."+fileName+".dump.*")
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

	if err := client.ExportBase(ctx, baseRef, tFile); err != nil {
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
