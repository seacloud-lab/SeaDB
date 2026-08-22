package command

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

type transferMetadata struct {
	Metadata *importMetadata `json:"metadata"`
}

// importMetadata is the metadata carried in the first JSONL line of a dump.
// Columns and indexes are preserved as raw JSON because the CLI only rewrites
// the template fields.
type importMetadata struct {
	BaseID             string                `json:"base_id"`
	ExportTemplateName string                `json:"export_template_name"`
	ImportTemplateName string                `json:"import_template_name"`
	Tables             []importTableMetadata `json:"tables"`
	TableTemplates     map[string]any        `json:"table_templates,omitempty"`
}

type importTableMetadata struct {
	Name              string          `json:"name"`
	TemplateTableName string          `json:"template_table_name,omitempty"`
	Columns           json.RawMessage `json:"columns"`
	CustomColumns     json.RawMessage `json:"custom_columns"`
	Indexes           json.RawMessage `json:"indexes"`
}

// newImportCommand builds the import command, which creates a new base from a
// dump file.
func newImportCommand(options *ConnectionOptions, output io.Writer) *cobra.Command {
	var inputPath string
	var templateName string
	var tableTemplatesPath string
	var skipTemplate bool

	command := &cobra.Command{
		Use:               "import",
		Short:             "Import a base from a dump file",
		Args:              RequireNoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(command *cobra.Command, _ []string) error {
			if inputPath == "" {
				return NewUsageError(errors.New("--input is required"))
			}

			if skipTemplate && (templateName != "" || tableTemplatesPath != "") {
				return NewUsageError(errors.New("--skip-template cannot be combined with --template-name or --table-templates"))
			}

			timeout, err := ValidateTimeoutOption(command, options)
			if err != nil {
				return err
			}
			return runImport(command.Context(), output, inputPath, templateName, tableTemplatesPath, skipTemplate, timeout)
		},
	}
	command.Flags().StringVarP(&inputPath, "input", "i", "", "dump file to import")
	command.Flags().StringVar(&templateName, "template-name", "", "base template name to use")
	command.Flags().StringVar(&tableTemplatesPath, "table-templates", "", "table to template-table mapping JSON file")
	command.Flags().BoolVar(&skipTemplate, "skip-template", false, "import without using a base template")
	AddTimeoutOption(command, options)
	return command
}

func runImport(ctx context.Context, output io.Writer, inputPath string, templateName string, tableTemplatesPath string, skipTemplate bool, timeout *time.Duration) error {
	file, err := os.Open(inputPath)
	if err != nil {
		return fmt.Errorf("failed to open dump file: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	baseMeta, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("failed to read dump file: %w", err)
	}

	transferMeta, err := rewriteMetadata(baseMeta, templateName, tableTemplatesPath, skipTemplate)
	if err != nil {
		return err
	}
	metadataLine, err := json.Marshal(transferMeta)
	if err != nil {
		return fmt.Errorf("failed to encode dump metadata: %w", err)
	}
	metadataLine = append(metadataLine, '\n')

	client, err := LoadClient(timeout)
	if err != nil {
		return err
	}

	result, err := client.ImportBase(ctx, io.MultiReader(bytes.NewReader(metadataLine), reader))
	if err != nil {
		return err
	}

	if _, err := fmt.Fprintln(output, result.BaseID); err != nil {
		return err
	}
	return nil
}

// rewriteMetadata parses the dump's first line applies the template options.
func rewriteMetadata(baseMeta, templateName, tableTemplatesPath string, skipTemplate bool) (*transferMetadata, error) {
	metadataLine := strings.TrimSpace(baseMeta)
	if metadataLine == "" {
		return nil, errors.New("dump file has no metadata line")
	}

	var transferMeta transferMetadata
	if err := json.Unmarshal([]byte(metadataLine), &transferMeta); err != nil {
		return nil, fmt.Errorf("failed to parse dump metadata: %w", err)
	}
	if transferMeta.Metadata == nil {
		return nil, errors.New("no metadata field")
	}

	metadata := transferMeta.Metadata
	metadata.ImportTemplateName = metadata.ExportTemplateName

	if skipTemplate {
		metadata.ExportTemplateName = ""
		metadata.ImportTemplateName = ""
		metadata.TableTemplates = nil
		for i := range metadata.Tables {
			metadata.Tables[i].TemplateTableName = ""
		}
		return &transferMeta, nil
	}

	if templateName != "" {
		if metadata.ExportTemplateName == "" || metadata.ExportTemplateName == templateName {
			metadata.ImportTemplateName = templateName
		} else {
			return nil, fmt.Errorf("imported and exported template names do not match")
		}
	}

	if tableTemplatesPath != "" {
		tableTemplates, err := readTableTemplates(tableTemplatesPath)
		if err != nil {
			return nil, err
		}
		metadata.TableTemplates = tableTemplates
	}

	return &transferMeta, nil
}

func readTableTemplates(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read table templates file: %w", err)
	}

	var tableTemplates map[string]any
	if err := json.Unmarshal(data, &tableTemplates); err != nil {
		return nil, fmt.Errorf("parse table templates file: %w", err)
	}
	return tableTemplates, nil
}
