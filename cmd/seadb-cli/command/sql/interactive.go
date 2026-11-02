package sql

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"golang.org/x/term"
)

func runInteractiveSQL(ctx context.Context, input io.Reader, output, errorOutput io.Writer, client *api.Client, baseID string) error {
	if _, err := fmt.Fprintln(output, "SeaDB SQL terminal. End a line with ';' to run the SQL. Type exit, quit, or press Ctrl+D to leave."); err != nil {
		return err
	}
	reader := bufio.NewReader(input)
	var pending strings.Builder
	for {
		prompt := "seadb> "
		if pending.Len() > 0 {
			prompt = "> "
		}
		if _, err := fmt.Fprint(output, prompt); err != nil {
			return err
		}
		line, readErr := reader.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read SQL from terminal: %w", readErr)
		}
		if pending.Len() == 0 && isExitCommand(line) {
			return nil
		}
		if pending.Len() > 0 || strings.TrimSpace(line) != "" {
			pending.WriteString(line)
		}
		if statement := strings.TrimSpace(pending.String()); strings.HasSuffix(statement, ";") {
			pending.Reset()
			response, err := client.Query(ctx, baseID, statement)
			if err != nil {
				if _, writeErr := fmt.Fprintf(errorOutput, "Error: %v\n", err); writeErr != nil {
					return writeErr
				}
			} else if err := writeQuery(output, response); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			_, err := fmt.Fprintln(output)
			return err
		}
	}
}

func isExitCommand(line string) bool {
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "exit", "exit;", "quit", "quit;":
		return true
	}
	return false
}

func isTerminalInput(input io.Reader) bool {
	descriptor, ok := input.(interface{ Fd() uintptr })
	return ok && term.IsTerminal(int(descriptor.Fd()))
}
