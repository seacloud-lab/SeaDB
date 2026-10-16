package sql

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"golang.org/x/term"
)

func runInteractiveSQL(ctx context.Context, input io.Reader, output, errorOutput io.Writer, client *api.Client, baseID string) error {
	if _, err := fmt.Fprintln(output, "SeaDB SQL terminal. End each statement with ';'. Type exit, quit, or press Ctrl+D to leave."); err != nil {
		return err
	}
	reader := bufio.NewReader(input)
	splitter := statementSplitter{}
	for {
		if _, err := fmt.Fprint(output, splitter.prompt()); err != nil {
			return err
		}
		line, readErr := reader.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return fmt.Errorf("read SQL from terminal: %w", readErr)
		}
		if splitter.empty() && isExitCommand(line) {
			return nil
		}
		for _, statement := range splitter.add(line) {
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

// formulaFunctions are the SQL functions whose arguments use formula syntax.
var formulaFunctions = strings.Fields(`
	ABS ADD CEILING DIVIDE EQUAL EVEN EXP FLOOR GREATER GREATEREQ INT LESSTHAN LESSTHANEQ LG LN LOG
	MOD MULTIPLY ODD POWER ROUND ROUNDDOWN ROUNDUP SIGN SQRT SUBTRACT UNEQUAL
	CONCATENATE EXACT FIND LEN LEFT LOWER MID REPLACE REPT RIGHT SEARCH SUBSTITUTE T TEXT TRIM UPPER VALUE ROWID
	DATE DATEADD DATEDIF DAY DAYS EOMONTH HOUR HOURS MINUTE MONTH MONTHS NETWORKDAYS NOW SECOND TODAY
	WEEKDAY WEEKNUM YEAR STARTOFWEEK QUARTER ISODATE ISOMONTH PROVINCE CITY DISTRICT COUNTRY DISPLAYGEO
	AVERAGE COUNTA COUNTALL COUNTBLANK COUNTITEMS AND FALSE TRUE NOT OR IF IFS XOR SWITCH ISEMPTY
`)

// statementSplitter accumulates terminal lines and splits them at semicolons
// the SeaDB lexer treats as statement separators: outside string literals,
// quoted identifiers, parentheses, and formula arguments. Inside formula
// arguments, strings also take backslash escapes and {column} references may contain quotes.
type statementSplitter struct {
	pending strings.Builder
	quote   byte
	escaped bool
	depth   int
	formula int
}

func (s *statementSplitter) add(line string) []string {
	var statements []string
	for i := 0; i < len(line); i++ {
		ch := line[i]
		s.pending.WriteByte(ch)
		switch {
		case s.escaped:
			s.escaped = false
		case s.quote == '`':
			// The lexer consumes a run of backticks and closes at its last one.
			if ch == '`' && (i+1 == len(line) || line[i+1] != '`') {
				s.quote = 0
			}
		case s.quote == '{':
			if ch == '}' {
				s.quote = 0
			}
		case s.quote != 0:
			// A doubled delimiter is an escape, so it reopens the literal.
			if ch == '\\' && s.formula > 0 {
				s.escaped = true
			} else if ch == s.quote {
				s.quote = 0
			}
		case ch == '\'' || ch == '"' || ch == '`' || (ch == '{' && s.formula > 0):
			s.quote = ch
		case ch == '(' && (s.formula > 0 || endsWithFormulaName(line[:i])):
			s.formula++
		case ch == ')' && s.formula > 0:
			s.formula--
		case ch == '(':
			s.depth++
		case ch == ')' && s.depth > 0:
			s.depth--
		case ch == ';' && s.depth == 0 && s.formula == 0:
			if statement := strings.TrimSpace(s.pending.String()); statement != ";" {
				statements = append(statements, statement)
			}
			s.pending.Reset()
		}
	}
	if s.empty() {
		s.pending.Reset()
	}
	return statements
}

func endsWithFormulaName(text string) bool {
	return slices.Contains(formulaFunctions, strings.ToUpper(text[len(strings.TrimRightFunc(text, isIdentChar)):]))
}

func isIdentChar(ch rune) bool {
	return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '$' ||
		ch >= 0x80 && ch <= '\uffff' && !unicode.IsSpace(ch)
}

func (s *statementSplitter) empty() bool {
	return strings.TrimSpace(s.pending.String()) == ""
}

func (s *statementSplitter) prompt() string {
	switch {
	case s.quote != 0:
		return fmt.Sprintf("    %c> ", s.quote)
	case s.empty():
		return "seadb> "
	default:
		return "    -> "
	}
}
