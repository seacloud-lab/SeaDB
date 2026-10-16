package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
)

func TestReadSQL(t *testing.T) {
	tests := []struct {
		name      string
		input     io.Reader
		statement string
		changed   bool
		want      string
		wantError string
	}{
		{"execute does not read stdin", failingReader{errors.New("must not read")}, " SELECT 1; ", true, "SELECT 1;", ""},
		{"empty explicit execute", strings.NewReader("SELECT 1;"), " \t", true, "", "--execute requires a SQL statement"},
		{"multiline pipe is one statement", strings.NewReader(" SELECT title\nFROM Tasks;\n"), "", false, "SELECT title\nFROM Tasks;", ""},
		{"empty pipe", strings.NewReader(" \n"), "", false, "", "SQL statement is required via --execute/-e or stdin"},
		{"stdin failure", failingReader{errors.New("input unavailable")}, "", false, "", "read SQL from stdin: input unavailable"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := readSQL(test.input, test.statement, test.changed)
			if test.wantError != "" {
				if err == nil || err.Error() != test.wantError {
					t.Fatalf("expected %q, got %v", test.wantError, err)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("got %q, %v; want %q", got, err, test.want)
			}
		})
	}
}

func TestRunInteractiveSQL(t *testing.T) {
	const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
	longStatement := "SELECT '" + strings.Repeat("a", 70*1024) + "';"
	tests := []struct {
		name       string
		baseID     string
		input      string
		statements []string
		output     []string
		errors     []string
	}{
		{
			name:       "repeated queries and results",
			input:      " SELECT title FROM Tasks; \nUPDATE Tasks SET done = true;\nquit\nSELECT ignored;\n",
			statements: []string{"SELECT title FROM Tasks;", "UPDATE Tasks SET done = true;"},
			output:     []string{"TITLE", "Task A", "OK: query executed"},
		},
		{
			name:       "multiline DML is sent once complete",
			input:      "DELETE FROM Tasks\nWHERE _pk = 1;\nexit\n",
			statements: []string{"DELETE FROM Tasks\nWHERE _pk = 1;"},
			output:     []string{"    -> ", "OK: query executed"},
		},
		{
			name:       "query errors do not end the session",
			input:      "BAD SQL;\nUNSUCCESSFUL; SELECT title FROM Tasks;\nexit\n",
			statements: []string{"BAD SQL;", "UNSUCCESSFUL;", "SELECT title FROM Tasks;"},
			output:     []string{"Task A"},
			errors:     []string{"Error: execute SQL query: invalid SQL", "Error: execute SQL query: query failed"},
		},
		{
			name:       "exit is SQL text inside a pending statement",
			input:      "SELECT title\nexit\nFROM Tasks;\n QuIt; \nSELECT ignored;\n",
			statements: []string{"SELECT title\nexit\nFROM Tasks;"},
		},
		{
			name:  "blank lines, empty statements, and exit",
			input: "\n \t\n;\n ; ;\n EXIT; \nSELECT ignored;\n",
		},
		{
			name: "EOF exits without a query",
		},
		{
			name:       "incomplete statement is discarded at EOF",
			input:      "UPDATE Tasks SET done = true; DELETE FROM Tasks\n",
			statements: []string{"UPDATE Tasks SET done = true;"},
		},
		{
			name:       "final SQL without newline",
			input:      "UPDATE Tasks SET done = true;",
			statements: []string{"UPDATE Tasks SET done = true;"},
			output:     []string{"OK: query executed"},
		},
		{
			name:       "long input is not scanner limited",
			input:      longStatement + "\nexit\n",
			statements: []string{longStatement},
			output:     []string{"OK: query executed"},
		},
		{
			name:       "formula escapes and column references are sent",
			input:      `SELECT CONCATENATE('it\'s', ' ok') FROM Tasks;` + "\n" + `SELECT LEN({Owner's name}) FROM Tasks;` + "\nquit\nSELECT ignored;\n",
			statements: []string{`SELECT CONCATENATE('it\'s', ' ok') FROM Tasks;`, `SELECT LEN({Owner's name}) FROM Tasks;`},
		},
		{
			name:       "template queries use the template endpoint",
			baseID:     "template",
			input:      "SELECT title FROM Tasks;\nexit\n",
			statements: []string{"SELECT title FROM Tasks;"},
			output:     []string{"Task A"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			target := test.baseID
			if target == "" {
				target = baseID
			}
			var mu sync.Mutex
			var statements []string
			client := newQueryTestClient(t, func(response http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost || request.URL.Path != "/api/v1/"+target+"/query" {
					t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
					http.NotFound(response, request)
					return
				}
				if request.Header.Get("Authorization") != "ApiKey encoded-key" {
					t.Error("query did not use the configured API key")
				}
				body := queryRequestForTest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Error(err)
					http.Error(response, "invalid request", http.StatusBadRequest)
					return
				}
				mu.Lock()
				statements = append(statements, body.SQL)
				mu.Unlock()
				switch body.SQL {
				case "BAD SQL;":
					response.WriteHeader(http.StatusBadRequest)
					io.WriteString(response, `{"error_message":"invalid SQL"}`)
				case "UNSUCCESSFUL;":
					io.WriteString(response, `{"success":false,"error_message":"query failed"}`)
				case "SELECT title FROM Tasks;":
					io.WriteString(response, `{"success":true,"metadata":[{"id":"0000","key":"0000","name":"title"}],"results":[{"0000":"Task A"}]}`)
				default:
					io.WriteString(response, `{"success":true,"metadata":null,"results":null}`)
				}
			})
			var output, errorOutput bytes.Buffer
			if err := runInteractiveSQL(context.Background(), strings.NewReader(test.input), &output, &errorOutput, client, target); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(statements, test.statements) {
				t.Errorf("unexpected SQL sequence: got %d statements, want %d", len(statements), len(test.statements))
			}
			if !strings.Contains(output.String(), "seadb> ") {
				t.Errorf("missing prompt: %q", output.String())
			}
			for _, expected := range test.output {
				if !strings.Contains(output.String(), expected) {
					t.Errorf("output missing %q: %q", expected, output.String())
				}
			}
			if len(test.errors) == 0 && errorOutput.Len() != 0 {
				t.Errorf("unexpected errors: %s", errorOutput.String())
			}
			for _, expected := range test.errors {
				if !strings.Contains(errorOutput.String(), expected) {
					t.Errorf("errors missing %q: %s", expected, errorOutput.String())
				}
			}
		})
	}
}

func TestRunInteractiveSQLIOErrors(t *testing.T) {
	failure := errors.New("test I/O failure")
	tests := []struct {
		name        string
		input       io.Reader
		output      io.Writer
		errorOutput io.Writer
		queryError  bool
		queries     int
	}{
		{"input", failingReader{failure}, io.Discard, io.Discard, false, 0},
		{"banner", strings.NewReader(""), &failingWriter{failAt: 1, err: failure}, io.Discard, false, 0},
		{"prompt", strings.NewReader(""), &failingWriter{failAt: 2, err: failure}, io.Discard, false, 0},
		{"results", strings.NewReader("SELECT 1; SELECT 2;\n"), &failingWriter{failAt: 3, err: failure}, io.Discard, false, 1},
		{"errors", strings.NewReader("BAD SQL; SELECT 2;\n"), io.Discard, &failingWriter{failAt: 1, err: failure}, true, 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var mu sync.Mutex
			queries := 0
			client := newQueryTestClient(t, func(response http.ResponseWriter, request *http.Request) {
				mu.Lock()
				queries++
				mu.Unlock()
				if test.queryError {
					response.WriteHeader(http.StatusBadRequest)
					io.WriteString(response, `{"error_message":"invalid SQL"}`)
					return
				}
				io.WriteString(response, `{"success":true,"results":null}`)
			})
			err := runInteractiveSQL(context.Background(), test.input, test.output, test.errorOutput, client, "template")
			if !errors.Is(err, failure) {
				t.Fatalf("expected I/O error, got %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if queries != test.queries {
				t.Errorf("got %d queries, want %d", queries, test.queries)
			}
		})
	}
}

func TestStatementSplitter(t *testing.T) {
	tests := []struct {
		name       string
		lines      []string
		statements []string
		prompts    []string
	}{
		{
			name:       "single statement",
			lines:      []string{" SELECT 1; \n"},
			statements: []string{"SELECT 1;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "statement spans lines",
			lines:      []string{"UPDATE Tasks SET done = true\n", "\n", "WHERE _pk = 1\n", ";\n"},
			statements: []string{"UPDATE Tasks SET done = true\n\nWHERE _pk = 1\n;"},
			prompts:    []string{"    -> ", "    -> ", "    -> ", "seadb> "},
		},
		{
			name:       "several statements per line",
			lines:      []string{"SELECT 1; SELECT 2; DELETE\n", " FROM Tasks WHERE _pk = 1;\n"},
			statements: []string{"SELECT 1;", "SELECT 2;", "DELETE\n FROM Tasks WHERE _pk = 1;"},
			prompts:    []string{"    -> ", "seadb> "},
		},
		{
			name:       "quoted semicolons and doubled delimiters",
			lines:      []string{"UPDATE Tasks SET a = 'x;''y', b = \"z;\"\"w\" WHERE `c;d` = 1;\n"},
			statements: []string{"UPDATE Tasks SET a = 'x;''y', b = \"z;\"\"w\" WHERE `c;d` = 1;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "string literal spans lines",
			lines:      []string{"UPDATE Tasks SET note = 'a\n", ";b';\n"},
			statements: []string{"UPDATE Tasks SET note = 'a\n;b';"},
			prompts:    []string{"    '> ", "seadb> "},
		},
		{
			name:       "double quoted literal prompt",
			lines:      []string{"SELECT \"a\n", "\";\n"},
			statements: []string{"SELECT \"a\n\";"},
			prompts:    []string{"    \"> ", "seadb> "},
		},
		{
			name:       "quoted identifier prompt",
			lines:      []string{"SELECT `a\n", "` FROM Tasks;\n"},
			statements: []string{"SELECT `a\n` FROM Tasks;"},
			prompts:    []string{"    `> ", "seadb> "},
		},
		{
			name:       "backtick run closes at its last backtick",
			lines:      []string{"SELECT `a``; SELECT 2;\n"},
			statements: []string{"SELECT `a``;", "SELECT 2;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "formula parentheses",
			lines:      []string{"SELECT abs(1; (2;)) FROM Tasks;\n"},
			statements: []string{"SELECT abs(1; (2;)) FROM Tasks;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "formula strings take backslash escapes",
			lines:      []string{`SELECT CONCATENATE('it\'s', "say \"hi\"", '\\') FROM Tasks;` + "\n"},
			statements: []string{`SELECT CONCATENATE('it\'s', "say \"hi\"", '\\') FROM Tasks;`},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "formula column references may contain quotes",
			lines:      []string{"SELECT LEN({Owner's name}) FROM Tasks WHERE (and(len({a\"b`c}) > 1, 1 = 1));\n"},
			statements: []string{"SELECT LEN({Owner's name}) FROM Tasks WHERE (and(len({a\"b`c}) > 1, 1 = 1));"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "formula literals span lines",
			lines:      []string{`SELECT CONCATENATE('a\'` + "\n", ";b', {Owner\n", "'s name}) FROM Tasks;\n"},
			statements: []string{`SELECT CONCATENATE('a\'` + "\n;b', {Owner\n's name}) FROM Tasks;"},
			prompts:    []string{"    '> ", "    {> ", "seadb> "},
		},
		{
			name:       "backslash is literal outside formula arguments",
			lines:      []string{`SELECT * FROM Tasks WHERE title IN ('C:\', abs ('\'), {'\'}); SELECT 2;` + "\n"},
			statements: []string{`SELECT * FROM Tasks WHERE title IN ('C:\', abs ('\'), {'\'});`, "SELECT 2;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:       "unmatched close parenthesis",
			lines:      []string{"SELECT 1); SELECT 2;\n"},
			statements: []string{"SELECT 1);", "SELECT 2;"},
			prompts:    []string{"seadb> "},
		},
		{
			name:    "empty statements",
			lines:   []string{";\n", " ; ;\n", "\n"},
			prompts: []string{"seadb> ", "seadb> ", "seadb> "},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			splitter := statementSplitter{}
			var statements, prompts []string
			for _, line := range test.lines {
				statements = append(statements, splitter.add(line)...)
				prompts = append(prompts, splitter.prompt())
			}
			if !slices.Equal(statements, test.statements) {
				t.Errorf("got statements %q, want %q", statements, test.statements)
			}
			if !slices.Equal(prompts, test.prompts) {
				t.Errorf("got prompts %q, want %q", prompts, test.prompts)
			}
		})
	}
}

func TestFormulaFunctionsMatchSQLLexer(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../../../../engine/parser/sql_parser.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok || spec.Names[0].Name != "formulaMap" {
			return true
		}
		for _, element := range spec.Values[0].(*ast.CompositeLit).Elts {
			name, err := strconv.Unquote(element.(*ast.KeyValueExpr).Key.(*ast.BasicLit).Value)
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, name)
		}
		return false
	})
	slices.Sort(names)
	if got := slices.Sorted(slices.Values(formulaFunctions)); !slices.Equal(got, names) {
		t.Errorf("formulaFunctions %q, want formulaMap keys %q", got, names)
	}
}

type queryRequestForTest struct {
	SQL string `json:"sql"`
}

func newQueryTestClient(t *testing.T, handler http.HandlerFunc) *api.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := api.NewClient(server.URL, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.Encoded = "encoded-key"
	return client
}

type failingReader struct {
	err error
}

func (reader failingReader) Read([]byte) (int, error) {
	return 0, reader.err
}

type failingWriter struct {
	failAt int
	writes int
	err    error
}

func (writer *failingWriter) Write(data []byte) (int, error) {
	writer.writes++
	if writer.writes == writer.failAt {
		return 0, writer.err
	}
	return len(data), nil
}
