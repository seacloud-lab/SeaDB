package test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

const importExportBaseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"

type importReceivedMetadata struct {
	BaseID             string `json:"base_id"`
	ExportTemplateName string `json:"export_template_name"`
	ImportTemplateName string `json:"import_template_name"`
	Tables             []struct {
		Name              string `json:"name"`
		TemplateTableName string `json:"template_table_name"`
	} `json:"tables"`
	TableTemplates map[string]string `json:"table_templates"`
}

func TestExportCommand(t *testing.T) {
	const exportBody = `{"metadata":{"base_id":"` + importExportBaseID + `","export_template_name":"template1","import_template_name":"","tables":[]}}` + "\n" +
		`{"table":"Table1"}` + "\n" +
		`{"row":{"_pk":1,"name":"Alice"}}` + "\n"

	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != "/api/v1/"+importExportBaseID+"/export" {
			http.NotFound(response, request)
			return
		}
		if accept := request.Header.Get("Accept"); accept != "application/x-ndjson" {
			t.Fatalf("unexpected Accept header %q", accept)
		}
		if authorization := request.Header.Get("Authorization"); authorization != "ApiKey encoded-key" {
			t.Fatalf("unexpected Authorization header %q", authorization)
		}
		io.WriteString(response, exportBody)
	}))
	defer server.Close()

	binary := buildCLI(t)
	path := filepath.Join(t.TempDir(), "config.yaml")
	t.Setenv("SEADB_CONFIG", path)
	saveTestLogin(t, path, server.URL, "encoded-key")

	outputDir := t.TempDir()
	exitCode, stdout, stderr := runCLI(
		t,
		binary,
		[]string{"export", "--base-id", importExportBaseID, "--output", outputDir},
	)
	if exitCode != 0 {
		t.Fatalf("unexpected export exit code %d: %s", exitCode, stderr)
	}

	dumpPath := filepath.Join(outputDir, importExportBaseID+".dump")
	if stdout != dumpPath+"\n" {
		t.Fatalf("unexpected export output %q", stdout)
	}
	data, err := os.ReadFile(dumpPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != exportBody {
		t.Fatalf("unexpected dump content %q", string(data))
	}
}

func TestImportCommand(t *testing.T) {
	const newBaseID = "f4c9b7a3-1c2d-4e5f-8a9b-0c1d2e3f4a5b"
	const dumpBody = `{"metadata":{"base_id":"source-base","export_template_name":"template1","import_template_name":"","tables":[{"name":"Table1","template_table_name":"template_table1","columns":[],"indexes":[]}]}}` + "\n" +
		`{"table":"Table1"}` + "\n" +
		`{"row":{"_pk":1,"name":"Alice"}}` + "\n"

	tests := []struct {
		name                   string
		extraArgs              []string
		wantExportTemplateName string
		wantImportTemplateName string
		wantTableTmpl          string
		wantMapping            bool
	}{
		{
			name:                   "roundtrip",
			wantExportTemplateName: "template1",
			wantTableTmpl:          "template_table1",
		},
		{
			name:                   "set matching template name",
			extraArgs:              []string{"--template-name", "template1"},
			wantExportTemplateName: "template1",
			wantImportTemplateName: "template1",
			wantTableTmpl:          "template_table1",
		},
		{
			name:                   "skip template",
			extraArgs:              []string{"--skip-template"},
			wantExportTemplateName: "",
			wantTableTmpl:          "",
		},
		{
			name:                   "table templates mapping",
			extraArgs:              []string{"--table-templates"},
			wantExportTemplateName: "template1",
			wantTableTmpl:          "template_table1",
			wantMapping:            true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()

			mappingPath := filepath.Join(dir, "templates.json")
			if err := os.WriteFile(mappingPath, []byte(`{"Table1":"template_table1"}`), 0o600); err != nil {
				t.Fatal(err)
			}

			var received importReceivedMetadata
			var receivedMu sync.Mutex
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost || request.URL.Path != "/api/v1/import" {
					http.NotFound(response, request)
					return
				}
				if contentType := request.Header.Get("Content-Type"); contentType != "application/x-ndjson" {
					t.Fatalf("unexpected Content-Type header %q", contentType)
				}
				if authorization := request.Header.Get("Authorization"); authorization != "ApiKey encoded-key" {
					t.Fatalf("unexpected Authorization header %q", authorization)
				}

				body, err := io.ReadAll(request.Body)
				if err != nil {
					t.Fatal(err)
				}
				lines := strings.SplitN(string(body), "\n", 2)
				if len(lines) < 2 || !strings.Contains(lines[1], `{"table":"Table1"}`) {
					t.Fatalf("import body did not preserve row data:\n%s", body)
				}
				var envelope struct {
					Metadata importReceivedMetadata `json:"metadata"`
				}
				if err := json.Unmarshal([]byte(lines[0]), &envelope); err != nil {
					t.Fatalf("import metadata is not JSON: %v", err)
				}
				receivedMu.Lock()
				received = envelope.Metadata
				receivedMu.Unlock()

				response.Write([]byte(`{"base_id":"` + newBaseID + `","template_name":"template1"}`))
			}))
			defer server.Close()

			dumpPath := filepath.Join(dir, "base.dump")
			if err := os.WriteFile(dumpPath, []byte(dumpBody), 0o600); err != nil {
				t.Fatal(err)
			}

			args := []string{"import", "--input", dumpPath}
			for _, arg := range test.extraArgs {
				if arg == "--table-templates" {
					args = append(args, arg, mappingPath)
					continue
				}
				args = append(args, arg)
			}

			binary := buildCLI(t)
			path := filepath.Join(t.TempDir(), "config.yaml")
			t.Setenv("SEADB_CONFIG", path)
			saveTestLogin(t, path, server.URL, "encoded-key")

			exitCode, stdout, stderr := runCLI(t, binary, args)
			if exitCode != 0 {
				t.Fatalf("unexpected import exit code %d: %s", exitCode, stderr)
			}
			if stdout != newBaseID+"\n" {
				t.Fatalf("unexpected import output %q", stdout)
			}

			receivedMu.Lock()
			defer receivedMu.Unlock()
			if received.ExportTemplateName != test.wantExportTemplateName {
				t.Fatalf("unexpected exported template name %q, want %q", received.ExportTemplateName, test.wantExportTemplateName)
			}
			if received.ImportTemplateName != test.wantImportTemplateName {
				t.Fatalf("unexpected imported template name %q, want %q", received.ImportTemplateName, test.wantImportTemplateName)
			}
			if len(received.Tables) != 1 || received.Tables[0].TemplateTableName != test.wantTableTmpl {
				t.Fatalf("unexpected table template %+v, want %q", received.Tables, test.wantTableTmpl)
			}
			if test.wantMapping && received.TableTemplates["Table1"] != "template_table1" {
				t.Fatalf("unexpected table templates mapping %+v", received.TableTemplates)
			}
			if !test.wantMapping && len(received.TableTemplates) != 0 {
				t.Fatalf("unexpected table templates mapping %+v", received.TableTemplates)
			}
		})
	}
}

func TestImportExportUsageErrors(t *testing.T) {
	binary := buildCLI(t)
	t.Setenv("SEADB_CONFIG", filepath.Join(t.TempDir(), "config.yaml"))
	for _, args := range [][]string{
		{"export"},
		{"export", "--base-id", "not-a-uuid", "--output", "dir"},
		{"export", "--base-id", importExportBaseID},
		{"import"},
		{"import", "--skip-template", "--template-name", "template1", "--input", "file"},
	} {
		if exitCode, _, _ := runCLI(t, binary, args); exitCode != 2 {
			t.Fatalf("unexpected exit code %d for %v", exitCode, args)
		}
	}
}
