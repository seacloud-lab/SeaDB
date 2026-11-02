package test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/config"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/credential"
)

type cliQueryRequest struct {
	SQL string `json:"sql"`
}

type cliSetBaseOwnerRequest struct {
	Username string `json:"username"`
}

type cliUserRequest struct {
	UserName string   `json:"username"`
	Password string   `json:"password"`
	Roles    []string `json:"roles"`
}

type cliJWTTokenRequest struct {
	Tables      []string `json:"tables"`
	Permissions []string `json:"permissions"`
}

type cliSetBaseIDRequest struct {
	NewBaseID string `json:"base_id"`
}

type cliSetBaseNameRequest struct {
	BaseName string `json:"name"`
}

func TestConfigPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	t.Setenv("SEADB_CONFIG", path)
	expected := config.Config{
		Server:          "https://seadb.example.com",
		Timeout:         config.Duration(45 * time.Second),
		CredentialStore: credential.StoreFile,
		Username:        "alice",
		KeyID:           "api_1",
	}
	toSave := expected
	toSave.Server = " https://seadb.example.com/ "
	if err := config.Save(toSave); err != nil {
		t.Fatal(err)
	}
	actual, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if actual != expected {
		t.Fatalf("unexpected config: got=%+v want=%+v", actual, expected)
	}

	// Config updates preserve the existing file mode.
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	expected.Timeout = config.Duration(12 * time.Second)
	if err := config.Save(expected); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("configuration permissions changed to %o", info.Mode().Perm())
	}

	for name, content := range map[string]string{
		"multiple documents": "server: http://127.0.0.1:8888\n---\ntimeout: 5s\n",
		"zero timeout":       "server: http://127.0.0.1:8888\ntimeout: 0s\n",
		"unknown field":      "unknown: true\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			t.Setenv("SEADB_CONFIG", path)
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(); err == nil {
				t.Fatal("expected invalid config to be rejected")
			}
		})
	}

	emptyPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SEADB_CONFIG", emptyPath)
	empty, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if empty.Timeout.Duration() != config.DefaultTimeout ||
		empty.CredentialStore != credential.StoreKeyring {
		t.Fatalf("unexpected defaults: %+v", empty)
	}

	t.Setenv("SEADB_CONFIG", path)
	if err := config.Save(config.Config{
		Timeout:         config.Duration(config.DefaultTimeout),
		CredentialStore: credential.StoreKeyring,
		Username:        "alice",
		KeyID:           "api_1",
	}); err == nil {
		t.Fatal("expected incomplete login state to be rejected")
	}
	if err := config.Save(config.Config{}); err == nil {
		t.Fatal("expected save to reject missing defaults")
	}
}

func TestFileCredentialStore(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	store := newTestStore(t, configPath)
	if err := store.Set("https://seadb.example.com", "alice", "encoded-key"); err != nil {
		t.Fatal(err)
	}
	encoded, err := store.Get("https://seadb.example.com", "alice")
	if err != nil || encoded != "encoded-key" {
		t.Fatalf("unexpected credential %q: %v", encoded, err)
	}

	if _, err := store.Get("https://seadb.example.com", "bob"); err == nil {
		t.Fatal("expected mismatched credential identity to be rejected")
	}

	credentialPath := filepath.Join(dir, "config.credentials")
	if err := os.Chmod(credentialPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.Set("https://seadb.example.com", "alice", "replacement-key"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("credential permissions changed to %o", info.Mode().Perm())
	}
}

func TestExecute(t *testing.T) {
	binary := buildCLI(t)

	t.Run("set config", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodGet || request.URL.Path != "/ping" {
				http.NotFound(response, request)
				return
			}
			response.Write([]byte(`{"ret":"pong"}`))
		}))
		defer server.Close()

		for _, test := range []struct {
			name    string
			options []string
			timeout time.Duration
		}{
			{
				name:    "long options",
				options: []string{"--server", server.URL, "--timeout", "5s", "--credential-store", "file"},
				timeout: 5 * time.Second,
			},
			{
				name:    "short options",
				options: []string{"-s", server.URL, "-t", "10s", "-c", "file"},
				timeout: 10 * time.Second,
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				t.Setenv("SEADB_CONFIG", path)
				exitCode, _, stderr := runCLI(t, binary, append([]string{"set-config"}, test.options...))
				if exitCode != 0 {
					t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
				}

				cfg, err := config.Load()
				if err != nil {
					t.Fatal(err)
				}
				if cfg.Server != server.URL ||
					cfg.Timeout.Duration() != test.timeout ||
					cfg.CredentialStore != credential.StoreFile {
					t.Fatalf("unexpected configuration: %+v", cfg)
				}
			})
		}
	})

	t.Run("install and uninstall removes the default directory", func(t *testing.T) {
		homeDir := t.TempDir()
		t.Setenv("HOME", homeDir)
		t.Setenv("PATH", "/usr/bin:/bin")
		configPath, err := config.DefaultPath()
		if err != nil {
			t.Fatal(err)
		}
		configDir := filepath.Dir(configPath)
		installedPath := filepath.Join(homeDir, ".local", "bin", "seadb-cli")
		t.Setenv("SEADB_CONFIG", configPath)

		exitCode, _, stderr := runCLI(t, binary, []string{"install"})
		if exitCode != 0 {
			t.Fatalf("unexpected install exit code %d: %s", exitCode, stderr)
		}
		if _, err := os.Stat(installedPath); err != nil {
			t.Fatal(err)
		}
		for _, forceOption := range []string{"--force", "-f"} {
			exitCode, _, stderr = runCLI(t, binary, []string{"install", forceOption})
			if exitCode != 0 {
				t.Fatalf("install %s failed with exit code %d: %s", forceOption, exitCode, stderr)
			}
		}

		cfg := config.Config{
			Server:          "https://seadb.example.com",
			Timeout:         config.Duration(config.DefaultTimeout),
			CredentialStore: credential.StoreFile,
			Username:        "alice",
			KeyID:           "api_1",
		}
		if err := config.Save(cfg); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(testCredentialPath(configPath), []byte("credential"), 0o600); err != nil {
			t.Fatal(err)
		}

		customConfigPath := filepath.Join(configDir, "custom.yaml")
		t.Setenv("SEADB_CONFIG", customConfigPath)
		if err := config.Save(config.Config{
			Server:          "https://custom.seadb.example.com",
			Timeout:         config.Duration(config.DefaultTimeout),
			CredentialStore: credential.StoreKeyring,
		}); err != nil {
			t.Fatal(err)
		}

		exitCode, _, _ = runCLI(t, installedPath, []string{"uninstall"})
		if exitCode != 1 {
			t.Fatalf("unexpected default-login uninstall exit code %d", exitCode)
		}
		if _, err := os.Stat(configPath); err != nil {
			t.Fatalf("default-login uninstall removed configuration: %v", err)
		}

		cfg.Username = ""
		cfg.KeyID = ""
		t.Setenv("SEADB_CONFIG", configPath)
		if err := config.Save(cfg); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SEADB_CONFIG", customConfigPath)
		notesPath := filepath.Join(configDir, "my-notes.txt")
		if err := os.WriteFile(notesPath, []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
		exitCode, _, stderr = runCLI(t, installedPath, []string{"uninstall"})
		if exitCode != 0 {
			t.Fatalf("unexpected uninstall exit code %d: %s", exitCode, stderr)
		}

		for _, path := range []string{installedPath, configDir} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("uninstall kept %s: %v", path, err)
			}
		}
	})

	t.Run("logout", func(t *testing.T) {
		tests := []struct {
			name        string
			credential  string
			response    string
			wantExit    int
			wantError   string
			wantRequest bool
		}{
			{
				name:        "revokes the stored key",
				credential:  "encoded-key",
				response:    `{"deleted_ids":["api_1"]}`,
				wantRequest: true,
			},
			{
				name:        "rejects an unconfirmed revocation",
				credential:  "encoded-key",
				response:    `{"deleted_ids":[]}`,
				wantExit:    1,
				wantError:   `SeaDB did not delete "api_1"`,
				wantRequest: true,
			},
			{
				name:      "clears a missing credential",
				wantExit:  1,
				wantError: "read login credential: login credential not found; API key api_1 was not revoked",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				var requested []string
				server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
					if request.Method != http.MethodDelete || request.URL.Path != "/api/v1/users/api_keys" {
						http.NotFound(response, request)
						return
					}
					body := struct {
						IDs []string `json:"ids"`
					}{}
					if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					requested = body.IDs
					response.Write([]byte(test.response))
				}))
				defer server.Close()

				path := filepath.Join(t.TempDir(), "config.yaml")
				t.Setenv("SEADB_CONFIG", path)
				saveTestLogin(
					t,
					path,
					server.URL,
					test.credential,
				)

				exitCode, _, stderr := runCLI(t, binary, []string{"logout"})
				if exitCode != test.wantExit {
					t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
				}
				if test.wantError != "" && !strings.Contains(stderr, test.wantError) {
					t.Fatalf("unexpected logout error:\n%s", stderr)
				}

				cfg, err := config.Load()
				if err != nil {
					t.Fatal(err)
				}
				if cfg.LoggedIn() {
					t.Fatalf("logout kept the login state: %+v", cfg)
				}
				store := newTestStore(t, path)
				if _, err := store.Get(server.URL, "alice"); !errors.Is(err, credential.ErrNotFound) {
					t.Fatalf("logout kept the credential: %v", err)
				}
				if test.wantRequest && (len(requested) != 1 || requested[0] != "api_1") {
					t.Fatalf("unexpected revoked key IDs: %v", requested)
				}
				if !test.wantRequest && len(requested) != 0 {
					t.Fatalf("unexpected revoke request: %v", requested)
				}
			})
		}
	})

	t.Run("logout revokes the key when local cleanup fails", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		var revokeRequests int
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			revokeRequests++
			response.Write([]byte(`{"deleted_ids":["api_1"]}`))
		}))
		defer server.Close()
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0o700)

		exitCode, _, stderr := runCLI(t, binary, []string{"logout"})
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if exitCode != 1 {
			t.Fatalf("unexpected logout exit code %d: %s", exitCode, stderr)
		}
		if !strings.Contains(stderr, "permission denied") {
			t.Fatalf("unexpected logout error: %s", stderr)
		}
		if revokeRequests != 1 {
			t.Fatalf("expected one revoke request, got %d", revokeRequests)
		}
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.LoggedIn() {
			t.Fatalf("failed local cleanup unexpectedly cleared the login: %+v", cfg)
		}
	})

	t.Run("logout reports server and local cleanup failures", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		var revokeRequests int
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			revokeRequests++
			response.Write([]byte(`{"deleted_ids":[]}`))
		}))
		defer server.Close()
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0o700)

		exitCode, _, stderr := runCLI(t, binary, []string{"logout"})
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if exitCode != 1 {
			t.Fatalf("unexpected logout exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stderr, []string{
			`SeaDB did not delete "api_1"`,
			"API key api_1 was not revoked and must be deleted manually",
			"clear login credential",
			"clear login configuration",
		})
		if revokeRequests != 1 {
			t.Fatalf("expected one revoke request, got %d", revokeRequests)
		}
	})

	t.Run("login accepts credentials from options", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			switch {
			case request.Method == http.MethodGet && request.URL.Path == "/ping":
				response.Write([]byte(`{"ret":"pong"}`))
			case request.Method == http.MethodPost && request.URL.Path == "/api/v1/users/api_keys":
				if authorization := request.Header.Get("Authorization"); authorization != "Basic YWxpY2U6c2VjcmV0" {
					t.Fatalf("unexpected login authorization %q", authorization)
				}
				response.Write([]byte(`{"key_id":"api_1","encoded":"encoded-key"}`))
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		if err := config.Save(config.Config{
			Server:          server.URL,
			Timeout:         config.Duration(config.DefaultTimeout),
			CredentialStore: credential.StoreFile,
		}); err != nil {
			t.Fatal(err)
		}

		exitCode, stdout, stderr := runCLI(
			t,
			binary,
			[]string{"login", "--username", "alice", "--password", "secret"},
		)
		if exitCode != 0 {
			t.Fatalf("unexpected login failure: exit=%d stderr=%s", exitCode, stderr)
		}
		if stdout != "OK: logged in as alice\n" {
			t.Fatalf("unexpected login output %q", stdout)
		}
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Timeout.Duration() != config.DefaultTimeout {
			t.Fatalf("login changed the configured timeout: %+v", cfg)
		}
		if cfg.Username != "alice" || cfg.KeyID != "api_1" {
			t.Fatalf("login did not persist identity: %+v", cfg)
		}
		store := newTestStore(t, path)
		encoded, err := store.Get(cfg.Server, cfg.Username)
		if err != nil || encoded != "encoded-key" {
			t.Fatalf("unexpected stored credential %q: %v", encoded, err)
		}
	})

	t.Run("login revokes a key after persistence fails", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		var revokeRequests int
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			switch {
			case request.Method == http.MethodGet && request.URL.Path == "/ping":
				response.Write([]byte(`{"ret":"pong"}`))
			case request.Method == http.MethodPost && request.URL.Path == "/api/v1/users/api_keys":
				if err := os.Chmod(dir, 0o500); err != nil {
					t.Fatal(err)
				}
				response.Write([]byte(`{"key_id":"api_1","encoded":"encoded-key"}`))
			case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/users/api_keys":
				revokeRequests++
				response.Write([]byte(`{"deleted_ids":["api_1"]}`))
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()
		defer os.Chmod(dir, 0o700)

		t.Setenv("SEADB_CONFIG", path)
		if err := config.Save(config.Config{
			Server:          server.URL,
			Timeout:         config.Duration(config.DefaultTimeout),
			CredentialStore: credential.StoreFile,
		}); err != nil {
			t.Fatal(err)
		}

		exitCode, _, stderr := runCLI(
			t,
			binary,
			[]string{"login", "--username", "alice", "--password", "secret"},
		)
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if exitCode != 1 || !strings.Contains(stderr, "store login credential") {
			t.Fatalf("unexpected persistence failure: exit=%d stderr=%s", exitCode, stderr)
		}
		if revokeRequests != 1 {
			t.Fatalf("expected one rollback request, got %d", revokeRequests)
		}
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.LoggedIn() {
			t.Fatalf("failed login persisted identity: %+v", cfg)
		}
	})

	t.Run("sql execute and stdin", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodPost || request.URL.Path != "/api/v1/"+baseID+"/query" {
				http.NotFound(response, request)
				return
			}
			body := cliQueryRequest{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(body.SQL, "SELECT") {
				response.Write([]byte(`{
					"success":true,
					"error_message":"",
					"metadata":[
						{"id":"0000","key":"0000","name":"title","type":"text"}
					],
					"results":[{"0000":"Task A"}],
					"is_join_stmt":false
				}`))
				return
			}
			if body.SQL != "UPDATE Tasks SET done = true WHERE _pk = 1;" {
				t.Fatalf("unexpected SQL %q", body.SQL)
			}
			response.Write([]byte(`{
				"success":true,
				"error_message":"",
				"metadata":null,
				"results":null,
				"is_join_stmt":false
			}`))
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		for _, args := range [][]string{
			{"sql", "--base", baseID, "-e", "SELECT title FROM Tasks;"},
			{"sql", "-b", baseID, "--execute", "SELECT title FROM Tasks;"},
		} {
			exitCode, stdout, stderr := runCLI(t, binary, args)
			if exitCode != 0 {
				t.Fatalf("unexpected exit code %d for %v: %s", exitCode, args, stderr)
			}
			if output := strings.ToLower(stdout); !strings.Contains(output, "task a") || strings.Contains(output, "seadb> ") {
				t.Fatalf("unexpected query output for %v:\n%s", args, stdout)
			}
		}

		exitCode, stdout, stderr := runCLIWithInput(
			t,
			binary,
			"UPDATE Tasks SET done = true WHERE _pk = 1;\n",
			[]string{"sql", "--base", baseID},
		)
		if exitCode != 0 {
			t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
		}
		if stdout != "OK: query executed\n" {
			t.Fatalf("unexpected DML output %q", stdout)
		}

		exitCode, stdout, stderr = runCLIWithInput(
			t,
			binary,
			"SELECT title\nFROM Tasks;\n",
			[]string{"sql", "--base", baseID},
		)
		if exitCode != 0 || !strings.Contains(stdout, "Task A") || strings.Contains(stdout, "seadb> ") || stderr != "" {
			t.Fatalf("unexpected multiline stdin result: exit=%d stdout=%q stderr=%s", exitCode, stdout, stderr)
		}
	})

	t.Run("sql default template", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodPost || request.URL.Path != "/api/v1/template/query" {
				http.NotFound(response, request)
				return
			}
			body := cliQueryRequest{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.SQL != "SELECT 1;" {
				t.Fatalf("unexpected SQL %q", body.SQL)
			}
			response.Write([]byte(`{"success":true,"results":null,"metadata":null}`))
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		for _, args := range [][]string{
			{"sql", "--template", "-e", "SELECT 1;"},
			{"sql", "--template"},
		} {
			exitCode, stdout, stderr := runCLIWithInput(t, binary, "SELECT 1;\n", args)
			if exitCode != 0 || stdout != "OK: query executed\n" {
				t.Fatalf("unexpected template query result for %v: exit=%d stdout=%q stderr=%s", args, exitCode, stdout, stderr)
			}
		}
	})

	t.Run("sql rejects base and template together", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			t.Error("conflicting SQL flags must not send an HTTP request")
			http.Error(response, "unexpected request", http.StatusInternalServerError)
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		for _, args := range [][]string{
			{"sql", "--template", "--base", "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b", "-e", "UPDATE Tasks SET done = true;"},
			{"sql", "-b", "not-a-uuid", "--template", "-e", "SELECT 1;"},
			{"sql", "--base", "", "--template", "-e", "SELECT 1;"},
			{"sql", "--base", "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b", "--template=false", "-e", "SELECT 1;"},
		} {
			exitCode, stdout, stderr := runCLI(t, binary, args)
			if exitCode != 2 || stdout != "" || !strings.Contains(stderr, "--base and --template cannot be used together") {
				t.Fatalf("unexpected conflicting flags result for %v: exit=%d stdout=%q stderr=%s", args, exitCode, stdout, stderr)
			}
		}
	})

	t.Run("base management commands", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		const baseName = "my_base"
		const newBaseID = "a1b2c3d4-e5f6-4a1b-8c2d-3e4f5a6b7c8d"
		const deniedBaseID = "f1e2d3c4-b5a6-4f1e-8d2c-3b4a5f6e7d8c"

		// The handler runs on server goroutines, so guard the state it shares with the test.
		var recorded sync.Mutex
		var createdBaseID string
		var createdBaseName string
		var allListOffsets []string
		requestedBaseID := func() string {
			recorded.Lock()
			defer recorded.Unlock()
			return createdBaseID
		}
		requestedBaseName := func() string {
			recorded.Lock()
			defer recorded.Unlock()
			return createdBaseName
		}
		resetListOffsets := func() {
			recorded.Lock()
			defer recorded.Unlock()
			allListOffsets = nil
		}
		listOffsets := func() []string {
			recorded.Lock()
			defer recorded.Unlock()
			return append([]string(nil), allListOffsets...)
		}

		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Header.Get("Authorization") != "ApiKey encoded-key" {
				t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
			}

			switch {
			case request.Method == http.MethodPost &&
				strings.HasPrefix(request.URL.Path, "/api/v1/") &&
				strings.HasSuffix(request.URL.Path, "/base"):
				body := struct {
					Name string `json:"name"`
				}{}
				_ = json.NewDecoder(request.Body).Decode(&body)
				recorded.Lock()
				createdBaseID = strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/api/v1/"), "/base")
				createdBaseName = body.Name
				recorded.Unlock()
			case request.Method == http.MethodGet && request.URL.Path == "/api/v1/users/bases":
				response.Write([]byte(`["` + baseID + `"]`))
			case request.Method == http.MethodGet && request.URL.Path == "/api/v1/bases":
				if request.URL.Query().Get("limit") != "100" {
					t.Fatalf("unexpected all-list limit %q", request.URL.RawQuery)
				}
				offset := request.URL.Query().Get("offset")
				recorded.Lock()
				allListOffsets = append(allListOffsets, offset)
				recorded.Unlock()
				switch offset {
				case "0":
					writeBaseListPage(t, response, 0, 2)
				case "2":
					writeBaseListPage(t, response, 2, 1)
				default:
					// The server marshals a nil base list as JSON null.
					response.Write([]byte(`null`))
				}
			case request.Method == http.MethodGet && (request.URL.Path == "/api/v1/"+baseID+"/base-info" || request.URL.Path == "/api/v1/"+baseName+"/base-info"):
				response.Write([]byte(`{"id":"` + baseID + `","storage":12.5,"rows":3}`))
			case request.Method == http.MethodGet && (request.URL.Path == "/api/v1/"+baseID+"/metadata" || request.URL.Path == "/api/v1/"+baseName+"/metadata"):
				response.Write([]byte(`{"tables":[],"storage":"12"}`))
			case request.Method == http.MethodDelete && (request.URL.Path == "/api/v1/"+baseID+"/base" || request.URL.Path == "/api/v1/"+baseName+"/base"):
			case request.Method == http.MethodPost && (request.URL.Path == "/api/v1/"+baseID+"/base/update-base-owner" || request.URL.Path == "/api/v1/"+baseName+"/base/update-base-owner"):
				body := cliSetBaseOwnerRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body.Username == "denied" {
					response.WriteHeader(http.StatusForbidden)
					response.Write([]byte(`{"error_message":"permission denied"}`))
					return
				}
				if body.Username != "bob" {
					t.Fatalf("unexpected owner request: %+v", body)
				}
				response.Write([]byte(`{"success":true}`))
			case request.Method == http.MethodPost && (request.URL.Path == "/api/v1/"+baseID+"/base/update-base-id" || request.URL.Path == "/api/v1/"+baseName+"/base/update-base-id"):
				body := cliSetBaseIDRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body.NewBaseID == deniedBaseID {
					response.WriteHeader(http.StatusForbidden)
					response.Write([]byte(`{"error_message":"permission denied"}`))
					return
				}
				if body.NewBaseID != newBaseID {
					t.Fatalf("unexpected base id request: %+v", body)
				}
				response.Write([]byte(`{"success":true}`))
			case request.Method == http.MethodPost && (request.URL.Path == "/api/v1/"+baseID+"/base/update-base-name" || request.URL.Path == "/api/v1/"+baseName+"/base/update-base-name"):
				body := cliSetBaseNameRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body.BaseName == "denied" {
					response.WriteHeader(http.StatusForbidden)
					response.Write([]byte(`{"error_message":"permission denied"}`))
					return
				}
				if body.BaseName != "new_name" {
					t.Fatalf("unexpected base name request: %+v", body)
				}
				response.Write([]byte(`{"success":true}`))
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, stdout, stderr := runCLI(t, binary, []string{"base", "create"})
		if exitCode != 0 {
			t.Fatalf("unexpected create exit code %d: %s", exitCode, stderr)
		}
		baseIDFromOutput := strings.TrimSpace(stdout)
		if _, err := uuid.Parse(baseIDFromOutput); err != nil {
			t.Fatalf("create did not output a UUID: %q", stdout)
		}
		if requested := requestedBaseID(); requested != baseIDFromOutput {
			t.Fatalf("create requested %q but printed %q", requested, baseIDFromOutput)
		}
		if requestedName := requestedBaseName(); requestedName != "" {
			t.Fatalf("create without name passed name %q", requestedName)
		}

		exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "create", "--name", baseName})
		if exitCode != 0 {
			t.Fatalf("unexpected create with name exit code %d: %s", exitCode, stderr)
		}
		namedBaseIDFromOutput := strings.TrimSpace(stdout)
		if _, err := uuid.Parse(namedBaseIDFromOutput); err != nil {
			t.Fatalf("create with name did not output a UUID: %q", stdout)
		}
		if requested := requestedBaseID(); requested != namedBaseIDFromOutput {
			t.Fatalf("create requested %q but printed %q", requested, namedBaseIDFromOutput)
		}
		if requestedName := requestedBaseName(); requestedName != baseName {
			t.Fatalf("create with name requested %q but expected %q", requestedName, baseName)
		}

		exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "list"})
		if exitCode != 0 {
			t.Fatalf("unexpected list exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stdout, []string{"BASE ID", baseID})

		var listAllOutput string
		for _, scopeOption := range [][]string{
			{"--scope", "all"},
			{"-s", "all"},
		} {
			resetListOffsets()
			args := append([]string{"base", "list"}, scopeOption...)
			exitCode, stdout, stderr = runCLI(t, binary, args)
			if exitCode != 0 {
				t.Fatalf("unexpected list-all exit code %d for %v: %s", exitCode, scopeOption, stderr)
			}
			assertContainsAll(t, stdout, []string{"BASE ID", "STORAGE", "ROWS", "base-000", "base-002"})
			// The final empty page at offset 3 is what terminates pagination.
			if offsets := listOffsets(); len(offsets) != 3 ||
				offsets[0] != "0" ||
				offsets[1] != "2" ||
				offsets[2] != "3" {
				t.Fatalf("unexpected list-all offsets for %v: %v", scopeOption, offsets)
			}
			if listAllOutput != "" && stdout != listAllOutput {
				t.Fatalf("scope options produced different output:\nlong:\n%s\nshort:\n%s", listAllOutput, stdout)
			}
			listAllOutput = stdout
		}

		for _, targetBase := range []string{baseID, baseName} {
			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "stats", targetBase})
			if exitCode != 0 {
				t.Fatalf("unexpected stats exit code %d for %s: %s", exitCode, targetBase, stderr)
			}
			if stdout != `{"id":"`+baseID+`","storage":12.5,"rows":3}`+"\n" {
				t.Fatalf("unexpected stats output for %s: %q", targetBase, stdout)
			}

			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "metadata", targetBase})
			if exitCode != 0 {
				t.Fatalf("unexpected metadata exit code %d for %s: %s", exitCode, targetBase, stderr)
			}
			if stdout != `{"tables":[],"storage":"12"}`+"\n" {
				t.Fatalf("unexpected metadata output for %s: %q", targetBase, stdout)
			}

			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "set-owner", targetBase, "bob"})
			if exitCode != 0 {
				t.Fatalf("unexpected set-owner exit code %d for %s: %s", exitCode, targetBase, stderr)
			}
			if stdout != "OK: base owner updated\n" {
				t.Fatalf("unexpected set-owner output for %s: %q", targetBase, stdout)
			}

			exitCode, _, stderr = runCLI(t, binary, []string{"base", "set-owner", targetBase, "denied"})
			if exitCode != 1 || !strings.Contains(stderr, "permission denied") {
				t.Fatalf("unexpected permission failure for %s: exit=%d stderr=%s", targetBase, exitCode, stderr)
			}
			cfg, err := config.Load()
			if err != nil {
				t.Fatal(err)
			}
			if !cfg.LoggedIn() {
				t.Fatalf("permission error cleared the login state: %+v", cfg)
			}

			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "set-id", targetBase, newBaseID})
			if exitCode != 0 {
				t.Fatalf("unexpected set-id exit code %d for %s: %s", exitCode, targetBase, stderr)
			}
			if stdout != "OK: base id updated\n" {
				t.Fatalf("unexpected set-id output for %s: %q", targetBase, stdout)
			}

			exitCode, _, stderr = runCLI(t, binary, []string{"base", "set-id", targetBase, deniedBaseID})
			if exitCode != 1 || !strings.Contains(stderr, "permission denied") {
				t.Fatalf("unexpected permission failure for %s: exit=%d stderr=%s", targetBase, exitCode, stderr)
			}
			cfg, err = config.Load()
			if err != nil {
				t.Fatal(err)
			}
			if !cfg.LoggedIn() {
				t.Fatalf("permission error cleared the login state: %+v", cfg)
			}

			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "set-name", targetBase, "new_name"})
			if exitCode != 0 {
				t.Fatalf("unexpected set-name exit code %d for %s: %s", exitCode, targetBase, stderr)
			}
			if stdout != "OK: base name updated\n" {
				t.Fatalf("unexpected set-name output for %s: %q", targetBase, stdout)
			}

			exitCode, _, stderr = runCLI(t, binary, []string{"base", "set-name", targetBase, "denied"})
			if exitCode != 1 || !strings.Contains(stderr, "permission denied") {
				t.Fatalf("unexpected permission failure for %s: exit=%d stderr=%s", targetBase, exitCode, stderr)
			}
			cfg, err = config.Load()
			if err != nil {
				t.Fatal(err)
			}
			if !cfg.LoggedIn() {
				t.Fatalf("permission error cleared the login state: %+v", cfg)
			}

			exitCode, _, stderr = runCLI(t, binary, []string{"base", "delete", targetBase})
			if exitCode != 2 || !strings.Contains(stderr, "requires --yes") {
				t.Fatalf("unexpected delete confirmation failure for %s: exit=%d stderr=%s", targetBase, exitCode, stderr)
			}

			for _, yesOption := range []string{"--yes", "-y"} {
				exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "delete", targetBase, yesOption})
				if exitCode != 0 {
					t.Fatalf("unexpected delete exit code %d for %s %s: %s", exitCode, targetBase, yesOption, stderr)
				}
				if stdout != "OK: base deleted\n" {
					t.Fatalf("unexpected delete output for %s %s: %q", targetBase, yesOption, stdout)
				}
			}
		}
	})

	t.Run("user management commands", func(t *testing.T) {
		var recorded sync.Mutex
		var listOffsets []string
		var requests []cliUserRequest
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Header.Get("Authorization") != "ApiKey encoded-key" {
				t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
			}
			switch {
			case request.Method == http.MethodPost && request.URL.Path == "/api/v1/users":
				body := cliUserRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				recorded.Lock()
				requests = append(requests, body)
				recorded.Unlock()
				response.Write([]byte(`{"username":"alice","roles":["default_role"]}`))
			case request.Method == http.MethodPut && request.URL.Path == "/api/v1/users":
				body := cliUserRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				recorded.Lock()
				requests = append(requests, body)
				recorded.Unlock()
			case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/users":
				body := cliUserRequest{}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				recorded.Lock()
				requests = append(requests, body)
				recorded.Unlock()
			case request.Method == http.MethodGet && request.URL.Path == "/api/v1/users":
				offset := request.URL.Query().Get("offset")
				if request.URL.Query().Get("limit") != "100" {
					t.Fatalf("unexpected user list query %q", request.URL.RawQuery)
				}
				recorded.Lock()
				listOffsets = append(listOffsets, offset)
				recorded.Unlock()
				if offset == "0" {
					response.Write([]byte(`[{"username":"alice","roles":["default_role"]}]`))
					return
				}
				response.Write([]byte(`[]`))
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, stdout, stderr := runCLI(
			t,
			binary,
			[]string{"user", "create", "alice", "-p", "secret"},
		)
		if exitCode != 0 {
			t.Fatalf("unexpected user create exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stdout, []string{"USERNAME", "ROLES", "alice", "default_role"})

		exitCode, stdout, stderr = runCLI(t, binary, []string{"user", "list"})
		if exitCode != 0 {
			t.Fatalf("unexpected user list exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stdout, []string{"USERNAME", "ROLES", "alice", "default_role"})

		exitCode, stdout, stderr = runCLI(
			t,
			binary,
			[]string{"user", "set-password", "alice", "--pwd", "new-secret"},
		)
		if exitCode != 0 || stdout != "OK: user password updated\n" {
			t.Fatalf("unexpected set-password result: exit=%d stdout=%q stderr=%s", exitCode, stdout, stderr)
		}

		exitCode, stdout, stderr = runCLI(
			t,
			binary,
			[]string{"user", "set-role", "alice", "-r", "admin", "--role", "default_role"},
		)
		if exitCode != 0 || stdout != "OK: user roles updated\n" {
			t.Fatalf("unexpected set-role result: exit=%d stdout=%q stderr=%s", exitCode, stdout, stderr)
		}

		exitCode, _, stderr = runCLI(t, binary, []string{"user", "delete", "alice"})
		if exitCode != 2 || !strings.Contains(stderr, "requires --yes") {
			t.Fatalf("unexpected user delete confirmation result: exit=%d stderr=%s", exitCode, stderr)
		}
		exitCode, stdout, stderr = runCLI(t, binary, []string{"user", "delete", "alice", "--yes"})
		if exitCode != 0 || stdout != "OK: user deleted\n" {
			t.Fatalf("unexpected user delete result: exit=%d stdout=%q stderr=%s", exitCode, stdout, stderr)
		}

		recorded.Lock()
		defer recorded.Unlock()
		if len(listOffsets) != 2 || listOffsets[0] != "0" || listOffsets[1] != "1" {
			t.Fatalf("unexpected user list offsets: %v", listOffsets)
		}
		if len(requests) != 4 {
			t.Fatalf("unexpected user requests: %+v", requests)
		}
		if requests[0].UserName != "alice" || requests[0].Password != "secret" {
			t.Fatalf("unexpected create user request: %+v", requests[0])
		}
		if requests[1].UserName != "alice" || requests[1].Password != "new-secret" {
			t.Fatalf("unexpected password request: %+v", requests[1])
		}
		if requests[2].UserName != "alice" ||
			len(requests[2].Roles) != 2 ||
			requests[2].Roles[0] != "admin" ||
			requests[2].Roles[1] != "default_role" {
			t.Fatalf("unexpected role request: %+v", requests[2])
		}
		if requests[3].UserName != "alice" {
			t.Fatalf("unexpected delete user request: %+v", requests[3])
		}
	})

	t.Run("user command validates input", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		for _, test := range []struct {
			args    []string
			message string
		}{
			{[]string{"user", "create", "alice"}, "password is required via --pwd"},
			{[]string{"user", "set-role", "alice"}, "at least one --role is required"},
			{[]string{"user", "set-role", "alice", "--role", "unknown"}, "invalid user role"},
			// Repeated flags carry one role each, so a comma stays part of the value.
			{[]string{"user", "set-role", "alice", "--role", "admin,default_role"}, "invalid user role"},
			{
				[]string{"user", "set-role", "alice", "--role", "admin", "--role", "admin"},
				"duplicate --role",
			},
		} {
			exitCode, _, stderr := runCLI(t, binary, test.args)
			if exitCode != 2 || !strings.Contains(stderr, test.message) {
				t.Fatalf("unexpected validation result for %v: exit=%d stderr=%s", test.args, exitCode, stderr)
			}
		}
	})

	t.Run("user list reports an empty result", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodGet || request.URL.Path != "/api/v1/users" {
				http.NotFound(response, request)
				return
			}
			// The server marshals a nil user list as JSON null.
			response.Write([]byte(`null`))
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, stdout, stderr := runCLI(t, binary, []string{"user", "list"})
		if exitCode != 0 {
			t.Fatalf("unexpected user list exit code %d: %s", exitCode, stderr)
		}
		if stdout != "OK: no users\n" {
			t.Fatalf("unexpected empty user list output %q", stdout)
		}
	})

	t.Run("authorization token command", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodPost || request.URL.Path != "/api/v1/"+baseID+"/jwt-token" {
				http.NotFound(response, request)
				return
			}
			if request.Header.Get("Authorization") != "ApiKey encoded-key" {
				t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
			}
			body := cliJWTTokenRequest{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			// SeaDB treats every table entry as one literal pattern, so a comma
			// must stay inside the pattern instead of splitting it in two.
			if len(body.Tables) != 3 || body.Tables[0] != "Tasks" ||
				body.Tables[1] != "Archive*" || body.Tables[2] != "Q1,Q2" ||
				len(body.Permissions) != 1 || body.Permissions[0] != "read-write" {
				t.Fatalf("unexpected JWT request: %+v", body)
			}
			response.Write([]byte(`{"jwt_token":"signed-token"}`))
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")
		exitCode, stdout, stderr := runCLI(t, binary, []string{
			"auth", "create-token", baseID,
			"-t", "Tasks",
			"--table", "Archive*",
			"--table", "Q1,Q2",
			"-p", "read-write",
		})
		if exitCode != 0 || stdout != "signed-token\n" {
			t.Fatalf("unexpected JWT command result: exit=%d stdout=%q stderr=%s", exitCode, stdout, stderr)
		}
	})

	t.Run("authorization token command validates input", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		for _, test := range []struct {
			args    []string
			message string
		}{
			{
				[]string{"auth", "create-token", baseID, "--permission", "read"},
				"at least one --table is required",
			},
			{
				[]string{"auth", "create-token", baseID, "--table", "Tasks"},
				"at least one --permission is required",
			},
			{
				[]string{
					"auth", "create-token", baseID,
					"--table", "Tasks",
					"--permission", "write",
				},
				"invalid permission",
			},
			{
				[]string{
					"auth", "create-token", baseID,
					"--table", "Tasks",
					"--table", "Tasks",
					"--permission", "read",
				},
				"duplicate --table",
			},
			{
				[]string{
					"auth", "create-token", baseID,
					"--table", "Tasks",
					"--permission", "read",
					"--permission", "read",
				},
				"duplicate --permission",
			},
		} {
			exitCode, _, stderr := runCLI(t, binary, test.args)
			if exitCode != 2 || !strings.Contains(stderr, test.message) {
				t.Fatalf("unexpected validation result for %v: exit=%d stderr=%s", test.args, exitCode, stderr)
			}
		}
	})

	t.Run("base list reports an empty result", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
			switch request.URL.Path {
			case "/api/v1/users/bases":
				response.Write([]byte(`[]`))
			case "/api/v1/bases":
				// The server marshals a nil base list as JSON null.
				response.Write([]byte(`null`))
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()

		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		for _, args := range [][]string{
			{"base", "list"},
			{"base", "list", "--scope", "all"},
		} {
			exitCode, stdout, stderr := runCLI(t, binary, args)
			if exitCode != 0 {
				t.Fatalf("unexpected exit code %d for %v: %s", exitCode, args, stderr)
			}
			if stdout != "OK: no bases\n" {
				t.Fatalf("unexpected output for %v: %q", args, stdout)
			}
		}
	})

	t.Run("base preserves login after a rejected API key", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		path := filepath.Join(t.TempDir(), "config.yaml")
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
			response.WriteHeader(http.StatusForbidden)
			response.Write([]byte(`{"error_message":"invalid api key"}`))
		}))
		defer server.Close()

		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, _, stderr := runCLI(t, binary, []string{"base", "metadata", baseID})
		if exitCode != 1 {
			t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
		}
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.LoggedIn() {
			t.Fatalf("rejected API key cleared the login state: %+v", cfg)
		}
	})

	t.Run("sql preserves login after a rejected API key", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		path := filepath.Join(t.TempDir(), "config.yaml")
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
			response.WriteHeader(http.StatusForbidden)
			response.Write([]byte(`{"error_message":"invalid api key"}`))
		}))
		defer server.Close()

		t.Setenv("SEADB_CONFIG", path)
		saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, _, stderr := runCLI(
			t,
			binary,
			[]string{"sql", "--base", baseID, "-e", "SELECT 1;"},
		)
		if exitCode != 1 || !strings.Contains(stderr, "invalid api key") {
			t.Fatalf("unexpected rejected-key result: exit=%d stderr=%s", exitCode, stderr)
		}
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.LoggedIn() {
			t.Fatalf("rejected API key cleared the login state: %+v", cfg)
		}
		if _, err := os.Stat(testCredentialPath(path)); err != nil {
			t.Fatalf("rejected API key removed the credential: %v", err)
		}
	})

	t.Run("sql preserves login with an unusable credential", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		const server = "https://seadb.example.com"
		tests := []struct {
			name          string
			otherUsername string
			wantError     string
		}{
			{
				name:      "missing",
				wantError: "login credential not found",
			},
			{
				name:          "different identity",
				otherUsername: "bob",
				wantError:     "does not match the configured server and username",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				t.Setenv("SEADB_CONFIG", path)
				saveTestLogin(t, path, server, "")
				if test.otherUsername != "" {
					store := newTestStore(t, path)
					if err := store.Set(server, test.otherUsername, "encoded-key"); err != nil {
						t.Fatal(err)
					}
				}

				exitCode, _, stderr := runCLI(
					t,
					binary,
					[]string{"sql", "--base", baseID, "-e", "SELECT 1;"},
				)
				if exitCode != 1 {
					t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
				}
				if !strings.Contains(stderr, test.wantError) {
					t.Fatalf("unexpected credential error: %s", stderr)
				}
				current, err := config.Load()
				if err != nil {
					t.Fatal(err)
				}
				if !current.LoggedIn() {
					t.Fatalf("unusable credential cleared the login state: %+v", current)
				}
				if test.otherUsername != "" {
					if _, err := os.Stat(testCredentialPath(path)); err != nil {
						t.Fatalf("unusable credential was removed: %v", err)
					}
				}
			})
		}
	})

	t.Run("usage errors", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		const baseName = "my_base"
		for _, args := range [][]string{
			{"set-config"},
			{"set-config", "--credential-store", "invalid"},
			{"logout", "--local"},
			{"login", "--server", "not-a-url"},
			{"sql", "-e", "SELECT 1;"},
			{"sql", "--base", "not-a-uuid", "-e", "SELECT 1;"},
			{"sql", "--base", baseID},
			{"sql", "--base", baseID, "-e", ""},
			{"sql", "--base", baseID, "-e", "SELECT 1;", "--server", "http://127.0.0.1:8888"},
			{"base", "bogus"},
			{"base", "list", "--scope", "invalid"},
			{"base", "list", "extra"},
			{"base", "stats", ""},
			{"base", "metadata", ""},
			{"base", "delete", ""},
			{"base", "set-owner", baseID, ""},
			{"base", "set-owner", baseName, ""},
			{"base", "set-owner", "", "bob"},
			{"base", "set-id", baseID},
			{"base", "set-id", "", "a1b2c3d4-e5f6-4a1b-8c2d-3e4f5a6b7c8d"},
			{"base", "set-id", baseID, "not-a-uuid"},
			{"base", "set-id", baseName, "not-a-uuid"},
			{"base", "set-id", baseID, baseID},
			{"base", "create", "--name", "template"},
			{"base", "create", "--name", baseID},
			{"base", "set-name", baseID},
			{"base", "set-name", "", "new_name"},
			{"base", "set-name", baseID, ""},
			{"base", "set-name", baseName, ""},
			{"base", "set-name", baseID, "template"},
			{"base", "set-name", baseName, "template"},
			{"base", "set-name", baseID, baseID},
			{"base", "set-name", baseName, baseID},
			{"user", "bogus"},
			{"user", "list", "extra"},
			{"user", "create", ""},
			{"auth", "bogus"},
			{"auth", "create-token", "not-a-uuid", "--table", "Tasks", "--permission", "read"},
		} {
			exitCode, _, stderr := runCLI(t, binary, args)
			if exitCode != 2 {
				t.Fatalf("unexpected exit code %d for %v, stderr: %s", exitCode, args, stderr)
			}
		}
	})

	t.Run("only set-config accepts the timeout option", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		t.Setenv("SEADB_CONFIG", filepath.Join(t.TempDir(), "config.yaml"))
		for _, args := range [][]string{
			{"login", "--timeout", "5s"},
			{"logout", "--timeout", "5s"},
			{"sql", "--base", baseID, "-e", "SELECT 1;", "--timeout", "5s"},
			{"base", "list", "--timeout", "5s"},
			{"base", "set-id", baseID, baseID, "--timeout", "5s"},
			{"user", "list", "--timeout", "5s"},
			{"auth", "create-token", baseID, "-t", "Tasks", "-p", "read", "--timeout", "5s"},
		} {
			exitCode, _, stderr := runCLI(t, binary, args)
			if exitCode != 2 {
				t.Fatalf("unexpected exit code %d for %v: %s", exitCode, args, stderr)
			}
			assertContainsAll(t, stderr, []string{"unknown flag: --timeout"})
		}
	})

	t.Run("an unusable config file only blocks commands that read it", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte("server: [oops\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SEADB_CONFIG", path)

		for _, args := range [][]string{
			{"set-config"},
			{"logout", "--bogus"},
			{"logout", "extra"},
			{"base", "list", "--scope", "invalid"},
			{"base", "stats", ""},
		} {
			if exitCode, _, _ := runCLI(t, binary, args); exitCode != 2 {
				t.Fatalf("unexpected exit code %d for %v", exitCode, args)
			}
		}

		for _, args := range [][]string{
			{"--help"},
			{"login", "--help"},
			{"help", "logout"},
			{"completion", "bash"},
		} {
			if exitCode, _, stderr := runCLI(t, binary, args); exitCode != 0 {
				t.Fatalf("unexpected exit code %d for %v: %s", exitCode, args, stderr)
			}
		}

		exitCode, _, stderr := runCLI(t, binary, []string{"logout"})
		if exitCode != 1 {
			t.Fatalf("unexpected logout exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stderr, []string{"parse config file"})
	})

	t.Run("a help flag value is not a help request", func(t *testing.T) {
		t.Setenv("SEADB_CONFIG", filepath.Join(t.TempDir(), "config.yaml"))
		for _, test := range []struct {
			args      []string
			wantError string
		}{
			{
				args:      []string{"login", "-u", "--help", "-p", "secret"},
				wantError: "server URL is required",
			},
			{
				args: []string{
					"sql",
					"--base", "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b",
					"-e", "--help",
				},
				wantError: "not logged in",
			},
		} {
			exitCode, _, stderr := runCLI(t, binary, test.args)
			if exitCode != 1 {
				t.Fatalf("unexpected exit code %d for %v: %s", exitCode, test.args, stderr)
			}
			assertContainsAll(t, stderr, []string{test.wantError})
		}
	})
}

func buildCLI(t *testing.T) string {
	t.Helper()
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test source path")
	}

	binary := filepath.Join(t.TempDir(), "seadb-cli")
	command := exec.Command("go", "build", "-o", binary, ".")
	command.Dir = filepath.Dir(filepath.Dir(currentFile))
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}
	return binary
}

func runCLI(t *testing.T, binary string, args []string) (int, string, string) {
	t.Helper()
	return runCLIWithInput(t, binary, "", args)
}

func runCLIWithInput(t *testing.T, binary, input string, args []string) (int, string, string) {
	t.Helper()
	command := exec.Command(binary, args...)
	command.Env = os.Environ()
	command.Stdin = strings.NewReader(input)

	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	err := command.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("run CLI: %v", err)
	}
	return exitErr.ExitCode(), stdout.String(), stderr.String()
}

func saveTestLogin(
	t *testing.T,
	path string,
	server string,
	encoded string,
) {
	t.Helper()
	t.Setenv("SEADB_CONFIG", path)
	cfg := config.Config{
		Server:          server,
		Timeout:         config.Duration(config.DefaultTimeout),
		CredentialStore: credential.StoreFile,
		Username:        "alice",
		KeyID:           "api_1",
	}
	if err := config.Save(cfg); err != nil {
		t.Fatal(err)
	}
	if encoded != "" {
		store := newTestStore(t, path)
		if err := store.Set(cfg.Server, cfg.Username, encoded); err != nil {
			t.Fatal(err)
		}
	}
}

func newTestStore(t *testing.T, configPath string) credential.Store {
	t.Helper()
	store, err := credential.NewStore(credential.StoreFile, configPath)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func testCredentialPath(configPath string) string {
	return strings.TrimSuffix(configPath, filepath.Ext(configPath)) + ".credentials"
}

func writeBaseListPage(t *testing.T, response http.ResponseWriter, start, count int) {
	t.Helper()
	response.Write([]byte(`{"bases":[`))
	for i := 0; i < count; i++ {
		if i > 0 {
			response.Write([]byte(","))
		}
		if _, err := fmt.Fprintf(
			response,
			`{"id":"base-%03d","storage":%d,"rows":%d}`,
			start+i,
			start+i,
			(start+i)*2,
		); err != nil {
			t.Fatal(err)
		}
	}
	response.Write([]byte(`]}`))
}

func assertContainsAll(t *testing.T, output string, expected []string) {
	t.Helper()
	for _, value := range expected {
		if !strings.Contains(output, value) {
			t.Fatalf("output does not contain %q:\n%s", value, output)
		}
	}
}
