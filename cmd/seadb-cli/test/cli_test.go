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
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
)

type cliQueryRequest struct {
	SQL string `json:"sql"`
}

type cliSetBaseOwnerRequest struct {
	Username string `json:"username"`
}

func TestConfigStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	store, err := login.NewConfigStore(path)
	if err != nil {
		t.Fatal(err)
	}
	expected := login.Config{
		Server:          "https://seadb.example.com",
		Timeout:         login.Duration(45 * time.Second),
		CredentialStore: login.StoreFile,
		Username:        "alice",
		KeyID:           "api_1",
	}
	toSave := expected
	toSave.Server = " https://seadb.example.com/ "
	if err := store.Save(toSave); err != nil {
		t.Fatal(err)
	}
	actual, err := store.Load()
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
	expected.Timeout = login.Duration(12 * time.Second)
	if err := store.Save(expected); err != nil {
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
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			invalidStore, err := login.NewConfigStore(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := invalidStore.Load(); err == nil {
				t.Fatal("expected invalid config to be rejected")
			}
		})
	}

	emptyPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	emptyStore, err := login.NewConfigStore(emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := emptyStore.Load()
	if err != nil {
		t.Fatal(err)
	}
	if empty.Timeout.Duration() != login.DefaultTimeout ||
		empty.CredentialStore != login.StoreKeyring {
		t.Fatalf("unexpected defaults: %+v", empty)
	}

	if err := store.Save(login.Config{
		Timeout:         login.Duration(login.DefaultTimeout),
		CredentialStore: login.StoreKeyring,
		Username:        "alice",
		KeyID:           "api_1",
	}); err == nil {
		t.Fatal("expected incomplete login state to be rejected")
	}
}

func TestFileCredentialStore(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	store, err := login.NewCredentialStore(
		login.StoreFile,
		configPath,
		"https://seadb.example.com",
		"alice",
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Set("encoded-key"); err != nil {
		t.Fatal(err)
	}
	encoded, err := store.Get()
	if err != nil || encoded != "encoded-key" {
		t.Fatalf("unexpected credential %q: %v", encoded, err)
	}

	otherStore, err := login.NewCredentialStore(
		login.StoreFile,
		configPath,
		"https://seadb.example.com",
		"bob",
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherStore.Get(); err == nil {
		t.Fatal("expected mismatched credential identity to be rejected")
	}

	credentialPath := configPath + ".credentials"
	if err := os.Chmod(credentialPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.Set("replacement-key"); err != nil {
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

				store, err := login.NewConfigStore(path)
				if err != nil {
					t.Fatal(err)
				}
				cfg, err := store.Load()
				if err != nil {
					t.Fatal(err)
				}
				if cfg.Server != server.URL ||
					cfg.Timeout.Duration() != test.timeout ||
					cfg.CredentialStore != login.StoreFile {
					t.Fatalf("unexpected configuration: %+v", cfg)
				}
			})
		}
	})

	t.Run("install and uninstall removes the default directory", func(t *testing.T) {
		homeDir := t.TempDir()
		t.Setenv("HOME", homeDir)
		t.Setenv("PATH", "/usr/bin:/bin")
		configPath, err := login.DefaultConfigPath()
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

		store, err := login.NewConfigStore(configPath)
		if err != nil {
			t.Fatal(err)
		}
		cfg := login.Config{
			Server:          "https://seadb.example.com",
			Timeout:         login.Duration(login.DefaultTimeout),
			CredentialStore: login.StoreFile,
			Username:        "alice",
			KeyID:           "api_1",
		}
		if err := store.Save(cfg); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(configPath+".credentials", []byte("credential"), 0o600); err != nil {
			t.Fatal(err)
		}

		customConfigPath := filepath.Join(configDir, "custom.yaml")
		customStore, err := login.NewConfigStore(customConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := customStore.Save(login.Config{
			Server:          "https://custom.seadb.example.com",
			Timeout:         login.Duration(login.DefaultTimeout),
			CredentialStore: login.StoreKeyring,
		}); err != nil {
			t.Fatal(err)
		}

		t.Setenv("SEADB_CONFIG", customConfigPath)
		exitCode, _, _ = runCLI(t, installedPath, []string{"uninstall"})
		if exitCode != 1 {
			t.Fatalf("unexpected default-login uninstall exit code %d", exitCode)
		}
		if _, err := os.Stat(configPath); err != nil {
			t.Fatalf("default-login uninstall removed configuration: %v", err)
		}

		cfg.Username = ""
		cfg.KeyID = ""
		if err := store.Save(cfg); err != nil {
			t.Fatal(err)
		}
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
				wantError: "API key api_1 stays active in SeaDB",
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
				store, credentialStore := saveTestLogin(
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

				cfg, err := store.Load()
				if err != nil {
					t.Fatal(err)
				}
				if cfg.LoggedIn() {
					t.Fatalf("logout kept the login state: %+v", cfg)
				}
				if _, err := credentialStore.Get(); !errors.Is(err, login.ErrCredentialNotFound) {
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

	t.Run("logout clears identity when credential deletion fails", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		store, _ := saveTestLogin(t, path, "https://seadb.example.com", "encoded-key")

		// A non-empty directory cannot be removed as a credential file.
		credentialPath := path + ".credentials"
		if err := os.Remove(credentialPath); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(credentialPath, "occupied"), 0o700); err != nil {
			t.Fatal(err)
		}

		exitCode, _, stderr := runCLI(t, binary, []string{"logout"})
		if exitCode != 1 {
			t.Fatalf("unexpected logout exit code %d: %s", exitCode, stderr)
		}
		assertContainsAll(t, stderr, []string{
			"API key api_1 stays active in SeaDB",
			"cleared the local login identity",
		})
		cfg, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.LoggedIn() {
			t.Fatalf("login identity survived the recovery logout: %+v", cfg)
		}
	})

	t.Run("login keeps the configured timeout", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		store, err := login.NewConfigStore(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Save(login.Config{
			Server:          "http://127.0.0.1:1",
			Timeout:         login.Duration(login.DefaultTimeout),
			CredentialStore: login.StoreFile,
		}); err != nil {
			t.Fatal(err)
		}

		exitCode, _, stderr := runCLI(t, binary, []string{"login", "--timeout", "5s"})
		if exitCode != 1 || !strings.Contains(stderr, "login requires an interactive terminal") {
			t.Fatalf("unexpected login failure: exit=%d stderr=%s", exitCode, stderr)
		}
		cfg, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Timeout.Duration() != login.DefaultTimeout {
			t.Fatalf("login persisted the timeout flag: %+v", cfg)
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
			if output := strings.ToLower(stdout); !strings.Contains(output, "task a") {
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
	})

	t.Run("base management commands", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"

		// The handler runs on server goroutines, so guard the state it shares with the test.
		var recorded sync.Mutex
		var createdBaseID string
		var allListOffsets []string
		requestedBaseID := func() string {
			recorded.Lock()
			defer recorded.Unlock()
			return createdBaseID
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
				recorded.Lock()
				createdBaseID = strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/api/v1/"), "/base")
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
			case request.Method == http.MethodGet && request.URL.Path == "/api/v1/"+baseID+"/base-info":
				response.Write([]byte(`{"id":"` + baseID + `","storage":12.5,"rows":3}`))
			case request.Method == http.MethodGet && request.URL.Path == "/api/v1/"+baseID+"/metadata":
				response.Write([]byte(`{"tables":[],"storage":"12"}`))
			case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/"+baseID+"/base":
			case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/base/update-base-owner":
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
			default:
				http.NotFound(response, request)
			}
		}))
		defer server.Close()

		path := filepath.Join(t.TempDir(), "config.yaml")
		t.Setenv("SEADB_CONFIG", path)
		store, _ := saveTestLogin(t, path, server.URL, "encoded-key")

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

		exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "stats", baseID})
		if exitCode != 0 {
			t.Fatalf("unexpected stats exit code %d: %s", exitCode, stderr)
		}
		if stdout != `{"id":"`+baseID+`","storage":12.5,"rows":3}`+"\n" {
			t.Fatalf("unexpected stats output %q", stdout)
		}

		exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "metadata", baseID})
		if exitCode != 0 {
			t.Fatalf("unexpected metadata exit code %d: %s", exitCode, stderr)
		}
		if stdout != `{"tables":[],"storage":"12"}`+"\n" {
			t.Fatalf("unexpected metadata output %q", stdout)
		}

		exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "set-owner", baseID, "bob"})
		if exitCode != 0 {
			t.Fatalf("unexpected set-owner exit code %d: %s", exitCode, stderr)
		}
		if stdout != "OK: base owner updated\n" {
			t.Fatalf("unexpected set-owner output %q", stdout)
		}

		exitCode, _, stderr = runCLI(t, binary, []string{"base", "set-owner", baseID, "denied"})
		if exitCode != 1 || !strings.Contains(stderr, "permission denied") {
			t.Fatalf("unexpected permission failure: exit=%d stderr=%s", exitCode, stderr)
		}
		cfg, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.LoggedIn() {
			t.Fatalf("permission error cleared the login state: %+v", cfg)
		}

		exitCode, _, stderr = runCLI(t, binary, []string{"base", "delete", baseID})
		if exitCode != 2 || !strings.Contains(stderr, "requires --yes") {
			t.Fatalf("unexpected delete confirmation failure: exit=%d stderr=%s", exitCode, stderr)
		}

		for _, yesOption := range []string{"--yes", "-y"} {
			exitCode, stdout, stderr = runCLI(t, binary, []string{"base", "delete", baseID, yesOption})
			if exitCode != 0 {
				t.Fatalf("unexpected delete exit code %d for %s: %s", exitCode, yesOption, stderr)
			}
			if stdout != "OK: base deleted\n" {
				t.Fatalf("unexpected delete output for %s: %q", yesOption, stdout)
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

	// The cleanup itself is covered by the SQL cases, since both share it.
	// This only asserts that base commands route invalid keys into it.
	t.Run("base discards a rejected API key", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		path := filepath.Join(t.TempDir(), "config.yaml")
		server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
			response.WriteHeader(http.StatusForbidden)
			response.Write([]byte(`{"error_message":"invalid api key"}`))
		}))
		defer server.Close()

		t.Setenv("SEADB_CONFIG", path)
		store, _ := saveTestLogin(t, path, server.URL, "encoded-key")

		exitCode, _, stderr := runCLI(t, binary, []string{"base", "metadata", baseID})
		if exitCode != 1 {
			t.Fatalf("unexpected exit code %d: %s", exitCode, stderr)
		}
		cfg, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.LoggedIn() {
			t.Fatalf("rejected API key kept the login state: %+v", cfg)
		}
	})

	t.Run("sql discards a rejected API key", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		for _, test := range []struct {
			name           string
			undeletable    bool
			wantMessage    string
			wantCredential bool
		}{
			{name: "clears the credential", wantMessage: "run seadb-cli login"},
			{
				name:           "clears the identity when deletion fails",
				undeletable:    true,
				wantMessage:    "has to be removed manually",
				wantCredential: true,
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
					if test.undeletable {
						if err := os.Remove(path + ".credentials"); err != nil {
							t.Fatal(err)
						}
						if err := os.MkdirAll(
							filepath.Join(path+".credentials", "occupied"),
							0o700,
						); err != nil {
							t.Fatal(err)
						}
					}
					response.WriteHeader(http.StatusForbidden)
					response.Write([]byte(`{"error_message":"invalid api key"}`))
				}))
				defer server.Close()

				t.Setenv("SEADB_CONFIG", path)
				store, _ := saveTestLogin(t, path, server.URL, "encoded-key")

				exitCode, _, stderr := runCLI(
					t,
					binary,
					[]string{"sql", "--base", baseID, "-e", "SELECT 1;"},
				)
				if exitCode != 1 {
					t.Fatalf("unexpected exit code %d", exitCode)
				}
				assertContainsAll(t, stderr, []string{
					"login API key api_1 is invalid",
					test.wantMessage,
				})
				cfg, err := store.Load()
				if err != nil {
					t.Fatal(err)
				}
				if cfg.LoggedIn() {
					t.Fatalf("rejected API key kept the login state: %+v", cfg)
				}
				_, err = os.Stat(path + ".credentials")
				switch {
				case test.wantCredential && err != nil:
					t.Fatalf("credential was removed: %v", err)
				case !test.wantCredential && !errors.Is(err, os.ErrNotExist):
					t.Fatalf("credential was kept: %v", err)
				}
			})
		}
	})

	t.Run("sql discards an unusable credential", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
		const server = "https://seadb.example.com"
		tests := []struct {
			name           string
			otherUsername  string
			switchStore    bool
			undeletable    bool
			wantStderrHead string
			wantCredential bool
		}{
			{
				name:           "missing",
				wantStderrHead: "login credential not found",
			},
			{
				name:           "unreadable",
				otherUsername:  "bob",
				wantStderrHead: "read login credential",
			},
			{
				name:           "undeletable",
				undeletable:    true,
				wantStderrHead: "has to be removed manually",
				wantCredential: true,
			},
			{
				name:           "manually switched credential store",
				switchStore:    true,
				wantStderrHead: "API key api_1 stays active",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				t.Setenv("SEADB_CONFIG", path)
				encoded := ""
				if test.switchStore {
					encoded = "encoded-key"
				}
				store, _ := saveTestLogin(t, path, server, encoded)
				if test.switchStore {
					cfg, err := store.Load()
					if err != nil {
						t.Fatal(err)
					}
					cfg.CredentialStore = login.StoreKeyring
					if err := store.Save(cfg); err != nil {
						t.Fatal(err)
					}
				}
				if test.otherUsername != "" {
					otherStore, err := login.NewCredentialStore(
						login.StoreFile,
						path,
						server,
						test.otherUsername,
					)
					if err != nil {
						t.Fatal(err)
					}
					if err := otherStore.Set("encoded-key"); err != nil {
						t.Fatal(err)
					}
				}
				if test.undeletable {
					if err := os.MkdirAll(
						filepath.Join(path+".credentials", "occupied"),
						0o700,
					); err != nil {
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
				assertContainsAll(t, stderr, []string{
					test.wantStderrHead,
					"api_1",
				})
				current, err := store.Load()
				if err != nil {
					t.Fatal(err)
				}
				if current.LoggedIn() {
					t.Fatalf("unusable credential kept the login state: %+v", current)
				}
				_, err = os.Stat(path + ".credentials")
				switch {
				case test.wantCredential && err != nil:
					t.Fatalf("credential was removed: %v", err)
				case !test.wantCredential && !errors.Is(err, os.ErrNotExist):
					t.Fatalf("credential was kept: %v", err)
				}
			})
		}
	})

	t.Run("usage errors", func(t *testing.T) {
		const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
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
			{"base", "stats", "not-a-uuid"},
			{"base", "set-owner", baseID, ""},
		} {
			exitCode, _, _ := runCLI(t, binary, args)
			if exitCode != 2 {
				t.Fatalf("unexpected exit code %d for %v", exitCode, args)
			}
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
) (*login.ConfigStore, login.CredentialStore) {
	t.Helper()
	store, err := login.NewConfigStore(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := login.Config{
		Server:          server,
		Timeout:         login.Duration(login.DefaultTimeout),
		CredentialStore: login.StoreFile,
		Username:        "alice",
		KeyID:           "api_1",
	}
	if err := store.Save(cfg); err != nil {
		t.Fatal(err)
	}
	credentialStore, err := login.NewCredentialStore(
		cfg.CredentialStore,
		path,
		cfg.Server,
		cfg.Username,
	)
	if err != nil {
		t.Fatal(err)
	}
	if encoded != "" {
		if err := credentialStore.Set(encoded); err != nil {
			t.Fatal(err)
		}
	}
	return store, credentialStore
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
