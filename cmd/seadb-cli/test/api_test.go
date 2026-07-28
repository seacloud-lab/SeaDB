package test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/login"
)

type loginAPIKeyRequest struct {
	KeyName    string `json:"key_name"`
	ExpireTime int64  `json:"expire_time"`
}

type logoutAPIKeyRequest struct {
	IDs []string `json:"ids"`
}

type queryAPIRequest struct {
	SQL string `json:"sql"`
}

func TestLoginAPIFlow(t *testing.T) {
	var deletedIDs []string
	handler := http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && request.URL.Path == "/ping":
			response.Write([]byte(`{"ret":"pong"}`))
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/users/api_keys":
			expected := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:secret"))
			if request.Header.Get("Authorization") != expected {
				t.Fatalf("unexpected login authorization header %q", request.Header.Get("Authorization"))
			}
			body := loginAPIKeyRequest{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.KeyName != "seadb-cli-login@host" || body.ExpireTime != 1234 {
				t.Fatalf("unexpected login request: %+v", body)
			}
			response.Write([]byte(`{"key_id":"api_1","encoded":"encoded-key","key_name":"seadb-cli-login@host","creation":1000,"expiration":1234}`))
		case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/users/api_keys":
			if request.Header.Get("Authorization") != "ApiKey encoded-key" {
				t.Fatalf("unexpected API key authorization header %q", request.Header.Get("Authorization"))
			}
			body := logoutAPIKeyRequest{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			deletedIDs = body.IDs
			response.Write([]byte(`{"deleted_ids":["api_1"]}`))
		default:
			http.NotFound(response, request)
		}
	})
	server := httptest.NewServer(handler)
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	key, err := login.CreateAPIKey(
		context.Background(),
		client,
		"alice",
		"secret",
		"seadb-cli-login@host",
		1234,
	)
	if err != nil {
		t.Fatal(err)
	}
	if key.KeyID != "api_1" || key.Encoded != "encoded-key" {
		t.Fatalf("unexpected API key: %+v", key)
	}
	if err := login.DeleteAPIKeys(
		context.Background(),
		client,
		key.Encoded,
		[]string{key.KeyID},
	); err != nil {
		t.Fatal(err)
	}
	if len(deletedIDs) != 1 || deletedIDs[0] != "api_1" {
		t.Fatalf("unexpected deleted IDs: %v", deletedIDs)
	}
}

func TestSQLQueryAPI(t *testing.T) {
	const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/v1/"+baseID+"/query" {
			http.NotFound(response, request)
			return
		}
		if request.Header.Get("Authorization") != "ApiKey encoded-key" {
			t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
		}
		body := queryAPIRequest{}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.SQL != "SELECT title, priority FROM Tasks" {
			t.Fatalf("unexpected SQL %q", body.SQL)
		}
		response.Write([]byte(`{
			"success": true,
			"error_message": "",
			"metadata": [
				{"id":"0000","key":"0000","name":"title","type":"text"},
				{"id":"0001","key":"0001","name":"priority","type":"int"}
			],
			"results": [{"0000":"Task A","0001":2}],
			"is_join_stmt": false
		}`))
	}))
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	result, err := client.Query(
		context.Background(),
		"encoded-key",
		baseID,
		"SELECT title, priority FROM Tasks",
	)
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]json.RawMessage
	if err := json.Unmarshal(result.Results, &rows); err != nil {
		t.Fatal(err)
	}
	if len(result.Metadata) != 2 || len(rows) != 1 {
		t.Fatalf("unexpected query response: %+v", result)
	}
	if string(rows[0]["0000"]) != `"Task A"` {
		t.Fatalf("unexpected query value %s", rows[0]["0000"])
	}
}

func TestInvalidAPIKeyError(t *testing.T) {
	if _, err := api.NewClient("ftp://seadb.example.com", time.Second); err == nil {
		t.Fatal("expected unsupported server scheme to be rejected")
	}

	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusForbidden)
		response.Write([]byte(`{"error_message":"invalid api key"}`))
	}))
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	err = login.DeleteAPIKeys(context.Background(), client, "expired", []string{"api_1"})
	if !api.IsInvalidAPIKey(err) {
		t.Fatalf("expected invalid API key error, got %v", err)
	}
}
