package test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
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
	err = api.CreateAPIKey(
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
	if client.KeyID != "api_1" || client.Encoded != "encoded-key" {
		t.Fatalf("unexpected API key: %+v", client)
	}
	if err := api.DeleteAPIKey(context.Background(), client); err != nil {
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
	client.Encoded = "encoded-key"
	result, err := client.Query(
		context.Background(),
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

func TestBaseManagementAPI(t *testing.T) {
	const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"
	const newBaseID = "a1b2c3d4-e5f6-4a1b-8c2d-3e4f5a6b7c8d"

	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "ApiKey encoded-key" {
			t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
		}

		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/base":
			body, err := io.ReadAll(request.Body)
			if err != nil {
				t.Fatal(err)
			}
			if len(body) != 0 {
				t.Fatalf("unexpected create body %q", body)
			}
		case request.Method == http.MethodGet && request.URL.Path == "/api/v1/users/bases":
			response.Write([]byte(`["` + baseID + `"]`))
		case request.Method == http.MethodGet && request.URL.Path == "/api/v1/bases":
			if request.URL.Query().Get("offset") == "99" {
				response.Write([]byte(`null`))
				return
			}
			if request.URL.Query().Get("offset") != "7" || request.URL.Query().Get("limit") != "5" {
				t.Fatalf("unexpected list-all query %q", request.URL.RawQuery)
			}
			response.Write([]byte(`{"bases":[{"id":"` + baseID + `","storage":12.5,"rows":3}]}`))
		case request.Method == http.MethodGet && request.URL.Path == "/api/v1/"+baseID+"/base-info":
			response.Write([]byte(`{"id":"` + baseID + `","storage":12.5,"rows":3}`))
		case request.Method == http.MethodGet && request.URL.Path == "/api/v1/"+baseID+"/metadata":
			response.Write([]byte(`{"tables":[],"storage":"12"}`))
		case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/"+baseID+"/base":
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/base/update-base-owner":
			body := struct {
				Username string `json:"username"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			switch body.Username {
			case "bob":
				response.Write([]byte(`{"success":true}`))
			case "rejected":
				response.Write([]byte(`{"success":false}`))
			default:
				t.Fatalf("unexpected owner request: %+v", body)
			}
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/base/update-base-id":
			body := struct {
				NewBaseID string `json:"base_id"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			switch body.NewBaseID {
			case newBaseID:
				response.Write([]byte(`{"success":true}`))
			case "rejected":
				response.Write([]byte(`{"success":false}`))
			default:
				t.Fatalf("unexpected base id request: %+v", body)
			}
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/base/update-base-name":
			body := struct {
				BaseName string `json:"name"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			switch body.BaseName {
			case "my_base":
				response.Write([]byte(`{"success":true}`))
			case "rejected":
				response.Write([]byte(`{"success":false}`))
			default:
				t.Fatalf("unexpected base name request: %+v", body)
			}
		default:
			http.NotFound(response, request)
		}
	}))
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.Encoded = "encoded-key"
	if err := client.CreateBase(context.Background(), baseID); err != nil {
		t.Fatal(err)
	}
	userBases, err := client.ListUserBases(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(userBases) != 1 || userBases[0] != baseID {
		t.Fatalf("unexpected user bases: %v", userBases)
	}
	allBases, err := client.ListAllBasesPage(context.Background(), 7, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(allBases) != 1 || allBases[0].ID != baseID || allBases[0].Storage != 12.5 || allBases[0].Rows != 3 {
		t.Fatalf("unexpected all bases: %+v", allBases)
	}
	emptyBases, err := client.ListAllBasesPage(context.Background(), 99, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(emptyBases) != 0 {
		t.Fatalf("unexpected null list response: %+v", emptyBases)
	}
	stats, err := client.BaseStats(context.Background(), baseID)
	if err != nil {
		t.Fatal(err)
	}
	if string(stats) != `{"id":"`+baseID+`","storage":12.5,"rows":3}` {
		t.Fatalf("unexpected stats JSON %s", stats)
	}
	metadata, err := client.BaseMetadata(context.Background(), baseID)
	if err != nil {
		t.Fatal(err)
	}
	if string(metadata) != `{"tables":[],"storage":"12"}` {
		t.Fatalf("unexpected metadata JSON %s", metadata)
	}
	if err := client.SetBaseOwner(context.Background(), baseID, "bob"); err != nil {
		t.Fatal(err)
	}
	if err := client.SetBaseOwner(context.Background(), baseID, "rejected"); err == nil {
		t.Fatal("expected unsuccessful owner response to fail")
	}
	if err := client.SetBaseID(context.Background(), baseID, newBaseID); err != nil {
		t.Fatal(err)
	}
	if err := client.SetBaseID(context.Background(), baseID, "rejected"); err == nil {
		t.Fatal("expected unsuccessful set base id response to fail")
	}
	if err := client.SetBaseName(context.Background(), baseID, "my_base"); err != nil {
		t.Fatal(err)
	}
	if err := client.SetBaseName(context.Background(), baseID, "rejected"); err == nil {
		t.Fatal("expected unsuccessful set base name response to fail")
	}
	if err := client.DeleteBase(context.Background(), baseID); err != nil {
		t.Fatal(err)
	}
}

func TestUserAndAuthorizationManagementAPI(t *testing.T) {
	const baseID = "2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b"

	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "ApiKey encoded-key" {
			t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
		}

		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/users":
			body := struct {
				UserName string   `json:"username"`
				Password string   `json:"password"`
				Roles    []string `json:"roles"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.UserName != "" || body.Password != "secret" || len(body.Roles) != 0 {
				t.Fatalf("unexpected create user request: %+v", body)
			}
			response.Write([]byte(`{"username":"user_generated","roles":["default_role"]}`))
		case request.Method == http.MethodPut && request.URL.Path == "/api/v1/users":
			body := struct {
				UserName string   `json:"username"`
				Password string   `json:"password"`
				Roles    []string `json:"roles"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.UserName != "alice" || body.Password != "new-secret" ||
				len(body.Roles) != 1 || body.Roles[0] != "admin" {
				t.Fatalf("unexpected update user request: %+v", body)
			}
			// SeaDB answers successful user updates with HTTP 200 and no body.
		case request.Method == http.MethodDelete && request.URL.Path == "/api/v1/users":
			body := struct {
				UserName string `json:"username"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.UserName != "alice" {
				t.Fatalf("unexpected delete user request: %+v", body)
			}
		case request.Method == http.MethodGet && request.URL.Path == "/api/v1/users":
			if request.URL.Query().Get("offset") != "7" || request.URL.Query().Get("limit") != "5" {
				t.Fatalf("unexpected list users query %q", request.URL.RawQuery)
			}
			response.Write([]byte(`[{"username":"alice","roles":["admin"]}]`))
		case request.Method == http.MethodPost && request.URL.Path == "/api/v1/"+baseID+"/jwt-token":
			body := struct {
				Tables      []string `json:"tables"`
				Permissions []string `json:"permissions"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if len(body.Tables) != 1 || body.Tables[0] != "Tasks" ||
				len(body.Permissions) != 1 || body.Permissions[0] != api.PermissionReadWrite {
				t.Fatalf("unexpected JWT token request: %+v", body)
			}
			response.Write([]byte(`{"jwt_token":"signed-token"}`))
		default:
			http.NotFound(response, request)
		}
	}))
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.Encoded = "encoded-key"

	user, err := client.CreateUser(context.Background(), "", "secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if user.UserName != "user_generated" || len(user.Roles) != 1 || user.Roles[0] != "default_role" {
		t.Fatalf("unexpected created user: %+v", user)
	}
	if err := client.UpdateUser(context.Background(), "alice", "new-secret", []string{"admin"}); err != nil {
		t.Fatal(err)
	}
	users, err := client.ListUsersPage(context.Background(), 7, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(users) != 1 || users[0].UserName != "alice" ||
		len(users[0].Roles) != 1 || users[0].Roles[0] != "admin" {
		t.Fatalf("unexpected user list: %+v", users)
	}
	token, err := client.CreateJWTToken(
		context.Background(),
		baseID,
		[]string{"Tasks"},
		[]string{api.PermissionReadWrite},
	)
	if err != nil {
		t.Fatal(err)
	}
	if token != "signed-token" {
		t.Fatalf("unexpected JWT token %q", token)
	}
	if err := client.DeleteUser(context.Background(), "alice"); err != nil {
		t.Fatal(err)
	}
}

func TestCreateJWTTokenRejectsMissingToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Write([]byte(`{"jwt_token":""}`))
	}))
	defer server.Close()

	client, err := api.NewClient(server.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.Encoded = "encoded-key"
	if _, err := client.CreateJWTToken(
		context.Background(),
		"2b5d1e7a-5ca1-4e61-b236-c4f0c50cf65b",
		[]string{"Tasks"},
		[]string{api.PermissionRead},
	); err == nil {
		t.Fatal("expected missing JWT token to fail")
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
	client.KeyID = "api_1"
	client.Encoded = "expired"
	err = api.DeleteAPIKey(context.Background(), client)
	if !api.IsInvalidAPIKey(err) {
		t.Fatalf("expected invalid API key error, got %v", err)
	}
}

func TestNewClientWithoutTimeout(t *testing.T) {
	client, err := api.NewClientWithoutTimeout("http://127.0.0.1:8080")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	if _, err := api.NewClientWithoutTimeout("ftp://seadb.example.com"); err == nil {
		t.Fatal("expected unsupported server scheme to be rejected")
	}
}
