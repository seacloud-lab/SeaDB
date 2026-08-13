package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
)

type apiKeyResponse struct {
	KeyID   string `json:"key_id"`
	Encoded string `json:"encoded"`
}

type createAPIKeyRequest struct {
	KeyName    string `json:"key_name"`
	ExpireTime int64  `json:"expire_time"`
}

type deleteAPIKeysRequest struct {
	IDs []string `json:"ids"`
}

type deleteAPIKeysResponse struct {
	DeletedIDs []string `json:"deleted_ids"`
}

// CreateAPIKey authenticates with Basic Auth and assigns the new key to client.
func CreateAPIKey(
	ctx context.Context,
	client *Client,
	username string,
	password string,
	keyName string,
	expireTime int64,
) error {
	request := createAPIKeyRequest{
		KeyName:    keyName,
		ExpireTime: expireTime,
	}

	response := apiKeyResponse{}
	if err := client.DoJSON(
		ctx,
		http.MethodPost,
		"/api/v1/users/api_keys",
		basicAuthorization(username, password),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("create login API key: %w", err)
	}
	if response.KeyID == "" || response.Encoded == "" {
		return errors.New("create login API key: response is missing key_id or encoded")
	}
	client.KeyID = response.KeyID
	client.Encoded = response.Encoded
	return nil
}

// DeleteAPIKey revokes the current API key.
func DeleteAPIKey(ctx context.Context, client *Client) error {
	request := deleteAPIKeysRequest{
		IDs: []string{client.KeyID},
	}
	response := deleteAPIKeysResponse{}
	if err := client.DoJSON(
		ctx,
		http.MethodDelete,
		"/api/v1/users/api_keys",
		apiKeyAuthorization(client.Encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("delete API key: %w", err)
	}
	// SeaDB returns HTTP 200 even when a requested key does not exist.
	if !slices.Contains(response.DeletedIDs, client.KeyID) {
		return fmt.Errorf("delete API key: SeaDB did not delete %q", client.KeyID)
	}
	return nil
}

func basicAuthorization(username, password string) string {
	payload := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return "Basic " + payload
}
