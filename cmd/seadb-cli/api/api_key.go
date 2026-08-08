package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
)

// APIKey is the credential returned by SeaDB login.
type APIKey struct {
	KeyID      string `json:"key_id"`
	Encoded    string `json:"encoded"`
	KeyName    string `json:"key_name"`
	CreateTime int64  `json:"creation"`
	ExpireTime int64  `json:"expiration"`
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

// CreateAPIKey authenticates with Basic Auth and returns a new key.
func CreateAPIKey(
	ctx context.Context,
	client *Client,
	username string,
	password string,
	keyName string,
	expireTime int64,
) (APIKey, error) {
	request := createAPIKeyRequest{
		KeyName:    keyName,
		ExpireTime: expireTime,
	}

	response := APIKey{}
	if err := client.DoJSON(
		ctx,
		http.MethodPost,
		"/api/v1/users/api_keys",
		basicAuthorization(username, password),
		request,
		&response,
	); err != nil {
		return APIKey{}, fmt.Errorf("create login API key: %w", err)
	}
	if response.KeyID == "" || response.Encoded == "" {
		return APIKey{}, errors.New("create login API key: response is missing key_id or encoded")
	}
	return response, nil
}

// DeleteAPIKeys revokes API keys using the current API key.
func DeleteAPIKeys(
	ctx context.Context,
	client *Client,
	encoded string,
	keyIDs []string,
) error {
	request := deleteAPIKeysRequest{
		IDs: keyIDs,
	}
	response := deleteAPIKeysResponse{}
	if err := client.DoJSON(
		ctx,
		http.MethodDelete,
		"/api/v1/users/api_keys",
		APIKeyAuthorization(encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("delete API key: %w", err)
	}
	// SeaDB returns HTTP 200 even when a requested key does not exist.
	for _, keyID := range keyIDs {
		if !slices.Contains(response.DeletedIDs, keyID) {
			return fmt.Errorf("delete API key: SeaDB did not delete %q", keyID)
		}
	}
	return nil
}

func basicAuthorization(username, password string) string {
	payload := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return "Basic " + payload
}
