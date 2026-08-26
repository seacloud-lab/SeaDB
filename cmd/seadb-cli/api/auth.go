package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

const (
	PermissionRead      = "read"
	PermissionReadWrite = "read-write"
	PermissionAll       = "all"
)

type createJWTTokenRequest struct {
	Tables      []string `json:"tables"`
	Permissions []string `json:"permissions"`
}

type createJWTTokenResponse struct {
	Token string `json:"jwt_token"`
}

// CreateJWTToken creates a base-scoped authorization token.
func (c *Client) CreateJWTToken(
	ctx context.Context,
	baseID string,
	tables []string,
	permissions []string,
) (string, error) {
	request := createJWTTokenRequest{
		Tables:      tables,
		Permissions: permissions,
	}
	response := createJWTTokenResponse{}
	path := fmt.Sprintf("/api/v1/%s/jwt-token", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		apiKeyAuthorization(c.Encoded),
		request,
		&response,
	); err != nil {
		return "", fmt.Errorf("create JWT token for base %s: %w", baseID, err)
	}
	if response.Token == "" {
		return "", errors.New("create JWT token: response is missing jwt_token")
	}
	return response.Token, nil
}
