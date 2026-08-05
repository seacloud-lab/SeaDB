package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

// BaseStat describes one base in the admin base list.
type BaseStat struct {
	ID      string  `json:"id"`
	Storage float64 `json:"storage"`
	Rows    float64 `json:"rows"`
}

type baseListResponse struct {
	List []BaseStat `json:"bases"`
}

type updateBaseOwnerRequest struct {
	Username string `json:"username"`
}

type updateBaseOwnerResponse struct {
	Success bool `json:"success"`
}

// CreateBase creates a base with a caller-provided UUID.
func (c *Client) CreateBase(ctx context.Context, encoded, baseID string) error {
	path := fmt.Sprintf("/api/v1/%s/base", url.PathEscape(baseID))
	if err := c.DoJSON(ctx, http.MethodPost, path, APIKeyAuthorization(encoded), nil, nil); err != nil {
		return fmt.Errorf("create base %s: %w", baseID, err)
	}
	return nil
}

// ListUserBases lists base IDs owned by the current user.
func (c *Client) ListUserBases(ctx context.Context, encoded string) ([]string, error) {
	var bases []string
	if err := c.DoJSON(
		ctx,
		http.MethodGet,
		"/api/v1/users/bases",
		APIKeyAuthorization(encoded),
		nil,
		&bases,
	); err != nil {
		return nil, fmt.Errorf("list user bases: %w", err)
	}
	return bases, nil
}

// ListAllBasesPage lists one admin-visible page of base stats.
func (c *Client) ListAllBasesPage(ctx context.Context, encoded string, offset, limit int) ([]BaseStat, error) {
	query := url.Values{}
	query.Set("offset", fmt.Sprint(offset))
	query.Set("limit", fmt.Sprint(limit))
	path := "/api/v1/bases?" + query.Encode()

	response := baseListResponse{}
	if err := c.DoJSON(ctx, http.MethodGet, path, APIKeyAuthorization(encoded), nil, &response); err != nil {
		return nil, fmt.Errorf("list all bases: %w", err)
	}
	return response.List, nil
}

// BaseStats returns the raw JSON stats for one base.
func (c *Client) BaseStats(ctx context.Context, encoded, baseID string) (json.RawMessage, error) {
	path := fmt.Sprintf("/api/v1/%s/base-info", url.PathEscape(baseID))
	data, err := c.getRawJSON(ctx, path, encoded)
	if err != nil {
		return nil, fmt.Errorf("get base %s stats: %w", baseID, err)
	}
	return data, nil
}

// BaseMetadata returns the raw JSON metadata for one base.
func (c *Client) BaseMetadata(ctx context.Context, encoded, baseID string) (json.RawMessage, error) {
	path := fmt.Sprintf("/api/v1/%s/metadata", url.PathEscape(baseID))
	data, err := c.getRawJSON(ctx, path, encoded)
	if err != nil {
		return nil, fmt.Errorf("get base %s metadata: %w", baseID, err)
	}
	return data, nil
}

// DeleteBase deletes one base.
func (c *Client) DeleteBase(ctx context.Context, encoded, baseID string) error {
	path := fmt.Sprintf("/api/v1/%s/base", url.PathEscape(baseID))
	if err := c.DoJSON(ctx, http.MethodDelete, path, APIKeyAuthorization(encoded), nil, nil); err != nil {
		return fmt.Errorf("delete base %s: %w", baseID, err)
	}
	return nil
}

// SetBaseOwner changes a base owner.
func (c *Client) SetBaseOwner(ctx context.Context, encoded, baseID, username string) error {
	request := updateBaseOwnerRequest{
		Username: username,
	}
	response := updateBaseOwnerResponse{}
	path := fmt.Sprintf("/api/v1/%s/base/update-base-owner", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		APIKeyAuthorization(encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("set base %s owner: %w", baseID, err)
	}
	if !response.Success {
		return fmt.Errorf("set base %s owner: unsuccessful response", baseID)
	}
	return nil
}

// getRawJSON keeps endpoint-specific stats and metadata schemas out of the CLI layer.
func (c *Client) getRawJSON(ctx context.Context, path, encoded string) (json.RawMessage, error) {
	var data json.RawMessage
	if err := c.DoJSON(ctx, http.MethodGet, path, APIKeyAuthorization(encoded), nil, &data); err != nil {
		return nil, err
	}
	return data, nil
}
