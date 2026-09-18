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

type updateBaseIDRequest struct {
	NewBaseID string `json:"base_id"`
}

type updateBaseIDResponse struct {
	Success bool `json:"success"`
}

type updateBaseNameRequest struct {
	BaseName string `json:"name"`
}

type updateBaseNameResponse struct {
	Success bool `json:"success"`
}

type CreateBaseRequest struct {
	Name string `json:"name"`
}

// CreateBase creates a base with a caller-provided UUID.
func (c *Client) CreateBase(ctx context.Context, baseID string) error {
	path := fmt.Sprintf("/api/v1/%s/base", url.PathEscape(baseID))
	if err := c.DoJSON(ctx, http.MethodPost, path, apiKeyAuthorization(c.Encoded), nil, nil); err != nil {
		return fmt.Errorf("create base %s: %w", baseID, err)
	}
	return nil
}

// CreateBaseWithName creates a base with a base name.
func (c *Client) CreateBaseWithName(ctx context.Context, baseID, baseName string) error {
	path := fmt.Sprintf("/api/v1/%s/base", url.PathEscape(baseID))
	req := &CreateBaseRequest{Name: baseName}
	if err := c.DoJSON(ctx, http.MethodPost, path, apiKeyAuthorization(c.Encoded), req, nil); err != nil {
		return fmt.Errorf("create base %s: %w", baseID, err)
	}
	return nil
}

// ListUserBases lists base IDs owned by the current user.
func (c *Client) ListUserBases(ctx context.Context) ([]string, error) {
	var bases []string
	if err := c.DoJSON(
		ctx,
		http.MethodGet,
		"/api/v1/users/bases",
		apiKeyAuthorization(c.Encoded),
		nil,
		&bases,
	); err != nil {
		return nil, fmt.Errorf("list user bases: %w", err)
	}
	return bases, nil
}

// ListAllBasesPage lists one admin-visible page of base stats.
func (c *Client) ListAllBasesPage(ctx context.Context, offset, limit int) ([]BaseStat, error) {
	query := url.Values{}
	query.Set("offset", fmt.Sprint(offset))
	query.Set("limit", fmt.Sprint(limit))
	path := "/api/v1/bases?" + query.Encode()

	response := baseListResponse{}
	if err := c.DoJSON(ctx, http.MethodGet, path, apiKeyAuthorization(c.Encoded), nil, &response); err != nil {
		return nil, fmt.Errorf("list all bases: %w", err)
	}
	return response.List, nil
}

// BaseStats returns the raw JSON stats for one base.
func (c *Client) BaseStats(ctx context.Context, baseID string) (json.RawMessage, error) {
	path := fmt.Sprintf("/api/v1/%s/base-info", url.PathEscape(baseID))
	data, err := c.getRawJSON(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("get base %s stats: %w", baseID, err)
	}
	return data, nil
}

// BaseMetadata returns the raw JSON metadata for one base.
func (c *Client) BaseMetadata(ctx context.Context, baseID string) (json.RawMessage, error) {
	path := fmt.Sprintf("/api/v1/%s/metadata", url.PathEscape(baseID))
	data, err := c.getRawJSON(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("get base %s metadata: %w", baseID, err)
	}
	return data, nil
}

// DeleteBase deletes one base.
func (c *Client) DeleteBase(ctx context.Context, baseID string) error {
	path := fmt.Sprintf("/api/v1/%s/base", url.PathEscape(baseID))
	if err := c.DoJSON(ctx, http.MethodDelete, path, apiKeyAuthorization(c.Encoded), nil, nil); err != nil {
		return fmt.Errorf("delete base %s: %w", baseID, err)
	}
	return nil
}

// SetBaseOwner changes a base owner.
func (c *Client) SetBaseOwner(ctx context.Context, baseID, username string) error {
	request := updateBaseOwnerRequest{
		Username: username,
	}
	response := updateBaseOwnerResponse{}
	path := fmt.Sprintf("/api/v1/%s/base/update-base-owner", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		apiKeyAuthorization(c.Encoded),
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

// getRawJSON returns an endpoint response without decoding its schema.
func (c *Client) getRawJSON(ctx context.Context, path string) (json.RawMessage, error) {
	var data json.RawMessage
	if err := c.DoJSON(ctx, http.MethodGet, path, apiKeyAuthorization(c.Encoded), nil, &data); err != nil {
		return nil, err
	}
	return data, nil
}

// SetBaseID changes a base id.
func (c *Client) SetBaseID(ctx context.Context, baseID, newBaseID string) error {
	request := updateBaseIDRequest{
		NewBaseID: newBaseID,
	}
	response := updateBaseIDResponse{}
	path := fmt.Sprintf("/api/v1/%s/base/update-base-id", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		apiKeyAuthorization(c.Encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("set base %s id: %w", baseID, err)
	}
	if !response.Success {
		return fmt.Errorf("set base %s id: unsuccessful response", baseID)
	}
	return nil
}

// SetBaseName sets or updates a base name.
func (c *Client) SetBaseName(ctx context.Context, baseID, baseName string) error {
	request := updateBaseNameRequest{
		BaseName: baseName,
	}
	response := updateBaseNameResponse{}
	path := fmt.Sprintf("/api/v1/%s/base/update-base-name", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		apiKeyAuthorization(c.Encoded),
		request,
		&response,
	); err != nil {
		return fmt.Errorf("set base %s name: %w", baseID, err)
	}
	if !response.Success {
		return fmt.Errorf("set base %s name: unsuccessful response", baseID)
	}
	return nil
}
