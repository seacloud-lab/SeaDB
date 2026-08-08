package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// QueryColumn describes one query result column.
type QueryColumn struct {
	ID        string `json:"id"`
	Key       string `json:"key"`
	Name      string `json:"name"`
	Type      string `json:"type"`
	TableID   string `json:"table_id"`
	TableName string `json:"table_name"`
	BaseID    string `json:"base_id"`
}

// QueryResponse is the SeaDB response to one SQL statement.
type QueryResponse struct {
	Success      bool            `json:"success"`
	ErrorMessage string          `json:"error_message"`
	Results      json.RawMessage `json:"results"`
	Metadata     []QueryColumn   `json:"metadata"`
	IsJoinStmt   bool            `json:"is_join_stmt"`
}

type queryRequest struct {
	SQL string `json:"sql"`
}

// Query executes one SQL statement against a SeaDB base.
func (c *Client) Query(ctx context.Context, encoded, baseID, sql string) (QueryResponse, error) {
	request := queryRequest{
		SQL: sql,
	}

	response := QueryResponse{}
	path := fmt.Sprintf("/api/v1/%s/query", url.PathEscape(baseID))
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		path,
		APIKeyAuthorization(encoded),
		request,
		&response,
	); err != nil {
		return QueryResponse{}, fmt.Errorf("execute SQL query: %w", err)
	}
	if !response.Success {
		if response.ErrorMessage == "" {
			return QueryResponse{}, errors.New("execute SQL query: unsuccessful response")
		}
		return QueryResponse{}, fmt.Errorf("execute SQL query: %s", response.ErrorMessage)
	}
	return response, nil
}
