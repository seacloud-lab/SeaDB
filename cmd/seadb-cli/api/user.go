package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

const (
	RoleAdmin   = "admin"
	RoleDefault = "default_role"
)

// User describes one SeaDB user.
type User struct {
	UserName string   `json:"username"`
	Roles    []string `json:"roles"`
}

type createUserRequest struct {
	UserName string   `json:"username"`
	Password string   `json:"password"`
	Roles    []string `json:"roles"`
}

type updateUserRequest struct {
	UserName string   `json:"username"`
	Password string   `json:"password"`
	Roles    []string `json:"roles"`
}

type deleteUserRequest struct {
	UserName string `json:"username"`
}

// CreateUser creates a user and returns the identity assigned by SeaDB.
func (c *Client) CreateUser(
	ctx context.Context,
	username string,
	password string,
	roles []string,
) (User, error) {
	request := createUserRequest{
		UserName: username,
		Password: password,
		Roles:    roles,
	}
	response := User{}
	if err := c.DoJSON(
		ctx,
		http.MethodPost,
		"/api/v1/users",
		apiKeyAuthorization(c.Encoded),
		request,
		&response,
	); err != nil {
		return User{}, fmt.Errorf("create user %s: %w", username, err)
	}
	return response, nil
}

// UpdateUser updates a user's password, roles, or both.
func (c *Client) UpdateUser(
	ctx context.Context,
	username string,
	password string,
	roles []string,
) error {
	request := updateUserRequest{
		UserName: username,
		Password: password,
		Roles:    roles,
	}
	if err := c.DoJSON(
		ctx,
		http.MethodPut,
		"/api/v1/users",
		apiKeyAuthorization(c.Encoded),
		request,
		nil,
	); err != nil {
		return fmt.Errorf("update user %s: %w", username, err)
	}
	return nil
}

// DeleteUser deletes one user.
func (c *Client) DeleteUser(ctx context.Context, username string) error {
	request := deleteUserRequest{
		UserName: username,
	}
	if err := c.DoJSON(
		ctx,
		http.MethodDelete,
		"/api/v1/users",
		apiKeyAuthorization(c.Encoded),
		request,
		nil,
	); err != nil {
		return fmt.Errorf("delete user %s: %w", username, err)
	}
	return nil
}

// ListUsersPage lists one admin-visible page of users.
func (c *Client) ListUsersPage(ctx context.Context, offset, limit int) ([]User, error) {
	query := url.Values{}
	query.Set("offset", fmt.Sprint(offset))
	query.Set("limit", fmt.Sprint(limit))

	var users []User
	if err := c.DoJSON(
		ctx,
		http.MethodGet,
		"/api/v1/users?"+query.Encode(),
		apiKeyAuthorization(c.Encoded),
		nil,
		&users,
	); err != nil {
		return nil, fmt.Errorf("list users: %w", err)
	}
	return users, nil
}
