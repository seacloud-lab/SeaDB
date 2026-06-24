package service

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
)

type AddUserRequest struct {
	UserName string   `json:"username"`
	Password string   `json:"password"`
	Roles    []string `json:"roles"`
}

type AddUserResponse struct {
	UserName string   `json:"username"`
	Roles    []string `json:"roles"`
}

func addUserCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	req := AddUserRequest{}
	res := AddUserResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if req.Password == "" {
		return &appError{
			Error:   err,
			Message: "invalid request: password required",
			Code:    http.StatusBadRequest,
		}
	}

	username, roles, err := auth.AddUser(r.Context(), req.UserName, req.Password, req.Roles)
	if err != nil {
		err := fmt.Errorf("failed to add user: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.UserName = username
	res.Roles = roles
	rsp.Write(encodeJSON(res))

	return nil
}

type UpdateUserRequest struct {
	UserName string   `json:"username"`
	Password string   `json:"password"`
	Roles    []string `json:"roles"`
}

func updateUserCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	req := UpdateUserRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if req.UserName == "" {
		return &appError{
			Error:   err,
			Message: "invalid request: username required",
			Code:    http.StatusBadRequest,
		}
	}

	if req.Password == "" && len(req.Roles) == 0 {
		return &appError{
			Error:   err,
			Message: "invalid request: password or roles required",
			Code:    http.StatusBadRequest,
		}
	}

	err = auth.UpdateUser(r.Context(), req.UserName, req.Password, req.Roles)
	if err != nil {
		err := fmt.Errorf("failed to update user: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return nil
}

type DeleteUserRequest struct {
	UserName string `json:"username"`
}

func deleteUserCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	req := DeleteUserRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	err = auth.DeleteUser(r.Context(), req.UserName)
	if err != nil {
		err := fmt.Errorf("failed to delete user: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return nil
}

type UserListRequest struct {
	Offset int `json:"offset"`
	Limit  int `json:"limit"`
}

func listUsersCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	req := UserListRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		req.Limit = 100
	}

	res, err := auth.ListUsers(r.Context(), req.Offset, req.Limit)
	if err != nil {
		err := fmt.Errorf("failed to get user list: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	rsp.Write(encodeJSON(res))

	return nil
}

func getBaseListCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	bases, err := auth.ListUserBases(r.Context(), user.UserName)
	if err != nil {
		err := fmt.Errorf("failed to list user bases: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	rsp.Write(encodeJSON(bases))

	return nil
}

type AddAPIKeyRequest struct {
	KeyName    string `json:"key_name"`
	ExpireTime int64  `json:"expire_time"`
}

func addAPIKeyCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := AddAPIKeyRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if req.KeyName == "" {
		return &appError{
			Error:   err,
			Message: "invalid request: api key name required",
			Code:    http.StatusBadRequest,
		}
	}

	res, err := auth.AddAPIKey(r.Context(), user.UserName, req.KeyName, req.ExpireTime)
	if err != nil {
		err := fmt.Errorf("failed to add api key: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	rsp.Write(encodeJSON(res))

	return nil
}

type DeleteAPIKeyRequest struct {
	IDs []string `json:"ids"`
}

type DeleteAPIKeyResponse struct {
	IDs []string `json:"deleted_ids"`
}

func deleteAPIKeyCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := DeleteAPIKeyRequest{}
	res := DeleteAPIKeyResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if len(req.IDs) == 0 {
		return &appError{
			Error:   err,
			Message: "invalid request: api key ids required",
			Code:    http.StatusBadRequest,
		}
	}

	ids, err := auth.DeleteAPIKeys(r.Context(), user.IsDBAdmin, user.UserName, req.IDs)
	if err != nil {
		err := fmt.Errorf("failed to delete api key: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.IDs = ids
	rsp.Write(encodeJSON(res))

	return nil
}

func getAPIKeysCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	res, err := auth.ListAPIKeys(r.Context(), user.UserName)
	if err != nil {
		err := fmt.Errorf("failed to list api keys: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	rsp.Write(encodeJSON(res))

	return nil
}

type JWTTokenRequest struct {
	Tables      []string `json:"tables"`
	Permissions []string `json:"permissions"`
}

type JWTTokenResponse struct {
	Token string `json:"jwt_token"`
}

func getJWTTokenCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := JWTTokenRequest{}
	res := JWTTokenResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if len(req.Tables) == 0 {
		return &appError{Message: "invalid request: missing tables", Code: http.StatusBadRequest}
	}

	if len(req.Permissions) == 0 {
		return &appError{Message: "invalid request: missing permissions", Code: http.StatusBadRequest}
	}

	for _, perm := range req.Permissions {
		if perm != utils.PermRead && perm != utils.PermWrite && perm != utils.PermAll {
			return &appError{Message: "invalid request: invalid permission", Code: http.StatusBadRequest}
		}
	}

	token, err := auth.GenJWTToken(uuid, user.UserName, option.Auth.PrivateKey, req.Tables, req.Permissions)
	if err != nil {
		err := fmt.Errorf("failed to generate jwt token: %w", err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Token = token
	rsp.Write(encodeJSON(res))

	return nil
}
