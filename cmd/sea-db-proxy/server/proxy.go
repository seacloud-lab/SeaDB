package server

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/cluster"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
)

func pingAPI(w http.ResponseWriter, r *http.Request) *appError {
	id, proxy, err := getAnyMemberProxy()
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get member proxy: %w", err),
		}
	}

	w.Header().Set("X-Cluster-Node-ID", strconv.Itoa(id))
	proxy.ServeHTTP(w, r)
	return nil
}

func managerAPI(w http.ResponseWriter, r *http.Request) *appError {
	managerProxy.ServeHTTP(w, r)
	return nil
}

type QueryRequest = service.QueryRequest

func queryAPI(w http.ResponseWriter, r *http.Request) *appError {
	req, appErr := parseJSON[QueryRequest](r)
	if appErr != nil {
		return appErr
	}

	node, err := parser.Parse(req.Sql)
	if err != nil {
		return &utils.AppError{
			Code:    http.StatusBadRequest,
			Message: err.Error(),
		}
	}

	switch node.(type) {
	case *ast.SelectStmt, *ast.ExplainStmt:
		return memberReadAPI(w, r)
	default:
		return memberWriteAPI(w, r)
	}
}

func memberReadAPI(w http.ResponseWriter, r *http.Request) *appError {
	r, appErr := resolveBaseRequest(r)
	if appErr != nil {
		return appErr
	}
	id, err := cluster.GetRandNodeID()
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get rand node id: %w", err),
		}
	}
	proxy, err := getMemberProxy(id)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get member proxy: %w", err),
		}
	}

	req := r.Clone(r.Context())
	// When the request contains the header "X-Cluster-API: read-only", SeaDB
	// nodes will skip checking the assignment.
	req.Header.Set("X-Cluster-API", "read-only")
	w.Header().Set("X-Cluster-Node-ID", strconv.Itoa(id))

	proxy.ServeHTTP(w, req)
	return nil
}

func memberWriteAPI(w http.ResponseWriter, r *http.Request) *appError {
	r, appErr := resolveBaseRequest(r)
	if appErr != nil {
		return appErr
	}
	baseID := mux.Vars(r)["base_id"]
	if baseID == "" {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get base id from url"),
		}
	}
	id, err := cluster.GetNodeID(baseID)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get node id for base %v: %w", baseID, err),
		}
	}
	proxy, err := getMemberProxy(id)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to get member proxy: %w", err),
		}
	}

	w.Header().Set("X-Cluster-Node-ID", strconv.Itoa(id))

	proxy.ServeHTTP(w, r)
	return nil
}
