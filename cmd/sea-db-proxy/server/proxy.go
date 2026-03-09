package server

import (
	"fmt"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/cluster"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
)

func managerAPI(ctx *APIContext, _ SkipParsingRequest) error {
	if managerProxy == nil {
		ctx.SetError(http.StatusServiceUnavailable, "cluster manager is not configured for the proxy")
		return nil
	}

	managerProxy.ServeHTTP(ctx.ResponseWriter(), ctx.r)
	return nil
}

type QueryRequest = service.QueryRequest

func queryAPI(ctx *APIContext, req QueryRequest) error {
	node, err := parser.Parse(req.Sql)
	if err != nil {
		ctx.SetError(http.StatusBadRequest, err.Error())
		return nil
	}

	switch node.(type) {
	case *ast.SelectStmt, *ast.ExplainStmt:
		return memberReadAPI(ctx, req)
	default:
		return memberWriteAPI(ctx, req)
	}
}

func memberReadAPI(ctx *APIContext, _ SkipParsingRequest) error {
	id, err := cluster.GetRandNodeID()
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return fmt.Errorf("failed to get rand node id: %w", err)
	}
	proxy, err := getMemberProxy(id)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return fmt.Errorf("failed to get member proxy: %w", err)
	}

	proxy.ServeHTTP(ctx.ResponseWriter(), ctx.r)
	return nil
}

func memberWriteAPI(ctx *APIContext, _ SkipParsingRequest) error {
	baseID := ctx.r.PathValue("base_id")
	if baseID == "" {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return fmt.Errorf("failed to get base id from url")
	}
	id, err := cluster.GetNodeID(baseID)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return fmt.Errorf("failed to get node id for base %v: %w", baseID, err)
	}
	proxy, err := getMemberProxy(id)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return fmt.Errorf("failed to get member proxy: %w", err)
	}

	proxy.ServeHTTP(ctx.ResponseWriter(), ctx.r)
	return nil
}
