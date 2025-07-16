package cmd

import (
	"fmt"
	"net/http"
	urlpkg "net/url"
	"strconv"
	"strings"

	"github.com/gorilla/mux"
	"github.com/seafileltd/dtable-db/utils"
)

type RequestHandler struct {
	proxies       *ProxyPool
	dbClusterMode bool
	dbUrl         *urlpkg.URL
	tokenVerifier utils.TokenVerifier
	privateKey    string
}

func NewRequestHandler(enableDbCluster bool, dbUrl *urlpkg.URL, privateKey string) *RequestHandler {
	return &RequestHandler{
		dbClusterMode: enableDbCluster,
		dbUrl:         dbUrl,
		privateKey:    privateKey,
		tokenVerifier: *utils.NewTokenVerifier(privateKey),
		proxies:       NewProxyPool(),
	}
}

func (h *RequestHandler) ApiGatewayToDtableDB(w http.ResponseWriter, r *http.Request) *utils.AppError {
	return h.dtableDBProxy(w, r, false)
}
func (h *RequestHandler) ApiGatewayToReadonlyDtableDB(w http.ResponseWriter, r *http.Request) *utils.AppError {
	return h.dtableDBProxy(w, r, true)
}

func (h *RequestHandler) InnerProxyToDtableDB(w http.ResponseWriter, r *http.Request) *utils.AppError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")
	return h.dtableDBProxy(w, r, false)
}

func (h *RequestHandler) InnerProxyToReadOnlyDtableDB(w http.ResponseWriter, r *http.Request) *utils.AppError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")
	return h.dtableDBProxy(w, r, true)
}

func (h *RequestHandler) dtableDBProxy(w http.ResponseWriter, r *http.Request, readOnly bool) *utils.AppError {
	if !h.dbClusterMode {
		w.Header().Set("X-Data-Group-ID", "dtable-db")
		r.Header.Del("X-Forwarded-For")
		h.proxies.Get(h.dbUrl, true).ServeHTTP(w, r)
		return nil
	}

	uuid := mux.Vars(r)["dtable-uuid"]
	if len(uuid) < 4 {
		err := fmt.Errorf("invalid dtable-uuid: %s", uuid)
		return &utils.AppError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	group, err := GetDataGroup(uuid)
	if err != nil {
		return &utils.AppError{Message: err.Error(), Code: http.StatusNotFound}
	}
	w.Header().Set("X-Data-Group-ID", strconv.Itoa(group.ID))

	var addr string
	if readOnly {
		addr, err = group.GetAddr(false)
		if err != nil {
			return &utils.AppError{
				Error:   fmt.Errorf("failed to get data group addr: %w", err),
				Code:    http.StatusInternalServerError,
				Message: "internal server error",
			}
		}
	} else {
		addr, err = group.GetLeaderAddr(r.Context(), false)
		if err != nil {
			return &utils.AppError{
				Error:   fmt.Errorf("failed to get data group leader addr: %w", err),
				Code:    http.StatusInternalServerError,
				Message: "internal server error",
			}
		}
	}

	host := addr
	url := &urlpkg.URL{Scheme: "http", Host: host}

	r.Header.Del("X-Forwarded-For")
	h.proxies.Get(url, true).ServeHTTP(w, r)

	return nil
}
