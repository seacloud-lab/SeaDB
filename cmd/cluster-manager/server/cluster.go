package server

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/cluster/etcd"
)

type ClusterNode struct {
	ID        int    `json:"id"`
	URL       string `json:"url"`
	DeletedAt string `json:"deleted_at,omitempty"`
}

type ListClusterNodesRequest struct {
}

type ListClusterNodesResponse struct {
	Nodes []ClusterNode `json:"nodes"`
}

func listClusterNodes(w http.ResponseWriter, r *http.Request) *appError {
	cluster, _, err := etcd.GetClusterNodes(r.Context())
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	var rsp ListClusterNodesResponse
	for _, item := range cluster.Nodes {
		node := ClusterNode{
			ID:  item.ID,
			URL: item.URL,
		}
		if item.DeletedAt != 0 {
			node.DeletedAt = time.Unix(item.DeletedAt, 0).Format(time.RFC3339)
		}
		rsp.Nodes = append(rsp.Nodes, node)
	}

	return writeJSON(w, rsp)
}

type CreateClusterNodesRequest struct {
	Nodes []ClusterNode `json:"nodes"`
}

func createClusterNodes(w http.ResponseWriter, r *http.Request) *appError {
	req, appErr := parseJSON[CreateClusterNodesRequest](r)
	if appErr != nil {
		return appErr
	}

	cluster, _, err := etcd.GetClusterNodes(r.Context())
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}
	var ids []int
	for _, node := range cluster.Nodes {
		ids = append(ids, node.ID)
	}

	for _, node := range req.Nodes {
		if node.ID == 0 {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "node id must be non-zero",
			}
		}
		if slices.Contains(ids, node.ID) {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: fmt.Sprintf("node id %v already exist", node.ID),
			}
		}
		if node.URL == "" {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "node url must be specified",
			}
		}
		if _, err := url.Parse(node.URL); err != nil {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "failed to parse node url: " + err.Error(),
			}
		}

		cluster.Nodes = append(cluster.Nodes, etcd.ClusterNode{
			ID:  node.ID,
			URL: node.URL,
		})
	}

	err = etcd.SetClusterNode(cluster)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	return nil
}

type UpdateClusterNodesRequest struct {
	Nodes []ClusterNode `json:"nodes"`
}

func updateClusterNodes(w http.ResponseWriter, r *http.Request) *appError {
	req, appErr := parseJSON[UpdateClusterNodesRequest](r)
	if appErr != nil {
		return appErr
	}

	cluster, _, err := etcd.GetClusterNodes(r.Context())
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	for _, node := range req.Nodes {
		if node.ID == 0 {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "node id must be non-zero",
			}
		}
		i := slices.IndexFunc(cluster.Nodes,
			func(n etcd.ClusterNode) bool { return n.ID == node.ID },
		)
		if i < 0 {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: fmt.Sprintf("node id %v not found", node.ID),
			}
		}
		if node.URL == "" {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "node addr must be specified",
			}
		}
		if _, err := url.Parse(node.URL); err != nil {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "failed to parse node url: " + err.Error(),
			}
		}

		cluster.Nodes[i].URL = node.URL
	}

	err = etcd.SetClusterNode(cluster)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	return nil
}

type DeleteClusterNodesRequest struct {
	NodeIDs []int `json:"node_ids"`
}

func deleleClusterNodes(w http.ResponseWriter, r *http.Request) *appError {
	req, appErr := parseJSON[DeleteClusterNodesRequest](r)
	if appErr != nil {
		return appErr
	}

	cluster, _, err := etcd.GetClusterNodes(r.Context())
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	deletedAt := time.Now().Unix()
	for _, id := range req.NodeIDs {
		i := slices.IndexFunc(cluster.Nodes,
			func(node etcd.ClusterNode) bool { return node.ID == id },
		)
		if i < 0 {
			continue
		}
		cluster.Nodes[i].DeletedAt = deletedAt
	}

	err = etcd.SetClusterNode(cluster)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}

	return nil
}
