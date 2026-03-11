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

func listClusterNodes(ctx *APIContext, req ListClusterNodesRequest) error {
	cluster, _, err := etcd.GetClusterNodes(ctx.r.Context())
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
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

	ctx.SetResponse(rsp)
	return nil
}

type CreateClusterNodesRequest struct {
	Nodes []ClusterNode `json:"nodes"`
}

func createClusterNodes(ctx *APIContext, req CreateClusterNodesRequest) error {
	cluster, _, err := etcd.GetClusterNodes(ctx.r.Context())
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}
	var ids []int
	for _, node := range cluster.Nodes {
		ids = append(ids, node.ID)
	}

	for _, node := range req.Nodes {
		if slices.Contains(ids, node.ID) {
			ctx.SetError(http.StatusBadRequest, fmt.Sprintf("node id %v already exist", node.ID))
			return nil
		}
		if node.URL == "" {
			ctx.SetError(http.StatusBadRequest, "node url must be specified")
			return nil
		}
		if _, err := url.Parse(node.URL); err != nil {
			ctx.SetError(http.StatusBadRequest, "failed to parse node url: "+err.Error())
			return nil
		}

		cluster.Nodes = append(cluster.Nodes, etcd.ClusterNode{
			ID:  node.ID,
			URL: node.URL,
		})
	}

	err = etcd.SetClusterNode(cluster)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}

	return nil
}

type UpdateClusterNodesRequest struct {
	Nodes []ClusterNode `json:"nodes"`
}

func updateClusterNodes(ctx *APIContext, req UpdateClusterNodesRequest) error {
	cluster, _, err := etcd.GetClusterNodes(ctx.r.Context())
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}

	for _, node := range req.Nodes {
		i := slices.IndexFunc(cluster.Nodes,
			func(n etcd.ClusterNode) bool { return n.ID == node.ID },
		)
		if i < 0 {
			ctx.SetError(http.StatusBadRequest, fmt.Sprintf("node id %v not found", node.ID))
			return nil
		}
		if node.URL == "" {
			ctx.SetError(http.StatusBadRequest, "node addr must be specified")
			return nil
		}
		if _, err := url.Parse(node.URL); err != nil {
			ctx.SetError(http.StatusBadRequest, "failed to parse node url: "+err.Error())
			return nil
		}

		cluster.Nodes[i].URL = node.URL
	}

	err = etcd.SetClusterNode(cluster)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}

	return nil
}

type DeleteClusterNodesRequest struct {
	NodeIDs []int `json:"node_ids"`
}

func deleleClusterNodes(ctx *APIContext, req DeleteClusterNodesRequest) error {
	cluster, _, err := etcd.GetClusterNodes(ctx.r.Context())
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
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
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}

	return nil
}
