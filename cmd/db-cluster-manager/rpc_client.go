package main

import (
	"context"
	"fmt"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/clusterpb"
	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	DefaultTimeout = time.Second * 10
)

func listLocalBases(group *etcd.DataGroup) ([]BaseInfo, error) {
	ctx := context.Background()

	addr, err := group.GetAddr(true)
	if err != nil {
		return nil, fmt.Errorf("failed to get data group addr: %w", err)
	}
	var conn *grpc.ClientConn
	if conf.Rpc.EnableTls {
		cred, err := credentials.NewClientTLSFromFile(conf.Rpc.TlsPemPath, "")
		if err != nil {
			return nil, fmt.Errorf("failed to get tls pem: %w", err)
		}
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(cred))
		if err != nil {
			return nil, fmt.Errorf("failed to dial grpc server: %w", err)
		}
	} else {
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("failed to dial grpc server: %w", err)
		}
	}

	defer conn.Close()

	ctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()

	req := &clusterpb.ListLocalBasesRequest{}
	rsp, err := clusterpb.NewRecoveryClient(conn).ListLocalBases(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to call rpc: %w", err)
	}

	var infos []BaseInfo
	for _, base := range rsp.Bases {
		infos = append(infos, BaseInfo{
			ID:      base.BaseId,
			Version: base.MaxTs,
		})
	}

	return infos, nil
}
