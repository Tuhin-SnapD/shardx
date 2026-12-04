package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/cluster"
	"github.com/Tuhin-SnapD/shardx/internal/coordination"
	"github.com/Tuhin-SnapD/shardx/internal/httpapi"
	"github.com/Tuhin-SnapD/shardx/internal/replication"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcclient"
)

func main() {
	listenAddr := flag.String("listen-addr", "127.0.0.1:8080", "HTTP listen address")
	shardAddresses := flag.String("shard-addrs", "", "comma-separated shard gRPC addresses in shard ID order")
	primaryReplicationAddresses := flag.String("primary-replication-addrs", "", "comma-separated primary replication HTTP addresses in shard ID order")
	replicaAddresses := flag.String("replica-addrs", "", "comma-separated replica replication HTTP addresses in shard ID order")
	etcdEndpoints := flag.String("etcd-endpoints", "", "comma-separated etcd client endpoints; empty uses standalone coordination")
	nodeID := flag.String("node-id", "", "unique coordinator member ID (defaults to hostname and listen address)")
	clusterPrefix := flag.String("cluster-prefix", "/shardx", "etcd key prefix for membership and elections")
	leaseTTL := flag.Int("lease-ttl", 15, "coordinator leader lease TTL in seconds")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*listenAddr, *shardAddresses, *primaryReplicationAddresses, *replicaAddresses, *etcdEndpoints, *nodeID, *clusterPrefix, *leaseTTL, logger); err != nil {
		logger.Error("ShardX coordinator stopped", "error", err)
		os.Exit(1)
	}
}

func run(listenAddr, shardAddresses, primaryReplicationAddresses, replicaAddresses, etcdEndpoints, nodeID, clusterPrefix string, leaseTTL int, logger *slog.Logger) error {
	addresses := strings.Split(shardAddresses, ",")
	if strings.TrimSpace(shardAddresses) == "" {
		return fmt.Errorf("-shard-addrs is required; start shard nodes and list their gRPC addresses in shard ID order")
	}
	primaryReplication, err := parseAddresses(primaryReplicationAddresses, len(addresses))
	if err != nil {
		return fmt.Errorf("-primary-replication-addrs: %w", err)
	}
	replicas, err := parseAddresses(replicaAddresses, len(addresses))
	if err != nil {
		return fmt.Errorf("-replica-addrs: %w", err)
	}
	if (len(primaryReplication) == 0) != (len(replicas) == 0) {
		return fmt.Errorf("-primary-replication-addrs and -replica-addrs must be configured together")
	}
	shards := make([]cluster.Shard, 0, len(addresses))
	for i, address := range addresses {
		address = strings.TrimSpace(address)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		client, err := grpcclient.Dial(ctx, address, uint32(i))
		cancel()
		if err != nil {
			for _, shard := range shards {
				_ = shard.Client.Close()
			}
			return fmt.Errorf("connect shard %d: %w", i, err)
		}
		shard := cluster.Shard{ID: uint32(i), Client: client}
		if len(replicas) > 0 {
			source, sourceErr := replication.NewNode(primaryReplication[i], uint32(i), "primary")
			if sourceErr != nil {
				_ = client.Close()
				closeShardClients(shards)
				return fmt.Errorf("configure primary replication endpoint for shard %d: %w", i, sourceErr)
			}
			replica, replicaErr := replication.NewNode(replicas[i], uint32(i), "replica")
			if replicaErr != nil {
				_ = client.Close()
				closeShardClients(shards)
				return fmt.Errorf("configure replica endpoint for shard %d: %w", i, replicaErr)
			}
			shard.ReplicationSource = source
			shard.Replicas = []*replication.Node{replica}
		}
		shards = append(shards, shard)
	}
	coordinator, err := cluster.NewCoordinator(shards)
	if err != nil {
		for _, shard := range shards {
			_ = shard.Client.Close()
		}
		return err
	}
	shutdownContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if endpoints := coordination.ParseEndpoints(etcdEndpoints); len(endpoints) > 0 {
		if len(primaryReplication) == 0 || len(replicas) == 0 {
			_ = coordinator.Close()
			return fmt.Errorf("etcd mode requires primary and replica replication endpoints so every shard can be fenced")
		}
		if strings.TrimSpace(nodeID) == "" {
			host, _ := os.Hostname()
			nodeID = host + "-" + strings.ReplaceAll(listenAddr, ":", "-")
		}
		manager, managerErr := coordination.New(endpoints, nodeID, listenAddr, clusterPrefix, leaseTTL, coordinator.ActivateTerm)
		if managerErr != nil {
			_ = coordinator.Close()
			return managerErr
		}
		coordinator.SetLeadership(manager)
		manager.Start(shutdownContext)
		defer func() {
			if err := manager.Close(); err != nil {
				logger.Warn("close etcd client", "error", err)
			}
		}()
		logger.Info("etcd coordinator election enabled", "node_id", nodeID, "endpoints", endpoints, "prefix", clusterPrefix)
	} else {
		logger.Info("standalone coordinator mode enabled; etcd election is disabled")
		if err := coordinator.RecoverReplicas(context.Background()); err != nil {
			logger.Warn("replica recovery incomplete; writes will require replica acknowledgements", "error", err)
		}
	}
	defer func() {
		if err := coordinator.Close(); err != nil {
			logger.Error("close shard connections", "error", err)
		}
	}()

	server := &http.Server{
		Addr:              listenAddr,
		Handler:           httpapi.New(coordinator, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("ShardX coordinator listening", "address", listenAddr, "shards", len(shards))
		serverErrors <- server.ListenAndServe()
	}()
	select {
	case err := <-serverErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-shutdownContext.Done():
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		_ = server.Close()
		return err
	}
	if err := <-serverErrors; !errors.Is(err, http.ErrServerClosed) && err != nil {
		return err
	}
	logger.Info("ShardX coordinator shut down cleanly")
	return nil
}

func parseAddresses(value string, expected int) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	addresses := strings.Split(value, ",")
	if len(addresses) != expected {
		return nil, fmt.Errorf("got %d addresses for %d shards", len(addresses), expected)
	}
	for i := range addresses {
		addresses[i] = strings.TrimSpace(addresses[i])
		if addresses[i] == "" {
			return nil, fmt.Errorf("address %d is empty", i)
		}
	}
	return addresses, nil
}

func closeShardClients(shards []cluster.Shard) {
	for _, shard := range shards {
		_ = shard.Client.Close()
	}
}
