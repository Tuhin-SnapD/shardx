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
	"github.com/Tuhin-SnapD/shardx/internal/httpapi"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcclient"
)

func main() {
	listenAddr := flag.String("listen-addr", "127.0.0.1:8080", "HTTP listen address")
	shardAddresses := flag.String("shard-addrs", "", "comma-separated shard gRPC addresses in shard ID order")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*listenAddr, *shardAddresses, logger); err != nil {
		logger.Error("ShardX coordinator stopped", "error", err)
		os.Exit(1)
	}
}

func run(listenAddr, shardAddresses string, logger *slog.Logger) error {
	addresses := strings.Split(shardAddresses, ",")
	if strings.TrimSpace(shardAddresses) == "" {
		return fmt.Errorf("-shard-addrs is required; start shard nodes and list their gRPC addresses in shard ID order")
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
		shards = append(shards, cluster.Shard{ID: uint32(i), Client: client})
	}
	coordinator, err := cluster.NewCoordinator(shards)
	if err != nil {
		for _, shard := range shards {
			_ = shard.Client.Close()
		}
		return err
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
	shutdownContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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
