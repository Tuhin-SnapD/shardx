package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcserver"
	"google.golang.org/grpc"
)

func main() {
	shardID := flag.Uint("shard-id", 0, "logical shard ID")
	listenAddr := flag.String("grpc-listen-addr", "127.0.0.1:9091", "gRPC listen address")
	dataDir := flag.String("data-dir", "./data/shard-0", "directory for the local Pebble shard index")
	flag.Parse()
	if uint64(*shardID) > uint64(^uint32(0)) {
		fmt.Fprintln(os.Stderr, "shard ID exceeds uint32 range")
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(uint32(*shardID), *listenAddr, *dataDir, logger); err != nil {
		logger.Error("ShardX shard node stopped", "error", err)
		os.Exit(1)
	}
}

func run(shardID uint32, listenAddr, dataDir string, logger *slog.Logger) error {
	store, err := storage.OpenPebble(dataDir)
	if err != nil {
		return err
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error("close shard storage", "error", err)
		}
	}()
	engine, err := index.New(store)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC on %s: %w", listenAddr, err)
	}
	server, err := grpcserver.New(engine, shardID)
	if err != nil {
		_ = listener.Close()
		return err
	}
	shutdownContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("ShardX shard node listening", "shard_id", shardID, "address", listenAddr, "data_dir", dataDir)
		serverErrors <- server.Serve(listener)
	}()
	select {
	case err := <-serverErrors:
		return err
	case <-shutdownContext.Done():
	}

	graceful := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(graceful)
	}()
	select {
	case <-graceful:
	case <-time.After(10 * time.Second):
		server.Stop()
		<-graceful
	}
	if err := <-serverErrors; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	logger.Info("ShardX shard node shut down cleanly", "shard_id", shardID)
	return nil
}
