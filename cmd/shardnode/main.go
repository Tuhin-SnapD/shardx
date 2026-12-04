package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/nodecontrol"
	"github.com/Tuhin-SnapD/shardx/internal/replicationapi"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcserver"
	"google.golang.org/grpc"
)

func main() {
	shardID := flag.Uint("shard-id", 0, "logical shard ID")
	role := flag.String("role", "primary", "node role: primary or replica")
	listenAddr := flag.String("grpc-listen-addr", "127.0.0.1:9091", "gRPC listen address")
	replicationListenAddr := flag.String("replication-listen-addr", "", "HTTP replication API listen address (loopback only)")
	dataDir := flag.String("data-dir", "./data/shard-0", "directory for the local Pebble shard index")
	flag.Parse()
	if uint64(*shardID) > uint64(^uint32(0)) {
		fmt.Fprintln(os.Stderr, "shard ID exceeds uint32 range")
		os.Exit(2)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if *role != "primary" && *role != "replica" {
		fmt.Fprintln(os.Stderr, "role must be primary or replica")
		os.Exit(2)
	}
	if *replicationListenAddr != "" {
		if err := validateLoopbackAddress(*replicationListenAddr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	if err := run(uint32(*shardID), *role, *listenAddr, *replicationListenAddr, *dataDir, logger); err != nil {
		logger.Error("ShardX shard node stopped", "error", err)
		os.Exit(1)
	}
}

func validateLoopbackAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("replication API address must be a host:port pair: %w", err)
	}
	ip := net.ParseIP(host)
	if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("replication API must bind to localhost or a loopback IP")
	}
	if port == "0" {
		return fmt.Errorf("replication API must use a stable, non-zero port")
	}
	return nil
}

func run(shardID uint32, role, listenAddr, replicationListenAddr, dataDir string, logger *slog.Logger) error {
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
	role, err = engine.LoadNodeRole(role)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC on %s: %w", listenAddr, err)
	}
	roleState, err := nodecontrol.NewRole(role)
	if err != nil {
		_ = listener.Close()
		return err
	}
	server, err := grpcserver.NewWithRoleState(engine, shardID, roleState)
	if err != nil {
		_ = listener.Close()
		return err
	}
	var replicationServer *http.Server
	if replicationListenAddr != "" {
		replicationListener, err := net.Listen("tcp", replicationListenAddr)
		if err != nil {
			_ = listener.Close()
			return fmt.Errorf("listen for replication API on %s: %w", replicationListenAddr, err)
		}
		replicationServer = &http.Server{
			Addr:              replicationListenAddr,
			Handler:           replicationapi.NewWithRoleState(engine, shardID, roleState),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       35 * time.Second,
			WriteTimeout:      35 * time.Second,
			IdleTimeout:       60 * time.Second,
			MaxHeaderBytes:    1 << 20,
		}
		go func() {
			if serveErr := replicationServer.Serve(replicationListener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				logger.Error("ShardX replication API stopped", "shard_id", shardID, "error", serveErr)
			}
		}()
		logger.Info("ShardX replication API listening", "shard_id", shardID, "role", role, "address", replicationListenAddr)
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
	if replicationServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := replicationServer.Shutdown(ctx); err != nil {
			_ = replicationServer.Close()
			cancel()
			return err
		}
		cancel()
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
