package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/httpapi"
	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

func main() {
	dataDir := flag.String("data-dir", "./data/shard-0", "directory for the local Pebble index")
	listenAddr := flag.String("listen-addr", ":8080", "HTTP listen address")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*dataDir, *listenAddr, logger); err != nil {
		logger.Error("ShardX stopped", "error", err)
		os.Exit(1)
	}
}

func run(dataDir, listenAddr string, logger *slog.Logger) error {
	store, err := storage.OpenPebble(dataDir)
	if err != nil {
		return err
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error("close index storage", "error", err)
		}
	}()

	engine, err := index.New(store)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr:              listenAddr,
		Handler:           httpapi.New(engine, logger),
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
		logger.Info("ShardX listening", "address", listenAddr, "data_dir", dataDir)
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
	logger.Info("ShardX shut down cleanly")
	return nil
}
