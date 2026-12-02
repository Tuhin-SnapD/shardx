package grpcclient

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcserver"
)

func TestGRPCClientIndexSearchAndDelete(t *testing.T) {
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	engine, err := index.New(store)
	if err != nil {
		t.Fatal(err)
	}
	server, err := grpcserver.New(engine, 7)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		<-serverDone
		if err := store.Close(); err != nil {
			t.Errorf("close shard store: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := Dial(ctx, listener.Addr().String(), 7)
	if err != nil {
		t.Fatalf("dial shard: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close shard client: %v", err)
		}
	})
	if _, err := Dial(ctx, listener.Addr().String(), 3); err == nil {
		t.Fatal("Dial() accepted an endpoint with the wrong shard ID")
	}

	document := index.Document{ID: "grpc-doc", Title: "Distributed search", Content: "protobuf shard query"}
	if err := client.Index(ctx, document); err != nil {
		t.Fatalf("index over gRPC: %v", err)
	}
	stats, err := client.SearchStats(ctx, "distributed query")
	if err != nil {
		t.Fatalf("search stats over gRPC: %v", err)
	}
	if stats.Documents != 1 || stats.DocumentFrequencies["distributed"] != 1 || stats.Generation != 1 {
		t.Fatalf("search stats = %+v", stats)
	}
	hits, err := client.SearchWithStats(ctx, "distributed query", 10, stats, stats.Generation)
	if err != nil || len(hits) != 1 || hits[0].Document != document {
		t.Fatalf("search over gRPC = %+v, %v", hits, err)
	}
	got, err := client.Get(ctx, document.ID)
	if err != nil || got != document {
		t.Fatalf("get over gRPC = %+v, %v", got, err)
	}
	shardStats, err := client.Stats(ctx)
	if err != nil || shardStats.Documents != 1 || shardStats.Generation != 1 {
		t.Fatalf("stats over gRPC = %+v, %v", shardStats, err)
	}
	if err := client.Delete(ctx, document.ID); err != nil {
		t.Fatalf("delete over gRPC: %v", err)
	}
	if _, err := client.Get(ctx, document.ID); !errors.Is(err, index.ErrDocumentNotFound) {
		t.Fatalf("get deleted document error = %v, want not found", err)
	}
}
