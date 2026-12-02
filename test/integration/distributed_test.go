package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/cluster"
	"github.com/Tuhin-SnapD/shardx/internal/httpapi"
	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcclient"
	"github.com/Tuhin-SnapD/shardx/internal/transport/grpcserver"
)

type searchResult struct {
	Hits []index.SearchHit `json:"hits"`
}

type healthResult struct {
	Status string      `json:"status"`
	Index  index.Stats `json:"index"`
}

func TestDistributedHTTPIndexSearchAndDelete(t *testing.T) {
	nodes := []*runningNode{startNode(t, 0), startNode(t, 1)}
	shards := make([]cluster.Shard, 0, len(nodes))
	for _, node := range nodes {
		shards = append(shards, cluster.Shard{ID: node.shardID, Client: node.client})
	}
	coordinator, err := cluster.NewCoordinator(shards)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := coordinator.Close(); err != nil {
			t.Errorf("close coordinator: %v", err)
		}
	})
	server := httptest.NewServer(httpapi.New(coordinator, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer server.Close()

	documents := []index.Document{
		{ID: idForShard(t, 0), Title: "Distributed search", Content: "ShardX routes this document to shard zero."},
		{ID: idForShard(t, 1), Title: "Search across shards", Content: "Distributed BM25 ranking combines shard results."},
	}
	for _, document := range documents {
		body, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequest(http.MethodPut, server.URL+"/v1/documents/"+document.ID, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("index %q: %v", document.ID, err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			t.Fatalf("index %q status = %d, want 204", document.ID, response.StatusCode)
		}
	}

	response, err := http.Get(server.URL + "/v1/search?q=distributed&limit=10")
	if err != nil {
		t.Fatal(err)
	}
	var search searchResult
	if err := json.NewDecoder(response.Body).Decode(&search); err != nil {
		response.Body.Close()
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || len(search.Hits) != 2 {
		t.Fatalf("distributed search status=%d hits=%d; want status 200 and two hits", response.StatusCode, len(search.Hits))
	}

	response, err = http.Get(server.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var health healthResult
	if err := json.NewDecoder(response.Body).Decode(&health); err != nil {
		response.Body.Close()
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || health.Index.Documents != 2 {
		t.Fatalf("health status=%d stats=%+v; want two documents", response.StatusCode, health.Index)
	}

	deleteRequest, err := http.NewRequest(http.MethodDelete, server.URL+"/v1/documents/"+documents[0].ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.DefaultClient.Do(deleteRequest)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", response.StatusCode)
	}
	response, err = http.Get(server.URL + "/v1/search?q=distributed&limit=10")
	if err != nil {
		t.Fatal(err)
	}
	search = searchResult{}
	if err := json.NewDecoder(response.Body).Decode(&search); err != nil {
		response.Body.Close()
		t.Fatal(err)
	}
	response.Body.Close()
	if len(search.Hits) != 1 || search.Hits[0].Document.ID != documents[1].ID {
		t.Fatalf("search after delete = %+v", search.Hits)
	}
}

type runningNode struct {
	shardID uint32
	client  *grpcclient.Client
}

func startNode(t *testing.T, shardID uint32) *runningNode {
	t.Helper()
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	engine, err := index.New(store)
	if err != nil {
		t.Fatal(err)
	}
	server, err := grpcserver.New(engine, shardID)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	var client *grpcclient.Client
	t.Cleanup(func() {
		if client != nil {
			_ = client.Close()
		}
		server.Stop()
		_ = listener.Close()
		<-serverDone
		if err := store.Close(); err != nil {
			t.Errorf("close shard %d store: %v", shardID, err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err = grpcclient.Dial(ctx, listener.Addr().String(), shardID)
	if err != nil {
		t.Fatalf("dial shard %d: %v", shardID, err)
	}
	return &runningNode{shardID: shardID, client: client}
}

func idForShard(t *testing.T, shardID uint32) string {
	t.Helper()
	for i := 0; ; i++ {
		id := fmt.Sprintf("integration-doc-%d-%d", shardID, i)
		mapped, err := cluster.RouteDocumentID(id, 2)
		if err != nil {
			t.Fatal(err)
		}
		if mapped == shardID {
			return id
		}
	}
}
