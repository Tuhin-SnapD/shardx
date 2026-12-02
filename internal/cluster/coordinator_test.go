package cluster

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

type testShard struct {
	id             uint32
	engine         *index.Engine
	statsError     error
	staleResponses atomic.Int32
}

func newTestShard(t *testing.T, id uint32) *testShard {
	t.Helper()
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close test shard: %v", err)
		}
	})
	engine, err := index.New(store)
	if err != nil {
		t.Fatal(err)
	}
	return &testShard{id: id, engine: engine}
}

func (s *testShard) ShardID() uint32 { return s.id }

func (s *testShard) Index(ctx context.Context, document index.Document) error {
	return s.engine.Index(ctx, document)
}

func (s *testShard) Delete(ctx context.Context, id string) error {
	return s.engine.Delete(ctx, id)
}

func (s *testShard) Get(ctx context.Context, id string) (index.Document, error) {
	return s.engine.GetDocument(ctx, id)
}

func (s *testShard) Stats(ctx context.Context) (index.Stats, error) {
	return s.engine.GetStats(ctx)
}

func (s *testShard) SearchStats(ctx context.Context, query string) (index.SearchCorpusStats, error) {
	if s.statsError != nil {
		return index.SearchCorpusStats{}, s.statsError
	}
	return s.engine.SearchStats(ctx, query)
}

func (s *testShard) SearchWithStats(ctx context.Context, query string, limit int, corpus index.SearchCorpusStats, generation uint64) ([]index.SearchHit, error) {
	for remaining := s.staleResponses.Load(); remaining > 0; remaining = s.staleResponses.Load() {
		if s.staleResponses.CompareAndSwap(remaining, remaining-1) {
			return nil, index.ErrStaleSnapshot
		}
	}
	return s.engine.SearchWithStats(ctx, query, limit, corpus, generation)
}

func (s *testShard) Close() error { return nil }

func TestRouteDocumentIDIsStableAndBounded(t *testing.T) {
	for _, id := range []string{"", "alpha", "document/with/slashes", "日本語", "doc-123"} {
		first, err := RouteDocumentID(id, 7)
		if err != nil {
			t.Fatal(err)
		}
		second, err := RouteDocumentID(id, 7)
		if err != nil {
			t.Fatal(err)
		}
		if first != second || first >= 7 {
			t.Fatalf("route(%q) = %d then %d; expected stable shard in [0,7)", id, first, second)
		}
	}
	if _, err := RouteDocumentID("doc", 0); err == nil {
		t.Fatal("RouteDocumentID accepted zero shards")
	}
}

func TestCoordinatorRoutesCRUDAndRanksWithGlobalBM25(t *testing.T) {
	shard0, shard1 := newTestShard(t, 0), newTestShard(t, 1)
	coordinator, err := NewCoordinator([]Shard{{ID: 1, Client: shard1}, {ID: 0, Client: shard0}})
	if err != nil {
		t.Fatal(err)
	}
	globalStore, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer globalStore.Close()
	globalEngine, err := index.New(globalStore)
	if err != nil {
		t.Fatal(err)
	}

	documents := []index.Document{
		{ID: idOnShard(t, 0, 2, "a"), Title: "Distributed search", Content: "search systems and relevance"},
		{ID: idOnShard(t, 1, 2, "b"), Title: "Distributed", Content: strings.Repeat("noise ", 24)},
		{ID: idOnShard(t, 0, 2, "c"), Title: "Search", Content: "distributed ranking and retrieval"},
	}
	for _, document := range documents {
		if err := coordinator.Index(context.Background(), document); err != nil {
			t.Fatalf("coordinator index %q: %v", document.ID, err)
		}
		if err := globalEngine.Index(context.Background(), document); err != nil {
			t.Fatal(err)
		}
	}

	actual, err := coordinator.Search(context.Background(), "Distributed search", 10)
	if err != nil {
		t.Fatalf("distributed search: %v", err)
	}
	want, err := globalEngine.Search(context.Background(), "Distributed search", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(actual) != len(want) {
		t.Fatalf("distributed search returned %d hits, want %d", len(actual), len(want))
	}
	for i := range want {
		if actual[i].Document.ID != want[i].Document.ID || math.Abs(actual[i].Score-want[i].Score) > 1e-12 {
			t.Fatalf("rank %d = (%q, %.15f), want (%q, %.15f)", i, actual[i].Document.ID, actual[i].Score, want[i].Document.ID, want[i].Score)
		}
	}
	stats, err := coordinator.GetStats(context.Background())
	if err != nil || stats.Documents != 3 {
		t.Fatalf("aggregate stats = %+v, %v", stats, err)
	}
	chosen := documents[1]
	got, err := coordinator.GetDocument(context.Background(), chosen.ID)
	if err != nil || got != chosen {
		t.Fatalf("routed get = %+v, %v; want %+v", got, err, chosen)
	}
	if err := coordinator.Delete(context.Background(), chosen.ID); err != nil {
		t.Fatalf("routed delete: %v", err)
	}
	if _, err := coordinator.GetDocument(context.Background(), chosen.ID); !errors.Is(err, index.ErrDocumentNotFound) {
		t.Fatalf("GetDocument after delete error = %v, want not found", err)
	}
}

func TestCoordinatorRetriesStaleSearchSnapshot(t *testing.T) {
	shard0, shard1 := newTestShard(t, 0), newTestShard(t, 1)
	shard1.staleResponses.Store(1)
	coordinator, err := NewCoordinator([]Shard{{ID: 0, Client: shard0}, {ID: 1, Client: shard1}})
	if err != nil {
		t.Fatal(err)
	}
	for id, shard := range map[uint32]*testShard{0: shard0, 1: shard1} {
		document := index.Document{ID: idOnShard(t, id, 2, fmt.Sprintf("snap-%d", id)), Title: "Snapshot testing", Content: "generation validation"}
		if err := shard.Index(context.Background(), document); err != nil {
			t.Fatal(err)
		}
	}
	hits, err := coordinator.Search(context.Background(), "snapshot", 10)
	if err != nil || len(hits) != 2 {
		t.Fatalf("search after stale snapshot retry = %d hits, %v", len(hits), err)
	}
}

func TestCoordinatorFailsSearchWhenAnyShardIsUnavailable(t *testing.T) {
	shard0, shard1 := newTestShard(t, 0), newTestShard(t, 1)
	shard1.statsError = errors.New("connection refused")
	coordinator, err := NewCoordinator([]Shard{{ID: 0, Client: shard0}, {ID: 1, Client: shard1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.Search(context.Background(), "query", 10); !errors.Is(err, ErrShardUnavailable) {
		t.Fatalf("Search() error = %v, want ErrShardUnavailable", err)
	}
}

func TestCoordinatorRejectsShardGaps(t *testing.T) {
	shard2 := newTestShard(t, 2)
	if _, err := NewCoordinator([]Shard{{ID: 2, Client: shard2}}); err == nil {
		t.Fatal("NewCoordinator accepted non-contiguous shard IDs")
	}
}

func idOnShard(t *testing.T, shardID uint32, shardCount int, suffix string) string {
	t.Helper()
	for i := 0; ; i++ {
		id := fmt.Sprintf("shard-%d-doc-%s-%d", shardID, suffix, i)
		shard, err := RouteDocumentID(id, shardCount)
		if err != nil {
			t.Fatal(err)
		}
		if shard == shardID {
			return id
		}
	}
}
