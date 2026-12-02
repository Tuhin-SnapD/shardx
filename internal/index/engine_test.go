package index

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

func openTestEngine(t *testing.T) (*Engine, *storage.PebbleStore) {
	t.Helper()
	store, err := storage.OpenPebble(t.TempDir())
	if err != nil {
		t.Fatalf("open Pebble: %v", err)
	}
	engine, err := New(store)
	if err != nil {
		_ = store.Close()
		t.Fatalf("create engine: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close Pebble: %v", err)
		}
	})
	return engine, store
}

func TestTokenizeNormalizesUnicodeAndPunctuation(t *testing.T) {
	got := tokenize("Café — ShardX, 42!")
	want := []string{"café", "shardx", "42"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tokenize() = %#v, want %#v", got, want)
	}
}

func TestIndexUpdateDeleteAndBM25Search(t *testing.T) {
	engine, _ := openTestEngine(t)
	ctx := context.Background()
	documents := []Document{
		{ID: "a/1", Title: "Distributed search", Content: "search ranking and reliability"},
		{ID: "b", Title: "Distributed systems", Content: "reliability and recovery"},
		{ID: "c", Title: "Storage", Content: "embedded key value database"},
	}
	for _, document := range documents {
		if err := engine.Index(ctx, document); err != nil {
			t.Fatalf("index %q: %v", document.ID, err)
		}
	}
	hits, err := engine.Search(ctx, "DISTRIBUTED search", 10)
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(hits) != 2 || hits[0].Document.ID != "a/1" || hits[0].Score <= hits[1].Score {
		t.Fatalf("unexpected ranked results: %#v", hits)
	}

	updated := Document{ID: "a/1", Title: "Storage engine", Content: "durable index"}
	if err := engine.Index(ctx, updated); err != nil {
		t.Fatalf("update document: %v", err)
	}
	hits, err = engine.Search(ctx, "distributed", 10)
	if err != nil {
		t.Fatalf("search after update: %v", err)
	}
	if len(hits) != 1 || hits[0].Document.ID != "b" {
		t.Fatalf("old terms remained after update: %#v", hits)
	}
	if got := engine.Stats(); got.Documents != 3 || got.Generation != 4 {
		t.Fatalf("stats after update = %+v", got)
	}

	if err := engine.Delete(ctx, "b"); err != nil {
		t.Fatalf("delete document: %v", err)
	}
	if _, err := engine.GetDocument(ctx, "b"); !errors.Is(err, ErrDocumentNotFound) {
		t.Fatalf("GetDocument() error = %v, want ErrDocumentNotFound", err)
	}
	if got := engine.Stats(); got.Documents != 2 || got.Generation != 5 {
		t.Fatalf("stats after delete = %+v", got)
	}
	if err := engine.Delete(ctx, "b"); !errors.Is(err, ErrDocumentNotFound) {
		t.Fatalf("second Delete() error = %v, want ErrDocumentNotFound", err)
	}
}

func TestIndexPersistsAcrossRestart(t *testing.T) {
	directory := t.TempDir()
	store, err := storage.OpenPebble(directory)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	document := Document{ID: "persisted", Title: "Durable search", Content: "survives process restart"}
	if err := engine.Index(context.Background(), document); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = storage.OpenPebble(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err = New(store)
	if err != nil {
		t.Fatal(err)
	}
	got, err := engine.GetDocument(context.Background(), document.ID)
	if err != nil {
		t.Fatalf("GetDocument() after restart: %v", err)
	}
	if got != document {
		t.Fatalf("persisted document = %+v, want %+v", got, document)
	}
	hits, err := engine.Search(context.Background(), "restart", 10)
	if err != nil || len(hits) != 1 || hits[0].Document.ID != document.ID {
		t.Fatalf("Search() after restart = %#v, %v", hits, err)
	}
	if got := engine.Stats(); got.Documents != 1 || got.Generation != 1 {
		t.Fatalf("persisted stats = %+v", got)
	}
}

func TestIndexRejectsInvalidInputAndHonorsCancellation(t *testing.T) {
	engine, _ := openTestEngine(t)
	if err := engine.Index(context.Background(), Document{Title: "missing id"}); !errors.Is(err, ErrInvalidDocument) {
		t.Fatalf("Index() error = %v, want ErrInvalidDocument", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := engine.Index(ctx, Document{ID: "cancelled", Content: "not indexed"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Index() with cancelled context = %v, want context.Canceled", err)
	}
	if got := engine.Stats(); got.Documents != 0 {
		t.Fatalf("cancelled write changed stats: %+v", got)
	}
}

func TestSearchWithStatsRejectsStaleGeneration(t *testing.T) {
	engine, _ := openTestEngine(t)
	ctx := context.Background()
	if err := engine.Index(ctx, Document{ID: "one", Content: "distributed search"}); err != nil {
		t.Fatal(err)
	}
	stats, err := engine.SearchStats(ctx, "distributed")
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Index(ctx, Document{ID: "two", Content: "distributed retrieval"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.SearchWithStats(ctx, "distributed", 10, stats, stats.Generation); !errors.Is(err, ErrStaleSnapshot) {
		t.Fatalf("SearchWithStats() error = %v, want ErrStaleSnapshot", err)
	}
}

func TestConcurrentIndexAndSearch(t *testing.T) {
	engine, _ := openTestEngine(t)
	ctx := context.Background()
	var group sync.WaitGroup
	errorsFound := make(chan error, 32)
	for i := 0; i < 16; i++ {
		group.Add(1)
		go func(id int) {
			defer group.Done()
			document := Document{ID: fmt.Sprintf("doc-%02d", id), Title: "Concurrent indexing", Content: "safe search and updates"}
			if err := engine.Index(ctx, document); err != nil {
				errorsFound <- err
				return
			}
			if _, err := engine.Search(ctx, "concurrent search", 10); err != nil {
				errorsFound <- err
			}
		}(i)
	}
	group.Wait()
	close(errorsFound)
	for err := range errorsFound {
		t.Errorf("concurrent operation: %v", err)
	}
	if got := engine.Stats(); got.Documents != 16 {
		t.Fatalf("concurrent indexing stored %d documents, want 16", got.Documents)
	}
}

func BenchmarkSearch(b *testing.B) {
	store, err := storage.OpenPebble(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		document := Document{
			ID:      fmt.Sprintf("doc-%04d", i),
			Title:   "Distributed search systems",
			Content: "replicated indexing and fast retrieval with bm25 ranking",
		}
		if err := engine.Index(context.Background(), document); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := engine.Search(context.Background(), "distributed retrieval ranking", 10); err != nil {
			b.Fatal(err)
		}
	}
}
