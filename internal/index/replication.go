package index

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

var ErrReplicationGap = errors.New("index: replica sequence gap")

// Snapshot is a consistent, full copy of one shard at a persisted generation.
type Snapshot struct {
	Generation uint64     `json:"generation"`
	Documents  []Document `json:"documents"`
}

// Snapshot exports documents from one index generation for replica recovery.
func (e *Engine) Snapshot(ctx context.Context) (Snapshot, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	snapshot := Snapshot{Generation: e.stats.Generation, Documents: make([]Document, 0, e.stats.Documents)}
	err := e.store.ScanPrefix([]byte("doc/"), func(key, _ []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		id, err := decodePostingDocumentID(key[len("doc/"):])
		if err != nil {
			return err
		}
		document, err := e.loadDocument(id)
		if err != nil {
			return err
		}
		snapshot.Documents = append(snapshot.Documents, document.Document)
		return nil
	})
	if err != nil {
		return Snapshot{}, fmt.Errorf("index: export replication snapshot: %w", err)
	}
	sort.Slice(snapshot.Documents, func(i, j int) bool { return snapshot.Documents[i].ID < snapshot.Documents[j].ID })
	return snapshot, nil
}

// InstallSnapshot replaces a replica's local contents atomically and advances
// its generation to the primary's snapshot sequence.
func (e *Engine) InstallSnapshot(ctx context.Context, snapshot Snapshot) error {
	return e.InstallSnapshotAtTerm(ctx, snapshot, 0)
}

// InstallSnapshotAtTerm installs a full replica snapshot only if its coordinator term is current.
func (e *Engine) InstallSnapshotAtTerm(ctx context.Context, snapshot Snapshot, term uint64) error {
	e.replicationMu.Lock()
	defer e.replicationMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.checkTermLocked(term); err != nil {
		return err
	}

	if snapshot.Generation < e.stats.Generation {
		return fmt.Errorf("index: refuse stale snapshot generation %d; replica is at %d", snapshot.Generation, e.stats.Generation)
	}
	mutations := make([]storage.Mutation, 0)
	for _, prefix := range [][]byte{[]byte("doc/"), []byte("post/")} {
		if err := e.store.ScanPrefix(prefix, func(key, _ []byte) error {
			mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			return nil
		}); err != nil {
			return fmt.Errorf("index: enumerate old snapshot keys: %w", err)
		}
	}
	var stats Stats
	seen := make(map[string]struct{}, len(snapshot.Documents))
	for _, document := range snapshot.Documents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validateDocument(document); err != nil {
			return err
		}
		if _, exists := seen[document.ID]; exists {
			return fmt.Errorf("index: snapshot contains duplicate document %q", document.ID)
		}
		seen[document.ID] = struct{}{}
		tokens := tokenize(document.Title + " " + document.Content)
		if len(tokens) > maxDocumentTerms {
			return fmt.Errorf("%w: document contains more than %d tokens", ErrInvalidDocument, maxDocumentTerms)
		}
		frequencies := make(map[string]uint32)
		for _, token := range tokens {
			frequencies[token]++
		}
		record := storedDocument{Document: document, TermFrequency: frequencies, Length: uint32(len(tokens))}
		encoded, err := json.Marshal(record)
		if err != nil {
			return fmt.Errorf("index: encode snapshot document: %w", err)
		}
		mutations = append(mutations, storage.Mutation{Key: documentKey(document.ID), Value: encoded})
		for term, frequency := range frequencies {
			mutations = append(mutations, storage.Mutation{Key: postingKey(term, document.ID), Value: encodePosting(frequency, record.Length)})
		}
		stats.Documents++
		stats.Terms += uint64(record.Length)
	}
	stats.Generation = snapshot.Generation
	mutations = append(mutations, storage.Mutation{Key: []byte("meta/stats"), Value: encodeStats(stats)})
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.store.Apply(mutations); err != nil {
		return fmt.Errorf("index: install replication snapshot: %w", err)
	}
	e.stats = stats
	return nil
}

// ApplyReplicaMutation applies one ordered primary write. Replaying an already
// applied sequence is safe; a missing sequence requires a primary snapshot.
func (e *Engine) ApplyReplicaMutation(ctx context.Context, sequence uint64, document *Document, deleteID string) error {
	return e.ApplyReplicaMutationAtTerm(ctx, sequence, document, deleteID, 0)
}

// ApplyReplicaMutationAtTerm applies an ordered write accepted under a fenced coordinator term.
func (e *Engine) ApplyReplicaMutationAtTerm(ctx context.Context, sequence uint64, document *Document, deleteID string, term uint64) error {
	e.replicationMu.Lock()
	defer e.replicationMu.Unlock()
	e.mu.RLock()
	termErr := e.checkTermLocked(term)
	e.mu.RUnlock()
	if termErr != nil {
		return termErr
	}

	current := e.Stats().Generation
	if sequence <= current {
		return nil
	}
	if sequence != current+1 {
		return fmt.Errorf("%w: got %d after %d", ErrReplicationGap, sequence, current)
	}
	var err error
	if document != nil {
		err = e.IndexAtTerm(ctx, *document, term)
	} else {
		err = e.DeleteAtTerm(ctx, deleteID, term)
	}
	if err != nil {
		return err
	}
	if got := e.Stats().Generation; got != sequence {
		return fmt.Errorf("index: replica reached generation %d, expected sequence %d", got, sequence)
	}
	return nil
}
