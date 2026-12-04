package index

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/Tuhin-SnapD/shardx/internal/storage"
)

const (
	maxDocumentBytes = 1 << 20
	maxDocumentTerms = 100_000
	maxQueryBytes    = 4 << 10
	maxQueryTerms    = 64
	defaultLimit     = 10
	maxLimit         = 100
	bm25K1           = 1.2
	bm25B            = 0.75
)

var (
	ErrDocumentNotFound = errors.New("index: document not found")
	ErrInvalidDocument  = errors.New("index: invalid document")
	ErrInvalidQuery     = errors.New("index: invalid query")
	ErrStaleSnapshot    = errors.New("index: search statistics snapshot is stale")
	ErrStaleTerm        = errors.New("index: coordinator term is stale")
)

type Document struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

type SearchHit struct {
	Document Document `json:"document"`
	Score    float64  `json:"score"`
}

type Stats struct {
	Documents  uint64 `json:"documents"`
	Terms      uint64 `json:"terms"`
	Generation uint64 `json:"generation"`
}

// SearchCorpusStats contains the corpus-wide BM25 inputs and the local
// generation at which this shard measured its document frequencies.
type SearchCorpusStats struct {
	Documents           uint64            `json:"documents"`
	Terms               uint64            `json:"terms"`
	Generation          uint64            `json:"generation"`
	DocumentFrequencies map[string]uint64 `json:"document_frequencies"`
}

type storedDocument struct {
	Document      Document          `json:"document"`
	TermFrequency map[string]uint32 `json:"term_frequency"`
	Length        uint32            `json:"length"`
}

type Engine struct {
	store         storage.Store
	mu            sync.RWMutex
	replicationMu sync.Mutex
	stats         Stats
	fencedTerm    uint64
}

func New(store storage.Store) (*Engine, error) {
	if store == nil {
		return nil, fmt.Errorf("index: storage is required")
	}
	schema, err := store.Get([]byte("meta/schema"))
	if errors.Is(err, storage.ErrNotFound) {
		if _, statsErr := store.Get([]byte("meta/stats")); !errors.Is(statsErr, storage.ErrNotFound) {
			if statsErr != nil {
				return nil, fmt.Errorf("index: inspect metadata for a new index: %w", statsErr)
			}
			return nil, fmt.Errorf("index: statistics exist but schema version is missing")
		}
		for _, prefix := range [][]byte{[]byte("doc/"), []byte("post/")} {
			found := false
			if scanErr := store.ScanPrefix(prefix, func(_, _ []byte) error {
				found = true
				return nil
			}); scanErr != nil {
				return nil, fmt.Errorf("index: inspect existing data: %w", scanErr)
			}
			if found {
				return nil, fmt.Errorf("index: data exists but schema version is missing")
			}
		}
		if err := store.Apply([]storage.Mutation{
			{Key: []byte("meta/schema"), Value: []byte{1}},
			{Key: []byte("meta/stats"), Value: encodeStats(Stats{})},
		}); err != nil {
			return nil, fmt.Errorf("index: initialize metadata: %w", err)
		}
		return &Engine{store: store}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("index: read schema version: %w", err)
	}
	if len(schema) != 1 || schema[0] != 1 {
		return nil, fmt.Errorf("index: unsupported schema version %x", schema)
	}
	encodedStats, err := store.Get([]byte("meta/stats"))
	if err != nil {
		return nil, fmt.Errorf("index: read index statistics: %w", err)
	}
	stats, err := decodeStats(encodedStats)
	if err != nil {
		return nil, fmt.Errorf("index: invalid persisted statistics: %w", err)
	}
	var fencedTerm uint64
	if encodedTerm, termErr := store.Get([]byte("meta/fenced-term")); termErr == nil {
		if len(encodedTerm) != 8 {
			return nil, fmt.Errorf("index: invalid persisted fencing term")
		}
		fencedTerm = binary.BigEndian.Uint64(encodedTerm)
	} else if !errors.Is(termErr, storage.ErrNotFound) {
		return nil, fmt.Errorf("index: read persisted fencing term: %w", termErr)
	}
	return &Engine{store: store, stats: stats, fencedTerm: fencedTerm}, nil
}

// FenceTerm persists the newest coordinator term accepted by this shard.
func (e *Engine) FenceTerm(term uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if term < e.fencedTerm {
		return fmt.Errorf("index: stale fencing term %d; current term is %d", term, e.fencedTerm)
	}
	if term == e.fencedTerm {
		return nil
	}
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint64(encoded, term)
	if err := e.store.Apply([]storage.Mutation{{Key: []byte("meta/fenced-term"), Value: encoded}}); err != nil {
		return fmt.Errorf("index: persist fencing term: %w", err)
	}
	e.fencedTerm = term
	return nil
}

func (e *Engine) LoadNodeRole(defaultRole string) (string, error) {
	if defaultRole != "primary" && defaultRole != "replica" {
		return "", fmt.Errorf("index: role must be primary or replica")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	encoded, err := e.store.Get([]byte("meta/node-role"))
	if err == nil {
		role := string(encoded)
		if role != "primary" && role != "replica" {
			return "", fmt.Errorf("index: invalid persisted node role %q", role)
		}
		return role, nil
	}
	if !errors.Is(err, storage.ErrNotFound) {
		return "", fmt.Errorf("index: read persisted node role: %w", err)
	}
	if err := e.store.Apply([]storage.Mutation{{Key: []byte("meta/node-role"), Value: []byte(defaultRole)}}); err != nil {
		return "", fmt.Errorf("index: persist initial node role: %w", err)
	}
	return defaultRole, nil
}

func (e *Engine) PersistNodeRole(role string) error {
	if role != "primary" && role != "replica" {
		return fmt.Errorf("index: role must be primary or replica")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.store.Apply([]storage.Mutation{{Key: []byte("meta/node-role"), Value: []byte(role)}}); err != nil {
		return fmt.Errorf("index: persist node role: %w", err)
	}
	return nil
}

func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.stats
}

func (e *Engine) GetStats(ctx context.Context) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	return e.Stats(), nil
}

func (e *Engine) GetDocument(ctx context.Context, id string) (Document, error) {
	if err := validateID(id); err != nil {
		return Document{}, err
	}
	if err := ctx.Err(); err != nil {
		return Document{}, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	record, err := e.loadDocument(id)
	if err != nil {
		return Document{}, err
	}
	return record.Document, nil
}

func (e *Engine) Index(ctx context.Context, document Document) error {
	return e.IndexAtTerm(ctx, document, 0)
}

// IndexAtTerm rejects stale coordinators after a newer election term is fenced.
func (e *Engine) IndexAtTerm(ctx context.Context, document Document, term uint64) error {
	if err := validateDocument(document); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tokens := tokenize(document.Title + " " + document.Content)
	if len(tokens) > maxDocumentTerms {
		return fmt.Errorf("%w: document contains more than %d tokens", ErrInvalidDocument, maxDocumentTerms)
	}
	frequencies := make(map[string]uint32)
	for _, token := range tokens {
		frequencies[token]++
	}
	next := storedDocument{Document: document, TermFrequency: frequencies, Length: uint32(len(tokens))}
	encoded, err := json.Marshal(next)
	if err != nil {
		return fmt.Errorf("index: encode document: %w", err)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.checkTermLocked(term); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	previous, err := e.loadDocument(document.ID)
	if err != nil && !errors.Is(err, ErrDocumentNotFound) {
		return err
	}
	updatedStats := e.stats
	if previous == nil {
		updatedStats.Documents++
	} else {
		if updatedStats.Terms < uint64(previous.Length) || updatedStats.Documents == 0 {
			return fmt.Errorf("index: persisted statistics are inconsistent with document %q", document.ID)
		}
		updatedStats.Terms -= uint64(previous.Length)
	}
	updatedStats.Terms += uint64(next.Length)
	updatedStats.Generation++

	mutations := make([]storage.Mutation, 0, len(frequencies)+len(previousFrequencies(previous))+2)
	if previous != nil {
		for term := range previous.TermFrequency {
			mutations = append(mutations, storage.Mutation{Key: postingKey(term, document.ID), Delete: true})
		}
	}
	mutations = append(mutations, storage.Mutation{Key: documentKey(document.ID), Value: encoded})
	for term, frequency := range frequencies {
		mutations = append(mutations, storage.Mutation{Key: postingKey(term, document.ID), Value: encodePosting(frequency, next.Length)})
	}
	mutations = append(mutations, storage.Mutation{Key: []byte("meta/stats"), Value: encodeStats(updatedStats)})
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.store.Apply(mutations); err != nil {
		return fmt.Errorf("index: apply document update: %w", err)
	}
	e.stats = updatedStats
	return nil
}

func (e *Engine) Delete(ctx context.Context, id string) error {
	return e.DeleteAtTerm(ctx, id, 0)
}

// DeleteAtTerm rejects stale coordinators after a newer election term is fenced.
func (e *Engine) DeleteAtTerm(ctx context.Context, id string, term uint64) error {
	if err := validateID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.checkTermLocked(term); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	previous, err := e.loadDocument(id)
	if err != nil {
		return err
	}
	updatedStats := e.stats
	if updatedStats.Documents == 0 || updatedStats.Terms < uint64(previous.Length) {
		return fmt.Errorf("index: persisted statistics are inconsistent with document %q", id)
	}
	updatedStats.Documents--
	updatedStats.Terms -= uint64(previous.Length)
	updatedStats.Generation++
	mutations := make([]storage.Mutation, 0, len(previous.TermFrequency)+2)
	for term := range previous.TermFrequency {
		mutations = append(mutations, storage.Mutation{Key: postingKey(term, id), Delete: true})
	}
	mutations = append(mutations,
		storage.Mutation{Key: documentKey(id), Delete: true},
		storage.Mutation{Key: []byte("meta/stats"), Value: encodeStats(updatedStats)},
	)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.store.Apply(mutations); err != nil {
		return fmt.Errorf("index: delete document: %w", err)
	}
	e.stats = updatedStats
	return nil
}

func (e *Engine) checkTermLocked(term uint64) error {
	if term != e.fencedTerm {
		return fmt.Errorf("%w: got %d; shard is fenced at %d", ErrStaleTerm, term, e.fencedTerm)
	}
	return nil
}

func (e *Engine) Search(ctx context.Context, query string, limit int) ([]SearchHit, error) {
	terms, limit, err := prepareSearch(query, limit)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(terms) == 0 {
		return []SearchHit{}, nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	stats, err := e.searchStatsLocked(ctx, terms)
	if err != nil {
		return nil, err
	}
	return e.searchWithStatsLocked(ctx, terms, limit, stats, stats.Generation)
}

func (e *Engine) SearchStats(ctx context.Context, query string) (SearchCorpusStats, error) {
	terms, _, err := prepareSearch(query, 0)
	if err != nil {
		return SearchCorpusStats{}, err
	}
	if err := ctx.Err(); err != nil {
		return SearchCorpusStats{}, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.searchStatsLocked(ctx, terms)
}

func (e *Engine) searchStatsLocked(ctx context.Context, terms []string) (SearchCorpusStats, error) {
	stats := SearchCorpusStats{
		Documents:           e.stats.Documents,
		Terms:               e.stats.Terms,
		Generation:          e.stats.Generation,
		DocumentFrequencies: make(map[string]uint64, len(terms)),
	}
	for _, term := range terms {
		if err := ctx.Err(); err != nil {
			return SearchCorpusStats{}, err
		}
		frequency := uint64(0)
		if err := e.store.ScanPrefix(postingPrefix(term), func(_, _ []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			frequency++
			return nil
		}); err != nil {
			return SearchCorpusStats{}, fmt.Errorf("index: count term postings: %w", err)
		}
		if frequency > e.stats.Documents {
			return SearchCorpusStats{}, fmt.Errorf("index: term %q appears in more documents than the index contains", term)
		}
		stats.DocumentFrequencies[term] = frequency
	}
	return stats, nil
}

func (e *Engine) SearchWithStats(ctx context.Context, query string, limit int, corpus SearchCorpusStats, expectedGeneration uint64) ([]SearchHit, error) {
	terms, limit, err := prepareSearch(query, limit)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(terms) == 0 {
		return []SearchHit{}, nil
	}

	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.searchWithStatsLocked(ctx, terms, limit, corpus, expectedGeneration)
}

func (e *Engine) searchWithStatsLocked(ctx context.Context, terms []string, limit int, corpus SearchCorpusStats, expectedGeneration uint64) ([]SearchHit, error) {
	if e.stats.Generation != expectedGeneration {
		return nil, ErrStaleSnapshot
	}
	if corpus.Documents == 0 || corpus.Terms == 0 {
		return []SearchHit{}, nil
	}
	averageLength := float64(corpus.Terms) / float64(corpus.Documents)
	candidates := make(map[string]*scoredDocument)
	for _, term := range terms {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		documentFrequency := corpus.DocumentFrequencies[term]
		if documentFrequency == 0 {
			continue
		}
		if documentFrequency > corpus.Documents {
			return nil, fmt.Errorf("index: global frequency for %q exceeds corpus size", term)
		}
		prefix := postingPrefix(term)
		postings := make([]posting, 0)
		err := e.store.ScanPrefix(prefix, func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			documentID, err := decodePostingDocumentID(key[len(prefix):])
			if err != nil {
				return err
			}
			frequency, documentLength, err := decodePosting(value)
			if err != nil {
				return err
			}
			postings = append(postings, posting{id: documentID, frequency: frequency, length: documentLength})
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("index: scan postings: %w", err)
		}
		inverseDocumentFrequency := math.Log(1 + (float64(corpus.Documents-documentFrequency)+0.5)/(float64(documentFrequency)+0.5))
		for _, item := range postings {
			candidate := candidates[item.id]
			if candidate == nil {
				candidate = &scoredDocument{length: item.length}
				candidates[item.id] = candidate
			}
			termFrequency := float64(item.frequency)
			documentLength := float64(item.length)
			normalization := bm25K1 * (1 - bm25B + bm25B*documentLength/averageLength)
			candidate.score += inverseDocumentFrequency * (termFrequency * (bm25K1 + 1)) / (termFrequency + normalization)
		}
	}
	ordered := make([]scoredResult, 0, len(candidates))
	for id, candidate := range candidates {
		ordered = append(ordered, scoredResult{id: id, score: candidate.score})
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].score == ordered[j].score {
			return ordered[i].id < ordered[j].id
		}
		return ordered[i].score > ordered[j].score
	})
	if len(ordered) > limit {
		ordered = ordered[:limit]
	}
	hits := make([]SearchHit, 0, len(ordered))
	for _, result := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		document, err := e.loadDocument(result.id)
		if err != nil {
			return nil, err
		}
		hits = append(hits, SearchHit{Document: document.Document, Score: result.score})
	}
	return hits, nil
}

func prepareSearch(query string, limit int) ([]string, int, error) {
	if len(query) > maxQueryBytes {
		return nil, 0, fmt.Errorf("%w: query exceeds %d bytes", ErrInvalidQuery, maxQueryBytes)
	}
	tokens := tokenize(query)
	if len(tokens) > maxQueryTerms {
		return nil, 0, fmt.Errorf("%w: query contains more than %d tokens", ErrInvalidQuery, maxQueryTerms)
	}
	if limit < 0 || limit > maxLimit {
		return nil, 0, fmt.Errorf("%w: limit must be between 0 and %d", ErrInvalidQuery, maxLimit)
	}
	if limit == 0 {
		limit = defaultLimit
	}
	seen := make(map[string]struct{}, len(tokens))
	terms := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if _, exists := seen[token]; exists {
			continue
		}
		seen[token] = struct{}{}
		terms = append(terms, token)
	}
	return terms, limit, nil
}

type posting struct {
	id        string
	frequency uint32
	length    uint32
}

type scoredDocument struct {
	length uint32
	score  float64
}

type scoredResult struct {
	id    string
	score float64
}

func validateDocument(document Document) error {
	if err := validateID(document.ID); err != nil {
		return err
	}
	if !utf8.ValidString(document.Title) || !utf8.ValidString(document.Content) {
		return fmt.Errorf("%w: title and content must be valid UTF-8", ErrInvalidDocument)
	}
	if len(document.Title)+len(document.Content) > maxDocumentBytes {
		return fmt.Errorf("%w: title and content exceed %d bytes", ErrInvalidDocument, maxDocumentBytes)
	}
	return nil
}

func validateID(id string) error {
	if id == "" || len(id) > 256 || !utf8.ValidString(id) {
		return fmt.Errorf("%w: id must be valid UTF-8 and contain 1 to 256 bytes", ErrInvalidDocument)
	}
	return nil
}

func tokenize(input string) []string {
	tokens := make([]string, 0)
	var token strings.Builder
	flush := func() {
		if token.Len() > 0 {
			tokens = append(tokens, token.String())
			token.Reset()
		}
	}
	for _, r := range input {
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			token.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

func documentKey(id string) []byte {
	return []byte("doc/" + encodeKeyPart(id))
}

func postingPrefix(term string) []byte {
	return []byte("post/" + encodeKeyPart(term) + "/")
}

func postingKey(term, id string) []byte {
	return append(postingPrefix(term), encodeKeyPart(id)...)
}

func encodeKeyPart(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func decodePostingDocumentID(encoded []byte) (string, error) {
	id, err := base64.RawURLEncoding.DecodeString(string(encoded))
	if err != nil {
		return "", fmt.Errorf("index: corrupt posting document id: %w", err)
	}
	return string(id), nil
}

func encodePosting(frequency, length uint32) []byte {
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint32(encoded[:4], frequency)
	binary.BigEndian.PutUint32(encoded[4:], length)
	return encoded
}

func decodePosting(encoded []byte) (uint32, uint32, error) {
	if len(encoded) != 8 {
		return 0, 0, fmt.Errorf("index: corrupt posting value: expected 8 bytes, got %d", len(encoded))
	}
	frequency := binary.BigEndian.Uint32(encoded[:4])
	length := binary.BigEndian.Uint32(encoded[4:])
	if frequency == 0 || length < frequency {
		return 0, 0, fmt.Errorf("index: corrupt posting values: frequency %d, document length %d", frequency, length)
	}
	return frequency, length, nil
}

func encodeStats(stats Stats) []byte {
	encoded := make([]byte, 24)
	binary.BigEndian.PutUint64(encoded[:8], stats.Documents)
	binary.BigEndian.PutUint64(encoded[8:16], stats.Terms)
	binary.BigEndian.PutUint64(encoded[16:], stats.Generation)
	return encoded
}

func decodeStats(encoded []byte) (Stats, error) {
	if len(encoded) != 24 {
		return Stats{}, fmt.Errorf("expected 24 bytes, got %d", len(encoded))
	}
	return Stats{
		Documents:  binary.BigEndian.Uint64(encoded[:8]),
		Terms:      binary.BigEndian.Uint64(encoded[8:16]),
		Generation: binary.BigEndian.Uint64(encoded[16:]),
	}, nil
}

func (e *Engine) loadDocument(id string) (*storedDocument, error) {
	encoded, err := e.store.Get(documentKey(id))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, ErrDocumentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("index: read document %q: %w", id, err)
	}
	var document storedDocument
	if err := json.Unmarshal(encoded, &document); err != nil {
		return nil, fmt.Errorf("index: decode document %q: %w", id, err)
	}
	if document.Document.ID != id || document.TermFrequency == nil {
		return nil, fmt.Errorf("index: document %q has inconsistent persisted fields", id)
	}
	return &document, nil
}

func previousFrequencies(document *storedDocument) map[string]uint32 {
	if document == nil {
		return nil
	}
	return document.TermFrequency
}
