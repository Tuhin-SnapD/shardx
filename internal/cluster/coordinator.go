package cluster

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultSearchLimit = 10
	maximumSearchLimit = 100
	searchAttempts     = 3
)

var ErrShardUnavailable = errors.New("cluster: one or more shards unavailable")

type ShardClient interface {
	ShardID() uint32
	Index(context.Context, index.Document) error
	Delete(context.Context, string) error
	Get(context.Context, string) (index.Document, error)
	Stats(context.Context) (index.Stats, error)
	SearchStats(context.Context, string) (index.SearchCorpusStats, error)
	SearchWithStats(context.Context, string, int, index.SearchCorpusStats, uint64) ([]index.SearchHit, error)
	Close() error
}

type Shard struct {
	ID     uint32
	Client ShardClient
}

type ShardStats struct {
	ID    uint32      `json:"id"`
	Stats index.Stats `json:"stats"`
}

type Coordinator struct {
	shards []Shard
}

func NewCoordinator(shards []Shard) (*Coordinator, error) {
	if len(shards) == 0 {
		return nil, fmt.Errorf("cluster: at least one shard is required")
	}
	ordered := append([]Shard(nil), shards...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	for i, shard := range ordered {
		if shard.Client == nil {
			return nil, fmt.Errorf("cluster: shard %d has no client", shard.ID)
		}
		if shard.ID != uint32(i) || shard.Client.ShardID() != shard.ID {
			return nil, fmt.Errorf("cluster: shard IDs must be contiguous from 0 and match their clients")
		}
	}
	return &Coordinator{shards: ordered}, nil
}

func RouteDocumentID(id string, shardCount int) (uint32, error) {
	if shardCount < 1 {
		return 0, fmt.Errorf("cluster: shard count must be positive")
	}
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(id))
	return uint32(hasher.Sum64() % uint64(shardCount)), nil
}

func (c *Coordinator) Index(ctx context.Context, document index.Document) error {
	shard, err := c.route(document.ID)
	if err != nil {
		return err
	}
	return classifyShardError(shard.ID, shard.Client.Index(ctx, document))
}

func (c *Coordinator) Delete(ctx context.Context, id string) error {
	shard, err := c.route(id)
	if err != nil {
		return err
	}
	return classifyShardError(shard.ID, shard.Client.Delete(ctx, id))
}

func (c *Coordinator) GetDocument(ctx context.Context, id string) (index.Document, error) {
	shard, err := c.route(id)
	if err != nil {
		return index.Document{}, err
	}
	document, err := shard.Client.Get(ctx, id)
	if err != nil {
		return index.Document{}, classifyShardError(shard.ID, err)
	}
	if document.ID != id {
		return index.Document{}, fmt.Errorf("cluster: shard %d returned document %q for requested id %q", shard.ID, document.ID, id)
	}
	return document, nil
}

func (c *Coordinator) GetStats(ctx context.Context) (index.Stats, error) {
	shardStats, err := c.GetShardStats(ctx)
	if err != nil {
		return index.Stats{}, err
	}
	var aggregate index.Stats
	for _, shard := range shardStats {
		aggregate.Documents += shard.Stats.Documents
		aggregate.Terms += shard.Stats.Terms
		aggregate.Generation += shard.Stats.Generation
	}
	return aggregate, nil
}

func (c *Coordinator) GetShardStats(ctx context.Context) ([]ShardStats, error) {
	localStats, err := fanOut(ctx, c.shards, func(ctx context.Context, shard Shard) (index.Stats, error) {
		stats, err := shard.Client.Stats(ctx)
		return stats, classifyShardError(shard.ID, err)
	})
	if err != nil {
		return nil, err
	}
	shardStats := make([]ShardStats, len(c.shards))
	for i, shard := range c.shards {
		shardStats[i] = ShardStats{ID: shard.ID, Stats: localStats[i]}
	}
	return shardStats, nil
}

func (c *Coordinator) Search(ctx context.Context, query string, limit int) ([]index.SearchHit, error) {
	if limit < 0 || limit > maximumSearchLimit {
		return nil, fmt.Errorf("%w: limit must be between 0 and %d", index.ErrInvalidQuery, maximumSearchLimit)
	}
	if limit == 0 {
		limit = defaultSearchLimit
	}
	for attempt := 0; attempt < searchAttempts; attempt++ {
		localStats, err := fanOut(ctx, c.shards, func(ctx context.Context, shard Shard) (index.SearchCorpusStats, error) {
			stats, err := shard.Client.SearchStats(ctx, query)
			return stats, classifyShardError(shard.ID, err)
		})
		if err != nil {
			return nil, err
		}
		globalStats := aggregateSearchStats(localStats)
		shardResults, err := fanOut(ctx, c.shards, func(ctx context.Context, shard Shard) ([]index.SearchHit, error) {
			local := localStats[shard.ID]
			hits, err := shard.Client.SearchWithStats(ctx, query, limit, globalStats, local.Generation)
			return hits, classifyShardError(shard.ID, err)
		})
		if errors.Is(err, index.ErrStaleSnapshot) {
			continue
		}
		if err != nil {
			return nil, err
		}
		merged := make([]index.SearchHit, 0)
		for _, hits := range shardResults {
			merged = append(merged, hits...)
		}
		sort.Slice(merged, func(i, j int) bool {
			if merged[i].Score == merged[j].Score {
				return merged[i].Document.ID < merged[j].Document.ID
			}
			return merged[i].Score > merged[j].Score
		})
		if len(merged) > limit {
			merged = merged[:limit]
		}
		return merged, nil
	}
	return nil, index.ErrStaleSnapshot
}

func (c *Coordinator) Close() error {
	errorsByShard := make([]error, 0, len(c.shards))
	for _, shard := range c.shards {
		if err := shard.Client.Close(); err != nil {
			errorsByShard = append(errorsByShard, fmt.Errorf("close shard %d client: %w", shard.ID, err))
		}
	}
	return errors.Join(errorsByShard...)
}

func (c *Coordinator) route(id string) (Shard, error) {
	shardID, err := RouteDocumentID(id, len(c.shards))
	if err != nil {
		return Shard{}, err
	}
	return c.shards[shardID], nil
}

func aggregateSearchStats(local []index.SearchCorpusStats) index.SearchCorpusStats {
	global := index.SearchCorpusStats{DocumentFrequencies: make(map[string]uint64)}
	for _, stats := range local {
		global.Documents += stats.Documents
		global.Terms += stats.Terms
		for term, frequency := range stats.DocumentFrequencies {
			global.DocumentFrequencies[term] += frequency
		}
	}
	return global
}

func classifyShardError(shardID uint32, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, index.ErrDocumentNotFound) || errors.Is(err, index.ErrInvalidDocument) ||
		errors.Is(err, index.ErrInvalidQuery) || errors.Is(err, index.ErrStaleSnapshot) {
		return fmt.Errorf("shard %d: %w", shardID, err)
	}
	if status.Code(err) == codes.InvalidArgument {
		return fmt.Errorf("%w: shard %d: %s", index.ErrInvalidQuery, shardID, status.Convert(err).Message())
	}
	return errors.Join(ErrShardUnavailable, fmt.Errorf("shard %d: %w", shardID, err))
}

func fanOut[T any](ctx context.Context, shards []Shard, call func(context.Context, Shard) (T, error)) ([]T, error) {
	results := make([]T, len(shards))
	errorsByShard := make([]error, len(shards))
	var group sync.WaitGroup
	for i, shard := range shards {
		group.Add(1)
		go func(i int, shard Shard) {
			defer group.Done()
			results[i], errorsByShard[i] = call(ctx, shard)
		}(i, shard)
	}
	group.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var joined []error
	for _, err := range errorsByShard {
		if err != nil {
			joined = append(joined, err)
		}
	}
	if len(joined) > 0 {
		return nil, errors.Join(joined...)
	}
	return results, nil
}
