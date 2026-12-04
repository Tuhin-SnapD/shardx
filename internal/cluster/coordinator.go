package cluster

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"

	"github.com/Tuhin-SnapD/shardx/internal/coordination"
	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/replication"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultSearchLimit = 10
	maximumSearchLimit = 100
	searchAttempts     = 3
)

var (
	ErrShardUnavailable   = errors.New("cluster: one or more shards unavailable")
	ErrReplicaUnavailable = errors.New("cluster: replica acknowledgement failed")
	ErrNotLeader          = errors.New("cluster: coordinator is not the active etcd leader")
)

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
	ID                uint32
	Client            ShardClient
	ReplicationSource *replication.Node
	Replicas          []*replication.Node
}

type ShardStats struct {
	ID       uint32         `json:"id"`
	Stats    index.Stats    `json:"stats"`
	Replicas []ReplicaStats `json:"replicas"`
}

type ReplicaStats struct {
	ID       string      `json:"id"`
	Address  string      `json:"address"`
	Healthy  bool        `json:"healthy"`
	Sequence uint64      `json:"sequence"`
	Lag      uint64      `json:"lag"`
	Stats    index.Stats `json:"stats"`
	Error    string      `json:"error,omitempty"`
}

type Coordinator struct {
	shards     []Shard
	writeLocks []sync.Mutex
	leadership interface {
		Term() uint64
		IsLeader() bool
		Validate(context.Context, uint64) error
		Status(context.Context) coordination.Status
	}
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
		if len(shard.Replicas) > 0 && shard.ReplicationSource == nil {
			return nil, fmt.Errorf("cluster: shard %d replicas require a primary replication endpoint", shard.ID)
		}
	}
	return &Coordinator{shards: ordered, writeLocks: make([]sync.Mutex, len(ordered))}, nil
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
	term, err := c.writeTerm(ctx)
	if err != nil {
		return err
	}
	shard, err := c.route(document.ID)
	if err != nil {
		return err
	}
	c.writeLocks[shard.ID].Lock()
	defer c.writeLocks[shard.ID].Unlock()
	if fenced, ok := shard.Client.(interface {
		IndexAtTerm(context.Context, index.Document, uint64) error
	}); ok {
		err = fenced.IndexAtTerm(ctx, document, term)
	} else {
		err = shard.Client.Index(ctx, document)
	}
	if err != nil {
		return classifyShardError(shard.ID, err)
	}
	if len(shard.Replicas) == 0 {
		return nil
	}
	stats, err := shard.Client.Stats(ctx)
	if err != nil {
		return classifyShardError(shard.ID, err)
	}
	mutation := replication.Mutation{Sequence: stats.Generation, Term: term, Operation: "index", Document: &document}
	return c.replicateWrite(ctx, shard, mutation)
}

func (c *Coordinator) Delete(ctx context.Context, id string) error {
	term, err := c.writeTerm(ctx)
	if err != nil {
		return err
	}
	shard, err := c.route(id)
	if err != nil {
		return err
	}
	c.writeLocks[shard.ID].Lock()
	defer c.writeLocks[shard.ID].Unlock()
	var deleteErr error
	if fenced, ok := shard.Client.(interface {
		DeleteAtTerm(context.Context, string, uint64) error
	}); ok {
		deleteErr = fenced.DeleteAtTerm(ctx, id, term)
	} else {
		deleteErr = shard.Client.Delete(ctx, id)
	}
	if err := deleteErr; err != nil {
		if errors.Is(err, index.ErrDocumentNotFound) && len(shard.Replicas) > 0 {
			if stats, statsErr := shard.Client.Stats(ctx); statsErr == nil {
				if syncErr := c.syncReplicaSnapshotsAtTerm(ctx, shard, stats.Generation, term); syncErr != nil {
					return errors.Join(ErrReplicaUnavailable, syncErr)
				}
			}
		}
		return classifyShardError(shard.ID, err)
	}
	if len(shard.Replicas) == 0 {
		return nil
	}
	stats, err := shard.Client.Stats(ctx)
	if err != nil {
		return classifyShardError(shard.ID, err)
	}
	mutation := replication.Mutation{Sequence: stats.Generation, Term: term, Operation: "delete", DocumentID: id}
	return c.replicateWrite(ctx, shard, mutation)
}

func (c *Coordinator) SetLeadership(leadership interface {
	Term() uint64
	IsLeader() bool
	Validate(context.Context, uint64) error
	Status(context.Context) coordination.Status
}) {
	c.leadership = leadership
}

func (c *Coordinator) writeTerm(ctx context.Context) (uint64, error) {
	if c.leadership == nil {
		return 0, nil
	}
	term := c.leadership.Term()
	if !c.leadership.IsLeader() || term == 0 {
		return 0, ErrNotLeader
	}
	if err := c.leadership.Validate(ctx, term); err != nil {
		return 0, errors.Join(ErrNotLeader, err)
	}
	return term, nil
}

func (c *Coordinator) CoordinationStatus(ctx context.Context) coordination.Status {
	if c.leadership == nil {
		return coordination.Status{Mode: "standalone", State: "active", Term: 0}
	}
	return c.leadership.Status(ctx)
}

// ActivateTerm fences every configured primary and replica before the leader accepts writes.
func (c *Coordinator) ActivateTerm(ctx context.Context, term uint64) error {
	if term == 0 {
		return fmt.Errorf("cluster: fencing term must be positive")
	}
	for _, shard := range c.shards {
		if shard.ReplicationSource == nil || len(shard.Replicas) == 0 {
			return fmt.Errorf("shard %d needs primary and replica control endpoints for etcd fencing", shard.ID)
		}
		if err := shard.ReplicationSource.AdvanceFence(ctx, term); err != nil {
			return fmt.Errorf("fence shard %d primary: %w", shard.ID, err)
		}
		for _, replica := range shard.Replicas {
			if err := replica.AdvanceFence(ctx, term); err != nil {
				return fmt.Errorf("fence shard %d replica %s: %w", shard.ID, replica.Address(), err)
			}
		}
	}
	return c.RecoverReplicasAtTerm(ctx, term)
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
		replicas := make([]ReplicaStats, 0, len(shard.Replicas))
		for replicaIndex, replica := range shard.Replicas {
			replicaStats := ReplicaStats{ID: fmt.Sprintf("replica-%d", replicaIndex), Address: replica.Address()}
			status, statusErr := replica.Status(ctx)
			if statusErr != nil {
				replicaStats.Error = statusErr.Error()
				replicaStats.Lag = localStats[i].Generation
			} else {
				replicaStats.Healthy = status.Sequence == localStats[i].Generation
				replicaStats.Sequence = status.Sequence
				replicaStats.Stats = status.Stats
				if status.Sequence < localStats[i].Generation {
					replicaStats.Lag = localStats[i].Generation - status.Sequence
				} else if status.Sequence > localStats[i].Generation {
					replicaStats.Error = "replica sequence is ahead of primary"
				}
			}
			replicas = append(replicas, replicaStats)
		}
		shardStats[i] = ShardStats{ID: shard.ID, Stats: localStats[i], Replicas: replicas}
	}
	return shardStats, nil
}

// RecoverReplicas reconciles configured replicas from an authoritative primary
// snapshot before serving requests. A failed replica is reported but does not
// prevent the coordinator from starting in a visibly degraded state.
func (c *Coordinator) RecoverReplicas(ctx context.Context) error {
	return c.RecoverReplicasAtTerm(ctx, 0)
}

func (c *Coordinator) RecoverReplicasAtTerm(ctx context.Context, term uint64) error {
	var failures []error
	for _, shard := range c.shards {
		if len(shard.Replicas) == 0 {
			continue
		}
		stats, err := shard.Client.Stats(ctx)
		if err != nil {
			failures = append(failures, classifyShardError(shard.ID, err))
			continue
		}
		if err := c.syncReplicaSnapshotsAtTerm(ctx, shard, stats.Generation, term); err != nil {
			failures = append(failures, fmt.Errorf("shard %d: %w", shard.ID, err))
		}
	}
	return errors.Join(failures...)
}

func (c *Coordinator) replicateWrite(ctx context.Context, shard Shard, mutation replication.Mutation) error {
	for _, replica := range shard.Replicas {
		status, err := replica.Status(ctx)
		if err != nil {
			return errors.Join(ErrReplicaUnavailable, fmt.Errorf("shard %d replica %s status: %w", shard.ID, replica.Address(), err))
		}
		if status.Sequence > mutation.Sequence {
			return errors.Join(ErrReplicaUnavailable, fmt.Errorf("shard %d replica sequence %d is ahead of primary sequence %d", shard.ID, status.Sequence, mutation.Sequence))
		}
		if status.Sequence == mutation.Sequence {
			continue
		}
		if status.Sequence+1 == mutation.Sequence {
			err = replica.Apply(ctx, mutation)
		} else {
			var snapshot index.Snapshot
			snapshot, err = shard.ReplicationSource.Snapshot(ctx)
			if err == nil {
				err = replica.InstallSnapshotAtTerm(ctx, snapshot, mutation.Term)
			}
		}
		if err != nil {
			return errors.Join(ErrReplicaUnavailable, fmt.Errorf("shard %d replica %s: %w", shard.ID, replica.Address(), err))
		}
		status, err = replica.Status(ctx)
		if err != nil {
			return errors.Join(ErrReplicaUnavailable, fmt.Errorf("shard %d replica %s status after write: %w", shard.ID, replica.Address(), err))
		}
		if status.Sequence != mutation.Sequence {
			return errors.Join(ErrReplicaUnavailable, fmt.Errorf("shard %d replica %s reported sequence %d after write; expected %d", shard.ID, replica.Address(), status.Sequence, mutation.Sequence))
		}
	}
	return nil
}

func (c *Coordinator) syncReplicaSnapshots(ctx context.Context, shard Shard, primarySequence uint64) error {
	return c.syncReplicaSnapshotsAtTerm(ctx, shard, primarySequence, 0)
}

func (c *Coordinator) syncReplicaSnapshotsAtTerm(ctx context.Context, shard Shard, primarySequence, term uint64) error {
	snapshot, snapshotErr := shard.ReplicationSource.Snapshot(ctx)
	if snapshotErr != nil {
		return snapshotErr
	}
	if snapshot.Generation != primarySequence {
		return fmt.Errorf("primary snapshot sequence %d changed from expected %d", snapshot.Generation, primarySequence)
	}
	for _, replica := range shard.Replicas {
		status, err := replica.Status(ctx)
		if err != nil {
			return fmt.Errorf("replica %s status: %w", replica.Address(), err)
		}
		if status.Sequence == primarySequence {
			continue
		}
		if status.Sequence > primarySequence {
			return fmt.Errorf("replica %s sequence %d is ahead of primary %d", replica.Address(), status.Sequence, primarySequence)
		}
		if err := replica.InstallSnapshotAtTerm(ctx, snapshot, term); err != nil {
			return fmt.Errorf("install snapshot on replica %s: %w", replica.Address(), err)
		}
	}
	return nil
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
	if errors.Is(err, index.ErrStaleTerm) {
		return errors.Join(ErrNotLeader, fmt.Errorf("shard %d: %w", shardID, err))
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
