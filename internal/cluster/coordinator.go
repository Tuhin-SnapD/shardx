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
	ErrShardUnavailable     = errors.New("cluster: one or more shards unavailable")
	ErrReplicaUnavailable   = errors.New("cluster: replica acknowledgement failed")
	ErrNotLeader            = errors.New("cluster: coordinator is not the active etcd leader")
	ErrPromotionUnavailable = errors.New("cluster: replica handoff is unavailable")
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
	ID                    uint32
	Client                ShardClient
	ReplicationSource     *replication.Node
	Replicas              []*replication.Node
	PrimaryGRPCAddress    string
	ReplicaGRPCAddress    string
	PrimaryControlAddress string
	ReplicaControlAddress string
	ReplicaClient         ShardClient
}

type ShardStats struct {
	ID              uint32         `json:"id"`
	Stats           index.Stats    `json:"stats"`
	Replicas        []ReplicaStats `json:"replicas"`
	PrimaryAddress  string         `json:"primary_address,omitempty"`
	PrimaryHealthy  bool           `json:"primary_healthy"`
	PrimaryError    string         `json:"primary_error,omitempty"`
	PromotionReady  bool           `json:"promotion_ready"`
	PromotionReason string         `json:"promotion_reason,omitempty"`
}

type ReplicaStats struct {
	ID          string      `json:"id"`
	Address     string      `json:"address"`
	GRPCAddress string      `json:"grpc_address,omitempty"`
	Role        string      `json:"role,omitempty"`
	Healthy     bool        `json:"healthy"`
	Sequence    uint64      `json:"sequence"`
	Lag         uint64      `json:"lag"`
	Stats       index.Stats `json:"stats"`
	Error       string      `json:"error,omitempty"`
}

type Coordinator struct {
	shardsMu   sync.RWMutex
	shards     []Shard
	writeLocks []sync.Mutex
	leadership interface {
		Term() uint64
		IsLeader() bool
		Validate(context.Context, uint64) error
		Status(context.Context) coordination.Status
	}
}

type assignmentControl interface {
	GetShardAssignment(context.Context, uint32) (coordination.ShardAssignment, bool, error)
	SetShardAssignment(context.Context, uint64, uint32, coordination.ShardAssignment) error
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

// PromoteReplica performs a planned, zero-lag role handoff while both shard nodes are reachable.
func (c *Coordinator) PromoteReplica(ctx context.Context, shardID uint32) error {
	term, err := c.writeTerm(ctx)
	if err != nil {
		return err
	}
	shards := c.shardSnapshot()
	if int(shardID) >= len(shards) {
		return fmt.Errorf("%w: shard %d does not exist", ErrPromotionUnavailable, shardID)
	}
	c.writeLocks[shardID].Lock()
	defer c.writeLocks[shardID].Unlock()
	shard := c.shardSnapshot()[shardID]
	if shard.ReplicaClient == nil || shard.PrimaryControlAddress == "" || shard.ReplicaControlAddress == "" || len(shard.Replicas) != 1 {
		return fmt.Errorf("%w: configure a replica gRPC address and both replication control addresses", ErrPromotionUnavailable)
	}
	if c.leadership != nil {
		if err := c.leadership.Validate(ctx, term); err != nil {
			return errors.Join(ErrNotLeader, err)
		}
	}
	primaryStats, err := shard.Client.Stats(ctx)
	if err != nil {
		return fmt.Errorf("%w: current primary is not reachable: %v", ErrPromotionUnavailable, err)
	}
	primaryStatus, err := shard.ReplicationSource.Status(ctx)
	if err != nil || primaryStatus.Sequence != primaryStats.Generation {
		return fmt.Errorf("%w: current primary control endpoint must be reachable and report the live generation", ErrPromotionUnavailable)
	}
	replicaStatus, err := shard.Replicas[0].Status(ctx)
	if err != nil {
		return fmt.Errorf("%w: replica is not reachable: %v", ErrPromotionUnavailable, err)
	}
	replicaStats, err := shard.ReplicaClient.Stats(ctx)
	if err != nil {
		return fmt.Errorf("%w: replica gRPC endpoint is not reachable: %v", ErrPromotionUnavailable, err)
	}
	if replicaStatus.Sequence != primaryStats.Generation || replicaStats.Generation != primaryStats.Generation {
		return fmt.Errorf("%w: replica sequence %d and generation %d must match primary generation %d", ErrPromotionUnavailable, replicaStatus.Sequence, replicaStats.Generation, primaryStats.Generation)
	}
	newPrimary, err := replication.NewNode(shard.ReplicaControlAddress, shard.ID, "primary")
	if err != nil {
		return err
	}
	oldPrimaryAsReplicaNode, err := replication.NewNode(shard.PrimaryControlAddress, shard.ID, "replica")
	if err != nil {
		return err
	}
	if err := shard.Replicas[0].SetRole(ctx, "primary", term); err != nil {
		return fmt.Errorf("promote replica: %w", err)
	}
	if err := shard.ReplicationSource.SetRole(ctx, "replica", term); err != nil {
		rollbackErr := newPrimary.SetRole(ctx, "replica", term)
		return errors.Join(fmt.Errorf("demote former primary: %w", err), rollbackErr)
	}
	if _, err := newPrimary.Status(ctx); err != nil {
		rollbackPrimaryErr := shard.ReplicationSource.SetRole(ctx, "primary", term)
		rollbackReplicaErr := newPrimary.SetRole(ctx, "replica", term)
		return errors.Join(fmt.Errorf("verify promoted primary: %w", err), rollbackPrimaryErr, rollbackReplicaErr)
	}
	if _, err := oldPrimaryAsReplicaNode.Status(ctx); err != nil {
		rollbackPrimaryErr := shard.ReplicationSource.SetRole(ctx, "primary", term)
		rollbackReplicaErr := newPrimary.SetRole(ctx, "replica", term)
		return errors.Join(fmt.Errorf("verify former primary: %w", err), rollbackPrimaryErr, rollbackReplicaErr)
	}
	updated := shard
	updated.Client, updated.ReplicaClient = shard.ReplicaClient, shard.Client
	updated.ReplicationSource, updated.Replicas = newPrimary, []*replication.Node{oldPrimaryAsReplicaNode}
	updated.PrimaryGRPCAddress, updated.ReplicaGRPCAddress = shard.ReplicaGRPCAddress, shard.PrimaryGRPCAddress
	updated.PrimaryControlAddress, updated.ReplicaControlAddress = shard.ReplicaControlAddress, shard.PrimaryControlAddress
	if assignments, ok := c.leadership.(assignmentControl); ok {
		assignment := coordination.ShardAssignment{
			PrimaryGRPCAddress: updated.PrimaryGRPCAddress, ReplicaGRPCAddress: updated.ReplicaGRPCAddress,
			PrimaryControlAddress: updated.PrimaryControlAddress, ReplicaControlAddress: updated.ReplicaControlAddress,
		}
		if err := assignments.SetShardAssignment(ctx, term, shardID, assignment); err != nil {
			rollbackPrimaryErr := shard.ReplicationSource.SetRole(ctx, "primary", term)
			rollbackReplicaErr := newPrimary.SetRole(ctx, "replica", term)
			return errors.Join(fmt.Errorf("persist shard assignment: %w", err), rollbackPrimaryErr, rollbackReplicaErr)
		}
	}
	c.shardsMu.Lock()
	c.shards[shardID] = updated
	c.shardsMu.Unlock()
	return nil
}

// ActivateTerm fences every configured primary and replica before the leader accepts writes.
func (c *Coordinator) ActivateTerm(ctx context.Context, term uint64) error {
	if term == 0 {
		return fmt.Errorf("cluster: fencing term must be positive")
	}
	if err := c.restoreAssignments(ctx); err != nil {
		return err
	}
	for _, shard := range c.shardSnapshot() {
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
			if err := replica.SetRole(ctx, "replica", term); err != nil {
				return fmt.Errorf("set shard %d replica role: %w", shard.ID, err)
			}
		}
		if err := shard.ReplicationSource.SetRole(ctx, "primary", term); err != nil {
			return fmt.Errorf("set shard %d primary role: %w", shard.ID, err)
		}
	}
	return c.RecoverReplicasAtTerm(ctx, term)
}

func (c *Coordinator) restoreAssignments(ctx context.Context) error {
	assignments, ok := c.leadership.(assignmentControl)
	if !ok {
		return nil
	}
	for _, shard := range c.shardSnapshot() {
		assignment, found, err := assignments.GetShardAssignment(ctx, shard.ID)
		if err != nil {
			return err
		}
		if !found || assignment.PrimaryGRPCAddress == shard.PrimaryGRPCAddress {
			continue
		}
		if assignment.PrimaryGRPCAddress != shard.ReplicaGRPCAddress || assignment.ReplicaGRPCAddress != shard.PrimaryGRPCAddress || assignment.PrimaryControlAddress != shard.ReplicaControlAddress || assignment.ReplicaControlAddress != shard.PrimaryControlAddress || shard.ReplicaClient == nil {
			return fmt.Errorf("cluster: persisted shard %d assignment does not match configured endpoints", shard.ID)
		}
		newPrimary, err := replication.NewNode(assignment.PrimaryControlAddress, shard.ID, "primary")
		if err != nil {
			return err
		}
		newReplica, err := replication.NewNode(assignment.ReplicaControlAddress, shard.ID, "replica")
		if err != nil {
			return err
		}
		updated := shard
		updated.Client, updated.ReplicaClient = shard.ReplicaClient, shard.Client
		updated.ReplicationSource, updated.Replicas = newPrimary, []*replication.Node{newReplica}
		updated.PrimaryGRPCAddress, updated.ReplicaGRPCAddress = assignment.PrimaryGRPCAddress, assignment.ReplicaGRPCAddress
		updated.PrimaryControlAddress, updated.ReplicaControlAddress = assignment.PrimaryControlAddress, assignment.ReplicaControlAddress
		c.shardsMu.Lock()
		c.shards[shard.ID] = updated
		c.shardsMu.Unlock()
	}
	return nil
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
	shards := c.shardSnapshot()
	localStats := make([]index.Stats, len(shards))
	primaryErrors := make([]error, len(shards))
	var statsGroup sync.WaitGroup
	for i, shard := range shards {
		statsGroup.Add(1)
		go func(i int, shard Shard) {
			defer statsGroup.Done()
			localStats[i], primaryErrors[i] = shard.Client.Stats(ctx)
		}(i, shard)
	}
	statsGroup.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	status := c.CoordinationStatus(ctx)
	promotionAllowed := c.leadership == nil || status.State == "leader"
	shardStats := make([]ShardStats, len(shards))
	for i, shard := range shards {
		primaryHealthy := primaryErrors[i] == nil
		primaryError := ""
		if primaryErrors[i] != nil {
			primaryError = primaryErrors[i].Error()
		}
		if primaryHealthy && shard.ReplicationSource != nil {
			if _, statusErr := shard.ReplicationSource.Status(ctx); statusErr != nil {
				primaryError = statusErr.Error()
			} else {
				primaryHealthy = true
			}
		}
		replicas := make([]ReplicaStats, 0, len(shard.Replicas))
		for replicaIndex, replica := range shard.Replicas {
			replicaStats := ReplicaStats{ID: fmt.Sprintf("replica-%d", replicaIndex), Address: replica.Address(), GRPCAddress: shard.ReplicaGRPCAddress}
			status, statusErr := replica.Status(ctx)
			if statusErr != nil {
				replicaStats.Error = statusErr.Error()
				replicaStats.Lag = localStats[i].Generation
			} else {
				replicaStats.Role = status.Role
				replicaStats.Sequence = status.Sequence
				replicaStats.Stats = status.Stats
				if !primaryHealthy {
					replicaStats.Error = "primary generation is unavailable"
				} else if status.Sequence == localStats[i].Generation {
					replicaStats.Healthy = true
				} else if status.Sequence < localStats[i].Generation {
					replicaStats.Lag = localStats[i].Generation - status.Sequence
				} else if status.Sequence > localStats[i].Generation {
					replicaStats.Error = "replica sequence is ahead of primary"
				}
			}
			replicas = append(replicas, replicaStats)
		}
		promotionReady := promotionAllowed && primaryHealthy && shard.ReplicaClient != nil && len(replicas) == 1 && replicas[0].Healthy
		reason := ""
		if shard.ReplicaClient == nil {
			reason = "Configure -replica-shard-addrs to enable planned handoff."
		} else if !promotionAllowed {
			reason = "Only the active coordinator can change a shard primary."
		} else if !primaryHealthy {
			reason = "Primary control endpoint is unavailable or its runtime role does not match."
		} else if len(replicas) != 1 || !replicas[0].Healthy {
			reason = "Replica must be reachable and fully synchronized."
		}
		shardStats[i] = ShardStats{ID: shard.ID, Stats: localStats[i], Replicas: replicas, PrimaryAddress: shard.PrimaryGRPCAddress, PrimaryHealthy: primaryHealthy, PrimaryError: primaryError, PromotionReady: promotionReady, PromotionReason: reason}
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
	for _, shard := range c.shardSnapshot() {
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
	shards := c.shardSnapshot()
	for attempt := 0; attempt < searchAttempts; attempt++ {
		localStats, err := fanOut(ctx, shards, func(ctx context.Context, shard Shard) (index.SearchCorpusStats, error) {
			stats, err := shard.Client.SearchStats(ctx, query)
			return stats, classifyShardError(shard.ID, err)
		})
		if err != nil {
			return nil, err
		}
		globalStats := aggregateSearchStats(localStats)
		shardResults, err := fanOut(ctx, shards, func(ctx context.Context, shard Shard) ([]index.SearchHit, error) {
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
	errorsByShard := make([]error, 0)
	closed := make(map[ShardClient]struct{})
	for _, shard := range c.shardSnapshot() {
		for _, client := range []ShardClient{shard.Client, shard.ReplicaClient} {
			if client == nil {
				continue
			}
			if _, ok := closed[client]; ok {
				continue
			}
			closed[client] = struct{}{}
			if err := client.Close(); err != nil {
				errorsByShard = append(errorsByShard, fmt.Errorf("close shard %d client: %w", shard.ID, err))
			}
		}
	}
	return errors.Join(errorsByShard...)
}

func (c *Coordinator) route(id string) (Shard, error) {
	shards := c.shardSnapshot()
	shardID, err := RouteDocumentID(id, len(shards))
	if err != nil {
		return Shard{}, err
	}
	return shards[shardID], nil
}

func (c *Coordinator) shardSnapshot() []Shard {
	c.shardsMu.RLock()
	defer c.shardsMu.RUnlock()
	return append([]Shard(nil), c.shards...)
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
