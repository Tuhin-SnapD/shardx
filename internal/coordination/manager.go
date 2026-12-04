package coordination

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

type Member struct {
	ID      string `json:"id"`
	Address string `json:"address,omitempty"`
}

type ShardAssignment struct {
	PrimaryGRPCAddress    string `json:"primary_grpc_address"`
	ReplicaGRPCAddress    string `json:"replica_grpc_address"`
	PrimaryControlAddress string `json:"primary_control_address"`
	ReplicaControlAddress string `json:"replica_control_address"`
}

type Status struct {
	Mode     string   `json:"mode"`
	NodeID   string   `json:"node_id,omitempty"`
	State    string   `json:"state"`
	LeaderID string   `json:"leader_id,omitempty"`
	Term     uint64   `json:"term"`
	LeaseTTL int64    `json:"lease_ttl_seconds,omitempty"`
	Members  []Member `json:"members,omitempty"`
}

type Manager struct {
	client   *clientv3.Client
	nodeID   string
	address  string
	prefix   string
	ttl      int
	activate func(context.Context, uint64) error
	mu       sync.RWMutex
	status   Status
	term     uint64
	leader   bool
	session  *concurrency.Session
	election *concurrency.Election
}

func New(endpoints []string, nodeID, address, prefix string, ttl int, activate func(context.Context, uint64) error) (*Manager, error) {
	if len(endpoints) == 0 || strings.TrimSpace(nodeID) == "" || activate == nil {
		return nil, fmt.Errorf("coordination: endpoints, node ID, and term activation callback are required")
	}
	if ttl < 5 {
		return nil, fmt.Errorf("coordination: lease TTL must be at least five seconds")
	}
	prefix = "/" + strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "/" {
		prefix = "/shardx"
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second, Context: context.Background()})
	if err != nil {
		return nil, fmt.Errorf("coordination: create etcd client: %w", err)
	}
	return &Manager{client: client, nodeID: nodeID, address: address, prefix: prefix, ttl: ttl, activate: activate, status: Status{Mode: "etcd", NodeID: nodeID, State: "joining"}}, nil
}

func (m *Manager) Start(ctx context.Context) {
	go m.run(ctx)
}

func (m *Manager) Close() error { return m.client.Close() }

func (m *Manager) IsLeader() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.leader && sessionAlive(m.session)
}

func (m *Manager) Term() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.leader || !sessionAlive(m.session) {
		return 0
	}
	return m.term
}

func (m *Manager) Validate(ctx context.Context, term uint64) error {
	m.mu.RLock()
	isLeader, activeTerm, session := m.leader, m.term, m.session
	m.mu.RUnlock()
	if !isLeader || term == 0 || term != activeTerm || !sessionAlive(session) {
		return fmt.Errorf("coordination: this coordinator does not hold an active leader lease")
	}
	response, err := m.client.Get(ctx, path.Join(m.prefix, "elections", "coordinator"), clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend), clientv3.WithLimit(1))
	if err != nil {
		return fmt.Errorf("coordination: validate leader lease: %w", err)
	}
	if len(response.Kvs) != 1 || uint64(response.Kvs[0].CreateRevision) != term || response.Kvs[0].Lease != int64(session.Lease()) {
		return fmt.Errorf("coordination: coordinator leader lease changed")
	}
	return nil
}

func (m *Manager) Status(ctx context.Context) Status {
	m.mu.RLock()
	status := m.status
	if m.leader && sessionAlive(m.session) {
		status.State = "leader"
		status.Term = m.term
		status.LeaseTTL = int64(m.ttl)
	} else if status.State == "leader" {
		status.State = "campaigning"
		status.Term = 0
		status.LeaseTTL = 0
	}
	m.mu.RUnlock()

	queryCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if response, err := m.client.Get(queryCtx, path.Join(m.prefix, "members", "coordinators"), clientv3.WithPrefix()); err == nil {
		status.Members = make([]Member, 0, len(response.Kvs))
		for _, kv := range response.Kvs {
			var member Member
			if json.Unmarshal(kv.Value, &member) == nil {
				status.Members = append(status.Members, member)
			}
		}
	}
	if response, err := m.client.Get(queryCtx, path.Join(m.prefix, "elections", "coordinator"), clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend), clientv3.WithLimit(1)); err == nil && len(response.Kvs) > 0 {
		status.LeaderID = string(response.Kvs[0].Value)
	}
	return status
}

func (m *Manager) GetShardAssignment(ctx context.Context, shardID uint32) (ShardAssignment, bool, error) {
	key := path.Join(m.prefix, "assignments", "shards", strconv.FormatUint(uint64(shardID), 10))
	response, err := m.client.Get(ctx, key)
	if err != nil {
		return ShardAssignment{}, false, fmt.Errorf("coordination: read shard %d assignment: %w", shardID, err)
	}
	if len(response.Kvs) == 0 {
		return ShardAssignment{}, false, nil
	}
	var assignment ShardAssignment
	if err := json.Unmarshal(response.Kvs[0].Value, &assignment); err != nil {
		return ShardAssignment{}, false, fmt.Errorf("coordination: decode shard %d assignment: %w", shardID, err)
	}
	return assignment, true, nil
}

func (m *Manager) SetShardAssignment(ctx context.Context, term uint64, shardID uint32, assignment ShardAssignment) error {
	if err := m.Validate(ctx, term); err != nil {
		return err
	}
	m.mu.RLock()
	election := m.election
	session := m.session
	m.mu.RUnlock()
	if election == nil || session == nil {
		return fmt.Errorf("coordination: no active election session")
	}
	leader, err := election.Leader(ctx)
	if err != nil {
		return fmt.Errorf("coordination: read elected shard assignment writer: %w", err)
	}
	if len(leader.Kvs) != 1 {
		return fmt.Errorf("coordination: no elected assignment writer")
	}
	leaderKey := string(leader.Kvs[0].Key)
	encoded, err := json.Marshal(assignment)
	if err != nil {
		return fmt.Errorf("coordination: encode shard assignment: %w", err)
	}
	key := path.Join(m.prefix, "assignments", "shards", strconv.FormatUint(uint64(shardID), 10))
	result, err := m.client.Txn(ctx).If(
		clientv3.Compare(clientv3.CreateRevision(leaderKey), "=", int64(term)),
		clientv3.Compare(clientv3.LeaseValue(leaderKey), "=", int64(session.Lease())),
	).Then(clientv3.OpPut(key, string(encoded))).Commit()
	if err != nil {
		return fmt.Errorf("coordination: store shard %d assignment: %w", shardID, err)
	}
	if !result.Succeeded {
		return fmt.Errorf("coordination: leader lease changed before storing shard %d assignment", shardID)
	}
	return nil
}

func sessionAlive(session *concurrency.Session) bool {
	if session == nil {
		return false
	}
	select {
	case <-session.Done():
		return false
	default:
		return true
	}
}

func (m *Manager) run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := m.campaign(ctx); err != nil && ctx.Err() == nil {
			m.setState("disconnected", 0, false, nil)
			time.Sleep(time.Second)
		}
	}
	m.setState("stopped", 0, false, nil)
}

func (m *Manager) campaign(ctx context.Context) error {
	session, err := concurrency.NewSession(m.client, concurrency.WithTTL(m.ttl), concurrency.WithContext(ctx))
	if err != nil {
		return err
	}
	election := concurrency.NewElection(session, path.Join(m.prefix, "elections", "coordinator"))
	m.mu.Lock()
	m.election = election
	m.mu.Unlock()
	member, _ := json.Marshal(Member{ID: m.nodeID, Address: m.address})
	memberKey := path.Join(m.prefix, "members", "coordinators", m.nodeID)
	if _, err := m.client.Put(ctx, memberKey, string(member), clientv3.WithLease(session.Lease())); err != nil {
		_ = session.Close()
		return err
	}
	m.setState("campaigning", 0, false, session)
	if err := election.Campaign(ctx, m.nodeID); err != nil {
		_ = session.Close()
		return err
	}
	term := uint64(election.Rev())
	m.setState("fencing", term, false, session)
	if err := m.activate(ctx, term); err != nil {
		resign(election)
		_ = session.Close()
		return fmt.Errorf("coordination: advance fencing term %d: %w", term, err)
	}
	m.setState("leader", term, true, session)
	select {
	case <-ctx.Done():
		resign(election)
		_ = session.Close()
		return ctx.Err()
	case <-session.Done():
		m.setState("campaigning", 0, false, nil)
		return nil
	}
}

func (m *Manager) setState(state string, term uint64, leader bool, session *concurrency.Session) {
	m.mu.Lock()
	m.status = Status{Mode: "etcd", NodeID: m.nodeID, State: state, Term: term, LeaseTTL: 0}
	m.term, m.leader, m.session = term, leader, session
	if leader {
		m.status.LeaseTTL = int64(m.ttl)
	}
	m.mu.Unlock()
}

func resign(election *concurrency.Election) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = election.Resign(ctx)
}

func ParseEndpoints(value string) []string {
	var endpoints []string
	for _, endpoint := range strings.Split(value, ",") {
		if endpoint = strings.TrimSpace(endpoint); endpoint != "" {
			endpoints = append(endpoints, endpoint)
		}
	}
	return endpoints
}

func ParseTerm(value string) (uint64, error) { return strconv.ParseUint(value, 10, 64) }
