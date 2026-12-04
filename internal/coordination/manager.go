package coordination

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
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
