package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Tuhin-SnapD/shardx/internal/index"
)

const maxResponseBytes = 128 << 20

type Status struct {
	ShardID  uint32      `json:"shard_id"`
	Role     string      `json:"role"`
	Sequence uint64      `json:"sequence"`
	Stats    index.Stats `json:"stats"`
}

type Mutation struct {
	Sequence   uint64          `json:"sequence"`
	Term       uint64          `json:"term,omitempty"`
	Operation  string          `json:"operation"`
	Document   *index.Document `json:"document,omitempty"`
	DocumentID string          `json:"document_id,omitempty"`
}

// Node is a node's HTTP replication control endpoint, separate from gRPC data RPCs.
type Node struct {
	baseURL      string
	shardID      uint32
	expectedRole string
	client       *http.Client
}

func NewNode(address string, shardID uint32, expectedRole string) (*Node, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return nil, fmt.Errorf("replication: address and a valid expected role are required")
	}
	if !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
		address = "http://" + address
	}
	address = strings.TrimRight(address, "/")
	if address == "" || expectedRole != "primary" && expectedRole != "replica" {
		return nil, fmt.Errorf("replication: address and a valid expected role are required")
	}
	return &Node{baseURL: address, shardID: shardID, expectedRole: expectedRole, client: &http.Client{Timeout: 30 * time.Second}}, nil
}

func (n *Node) Address() string { return n.baseURL }

func (n *Node) Status(ctx context.Context) (Status, error) {
	status, err := n.ObservedStatus(ctx)
	if err != nil {
		return Status{}, err
	}
	if status.ShardID != n.shardID || status.Role != n.expectedRole {
		return Status{}, fmt.Errorf("replication: endpoint %q reports shard %d role %q; expected shard %d role %q", n.baseURL, status.ShardID, status.Role, n.shardID, n.expectedRole)
	}
	return status, nil
}

func (n *Node) ObservedStatus(ctx context.Context) (Status, error) {
	var status Status
	if err := n.request(ctx, http.MethodGet, "/internal/replication/status", nil, &status); err != nil {
		return Status{}, err
	}
	if status.ShardID != n.shardID {
		return Status{}, fmt.Errorf("replication: endpoint %q reports shard %d; expected shard %d", n.baseURL, status.ShardID, n.shardID)
	}
	return status, nil
}

func (n *Node) Snapshot(ctx context.Context) (index.Snapshot, error) {
	var snapshot index.Snapshot
	if n.expectedRole != "primary" {
		return snapshot, fmt.Errorf("replication: snapshot source must be a primary")
	}
	if err := n.request(ctx, http.MethodGet, "/internal/replication/snapshot", nil, &snapshot); err != nil {
		return index.Snapshot{}, err
	}
	return snapshot, nil
}

func (n *Node) InstallSnapshot(ctx context.Context, snapshot index.Snapshot) error {
	return n.InstallSnapshotAtTerm(ctx, snapshot, 0)
}

func (n *Node) InstallSnapshotAtTerm(ctx context.Context, snapshot index.Snapshot, term uint64) error {
	if n.expectedRole != "replica" {
		return fmt.Errorf("replication: snapshot target must be a replica")
	}
	var status Status
	return n.request(ctx, http.MethodPut, "/internal/replication/snapshot", struct {
		Term     uint64         `json:"term"`
		Snapshot index.Snapshot `json:"snapshot"`
	}{Term: term, Snapshot: snapshot}, &status)
}

// AdvanceFence persists an election term on the target shard process.
func (n *Node) AdvanceFence(ctx context.Context, term uint64) error {
	if term == 0 {
		return fmt.Errorf("replication: fencing term must be positive")
	}
	var status Status
	return n.request(ctx, http.MethodPut, "/internal/replication/fence", struct {
		Term uint64 `json:"term"`
	}{Term: term}, &status)
}

// SetRole changes a shard's runtime role after validating and persisting its coordinator term.
func (n *Node) SetRole(ctx context.Context, role string, term uint64) error {
	if role != "primary" && role != "replica" {
		return fmt.Errorf("replication: role must be primary or replica")
	}
	var status Status
	return n.request(ctx, http.MethodPut, "/internal/replication/role", struct {
		Role string `json:"role"`
		Term uint64 `json:"term"`
	}{Role: role, Term: term}, &status)
}

func (n *Node) Apply(ctx context.Context, mutation Mutation) error {
	if n.expectedRole != "replica" {
		return fmt.Errorf("replication: write target must be a replica")
	}
	var status Status
	return n.request(ctx, http.MethodPut, "/internal/replication/apply", mutation, &status)
}

func (n *Node) request(ctx context.Context, method, path string, body, result any) error {
	var encoded []byte
	var err error
	if body != nil {
		encoded, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("replication: encode request: %w", err)
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, n.baseURL+path, bytes.NewReader(encoded))
	if err != nil {
		return fmt.Errorf("replication: create request: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := n.client.Do(request)
	if err != nil {
		return fmt.Errorf("replication: %s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	limited := io.LimitReader(response.Body, maxResponseBytes+1)
	responseBody, err := io.ReadAll(limited)
	if err != nil {
		return fmt.Errorf("replication: read response: %w", err)
	}
	if len(responseBody) > maxResponseBytes {
		return fmt.Errorf("replication: response exceeds %d bytes", maxResponseBytes)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("replication: %s %s returned HTTP %d: %s", method, path, response.StatusCode, strings.TrimSpace(string(responseBody)))
	}
	if result != nil && len(responseBody) > 0 {
		if err := json.Unmarshal(responseBody, result); err != nil {
			return fmt.Errorf("replication: decode response: %w", err)
		}
	}
	return nil
}
