package nodecontrol

import (
	"fmt"
	"sync/atomic"
)

// Role is the runtime role shared by a shard's gRPC and replication APIs.
type Role struct{ value atomic.Value }

func NewRole(initial string) (*Role, error) {
	role := &Role{}
	if err := role.Set(initial); err != nil {
		return nil, err
	}
	return role, nil
}

func (r *Role) Get() string { return r.value.Load().(string) }

func (r *Role) Set(role string) error {
	if role != "primary" && role != "replica" {
		return fmt.Errorf("node role must be primary or replica")
	}
	r.value.Store(role)
	return nil
}
