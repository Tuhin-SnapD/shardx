package storage

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/cockroachdb/pebble/v2"
)

var ErrNotFound = errors.New("storage: key not found")

// Mutation describes one operation in an atomic storage batch.
type Mutation struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// Store is the small persistence boundary used by the indexing engine.
type Store interface {
	Get(key []byte) ([]byte, error)
	ScanPrefix(prefix []byte, visit func(key, value []byte) error) error
	Apply(mutations []Mutation) error
	Close() error
}

// PebbleStore is the durable embedded key-value implementation.
type PebbleStore struct {
	db *pebble.DB
}

func OpenPebble(directory string) (*PebbleStore, error) {
	if directory == "" {
		return nil, fmt.Errorf("storage: database directory is required")
	}
	db, err := pebble.Open(filepath.Clean(directory), &pebble.Options{})
	if err != nil {
		return nil, fmt.Errorf("storage: open Pebble database: %w", err)
	}
	return &PebbleStore{db: db}, nil
}

func (s *PebbleStore) Get(key []byte) ([]byte, error) {
	value, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("storage: read key: %w", err)
	}
	copyValue := bytes.Clone(value)
	if err := closer.Close(); err != nil {
		return nil, fmt.Errorf("storage: close value reader: %w", err)
	}
	return copyValue, nil
}

func (s *PebbleStore) ScanPrefix(prefix []byte, visit func(key, value []byte) error) error {
	upperBound := prefixUpperBound(prefix)
	iterator, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upperBound})
	if err != nil {
		return fmt.Errorf("storage: create iterator: %w", err)
	}
	defer iterator.Close()
	for valid := iterator.First(); valid; valid = iterator.Next() {
		if err := visit(bytes.Clone(iterator.Key()), bytes.Clone(iterator.Value())); err != nil {
			return err
		}
	}
	if err := iterator.Error(); err != nil {
		return fmt.Errorf("storage: scan prefix: %w", err)
	}
	return nil
}

func (s *PebbleStore) Apply(mutations []Mutation) error {
	batch := s.db.NewBatch()
	defer batch.Close()
	for _, mutation := range mutations {
		var err error
		if mutation.Delete {
			err = batch.Delete(mutation.Key, nil)
		} else {
			err = batch.Set(mutation.Key, mutation.Value, nil)
		}
		if err != nil {
			return fmt.Errorf("storage: stage batch mutation: %w", err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("storage: commit batch: %w", err)
	}
	return nil
}

func (s *PebbleStore) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("storage: close Pebble database: %w", err)
	}
	return nil
}

func prefixUpperBound(prefix []byte) []byte {
	upper := bytes.Clone(prefix)
	for i := len(upper) - 1; i >= 0; i-- {
		if upper[i] != 0xff {
			upper[i]++
			return upper[:i+1]
		}
	}
	return nil
}
