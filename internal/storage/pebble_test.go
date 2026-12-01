package storage

import (
	"errors"
	"reflect"
	"testing"
)

func TestPebbleStoreBatchAndPrefixScan(t *testing.T) {
	store, err := OpenPebble(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	mutations := []Mutation{
		{Key: []byte("post/a/1"), Value: []byte("first")},
		{Key: []byte("post/a/2"), Value: []byte("second")},
		{Key: []byte("post/b/1"), Value: []byte("other")},
	}
	if err := store.Apply(mutations); err != nil {
		t.Fatalf("Apply(): %v", err)
	}
	var keys []string
	if err := store.ScanPrefix([]byte("post/a/"), func(key, _ []byte) error {
		keys = append(keys, string(key))
		return nil
	}); err != nil {
		t.Fatalf("ScanPrefix(): %v", err)
	}
	if want := []string{"post/a/1", "post/a/2"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("scanned keys = %v, want %v", keys, want)
	}
	if err := store.Apply([]Mutation{{Key: []byte("post/a/1"), Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get([]byte("post/a/1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get() error = %v, want ErrNotFound", err)
	}
}
