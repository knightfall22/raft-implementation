package raft

import (
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/boltdb/bolt"
)

// Storage is an interface implemented by stable storage providers.
type Storage interface {
	Set(key string, value []byte)

	Get(key string) ([]byte, bool)

	// HasData returns true iff any Sets were made on this Storage.
	HasData() bool

	// Close closes the storage.
	Close() error
}

// MapStorage is a simple in-memory implementation of Storage for testing.
type MapStorage struct {
	mu sync.Mutex
	m  map[string][]byte
}

func NewMapStorage() *MapStorage {
	m := make(map[string][]byte)
	return &MapStorage{
		m: m,
	}
}

func (ms *MapStorage) Get(key string) ([]byte, bool) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	v, found := ms.m[key]
	return v, found
}

func (ms *MapStorage) Set(key string, value []byte) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.m[key] = value
}

func (ms *MapStorage) HasData() bool {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return len(ms.m) > 0
}

func (ms *MapStorage) Close() error {
	return nil
}

// BoltStorage implements the Storage interface using bbolt.
type BoltStorage struct {
	db         *bolt.DB
	bucketName string
}

// NewBoltStorage creates a new BoltStorage instance.
// It accepts a directory path where the database file will be stored.
func NewBoltStorage(dir string, bucketName string) (*BoltStorage, error) {
	// Ensure the provided directory exists
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	dbPath := filepath.Join(dir, "storage.db")

	// Open the database file. It will be created if it doesn't exist.
	db, err := bolt.Open(dbPath, 0600, nil)
	if err != nil {
		return nil, err
	}

	// Ensure our default bucket exists
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(bucketName))
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}

	return &BoltStorage{db: db, bucketName: bucketName}, nil
}

func (s *BoltStorage) Close() error {
	return s.db.Close()
}

// Set stores a key-value pair.
func (s *BoltStorage) Set(key string, value []byte) {
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(s.bucketName))
		return b.Put([]byte(key), value)
	})

	// Since the interface signature doesn't return an error, we log it.
	if err != nil {
		log.Printf("BoltStorage.Set: failed to set key %q: %v", key, err)
	}
}

// Get retrieves a value by its key.
func (s *BoltStorage) Get(key string) ([]byte, bool) {
	var valCopy []byte
	found := false

	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(s.bucketName))
		v := b.Get([]byte(key))

		if v != nil {
			// BoltDB returns a slice pointing to memory-mapped data that is only
			// valid for the duration of this transaction.
			valCopy = make([]byte, len(v))
			copy(valCopy, v)
			found = true
		}
		return nil
	})

	if err != nil {
		log.Printf("BoltStorage.Get: transaction failed for key %q: %v", key, err)
		return nil, false
	}

	return valCopy, found
}

// HasData returns true if there is at least one key in the database.
func (s *BoltStorage) HasData() bool {
	hasData := false

	_ = s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(s.bucketName))
		c := b.Cursor()

		k, _ := c.First()
		if k != nil {
			hasData = true
		}
		return nil
	})

	return hasData
}
