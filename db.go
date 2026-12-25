package mastergory

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"sync/atomic"

	"github.com/vmihailenco/msgpack/v5"
)

// TableEntry describes a table block's byte range inside mastermemory.db.
type TableEntry struct {
	Offset int64
	Length int64
}

// DB holds the parsed header index and backing body slice of a MasterMemory database.
type DB struct {
	Tables map[string]TableEntry
	body   []byte
}

// OpenFile reads a mastermemory.db file from disk and parses its header index.
func OpenFile(path string) (*DB, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read mastermemory file %q: %w", path, err)
	}
	return Open(data)
}

// Open parses the MessagePack header map<string, [offset, length]> of a MasterMemory
// binary without decompressing any table body.
func Open(data []byte) (*DB, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(data))
	mapLen, err := dec.DecodeMapLen()
	if err != nil {
		return nil, fmt.Errorf("decode header map length: %w", err)
	}
	if mapLen < 0 {
		return nil, fmt.Errorf("invalid header map length: %d", mapLen)
	}

	tables := make(map[string]TableEntry, mapLen)
	for i := 0; i < mapLen; i++ {
		name, err := dec.DecodeString()
		if err != nil {
			return nil, fmt.Errorf("decode table name %d: %w", i, err)
		}
		arrLen, err := dec.DecodeArrayLen()
		if err != nil {
			return nil, fmt.Errorf("decode table %q entry len: %w", name, err)
		}
		if arrLen != 2 {
			return nil, fmt.Errorf("table %q entry expected 2 ints, got %d", name, arrLen)
		}
		offset, err := dec.DecodeInt64()
		if err != nil {
			return nil, fmt.Errorf("decode table %q offset: %w", name, err)
		}
		length, err := dec.DecodeInt64()
		if err != nil {
			return nil, fmt.Errorf("decode table %q length: %w", name, err)
		}
		if offset < 0 || length < 0 {
			return nil, fmt.Errorf("table %q has negative bounds: offset=%d length=%d", name, offset, length)
		}
		tables[name] = TableEntry{Offset: offset, Length: length}
	}

	headerEnd := len(data) - dec.Buffered().(*bytes.Reader).Len()
	body := data[headerEnd:]
	for name, entry := range tables {
		if entry.Offset+entry.Length > int64(len(body)) {
			return nil, fmt.Errorf("table %q bounds (%d+%d) exceed body size %d", name, entry.Offset, entry.Length, len(body))
		}
	}
	return &DB{Tables: tables, body: body}, nil
}

// HasTable reports whether the database contains a table with the given name.
func (db *DB) HasTable(name string) bool {
	_, ok := db.Tables[name]
	return ok
}

// TableNames returns all table names in sorted order.
func (db *DB) TableNames() []string {
	names := make([]string, 0, len(db.Tables))
	for name := range db.Tables {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// DecompressTable returns the uncompressed MessagePack array bytes for a single table.
func (db *DB) DecompressTable(name string) ([]byte, error) {
	entry, ok := db.Tables[name]
	if !ok {
		return nil, fmt.Errorf("table %q not found", name)
	}
	block := db.body[entry.Offset : entry.Offset+entry.Length]
	return DecompressLz4Ext(block)
}

// DecodeRows decodes a table into a slice of generic positional rows.
func (db *DB) DecodeRows(name string) ([][]any, error) {
	raw, err := db.DecompressTable(name)
	if err != nil {
		return nil, err
	}
	var rows [][]any
	if err := msgpack.Unmarshal(raw, &rows); err != nil {
		return nil, fmt.Errorf("unmarshal table %q rows: %w", name, err)
	}
	return rows, nil
}

// DecodeTable decodes a table into a strongly-typed slice.
// Struct types should normally carry `_msgpack struct{} \`msgpack:",as_array"\`` to match
// MasterMemory's [Key(n)] positional encoding.
func DecodeTable[T any](db *DB, name string) ([]T, error) {
	raw, err := db.DecompressTable(name)
	if err != nil {
		return nil, err
	}
	var rows []T
	if err := msgpack.Unmarshal(raw, &rows); err != nil {
		return nil, fmt.Errorf("unmarshal table %q into %T: %w", name, rows, err)
	}
	return rows, nil
}

// UniqueTable provides O(1) primary-key lookup over a slice of MasterMemory records.
type UniqueTable[K comparable, T any] struct {
	all   []T
	index map[K]int
}

// NewUniqueTable builds an immutable UniqueTable indexed by keyFn.
func NewUniqueTable[K comparable, T any](rows []T, keyFn func(T) K) *UniqueTable[K, T] {
	idx := make(map[K]int, len(rows))
	for i, row := range rows {
		idx[keyFn(row)] = i
	}
	return &UniqueTable[K, T]{all: rows, index: idx}
}

// Find looks up a record by its primary key.
func (t *UniqueTable[K, T]) Find(key K) (T, bool) {
	if i, ok := t.index[key]; ok {
		return t.all[i], true
	}
	var zero T
	return zero, false
}

// All returns the underlying record slice.
func (t *UniqueTable[K, T]) All() []T {
	return t.all
}

// Len returns the number of records in the table.
func (t *UniqueTable[K, T]) Len() int {
	return len(t.all)
}

// GroupTable provides O(1) non-unique secondary-key lookup over MasterMemory records.
type GroupTable[K comparable, T any] struct {
	groups map[K][]T
}

// NewGroupTable builds a GroupTable grouped by keyFn.
func NewGroupTable[K comparable, T any](rows []T, keyFn func(T) K) *GroupTable[K, T] {
	groups := make(map[K][]T)
	for _, row := range rows {
		k := keyFn(row)
		groups[k] = append(groups[k], row)
	}
	return &GroupTable[K, T]{groups: groups}
}

// Find returns all records matching the secondary key.
func (t *GroupTable[K, T]) Find(key K) []T {
	return t.groups[key]
}

// Store is a lock-free atomic container for hot-reloading compiled MasterMemory snapshots.
type Store[T any] struct {
	current atomic.Pointer[T]
}

// Load returns the currently active snapshot (or nil if none has been stored).
func (s *Store[T]) Load() *T {
	return s.current.Load()
}

// Swap atomically replaces the active snapshot and returns the previous one.
func (s *Store[T]) Swap(next *T) *T {
	return s.current.Swap(next)
}
