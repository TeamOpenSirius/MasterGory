package mastergory

import (
	"cmp"
	"slices"
)

// RangeTable provides O(log n) binary-search lookups (exact, closest, and inclusive range)
// over an immutable sorted slice of MasterMemory records.
type RangeTable[K cmp.Ordered, T any] struct {
	all   []T
	keyFn func(T) K
}

// NewRangeTable copies rows, sorts them in ascending order by keyFn (preserving relative
// order for equal keys), and returns a RangeTable ready for binary-search queries.
func NewRangeTable[K cmp.Ordered, T any](rows []T, keyFn func(T) K) *RangeTable[K, T] {
	sorted := make([]T, len(rows))
	copy(sorted, rows)
	slices.SortStableFunc(sorted, func(a, b T) int {
		return cmp.Compare(keyFn(a), keyFn(b))
	})
	return &RangeTable[K, T]{all: sorted, keyFn: keyFn}
}

// All returns the sorted slice of all records.
func (t *RangeTable[K, T]) All() []T {
	return t.all
}

// Len returns the number of records in the table.
func (t *RangeTable[K, T]) Len() int {
	return len(t.all)
}

// Min returns the record with the smallest key.
func (t *RangeTable[K, T]) Min() (T, bool) {
	if len(t.all) == 0 {
		var zero T
		return zero, false
	}
	return t.all[0], true
}

// Max returns the record with the largest key.
func (t *RangeTable[K, T]) Max() (T, bool) {
	if len(t.all) == 0 {
		var zero T
		return zero, false
	}
	return t.all[len(t.all)-1], true
}

// Find looks up the first record whose key equals key.
func (t *RangeTable[K, T]) Find(key K) (T, bool) {
	i, ok := slices.BinarySearchFunc(t.all, key, func(row T, target K) int {
		return cmp.Compare(t.keyFn(row), target)
	})
	if !ok {
		var zero T
		return zero, false
	}
	// Walk left in case of duplicate keys to return the first matching entry.
	for i > 0 && t.keyFn(t.all[i-1]) == key {
		i--
	}
	return t.all[i], true
}

// FindClosest returns the closest record to key, matching Cysharp MasterMemory's
// FindClosestBy* semantics:
//   - When selectLower is true: returns the greatest record with recordKey <= key.
//   - When selectLower is false: returns the smallest record with recordKey >= key.
//
// Returns (zero, false) if the table is empty or no record satisfies the bound.
func (t *RangeTable[K, T]) FindClosest(key K, selectLower bool) (T, bool) {
	var zero T
	n := len(t.all)
	if n == 0 {
		return zero, false
	}

	if selectLower {
		// Find first index with keyFn(row) > key, then step back one.
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if t.keyFn(t.all[mid]) <= key {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == 0 {
			return zero, false
		}
		return t.all[lo-1], true
	}

	// selectLower == false: find first index with keyFn(row) >= key.
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if t.keyFn(t.all[mid]) < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return zero, false
	}
	return t.all[lo], true
}

// FindRange returns a slice view of all records with min <= key <= max in ascending order.
// Returns nil if min > max or no records fall within the range.
func (t *RangeTable[K, T]) FindRange(minKey, maxKey K) []T {
	n := len(t.all)
	if n == 0 || minKey > maxKey {
		return nil
	}

	// Lower bound: first index with key >= minKey.
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if t.keyFn(t.all[mid]) < minKey {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	start := lo

	// Upper bound: first index with key > maxKey.
	lo, hi = start, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if t.keyFn(t.all[mid]) <= maxKey {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	end := lo

	if start >= end {
		return nil
	}
	return t.all[start:end]
}
