package cache

import (
	"container/list"
	"sync"
)

// BoundedMap is a concurrency-safe, insertion/LRU-bounded map with optional size callback.
type BoundedMap[K comparable, V any] struct {
	mu       sync.RWMutex
	maxSize  int
	items    map[K]*list.Element
	order    *list.List
	onChange func(size int)
}

type lruEntry[K comparable, V any] struct {
	key          K
	val          V
	bootstrapped bool
}

// NewBoundedMap creates a bounded map capped at maxSize entries (defaults to 100000 if <= 0).
func NewBoundedMap[K comparable, V any](maxSize int, onChange func(size int)) *BoundedMap[K, V] {
	if maxSize <= 0 {
		maxSize = 100000
	}
	return &BoundedMap[K, V]{
		maxSize:  maxSize,
		items:    make(map[K]*list.Element),
		order:    list.New(),
		onChange: onChange,
	}
}

// Get returns the value for key if present.
func (m *BoundedMap[K, V]) Get(key K) (V, bool) {
	v, ok, _ := m.GetWithOrigin(key)
	return v, ok
}

// GetWithOrigin returns the value, whether it existed, and whether it came from
// an initial PostgreSQL bootstrap snapshot rather than a live WAL mutation.
func (m *BoundedMap[K, V]) GetWithOrigin(key K) (V, bool, bool) {
	m.mu.RLock()
	elem, ok := m.items[key]
	if !ok {
		m.mu.RUnlock()
		var zero V
		return zero, false, false
	}
	entry := elem.Value.(*lruEntry[K, V])
	m.mu.RUnlock()
	return entry.val, true, entry.bootstrapped
}

// Set inserts or updates key with val as a live WAL-observed entry.
func (m *BoundedMap[K, V]) Set(key K, val V) {
	m.set(key, val, false)
}

// SetBootstrapped inserts or updates key with val tagged as originating from a
// PostgreSQL bootstrap snapshot (rather than a causally ordered WAL mutation).
func (m *BoundedMap[K, V]) SetBootstrapped(key K, val V) {
	m.set(key, val, true)
}

func (m *BoundedMap[K, V]) set(key K, val V, bootstrapped bool) {
	m.mu.Lock()
	if elem, ok := m.items[key]; ok {
		entry := elem.Value.(*lruEntry[K, V])
		entry.val = val
		entry.bootstrapped = bootstrapped
		m.order.MoveToFront(elem)
		m.mu.Unlock()
		return
	}
	elem := m.order.PushFront(&lruEntry[K, V]{key: key, val: val, bootstrapped: bootstrapped})
	m.items[key] = elem
	for m.order.Len() > m.maxSize {
		oldest := m.order.Back()
		if oldest == nil {
			break
		}
		m.order.Remove(oldest)
		delete(m.items, oldest.Value.(*lruEntry[K, V]).key)
	}
	n := len(m.items)
	cb := m.onChange
	m.mu.Unlock()
	if cb != nil {
		cb(n)
	}
}

// Delete removes key from the map and returns the prior value if present.
func (m *BoundedMap[K, V]) Delete(key K) (V, bool) {
	m.mu.Lock()
	elem, ok := m.items[key]
	if !ok {
		m.mu.Unlock()
		var zero V
		return zero, false
	}
	val := elem.Value.(*lruEntry[K, V]).val
	m.order.Remove(elem)
	delete(m.items, key)
	n := len(m.items)
	cb := m.onChange
	m.mu.Unlock()
	if cb != nil {
		cb(n)
	}
	return val, true
}

// Len returns the current number of stored entries.
func (m *BoundedMap[K, V]) Len() int {
	m.mu.RLock()
	n := len(m.items)
	m.mu.RUnlock()
	return n
}

// Clear empties the map.
func (m *BoundedMap[K, V]) Clear() {
	m.mu.Lock()
	m.items = make(map[K]*list.Element)
	m.order.Init()
	cb := m.onChange
	m.mu.Unlock()
	if cb != nil {
		cb(0)
	}
}
