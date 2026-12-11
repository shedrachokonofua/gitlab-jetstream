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
	key K
	val V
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
	m.mu.RLock()
	elem, ok := m.items[key]
	if !ok {
		m.mu.RUnlock()
		var zero V
		return zero, false
	}
	val := elem.Value.(*lruEntry[K, V]).val
	m.mu.RUnlock()
	return val, true
}

// Set inserts or updates key with val, evicting the oldest entry when exceeding maxSize.
func (m *BoundedMap[K, V]) Set(key K, val V) {
	m.mu.Lock()
	if elem, ok := m.items[key]; ok {
		elem.Value.(*lruEntry[K, V]).val = val
		m.order.MoveToFront(elem)
		m.mu.Unlock()
		return
	}
	elem := m.order.PushFront(&lruEntry[K, V]{key: key, val: val})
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
