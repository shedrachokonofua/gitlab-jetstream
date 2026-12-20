package cache

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
)

func TestBoundedMapEvictionAndConcurrency(t *testing.T) {
	var lastSize atomic.Int64
	m := NewBoundedMap[int, string](3, func(n int) { lastSize.Store(int64(n)) })

	m.Set(1, "a")
	m.Set(2, "b")
	m.Set(3, "c")
	m.Set(4, "d") // evicts 1

	if _, ok := m.Get(1); ok {
		t.Fatal("expected key 1 to be evicted")
	}
	if v, ok := m.Get(4); !ok || v != "d" {
		t.Fatalf("expected key 4='d', got %q (%v)", v, ok)
	}
	if lastSize.Load() != 3 {
		t.Fatalf("expected callback size=3, got %d", lastSize.Load())
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				m.Set(base*1000+j, "val")
				_, _ = m.Get(base*1000 + j)
			}
		}(i)
	}
	wg.Wait()
	if m.Len() > 3 {
		t.Fatalf("bounded map exceeded maxSize: %d", m.Len())
	}
}

func TestStorePathResolutionAndBotActor(t *testing.T) {
	s := NewStore(100, metrics.New())
	s.Namespaces.Set(10, Namespace{ID: 10, Path: "acme", Type: "Group"})
	s.Namespaces.Set(11, Namespace{ID: 11, Path: "platform", Type: "Group", ParentID: 10})
	s.Projects.Set(14, Project{ID: 14, NamespaceID: 11, Path: "api"})

	if got := s.ResolveProjectPath(14); got != "acme/platform/api" {
		t.Errorf("ResolveProjectPath = %q, want acme/platform/api", got)
	}

	// Route override takes precedence.
	s.ApplyRoute("Project", 14, "acme/platform/api-renamed")
	if got := s.ResolveProjectPath(14); got != "acme/platform/api-renamed" {
		t.Errorf("ResolveProjectPath after route = %q", got)
	}

	s.Users.Set(7, User{ID: 7, Username: "bot", Name: "Bot", UserType: 4})
	actor := s.ResolveActor(7)
	if actor == nil || !actor.IsBot || actor.Username != "bot" {
		t.Fatalf("unexpected resolved bot actor: %+v", actor)
	}
}
