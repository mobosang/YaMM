package omcache

import (
	"container/list"
	"context"
	"sync"
	"time"
)

// An API key authenticates a client, not arbitrary content. Only a prior
// lookup or a checked manifest can authorize the following transfer.
type principalKey struct{}

func principal(ctx context.Context) clientInfo {
	return ctx.Value(principalKey{}).(clientInfo)
}

type grantKey struct{ client, operation, digest string }

type grant struct {
	key      grantKey
	expires  time.Time
	fp       Fingerprint
	role     string
	identity Identity
}

// One bounded, expiring window for this single-process service. Eviction or
// restart fails closed. The client can recheck the fingerprint after a 412.
type grantWindow struct {
	mu      sync.Mutex
	order   list.List
	entries map[grantKey]*list.Element
}

func (s *Store) allow(client, operation, digest string, item grant) {
	g := &s.grants
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.entries == nil {
		g.entries = make(map[grantKey]*list.Element)
	}
	item.key = grantKey{client, operation, digest}
	item.expires = s.now().Add(10 * time.Minute)
	if operation == publishOp {
		item.expires = s.now().Add(24 * time.Hour)
	}
	if old := g.entries[item.key]; old != nil {
		g.order.Remove(old)
	}
	g.entries[item.key] = g.order.PushBack(item)
	if g.order.Len() > 32768 {
		head := g.order.Front()
		delete(g.entries, head.Value.(grant).key)
		g.order.Remove(head)
	}
}

func (s *Store) permitted(ctx context.Context, op, digest string) (grant, bool) {
	g := &s.grants
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.entries[grantKey{principal(ctx).keyID, op, digest}]
	if e == nil {
		return grant{}, false
	}
	item := e.Value.(grant)
	return item, s.now().Before(item.expires)
}
