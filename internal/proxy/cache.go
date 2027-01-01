package proxy

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"
)

// CacheEntry stores a deterministic non-streaming completion response and its
// token accounting metadata so cache hits still accurately report saved spend.
type CacheEntry struct {
	Body             []byte
	ContentType      string
	RoutedBackend    string
	RoutedModel      string
	PromptTokens     int64
	CompletionTokens int64
	ExpiresAt        time.Time
}

type cacheNode struct {
	key   string
	entry CacheEntry
}

// ResponseCache is a bounded, thread-safe LRU + TTL in-memory response cache.
type ResponseCache struct {
	mu         sync.Mutex
	enabled    bool
	ttl        time.Duration
	maxEntries int
	onlyZero   bool
	ll         *list.List
	items      map[string]*list.Element
	now        func() time.Time
}

// NewResponseCache initializes a bounded LRU + TTL cache.
func NewResponseCache(enabled bool, ttl time.Duration, maxEntries int, onlyZeroTemp bool) *ResponseCache {
	return NewResponseCacheWithClock(enabled, ttl, maxEntries, onlyZeroTemp, time.Now)
}

// NewResponseCacheWithClock initializes a ResponseCache with an injectable clock.
func NewResponseCacheWithClock(enabled bool, ttl time.Duration, maxEntries int, onlyZeroTemp bool, nowFn func() time.Time) *ResponseCache {
	if nowFn == nil {
		nowFn = time.Now
	}
	if maxEntries <= 0 {
		maxEntries = 1024
	}
	return &ResponseCache{
		enabled:    enabled && ttl > 0,
		ttl:        ttl,
		maxEntries: maxEntries,
		onlyZero:   onlyZeroTemp,
		ll:         list.New(),
		items:      make(map[string]*list.Element, min(maxEntries, 256)),
		now:        nowFn,
	}
}

// Enabled reports whether response caching is active.
func (c *ResponseCache) Enabled() bool {
	return c != nil && c.enabled
}

// Eligible returns true if the request is safe to serve from / store in the
// exact-match deterministic cache.
func (c *ResponseCache) Eligible(stream bool, temperature *float64) bool {
	if !c.Enabled() || stream {
		return false
	}
	if c.onlyZero {
		return temperature != nil && *temperature == 0
	}
	return true
}

// BuildKey produces a tenant-scoped SHA-256 cache key so prompts are never
// shared across tenants.
func BuildCacheKey(tenantID, requestedModel, tier string, messages json.RawMessage, temperature *float64, maxTokens *int) string {
	payload := struct {
		TenantID    string          `json:"tenant_id"`
		Model       string          `json:"model"`
		Tier        string          `json:"tier"`
		Messages    json.RawMessage `json:"messages"`
		Temperature *float64        `json:"temperature,omitempty"`
		MaxTokens   *int            `json:"max_tokens,omitempty"`
	}{
		TenantID:    tenantID,
		Model:       requestedModel,
		Tier:        tier,
		Messages:    messages,
		Temperature: temperature,
		MaxTokens:   maxTokens,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Get retrieves a non-expired entry and promotes it to MRU.
func (c *ResponseCache) Get(key string) (CacheEntry, bool) {
	if !c.Enabled() {
		return CacheEntry{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return CacheEntry{}, false
	}
	node := elem.Value.(*cacheNode)
	if !c.now().Before(node.entry.ExpiresAt) {
		c.ll.Remove(elem)
		delete(c.items, key)
		return CacheEntry{}, false
	}
	c.ll.MoveToFront(elem)
	// Return a copy of body bytes so callers cannot mutate cached memory.
	out := node.entry
	out.Body = append([]byte(nil), node.entry.Body...)
	return out, true
}

// Put stores an entry with TTL and evicts the least-recently-used entry if at capacity.
func (c *ResponseCache) Put(key string, entry CacheEntry) {
	if !c.Enabled() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	stored := entry
	stored.Body = append([]byte(nil), entry.Body...)
	stored.ExpiresAt = c.now().Add(c.ttl)

	if elem, ok := c.items[key]; ok {
		elem.Value.(*cacheNode).entry = stored
		c.ll.MoveToFront(elem)
		return
	}

	if c.ll.Len() >= c.maxEntries {
		oldest := c.ll.Back()
		if oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*cacheNode).key)
		}
	}

	elem := c.ll.PushFront(&cacheNode{key: key, entry: stored})
	c.items[key] = elem
}

// Len returns the current number of entries stored in the cache.
func (c *ResponseCache) Len() int {
	if !c.Enabled() {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
