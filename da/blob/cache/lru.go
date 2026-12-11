package cache

import (
	"container/list"
	"sync"

	"github.com/sentioxyz/da-store/da/blob"
)

// lru is a byte-weighted least-recently-used map of immutable objects. A
// stored slice is never modified, so readers share it without copying.
type lru struct {
	mu       sync.Mutex
	maxBytes int64
	bytes    int64
	order    *list.List // front = most recently used
	items    map[blob.ID]*list.Element
}

type lruEntry struct {
	id   blob.ID
	data []byte
}

func newLRU(maxBytes int64) *lru {
	return &lru{maxBytes: maxBytes, order: list.New(), items: make(map[blob.ID]*list.Element)}
}

func (c *lru) get(id blob.ID) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.items[id]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(element)
	return element.Value.(*lruEntry).data, true
}

// add inserts data (or refreshes an existing entry) and returns how many
// entries it evicted. Data larger than the whole budget is not stored.
func (c *lru) add(id blob.ID, data []byte) (evicted int) {
	size := int64(len(data))
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.items[id]; ok {
		c.order.MoveToFront(element)
		return 0
	}
	if size > c.maxBytes {
		return 0
	}
	for c.bytes+size > c.maxBytes {
		oldest := c.order.Back()
		entry := oldest.Value.(*lruEntry)
		c.order.Remove(oldest)
		delete(c.items, entry.id)
		c.bytes -= int64(len(entry.data))
		evicted++
	}
	c.items[id] = c.order.PushFront(&lruEntry{id: id, data: data})
	c.bytes += size
	return evicted
}

func (c *lru) stats() (entries int, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.bytes
}
