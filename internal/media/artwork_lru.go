package media

import (
	"container/list"
	"sync"
)

const defaultArtworkMemLRUBytes = 64 * 1024 * 1024 // 64 MiB hot artwork RAM LRU

type artworkMemEntry struct {
	key         string
	data        []byte
	contentType string
	etag        string
	size        int64
}

// artworkMemLRU is a byte-bounded, thread-safe LRU cache holding hot artwork bytes
// (posters, backdrops, logos, stills, thumbnails) directly in RAM for sub-millisecond
// zero-syscall serving without touching mechanical disks or FUSE.
type artworkMemLRU struct {
	mu       sync.Mutex
	maxBytes int64
	curBytes int64
	ll       *list.List
	items    map[string]*list.Element
}

func newArtworkMemLRU(maxBytes int64) *artworkMemLRU {
	if maxBytes <= 0 {
		maxBytes = defaultArtworkMemLRUBytes
	}
	return &artworkMemLRU{
		maxBytes: maxBytes,
		ll:       list.New(),
		items:    make(map[string]*list.Element),
	}
}

func (c *artworkMemLRU) Get(key string) (data []byte, contentType, etag string, ok bool) {
	if c == nil || key == "" {
		return nil, "", "", false
	}
	c.mu.Lock()
	el, found := c.items[key]
	if !found {
		c.mu.Unlock()
		return nil, "", "", false
	}
	c.ll.MoveToFront(el)
	ent := el.Value.(*artworkMemEntry)
	data, contentType, etag = ent.data, ent.contentType, ent.etag
	c.mu.Unlock()
	return data, contentType, etag, true
}

func (c *artworkMemLRU) Put(key string, data []byte, contentType, etag string) {
	if c == nil || key == "" || len(data) == 0 {
		return
	}
	sz := int64(len(data))
	// Avoid letting a single huge multi-MB raw image evict hundreds of thumbnails.
	if sz > 4*1024*1024 || sz > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if el, ok := c.items[key]; ok {
		ent := el.Value.(*artworkMemEntry)
		c.curBytes -= ent.size
		ent.data = data
		ent.contentType = contentType
		ent.etag = etag
		ent.size = sz
		c.curBytes += sz
		c.ll.MoveToFront(el)
	} else {
		ent := &artworkMemEntry{
			key:         key,
			data:        data,
			contentType: contentType,
			etag:        etag,
			size:        sz,
		}
		el := c.ll.PushFront(ent)
		c.items[key] = el
		c.curBytes += sz
	}

	for c.curBytes > c.maxBytes && c.ll.Len() > 0 {
		back := c.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*artworkMemEntry)
		delete(c.items, ent.key)
		c.ll.Remove(back)
		c.curBytes -= ent.size
	}
}

func (c *artworkMemLRU) Delete(key string) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*artworkMemEntry)
		delete(c.items, key)
		c.ll.Remove(el)
		c.curBytes -= ent.size
	}
	c.mu.Unlock()
}

func (c *artworkMemLRU) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.ll.Init()
	clear(c.items)
	c.curBytes = 0
	c.mu.Unlock()
}
