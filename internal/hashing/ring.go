package hashing

import (
	"fmt"
	"hash/crc32"
	"sort"
	"sync"
)

const defaultVNodes = 150

// Ring implements a consistent hash ring with virtual nodes.
// When a physical node is added, it is placed at multiple points around
// the ring (virtual nodes) so that key distribution is uniform and node
// additions/removals only remap the affected key range.
type Ring struct {
	mu       sync.RWMutex
	vnodes   int
	nodes    map[string]bool   // physical node set
	ring     []uint32          // sorted hash values
	hashMap  map[uint32]string // hash → physical node
}

// New creates a consistent hash ring.
// vnodes controls how many virtual nodes each physical node gets.
// Higher values give smoother distribution. 0 uses the default (150).
func New(vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = defaultVNodes
	}
	return &Ring{
		vnodes:  vnodes,
		nodes:   make(map[string]bool),
		hashMap: make(map[uint32]string),
	}
}

// AddNode places a physical node on the ring with virtual node replicas.
func (r *Ring) AddNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.nodes[node] {
		return
	}
	r.nodes[node] = true

	for i := 0; i < r.vnodes; i++ {
		h := hash(fmt.Sprintf("%s#%d", node, i))
		r.ring = append(r.ring, h)
		r.hashMap[h] = node
	}
	sort.Slice(r.ring, func(i, j int) bool { return r.ring[i] < r.ring[j] })
}

// RemoveNode removes a physical node and all its virtual nodes from the ring.
func (r *Ring) RemoveNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.nodes[node] {
		return
	}
	delete(r.nodes, node)

	newRing := make([]uint32, 0, len(r.ring))
	for _, h := range r.ring {
		if r.hashMap[h] == node {
			delete(r.hashMap, h)
		} else {
			newRing = append(newRing, h)
		}
	}
	r.ring = newRing
}

// GetNode returns the physical node responsible for the given key.
// Uses binary search to find the first virtual node clockwise from the
// key's hash position.
func (r *Ring) GetNode(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return ""
	}

	h := hash(key)
	idx := sort.Search(len(r.ring), func(i int) bool { return r.ring[i] >= h })
	if idx >= len(r.ring) {
		idx = 0 // wrap around
	}
	return r.hashMap[r.ring[idx]]
}

// GetNodes returns all physical nodes on the ring.
func (r *Ring) GetNodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]string, 0, len(r.nodes))
	for n := range r.nodes {
		out = append(out, n)
	}
	return out
}

// Size returns the number of physical nodes.
func (r *Ring) Size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// GetNodeForSubscriber returns which node a subscriber should connect to.
func (r *Ring) GetNodeForSubscriber(subscriberID string) string {
	return r.GetNode(subscriberID)
}

// GetKeyRange returns the hash range owned by a node as a fraction of the
// total ring space. This is approximate and used for visualization.
func (r *Ring) GetKeyRange(node string) float64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return 0
	}

	count := 0
	for _, h := range r.ring {
		if r.hashMap[h] == node {
			count++
		}
	}
	return float64(count) / float64(len(r.ring))
}

func hash(key string) uint32 {
	return crc32.ChecksumIEEE([]byte(key))
}
