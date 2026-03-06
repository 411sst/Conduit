package hashing

import (
	"fmt"
	"math"
	"testing"
)

func TestAddAndGetNode(t *testing.T) {
	r := New(100)
	r.AddNode("node-1")
	r.AddNode("node-2")
	r.AddNode("node-3")

	if r.Size() != 3 {
		t.Fatalf("expected 3 nodes, got %d", r.Size())
	}

	// Same key always maps to the same node
	node1 := r.GetNode("subscriber-abc")
	node2 := r.GetNode("subscriber-abc")
	if node1 != node2 {
		t.Fatalf("inconsistent mapping: %s vs %s", node1, node2)
	}
}

func TestRemoveNode(t *testing.T) {
	r := New(100)
	r.AddNode("node-1")
	r.AddNode("node-2")
	r.AddNode("node-3")

	// Record which node owns "key-1" before removal
	before := r.GetNode("key-1")

	// Remove a different node — key mapping should usually stay the same
	target := ""
	for _, n := range r.GetNodes() {
		if n != before {
			target = n
			break
		}
	}
	if target != "" {
		r.RemoveNode(target)
		after := r.GetNode("key-1")
		// Key might remap only if the removed node was the owner
		if before == target && after == target {
			t.Fatal("key still maps to removed node")
		}
	}

	if r.Size() != 2 {
		t.Fatalf("expected 2 nodes after removal, got %d", r.Size())
	}
}

func TestEmptyRing(t *testing.T) {
	r := New(10)
	if node := r.GetNode("anything"); node != "" {
		t.Fatalf("expected empty string from empty ring, got %s", node)
	}
}

func TestDistribution(t *testing.T) {
	r := New(150)
	nodes := []string{"node-a", "node-b", "node-c"}
	for _, n := range nodes {
		r.AddNode(n)
	}

	counts := make(map[string]int)
	n := 10000
	for i := 0; i < n; i++ {
		node := r.GetNode(fmt.Sprintf("key-%d", i))
		counts[node]++
	}

	// With 150 virtual nodes and 3 physical nodes, each should get
	// roughly 1/3 of the keys. Allow 15% deviation.
	expected := float64(n) / float64(len(nodes))
	tolerance := expected * 0.15

	for node, count := range counts {
		if math.Abs(float64(count)-expected) > tolerance {
			t.Errorf("node %s got %d keys (expected ~%.0f ±%.0f)", node, count, expected, tolerance)
		}
	}
}

func TestMinimalRemapping(t *testing.T) {
	r := New(150)
	r.AddNode("node-1")
	r.AddNode("node-2")
	r.AddNode("node-3")

	// Record mappings before adding a node
	n := 1000
	before := make(map[string]string, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		before[key] = r.GetNode(key)
	}

	// Add a fourth node
	r.AddNode("node-4")

	// Count how many keys were remapped
	remapped := 0
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		if r.GetNode(key) != before[key] {
			remapped++
		}
	}

	// Ideal remapping is ~25% (1/4 of keys). Allow up to 40%.
	maxRemapped := int(float64(n) * 0.40)
	if remapped > maxRemapped {
		t.Errorf("too many keys remapped: %d/%d (max %d)", remapped, n, maxRemapped)
	}
}

func TestDuplicateAdd(t *testing.T) {
	r := New(10)
	r.AddNode("node-1")
	r.AddNode("node-1")
	if r.Size() != 1 {
		t.Fatalf("expected 1 node after duplicate add, got %d", r.Size())
	}
}

func TestGetKeyRange(t *testing.T) {
	r := New(150)
	r.AddNode("node-1")
	r.AddNode("node-2")

	sum := r.GetKeyRange("node-1") + r.GetKeyRange("node-2")
	if math.Abs(sum-1.0) > 0.001 {
		t.Errorf("key ranges should sum to ~1.0, got %f", sum)
	}
}
