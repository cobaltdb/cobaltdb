package catalog

import (
	"container/heap"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"sort"
	"sync"
)

// HNSWIndex represents a Hierarchical Navigable Small World index for vector similarity search
type HNSWIndex struct {
	Name       string  `json:"name"`
	TableName  string  `json:"table_name"`
	ColumnName string  `json:"column_name"`
	Dimensions int     `json:"dimensions"`
	M          int     `json:"m"`     // Maximum number of connections per element per layer
	Mmax       int     `json:"mmax"`  // Maximum number of connections for the base layer
	Mmax0      int     `json:"mmax0"` // Maximum number of connections for layer 0
	Ef         int     `json:"ef"`    // Size of dynamic candidate list
	Ml         float64 `json:"ml"`    // Level generation factor

	Nodes         map[string]*HNSWNode `json:"nodes"`           // key -> node (key is the primary key value as string)
	EntryPoint    *HNSWNode            `json:"-"`               // Runtime pointer, reconstructed from EntryPointKey
	EntryPointKey string               `json:"entry_point_key"` // Serialized key for EntryPoint
	MaxLevel      int                  `json:"max_level"`
	mu            sync.RWMutex         `json:"-"`
}

// HNSWNode represents a node in the HNSW graph
type HNSWNode struct {
	Key       string     `json:"key"`
	Vector    []float64  `json:"vector"`
	Level     int        `json:"level"`
	Neighbors [][]string `json:"neighbors"` // Neighbors at each level
}

// NewHNSWIndex creates a new HNSW index
func NewHNSWIndex(name, tableName, columnName string, dimensions int) *HNSWIndex {
	m := 16 // Default M
	return &HNSWIndex{
		Name:       name,
		TableName:  tableName,
		ColumnName: columnName,
		Dimensions: dimensions,
		M:          m,
		Mmax:       m,
		Mmax0:      m * 2,
		Ef:         200,
		Ml:         1.0 / math.Log(float64(m)),
		Nodes:      make(map[string]*HNSWNode),
		MaxLevel:   -1,
	}
}

// Insert adds a vector to the index
func (h *HNSWIndex) Insert(key string, vector []float64) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.insertLocked(key, vector)
}

func (h *HNSWIndex) insertLocked(key string, vector []float64) error {
	// Validate dimensions
	if len(vector) != h.Dimensions {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", h.Dimensions, len(vector))
	}

	if _, exists := h.Nodes[key]; exists {
		if err := h.deleteLocked(key); err != nil {
			return fmt.Errorf("failed to replace existing vector %q: %w", key, err)
		}
	}

	// Generate random level for the new node
	level := h.randomLevel()

	// Create the node
	node := &HNSWNode{
		Key:       key,
		Vector:    make([]float64, len(vector)),
		Level:     level,
		Neighbors: make([][]string, level+1),
	}
	copy(node.Vector, vector)

	// Initialize neighbor lists
	for i := 0; i <= level; i++ {
		node.Neighbors[i] = make([]string, 0, h.M)
	}

	// Register the node in h.Nodes BEFORE wiring its neighbors. The bidirectional
	// back-link below appends this node's key to each chosen neighbor's list and
	// may trigger pruning (selectNeighborsByKey), which looks every key up in
	// h.Nodes. If this node is not registered yet, the just-added back-link is
	// silently dropped during pruning — which left the graph connected in only
	// one direction (downward), so searches could not reach a query's true
	// neighborhood and KNN recall collapsed. The node is unreachable via graph
	// edges until its links are added, so registering it early does not affect
	// its own neighbor search.
	h.Nodes[key] = node

	// First node becomes entry point
	if h.EntryPoint == nil {
		h.EntryPoint = node
		h.EntryPointKey = key
		h.MaxLevel = level
		return nil
	}

	// Search for neighbors at each level
	entryPoint := h.EntryPoint
	currDist := l2Distance(vector, entryPoint.Vector)

	// Search from top level down to level+1
	for i := h.MaxLevel; i > level; i-- {
		changed := true
		for changed {
			changed = false
			for _, neighborKey := range neighborsAtLevel(entryPoint, i) {
				if neighbor, ok := h.Nodes[neighborKey]; ok {
					d := l2Distance(vector, neighbor.Vector)
					if d < currDist {
						currDist = d
						entryPoint = neighbor
						changed = true
					}
				}
			}
		}
	}

	// Search at each level from min(level, MaxLevel) down to 0
	for i := min(level, h.MaxLevel); i >= 0; i-- {
		candidates := h.searchLayer(vector, entryPoint, h.Ef, i)
		neighbors := h.selectNeighbors(vector, candidates, h.M)

		// Add bidirectional connections
		node.Neighbors[i] = neighbors
		for _, neighborKey := range neighbors {
			if neighbor, ok := h.Nodes[neighborKey]; ok {
				if i >= len(neighbor.Neighbors) {
					continue
				}
				neighbor.Neighbors[i] = append(neighbor.Neighbors[i], key)
				// Shrink connections if needed
				if len(neighbor.Neighbors[i]) > h.Mmax {
					neighbor.Neighbors[i] = h.selectNeighborsByKey(neighbor.Vector, neighbor.Neighbors[i], h.Mmax)
				}
			}
		}

		// Update entry point for next level
		if len(candidates) > 0 {
			entryPoint = h.Nodes[candidates[0].Key]
		}
	}

	// (node was already registered in h.Nodes before neighbor wiring above)

	// Update entry point if new node has higher level
	if level > h.MaxLevel {
		h.EntryPoint = node
		h.EntryPointKey = key
		h.MaxLevel = level
	}

	return nil
}

// Delete removes a vector from the index
func (h *HNSWIndex) Delete(key string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.deleteLocked(key)
}

func (h *HNSWIndex) deleteLocked(key string) error {
	node, exists := h.Nodes[key]
	if !exists {
		return nil // Already deleted
	}

	// Remove connections from neighbors
	for level := 0; level <= node.Level; level++ {
		for _, neighborKey := range neighborsAtLevel(node, level) {
			if neighbor, ok := h.Nodes[neighborKey]; ok {
				if level >= len(neighbor.Neighbors) {
					continue
				}
				// Remove key from neighbor's neighbor list
				neighbor.Neighbors[level] = removeString(neighbor.Neighbors[level], key)
			}
		}
	}

	// If this was the entry point, find a new one
	if h.EntryPoint == node {
		// Find node with highest level
		var maxLevelNode *HNSWNode
		maxLevel := -1
		for _, n := range h.Nodes {
			if n != node && n.Level > maxLevel {
				maxLevel = n.Level
				maxLevelNode = n
			}
		}
		h.EntryPoint = maxLevelNode
		if maxLevelNode != nil {
			h.EntryPointKey = maxLevelNode.Key
		} else {
			h.EntryPointKey = ""
		}
		h.MaxLevel = maxLevel
	}

	delete(h.Nodes, key)
	return nil
}

// Update updates a vector in the index
func (h *HNSWIndex) Update(key string, vector []float64) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if len(vector) != h.Dimensions {
		return fmt.Errorf("vector dimension mismatch: expected %d, got %d", h.Dimensions, len(vector))
	}

	if err := h.deleteLocked(key); err != nil {
		return err
	}
	return h.insertLocked(key, vector)
}

// RebuildEntryPoint reconstructs the runtime EntryPoint pointer from EntryPointKey after deserialization.
func (h *HNSWIndex) RebuildEntryPoint() {
	if h.EntryPointKey == "" {
		h.EntryPoint = nil
		return
	}
	if node, ok := h.Nodes[h.EntryPointKey]; ok {
		h.EntryPoint = node
	} else {
		h.EntryPoint = nil
	}
}

// SearchKNN finds the k nearest neighbors to the query vector
func (h *HNSWIndex) SearchKNN(query []float64, k int) ([]string, []float64, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	// A negative k would slice candidates[:k] below zero and panic; callers
	// passing k straight through the public API must get an error instead.
	if k < 0 {
		return nil, nil, fmt.Errorf("k must be non-negative, got %d", k)
	}

	if len(query) != h.Dimensions {
		return nil, nil, fmt.Errorf("query dimension mismatch: expected %d, got %d", h.Dimensions, len(query))
	}

	if h.EntryPoint == nil || len(h.Nodes) == 0 {
		return []string{}, []float64{}, nil
	}

	// Search from top level down to level 1
	entryPoint := h.EntryPoint
	currDist := l2Distance(query, entryPoint.Vector)

	for i := h.MaxLevel; i > 0; i-- {
		changed := true
		for changed {
			changed = false
			for _, neighborKey := range neighborsAtLevel(entryPoint, i) {
				if neighbor, ok := h.Nodes[neighborKey]; ok {
					d := l2Distance(query, neighbor.Vector)
					if d < currDist {
						currDist = d
						entryPoint = neighbor
						changed = true
					}
				}
			}
		}
	}

	// Search at level 0 with ef = max(k, h.Ef)
	ef := max(k, h.Ef)
	candidates := h.searchLayer(query, entryPoint, ef, 0)

	// Return top k
	if len(candidates) > k {
		candidates = candidates[:k]
	}

	keys := make([]string, len(candidates))
	dists := make([]float64, len(candidates))
	for i, c := range candidates {
		keys[i] = c.Key
		dists[i] = c.Distance
	}

	return keys, dists, nil
}

// SearchRange finds all vectors within a distance radius from the query vector
func (h *HNSWIndex) SearchRange(query []float64, radius float64) ([]string, []float64, error) {
	return h.SearchRangeWithEf(query, radius, 0)
}

// SearchRangeWithEf is SearchRange with extra exploration headroom on the
// level-0 frontier (ef + extraEf). Callers whose result is filtered
// afterwards — the §1.16 option-B pending overlay can drop tombstoned or
// superseded keys — pass the expected filter count (pendingVectorFilter
// Count) so filtering cannot shrink the reachable pool below what the
// plain ef frontier would find.
func (h *HNSWIndex) SearchRangeWithEf(query []float64, radius float64, extraEf int) ([]string, []float64, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(query) != h.Dimensions {
		return nil, nil, fmt.Errorf("query dimension mismatch: expected %d, got %d", h.Dimensions, len(query))
	}

	if h.EntryPoint == nil || len(h.Nodes) == 0 {
		return []string{}, []float64{}, nil
	}

	// Search from top level down to level 1
	entryPoint := h.EntryPoint
	currDist := l2Distance(query, entryPoint.Vector)

	for i := h.MaxLevel; i > 0; i-- {
		changed := true
		for changed {
			changed = false
			for _, neighborKey := range neighborsAtLevel(entryPoint, i) {
				if neighbor, ok := h.Nodes[neighborKey]; ok {
					d := l2Distance(query, neighbor.Vector)
					if d < currDist {
						currDist = d
						entryPoint = neighbor
						changed = true
					}
				}
			}
		}
	}

	// Search at level 0 with the caller's headroom (§1.16 option B: the
	// pending overlay filters keys afterwards; extraEf compensates).
	ef := h.Ef
	extraEf = max(extraEf, 0)
	if ef > 0 && extraEf > math.MaxInt-ef {
		ef = math.MaxInt
	} else {
		ef += extraEf
	}
	candidates := h.searchLayer(query, entryPoint, ef, 0)

	// Filter by radius
	var results []candidate
	for _, c := range candidates {
		if c.Distance <= radius {
			results = append(results, c)
		}
	}

	keys := make([]string, len(results))
	dists := make([]float64, len(results))
	for i, c := range results {
		keys[i] = c.Key
		dists[i] = c.Distance
	}

	return keys, dists, nil
}

// candidate represents a candidate node in the search
type candidate struct {
	Key      string
	Distance float64
}

// candidateHeap is a min-heap for candidates (closest at the root). Used for
// the HNSW "candidates to explore" set, so the nearest unexplored node is
// popped first.
type candidateHeap []candidate

func (h candidateHeap) Len() int            { return len(h) }
func (h candidateHeap) Less(i, j int) bool  { return h[i].Distance < h[j].Distance }
func (h candidateHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *candidateHeap) Push(x interface{}) { *h = append(*h, x.(candidate)) }
func (h *candidateHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

// maxCandidateHeap is a max-heap for candidates (farthest at the root). Used for
// the HNSW result/W set so the farthest member can be peeked at index 0 and
// evicted in O(log n) once the set exceeds ef. Using a min-heap here (the prior
// bug) made eviction drop the NEAREST neighbor and reversed the result order,
// so KNN returned the farthest neighbors instead of the nearest.
type maxCandidateHeap []candidate

func (h maxCandidateHeap) Len() int            { return len(h) }
func (h maxCandidateHeap) Less(i, j int) bool  { return h[i].Distance > h[j].Distance }
func (h maxCandidateHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *maxCandidateHeap) Push(x interface{}) { *h = append(*h, x.(candidate)) }
func (h *maxCandidateHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

// searchLayer searches a single layer for nearest neighbors
func (h *HNSWIndex) searchLayer(query []float64, entryPoint *HNSWNode, ef, level int) []candidate {
	visited := make(map[string]bool)
	candidates := &candidateHeap{}
	heap.Init(candidates)
	result := &maxCandidateHeap{} // max-heap: farthest neighbor at the root
	heap.Init(result)

	if ef < 1 {
		// ef < 1 makes the search degenerate (the result set would be popped
		// to empty, leaving subsequent index reads panicking). Clamp.
		ef = 1
	}

	entryDist := l2Distance(query, entryPoint.Vector)
	visited[entryPoint.Key] = true
	heap.Push(candidates, candidate{Key: entryPoint.Key, Distance: entryDist})
	heap.Push(result, candidate{Key: entryPoint.Key, Distance: entryDist})

	for candidates.Len() > 0 {
		curr := heap.Pop(candidates).(candidate)
		if result.Len() == 0 {
			break
		}
		worstResult := (*result)[0] // max-heap root = farthest in the result set

		if curr.Distance > worstResult.Distance {
			break
		}

		if currNode, ok := h.Nodes[curr.Key]; ok {
			if level < len(currNode.Neighbors) {
				for _, neighborKey := range currNode.Neighbors[level] {
					if visited[neighborKey] {
						continue
					}
					visited[neighborKey] = true

					if neighbor, ok := h.Nodes[neighborKey]; ok {
						d := l2Distance(query, neighbor.Vector)
						resultLen := result.Len()
						worstDist := math.Inf(1)
						if resultLen > 0 {
							worstDist = (*result)[0].Distance // max-heap root = farthest
						}

						if resultLen < ef || d < worstDist {
							heap.Push(candidates, candidate{Key: neighborKey, Distance: d})
							heap.Push(result, candidate{Key: neighborKey, Distance: d})
							if result.Len() > ef {
								heap.Pop(result) // evict the farthest
							}
						}
					}
				}
			}
		}
	}

	// Convert heap to sorted slice
	sorted := make([]candidate, result.Len())
	for i := result.Len() - 1; i >= 0; i-- {
		sorted[i] = heap.Pop(result).(candidate)
	}

	return sorted
}

func neighborsAtLevel(node *HNSWNode, level int) []string {
	if node == nil || level < 0 || level >= len(node.Neighbors) {
		return nil
	}
	return node.Neighbors[level]
}

// selectNeighbors selects the M closest neighbors from candidates
func (h *HNSWIndex) selectNeighbors(query []float64, candidates []candidate, m int) []string {
	if len(candidates) <= m {
		result := make([]string, len(candidates))
		for i, c := range candidates {
			result[i] = c.Key
		}
		return result
	}

	result := make([]string, m)
	for i := 0; i < m; i++ {
		result[i] = candidates[i].Key
	}
	return result
}

// selectNeighborsByKey selects M neighbors closest to source from a list of keys.
func (h *HNSWIndex) selectNeighborsByKey(source []float64, keys []string, m int) []string {
	if len(keys) <= m {
		return keys
	}

	type neighborDist struct {
		Key      string
		Distance float64
	}

	dists := make([]neighborDist, 0, len(keys))
	for _, key := range keys {
		if node, ok := h.Nodes[key]; ok {
			dists = append(dists, neighborDist{Key: key, Distance: l2Distance(source, node.Vector)})
		}
	}
	if len(dists) <= m {
		result := make([]string, len(dists))
		for i, d := range dists {
			result[i] = d.Key
		}
		return result
	}

	// Sort by distance
	sort.Slice(dists, func(i, j int) bool {
		return dists[i].Distance < dists[j].Distance
	})

	result := make([]string, m)
	for i := 0; i < m; i++ {
		result[i] = dists[i].Key
	}
	return result
}

// randomLevel generates a random level for a new node using crypto/rand
func (h *HNSWIndex) randomLevel() int {
	level := 0
	for {
		f, err := randomUnitFloat64()
		if err != nil {
			break // fallback: don't increment level
		}
		if f >= h.Ml || level >= 16 {
			break
		}
		level++
	}
	return level
}

func randomUnitFloat64() (float64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(b[:]) >> 11
	return float64(v) / float64(1<<53), nil
}

// l2Distance calculates the L2 (Euclidean) distance between two vectors
func l2Distance(a, b []float64) float64 {
	if len(a) != len(b) {
		return math.Inf(1)
	}
	var distance float64
	for i := range a {
		distance = math.Hypot(distance, a[i]-b[i])
	}
	return distance
}

// cosineSimilarity calculates the cosine similarity between two vectors
func cosineSimilarity(a, b []float64) float64 {
	if len(a) != len(b) {
		return -1
	}
	var scaleA, scaleB float64
	for i := range a {
		scaleA = math.Max(scaleA, math.Abs(a[i]))
		scaleB = math.Max(scaleB, math.Abs(b[i]))
	}
	if scaleA == 0 || scaleB == 0 {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		x, y := a[i]/scaleA, b[i]/scaleB
		dot += x * y
		normA += x * x
		normB += y * y
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}

// innerProduct calculates the inner product (dot product) between two vectors
func innerProduct(a, b []float64) float64 {
	if len(a) != len(b) {
		return 0
	}
	var sum float64
	for i := range a {
		sum += a[i] * b[i]
	}
	if math.IsInf(sum, 0) || math.IsNaN(sum) {
		exact := new(big.Rat)
		for i := range a {
			if math.IsInf(a[i], 0) || math.IsNaN(a[i]) || math.IsInf(b[i], 0) || math.IsNaN(b[i]) {
				return sum
			}
			x, y := new(big.Rat).SetFloat64(a[i]), new(big.Rat).SetFloat64(b[i])
			exact.Add(exact, x.Mul(x, y))
		}
		sum, _ = exact.Float64()
	}
	return sum
}

// removeString removes a string from a slice
func removeString(slice []string, s string) []string {
	for i, v := range slice {
		if v == s {
			return append(slice[:i], slice[i+1:]...)
		}
	}
	return slice
}

// min returns the minimum of two integers
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// max returns the maximum of two integers
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// VectorIndexDef represents a vector index definition (HNSW)
type VectorIndexDef struct {
	Name       string
	TableName  string
	ColumnName string
	Dimensions int
	IndexType  string     // "hnsw", "ivf", etc.
	HNSW       *HNSWIndex `json:"hnsw"` // Persisted HNSW index
}
