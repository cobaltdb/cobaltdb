package parallel

import (
	"runtime"
	"sync"
)

const maxParallelWorkers = 1024

var availableCPUCount = runtime.NumCPU

// defaultWorkers returns a sensible worker count.
func defaultWorkers(requested int) int {
	if requested > 0 {
		if requested > maxParallelWorkers {
			return maxParallelWorkers
		}
		return requested
	}
	if n := availableCPUCount(); n > 1 {
		if n > maxParallelWorkers {
			return maxParallelWorkers
		}
		return n
	}
	return 1
}

// chunkSize returns the size of each chunk when splitting n items across workers.
func chunkSize(n, workers int) int {
	if workers <= 1 {
		return n
	}
	sz := n / workers
	if n%workers > 0 {
		sz++
	}
	if sz < 1 {
		sz = 1
	}
	return sz
}

// panicCapture records the first panic raised by a worker goroutine so the
// caller can re-raise it on its own goroutine. Without this, a panic inside a
// worker goroutine (e.g. a bad row decode) is unrecoverable and crashes the
// whole process. Re-raising on the calling goroutine lets the engine's
// query-level recover turn it into a failed query instead.
type panicCapture struct {
	mu  sync.Mutex
	val interface{}
	set bool
}

// recoverWorker must be deferred inside each worker goroutine.
func (pc *panicCapture) recoverWorker() {
	if r := recover(); r != nil {
		pc.mu.Lock()
		if !pc.set {
			pc.val, pc.set = r, true
		}
		pc.mu.Unlock()
	}
}

// repanic re-raises a captured worker panic on the calling goroutine.
func (pc *panicCapture) repanic() {
	pc.mu.Lock()
	set, val := pc.set, pc.val
	pc.mu.Unlock()
	if set {
		panic(val)
	}
}

// ParallelSelectRows splits values into chunks and processes them in parallel.
// Results are merged in chunk order for deterministic output.
// All worker slices end their capacity at the chunk boundary so append
// cannot overwrite another worker's input.
func ParallelSelectRows(values [][]byte, workers int, threshold int, processFn func([][]byte) [][]interface{}) [][]interface{} {
	n := len(values)
	workers = defaultWorkers(workers)
	if n == 0 || workers <= 1 || n < threshold {
		return processFn(values)
	}

	sz := chunkSize(n, workers)
	numChunks := (n + sz - 1) / sz
	results := make([][][]interface{}, numChunks)

	var wg sync.WaitGroup
	var pc panicCapture
	for i := 0; i < numChunks; i++ {
		start := i * sz
		end := start + sz
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(idx, s, e int) {
			defer wg.Done()
			defer pc.recoverWorker()
			results[idx] = processFn(values[s:e:e])
		}(i, start, end)
	}
	wg.Wait()
	pc.repanic()

	// Merge in order
	var totalLen int
	for _, r := range results {
		totalLen += len(r)
	}
	merged := make([][]interface{}, 0, totalLen)
	for _, r := range results {
		merged = append(merged, r...)
	}
	return merged
}

// ParallelGroupBy splits values into chunks and groups them in parallel.
// Local maps are merged into a single map; row slices are concatenated.
func ParallelGroupBy(values [][]byte, workers int, threshold int, groupFn func([][]byte) map[string][][]interface{}) map[string][][]interface{} {
	n := len(values)
	workers = defaultWorkers(workers)
	if n == 0 || workers <= 1 || n < threshold {
		return groupFn(values)
	}

	sz := chunkSize(n, workers)
	numChunks := (n + sz - 1) / sz
	localMaps := make([]map[string][][]interface{}, numChunks)

	var wg sync.WaitGroup
	var pc panicCapture
	for i := 0; i < numChunks; i++ {
		start := i * sz
		end := start + sz
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(idx, s, e int) {
			defer wg.Done()
			defer pc.recoverWorker()
			localMaps[idx] = groupFn(values[s:e:e])
		}(i, start, end)
	}
	wg.Wait()
	pc.repanic()

	// Merge maps
	merged := make(map[string][][]interface{})
	for _, m := range localMaps {
		for k, rows := range m {
			merged[k] = append(merged[k], rows...)
		}
	}
	return merged
}

// ParallelGroupByOrdered is ParallelGroupBy whose groupFn also returns
// its keys in the order they first appear in its chunk; the result lists
// every key in the order it first appears in values (chunks are merged in
// order, and so are each group's rows).
func ParallelGroupByOrdered(values [][]byte, workers int, threshold int, groupFn func([][]byte) (map[string][][]interface{}, []string)) (map[string][][]interface{}, []string) {
	n := len(values)
	workers = defaultWorkers(workers)
	if n == 0 || workers <= 1 || n < threshold {
		return groupFn(values)
	}

	sz := chunkSize(n, workers)
	numChunks := (n + sz - 1) / sz
	localMaps := make([]map[string][][]interface{}, numChunks)
	localOrders := make([][]string, numChunks)

	var wg sync.WaitGroup
	var pc panicCapture
	for i := 0; i < numChunks; i++ {
		start := i * sz
		end := start + sz
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(idx, s, e int) {
			defer wg.Done()
			defer pc.recoverWorker()
			localMaps[idx], localOrders[idx] = groupFn(values[s:e:e])
		}(i, start, end)
	}
	wg.Wait()
	pc.repanic()

	merged := make(map[string][][]interface{})
	var order []string
	for i, m := range localMaps {
		for _, k := range localOrders[i] {
			if _, seen := merged[k]; !seen {
				order = append(order, k)
			}
			merged[k] = append(merged[k], m[k]...)
		}
	}
	return merged, order
}

// ParallelAggregate splits values into chunks and computes partial aggregates in parallel.
// The mergeFn combines partial results into a final result.
//
// Contract:
//   - partialFn may return nil for a chunk (e.g. every row filtered out); nil
//     partials are skipped during the merge and are never passed to mergeFn.
//   - mergeFn merges src into dst in place; both arguments are non-nil.
//   - The returned slice is the first non-nil partial, mutated in place by the
//     subsequent merges. It returns nil if every partial is nil (or when the
//     sequential path's partialFn returns nil).
func ParallelAggregate(values [][]byte, workers int, threshold int, partialFn func([][]byte) []interface{}, mergeFn func(dst, src []interface{})) []interface{} {
	n := len(values)
	workers = defaultWorkers(workers)
	if n == 0 || workers <= 1 || n < threshold {
		return partialFn(values)
	}

	sz := chunkSize(n, workers)
	numChunks := (n + sz - 1) / sz
	partials := make([][]interface{}, numChunks)

	var wg sync.WaitGroup
	var pc panicCapture
	for i := 0; i < numChunks; i++ {
		start := i * sz
		end := start + sz
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(idx, s, e int) {
			defer wg.Done()
			defer pc.recoverWorker()
			partials[idx] = partialFn(values[s:e:e])
		}(i, start, end)
	}
	wg.Wait()
	pc.repanic()

	// Merge partials, skipping nil ones so mergeFn never sees a nil src (and a
	// leading nil partial does not shift which slice becomes the merge target).
	var result []interface{}
	for _, p := range partials {
		if p == nil {
			continue
		}
		if result == nil {
			result = p
			continue
		}
		mergeFn(result, p)
	}
	return result
}
