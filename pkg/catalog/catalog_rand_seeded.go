package catalog

import "sync"

// MySQL's RAND(N) is a deterministic generator (my_rnd): RAND(N) with a
// constant N starts one sequence per statement, so ORDER BY RAND(42) is
// the same order on every run (stable random pages with LIMIT/OFFSET), and
// RAND(col) seeds again on each row. RAND(N) used crypto randomness, so
// such pages repeated and skipped rows.

// mysqlRand is MySQL's rand_struct.
type mysqlRand struct {
	seed1, seed2 uint64
}

const mysqlRandMax = 0x3FFFFFFF

// newMySQLRand is Item_func_rand::seed_random for seed n.
func newMySQLRand(n int64) *mysqlRand {
	tmp := uint32(n)
	return &mysqlRand{
		seed1: uint64(tmp*0x10001+55555555) % mysqlRandMax,
		seed2: uint64(tmp*0x10000001) % mysqlRandMax,
	}
}

// next is my_rnd.
func (r *mysqlRand) next() float64 {
	r.seed1 = (r.seed1*3 + r.seed2) % mysqlRandMax
	r.seed2 = (r.seed1 + r.seed2 + 33) % mysqlRandMax
	return float64(r.seed1) / float64(mysqlRandMax)
}

// seededRands are a statement's RAND(N) generators, by call site and
// seed.
type seededRands struct {
	mu  sync.Mutex
	gen map[randKey]*mysqlRand
}

type randKey struct {
	site, seed int64
}

// seededRand is the next value of the RAND(seed) sequence of call site
// site in the statement; without a bound statement, the first value of
// the seed's sequence.
func seededRand(site, seed int64) float64 {
	c, ok := currentClock()
	if !ok || c.rands == nil {
		return newMySQLRand(seed).next()
	}
	c.rands.mu.Lock()
	defer c.rands.mu.Unlock()
	if c.rands.gen == nil {
		c.rands.gen = make(map[randKey]*mysqlRand)
	}
	k := randKey{site: site, seed: seed}
	g := c.rands.gen[k]
	if g == nil {
		g = newMySQLRand(seed)
		c.rands.gen[k] = g
	}
	return g.next()
}

// randSeed is RAND's argument as MySQL reads it (val_int: rounded, NULL 0).
func randSeed(v interface{}) int64 {
	if v == nil {
		return 0
	}
	if f, ok := toFloat64(arithmeticOperand(v)); ok {
		if f < 0 {
			return int64(f - 0.5)
		}
		return int64(f + 0.5)
	}
	return 0
}
