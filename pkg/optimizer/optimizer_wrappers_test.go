package optimizer

import "github.com/cobaltdb/cobaltdb/pkg/query"

// estimateJoinSelectivity estimates a join's selectivity under the
// optimizer's read lock (tests).
func (o *Optimizer) estimateJoinSelectivity(join *query.JoinClause) float64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.estimateJoinSelectivityLocked(join)
}
