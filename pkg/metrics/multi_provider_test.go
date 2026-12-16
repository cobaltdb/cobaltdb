package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPrometheusAggregatesMultipleDatabases(t *testing.T) {
	RegisterStorageMetricsProvider(nil)
	RegisterQueryMetricsProvider(nil)
	RegisterSlowQueryLog(nil)
	t.Cleanup(func() {
		RegisterStorageMetricsProvider(nil)
		RegisterQueryMetricsProvider(nil)
		RegisterSlowQueryLog(nil)
	})

	unregS1 := RegisterStorageMetricsProvider(func() StorageMetrics {
		return StorageMetrics{
			PageCount:  10,
			DirtyCount: 2,
			HitCount:   30,
			MissCount:  10,
			ReadCount:  40,
			WriteCount: 5,
		}
	})
	unregS2 := RegisterStorageMetricsProvider(func() StorageMetrics {
		return StorageMetrics{
			PageCount:  25,
			DirtyCount: 3,
			HitCount:   50,
			MissCount:  10,
			ReadCount:  60,
			WriteCount: 7,
		}
	})
	defer unregS1()
	defer unregS2()

	unregQ1 := RegisterQueryMetricsProvider(func() QueryMetrics {
		return QueryMetrics{QueriesTotal: 100, WritesTotal: 20, ErrorsTotal: 1, ActiveConns: 2, SelectScans: 4, CoveringIndexScans: 11, FTSIndexPrunes: 3}
	})
	unregQ2 := RegisterQueryMetricsProvider(func() QueryMetrics {
		return QueryMetrics{QueriesTotal: 50, WritesTotal: 15, ErrorsTotal: 2, ActiveConns: 3, SelectScans: 6, CoveringIndexScans: 9, FTSIndexPrunes: 7}
	})
	defer unregQ1()
	defer unregQ2()

	sl1 := NewSlowQueryLog(true, time.Millisecond, 10, "")
	sl2 := NewSlowQueryLog(true, time.Millisecond, 10, "")
	sl1.Log("SELECT 1", 5*time.Millisecond, 1, 0)
	sl2.Log("SELECT 2", 5*time.Millisecond, 1, 0)
	sl2.Log("SELECT 3", 5*time.Millisecond, 1, 0)
	unregSL1 := RegisterSlowQueryLog(sl1)
	unregSL2 := RegisterSlowQueryLog(sl2)
	defer unregSL1()
	defer unregSL2()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	GetPrometheusHandler()(rec, req)
	body := rec.Body.String()

	for _, want := range []string{
		"cobaltdb_storage_pages_total 35",
		"cobaltdb_storage_pages_dirty 5",
		"cobaltdb_storage_cache_hits_total 80",
		"cobaltdb_storage_cache_misses_total 20",
		"cobaltdb_storage_cache_hit_ratio 0.800000",
		"cobaltdb_queries_total 150",
		"cobaltdb_writes_total 35",
		"cobaltdb_query_errors_total 3",
		"cobaltdb_connections_active 5",
		"cobaltdb_select_scans_total 10",
		"cobaltdb_covering_index_scans_total 20",
		"cobaltdb_fts_index_prunes_total 10",
		"cobaltdb_slow_queries_total 3",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected metric %q in output:\n%s", want, body)
		}
	}

	// Closing DB 1 should unregister only DB 1 while keeping DB 2 metrics live.
	unregS1()
	unregQ1()
	unregSL1()

	rec2 := httptest.NewRecorder()
	GetPrometheusHandler()(rec2, req)
	body2 := rec2.Body.String()
	for _, want := range []string{
		"cobaltdb_storage_pages_total 25",
		"cobaltdb_queries_total 50",
		"cobaltdb_connections_active 3",
		"cobaltdb_slow_queries_total 2",
	} {
		if !strings.Contains(body2, want) {
			t.Errorf("after unregistering db1, expected metric %q in output:\n%s", want, body2)
		}
	}
}
