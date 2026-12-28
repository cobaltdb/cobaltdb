package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// variableRange is an integer system variable's range.
type variableRange struct {
	min int64
	max uint64
}

// mysqlIntegerVariables are MySQL 8.4's integer system variables and
// their ranges (performance_schema.variables_info of a MySQL 8.4 server;
// the floating point ones, long_query_time and the like, left out).
var mysqlIntegerVariables = map[string]variableRange{
	"admin_port":                                               {0, 65535},
	"auto_increment_increment":                                 {1, 65535},
	"auto_increment_offset":                                    {1, 65535},
	"back_log":                                                 {0, 65535},
	"binlog_cache_size":                                        {4096, 18446744073709547520},
	"binlog_expire_logs_seconds":                               {0, 4294967295},
	"binlog_group_commit_sync_delay":                           {0, 1000000},
	"binlog_group_commit_sync_no_delay_count":                  {0, 100000},
	"binlog_max_flush_queue_time":                              {0, 100000},
	"binlog_row_event_max_size":                                {256, 18446744073709551360},
	"binlog_stmt_cache_size":                                   {4096, 18446744073709547520},
	"binlog_transaction_compression_level_zstd":                {1, 22},
	"binlog_transaction_dependency_history_size":               {1, 1000000},
	"bulk_insert_buffer_size":                                  {0, 18446744073709551615},
	"caching_sha2_password_digest_rounds":                      {5000, 4095000},
	"connect_timeout":                                          {2, 31536000},
	"connection_memory_chunk_size":                             {1, 536870912},
	"connection_memory_limit":                                  {2097152, 18446744073709551615},
	"cte_max_recursion_depth":                                  {0, 4294967295},
	"default_password_lifetime":                                {0, 65535},
	"default_week_format":                                      {0, 7},
	"delayed_insert_limit":                                     {1, 18446744073709551615},
	"delayed_insert_timeout":                                   {1, 31536000},
	"delayed_queue_size":                                       {1, 18446744073709551615},
	"div_precision_increment":                                  {0, 30},
	"eq_range_index_dive_limit":                                {0, 4294967295},
	"error_count":                                              {0, 18446744073709551615},
	"explain_json_format_version":                              {1, 2},
	"flush_time":                                               {0, 31536000},
	"ft_max_word_len":                                          {10, 84},
	"ft_min_word_len":                                          {1, 84},
	"ft_query_expansion_limit":                                 {0, 1000},
	"generated_random_password_length":                         {5, 255},
	"global_connection_memory_limit":                           {16777216, 18446744073709551615},
	"group_concat_max_len":                                     {4, 18446744073709551615},
	"gtid_executed_compression_period":                         {0, 4294967295},
	"histogram_generation_max_mem_size":                        {1000000, 18446744073709551615},
	"host_cache_size":                                          {0, 65536},
	"identity":                                                 {0, 18446744073709551615},
	"immediate_server_version":                                 {0, 999999},
	"information_schema_stats_expiry":                          {0, 31536000},
	"innodb_adaptive_flushing_lwm":                             {0, 70},
	"innodb_adaptive_hash_index_parts":                         {1, 512},
	"innodb_adaptive_max_sleep_delay":                          {0, 1000000},
	"innodb_api_bk_commit_interval":                            {1, 1073741824},
	"innodb_api_trx_level":                                     {0, 3},
	"innodb_autoextend_increment":                              {1, 1000},
	"innodb_autoinc_lock_mode":                                 {0, 2},
	"innodb_buffer_pool_chunk_size":                            {1048576, 144115188075855871},
	"innodb_buffer_pool_dump_pct":                              {1, 100},
	"innodb_buffer_pool_instances":                             {0, 64},
	"innodb_buffer_pool_size":                                  {5242880, 9223372036854775807},
	"innodb_change_buffer_max_size":                            {0, 50},
	"innodb_commit_concurrency":                                {0, 1000},
	"innodb_compression_failure_threshold_pct":                 {0, 100},
	"innodb_compression_level":                                 {0, 9},
	"innodb_compression_pad_pct_max":                           {0, 75},
	"innodb_concurrency_tickets":                               {1, 4294967295},
	"innodb_ddl_buffer_size":                                   {65536, 4294967295},
	"innodb_ddl_threads":                                       {1, 64},
	"innodb_doublewrite_batch_size":                            {0, 256},
	"innodb_doublewrite_files":                                 {1, 256},
	"innodb_doublewrite_pages":                                 {1, 512},
	"innodb_fast_shutdown":                                     {0, 2},
	"innodb_fill_factor":                                       {10, 100},
	"innodb_flush_log_at_timeout":                              {0, 2700},
	"innodb_flush_log_at_trx_commit":                           {0, 2},
	"innodb_flush_neighbors":                                   {0, 2},
	"innodb_flushing_avg_loops":                                {1, 1000},
	"innodb_force_recovery":                                    {0, 6},
	"innodb_fsync_threshold":                                   {0, 18446744073709551615},
	"innodb_ft_cache_size":                                     {1600000, 80000000},
	"innodb_ft_max_token_size":                                 {10, 84},
	"innodb_ft_min_token_size":                                 {0, 16},
	"innodb_ft_num_word_optimize":                              {1000, 10000},
	"innodb_ft_result_cache_limit":                             {1000000, 4294967295},
	"innodb_ft_sort_pll_degree":                                {1, 16},
	"innodb_ft_total_cache_size":                               {32000000, 1600000000},
	"innodb_idle_flush_pct":                                    {0, 100},
	"innodb_io_capacity":                                       {100, 4294967295},
	"innodb_io_capacity_max":                                   {100, 4294967295},
	"innodb_lock_wait_timeout":                                 {1, 1073741824},
	"innodb_log_buffer_size":                                   {262144, 4294967295},
	"innodb_log_file_size":                                     {4194304, 18446744073709551615},
	"innodb_log_files_in_group":                                {2, 100},
	"innodb_log_spin_cpu_abs_lwm":                              {0, 4294967295},
	"innodb_log_spin_cpu_pct_hwm":                              {0, 100},
	"innodb_log_wait_for_flush_spin_hwm":                       {0, 4294967295},
	"innodb_log_write_ahead_size":                              {512, 16384},
	"innodb_lru_scan_depth":                                    {100, 4294967295},
	"innodb_max_purge_lag":                                     {0, 4294967295},
	"innodb_max_purge_lag_delay":                               {0, 10000000},
	"innodb_max_undo_log_size":                                 {10485760, 18446744073709551615},
	"innodb_old_blocks_pct":                                    {5, 95},
	"innodb_old_blocks_time":                                   {0, 4294967295},
	"innodb_online_alter_log_max_size":                         {65536, 18446744073709551615},
	"innodb_open_files":                                        {0, 2147483647},
	"innodb_page_cleaners":                                     {1, 64},
	"innodb_page_size":                                         {4096, 65536},
	"innodb_parallel_read_threads":                             {1, 256},
	"innodb_purge_batch_size":                                  {1, 5000},
	"innodb_purge_rseg_truncate_frequency":                     {1, 128},
	"innodb_purge_threads":                                     {1, 32},
	"innodb_read_ahead_threshold":                              {0, 64},
	"innodb_read_io_threads":                                   {1, 64},
	"innodb_redo_log_capacity":                                 {8388608, 549755813888},
	"innodb_replication_delay":                                 {0, 4294967295},
	"innodb_rollback_segments":                                 {1, 128},
	"innodb_segment_reserve_factor":                            {0, 40},
	"innodb_sort_buffer_size":                                  {65536, 67108864},
	"innodb_spin_wait_delay":                                   {0, 1000},
	"innodb_spin_wait_pause_multiplier":                        {0, 100},
	"innodb_stats_persistent_sample_pages":                     {1, 18446744073709551615},
	"innodb_stats_transient_sample_pages":                      {1, 18446744073709551615},
	"innodb_sync_array_size":                                   {1, 1024},
	"innodb_sync_spin_loops":                                   {0, 4294967295},
	"innodb_thread_concurrency":                                {0, 1000},
	"innodb_thread_sleep_delay":                                {0, 1000000},
	"innodb_undo_tablespaces":                                  {2, 127},
	"innodb_write_io_threads":                                  {1, 64},
	"insert_id":                                                {0, 18446744073709551615},
	"interactive_timeout":                                      {1, 31536000},
	"join_buffer_size":                                         {128, 18446744073709551488},
	"key_buffer_size":                                          {0, 18446744073709547520},
	"key_cache_age_threshold":                                  {100, 18446744073709551600},
	"key_cache_block_size":                                     {512, 16384},
	"key_cache_division_limit":                                 {1, 100},
	"large_page_size":                                          {0, 4294967295},
	"last_insert_id":                                           {0, 18446744073709551615},
	"lock_wait_timeout":                                        {1, 31536000},
	"log_error_verbosity":                                      {1, 3},
	"log_throttle_queries_not_using_indexes":                   {0, 18446744073709551615},
	"lower_case_table_names":                                   {0, 2},
	"max_allowed_packet":                                       {1024, 1073741824},
	"max_binlog_cache_size":                                    {4096, 18446744073709547520},
	"max_binlog_size":                                          {4096, 1073741824},
	"max_binlog_stmt_cache_size":                               {4096, 18446744073709547520},
	"max_connect_errors":                                       {1, 18446744073709551615},
	"max_connections":                                          {1, 100000},
	"max_delayed_threads":                                      {0, 16384},
	"max_digest_length":                                        {0, 1048576},
	"max_error_count":                                          {0, 65535},
	"max_execution_time":                                       {0, 18446744073709551615},
	"max_heap_table_size":                                      {16384, 18446744073709550592},
	"max_insert_delayed_threads":                               {0, 16384},
	"max_join_size":                                            {1, 18446744073709551615},
	"max_length_for_sort_data":                                 {4, 8388608},
	"max_points_in_geometry":                                   {3, 1048576},
	"max_prepared_stmt_count":                                  {0, 4194304},
	"max_relay_log_size":                                       {0, 1073741824},
	"max_seeks_for_key":                                        {1, 18446744073709551615},
	"max_sort_length":                                          {4, 8388608},
	"max_sp_recursion_depth":                                   {0, 255},
	"max_user_connections":                                     {0, 4294967295},
	"max_write_lock_count":                                     {1, 18446744073709551615},
	"min_examined_row_limit":                                   {0, 18446744073709551615},
	"myisam_data_pointer_size":                                 {2, 7},
	"myisam_max_sort_file_size":                                {0, 9223372036854775807},
	"myisam_mmap_size":                                         {7, 18446744073709551615},
	"myisam_sort_buffer_size":                                  {4096, 18446744073709551615},
	"mysqlx_connect_timeout":                                   {1, 1000000000},
	"mysqlx_deflate_default_compression_level":                 {1, 9},
	"mysqlx_deflate_max_client_compression_level":              {1, 9},
	"mysqlx_document_id_unique_prefix":                         {0, 65535},
	"mysqlx_idle_worker_thread_timeout":                        {0, 3600},
	"mysqlx_interactive_timeout":                               {1, 2147483},
	"mysqlx_lz4_default_compression_level":                     {0, 16},
	"mysqlx_lz4_max_client_compression_level":                  {0, 16},
	"mysqlx_max_allowed_packet":                                {512, 1073741824},
	"mysqlx_max_connections":                                   {1, 65535},
	"mysqlx_min_worker_threads":                                {1, 100},
	"mysqlx_port":                                              {1, 65535},
	"mysqlx_port_open_timeout":                                 {0, 120},
	"mysqlx_read_timeout":                                      {1, 2147483},
	"mysqlx_wait_timeout":                                      {1, 2147483},
	"mysqlx_write_timeout":                                     {1, 2147483},
	"mysqlx_zstd_default_compression_level":                    {4294836224, 22},
	"mysqlx_zstd_max_client_compression_level":                 {4294836224, 22},
	"net_buffer_length":                                        {1024, 1048576},
	"net_read_timeout":                                         {1, 31536000},
	"net_retry_count":                                          {1, 18446744073709551615},
	"net_write_timeout":                                        {1, 31536000},
	"ngram_token_size":                                         {1, 10},
	"open_files_limit":                                         {0, 4294967295},
	"optimizer_max_subgraph_pairs":                             {1, 2147483647},
	"optimizer_prune_level":                                    {0, 1},
	"optimizer_search_depth":                                   {0, 62},
	"optimizer_trace_limit":                                    {0, 9223372036854775807},
	"optimizer_trace_max_mem_size":                             {0, 18446744073709551615},
	"optimizer_trace_offset":                                   {-9223372036854775808, 9223372036854775807},
	"original_commit_timestamp":                                {0, 36028797018963968},
	"original_server_version":                                  {0, 999999},
	"parser_max_mem_size":                                      {10000000, 18446744073709551615},
	"password_history":                                         {0, 4294967295},
	"password_reuse_interval":                                  {0, 4294967295},
	"performance_schema_accounts_size":                         {-1, 1048576},
	"performance_schema_digests_size":                          {-1, 1048576},
	"performance_schema_error_size":                            {0, 1048576},
	"performance_schema_events_stages_history_long_size":       {-1, 1048576},
	"performance_schema_events_stages_history_size":            {-1, 1024},
	"performance_schema_events_statements_history_long_size":   {-1, 1048576},
	"performance_schema_events_statements_history_size":        {-1, 1024},
	"performance_schema_events_transactions_history_long_size": {-1, 1048576},
	"performance_schema_events_transactions_history_size":      {-1, 1024},
	"performance_schema_events_waits_history_long_size":        {-1, 1048576},
	"performance_schema_events_waits_history_size":             {-1, 1024},
	"performance_schema_hosts_size":                            {-1, 1048576},
	"performance_schema_max_cond_classes":                      {0, 1024},
	"performance_schema_max_cond_instances":                    {-1, 1048576},
	"performance_schema_max_digest_length":                     {0, 1048576},
	"performance_schema_max_digest_sample_age":                 {0, 1048576},
	"performance_schema_max_file_classes":                      {0, 1024},
	"performance_schema_max_file_handles":                      {0, 1048576},
	"performance_schema_max_file_instances":                    {-1, 1048576},
	"performance_schema_max_index_stat":                        {-1, 1048576},
	"performance_schema_max_logger_classes":                    {0, 200},
	"performance_schema_max_memory_classes":                    {0, 1024},
	"performance_schema_max_metadata_locks":                    {-1, 104857600},
	"performance_schema_max_meter_classes":                     {0, 64},
	"performance_schema_max_metric_classes":                    {0, 11000},
	"performance_schema_max_mutex_classes":                     {0, 1024},
	"performance_schema_max_mutex_instances":                   {-1, 104857600},
	"performance_schema_max_prepared_statements_instances":     {-1, 4194304},
	"performance_schema_max_program_instances":                 {-1, 1048576},
	"performance_schema_max_rwlock_classes":                    {0, 1024},
	"performance_schema_max_rwlock_instances":                  {-1, 104857600},
	"performance_schema_max_socket_classes":                    {0, 1024},
	"performance_schema_max_socket_instances":                  {-1, 1048576},
	"performance_schema_max_sql_text_length":                   {0, 1048576},
	"performance_schema_max_stage_classes":                     {0, 1024},
	"performance_schema_max_statement_classes":                 {0, 256},
	"performance_schema_max_statement_stack":                   {1, 256},
	"performance_schema_max_table_handles":                     {-1, 1048576},
	"performance_schema_max_table_instances":                   {-1, 1048576},
	"performance_schema_max_table_lock_stat":                   {-1, 1048576},
	"performance_schema_max_thread_classes":                    {0, 1024},
	"performance_schema_max_thread_instances":                  {-1, 1048576},
	"performance_schema_session_connect_attrs_size":            {-1, 1048576},
	"performance_schema_setup_actors_size":                     {-1, 1048576},
	"performance_schema_setup_objects_size":                    {-1, 1048576},
	"performance_schema_users_size":                            {-1, 1048576},
	"port":                                                     {0, 65535},
	"preload_buffer_size":                                      {1024, 1073741824},
	"profiling_history_size":                                   {0, 100},
	"protocol_version":                                         {0, 4294967295},
	"pseudo_thread_id":                                         {0, 4294967295},
	"query_alloc_block_size":                                   {1024, 4294966272},
	"query_prealloc_size":                                      {8192, 18446744073709550592},
	"rand_seed1":                                               {0, 18446744073709551615},
	"rand_seed2":                                               {0, 18446744073709551615},
	"range_alloc_block_size":                                   {4096, 4294966272},
	"range_optimizer_max_mem_size":                             {0, 18446744073709551615},
	"read_buffer_size":                                         {8192, 2147479552},
	"read_rnd_buffer_size":                                     {1, 2147483647},
	"regexp_stack_limit":                                       {0, 2147483647},
	"regexp_time_limit":                                        {0, 2147483647},
	"relay_log_space_limit":                                    {0, 18446744073709551615},
	"replica_checkpoint_group":                                 {32, 524280},
	"replica_checkpoint_period":                                {1, 4294967295},
	"replica_max_allowed_packet":                               {1024, 1073741824},
	"replica_net_timeout":                                      {1, 31536000},
	"replica_parallel_workers":                                 {0, 1024},
	"replica_pending_jobs_size_max":                            {1024, 18446744073709550592},
	"replica_transaction_retries":                              {0, 18446744073709551615},
	"report_port":                                              {0, 65535},
	"rpl_read_size":                                            {8192, 18446744073709547520},
	"rpl_stop_replica_timeout":                                 {2, 31536000},
	"rpl_stop_slave_timeout":                                   {2, 31536000},
	"schema_definition_cache":                                  {256, 524288},
	"select_into_buffer_size":                                  {8192, 2147479552},
	"select_into_disk_sync_delay":                              {0, 31536000},
	"server_id":                                                {0, 4294967295},
	"server_id_bits":                                           {0, 32},
	"set_operations_buffer_size":                               {16384, 18446744073709551488},
	"slave_checkpoint_group":                                   {32, 524280},
	"slave_checkpoint_period":                                  {1, 4294967295},
	"slave_max_allowed_packet":                                 {1024, 1073741824},
	"slave_net_timeout":                                        {1, 31536000},
	"slave_parallel_workers":                                   {0, 1024},
	"slave_pending_jobs_size_max":                              {1024, 18446744073709550592},
	"slave_transaction_retries":                                {0, 18446744073709551615},
	"slow_launch_time":                                         {0, 31536000},
	"sort_buffer_size":                                         {32768, 18446744073709551615},
	"sql_replica_skip_counter":                                 {0, 4294967295},
	"sql_select_limit":                                         {0, 18446744073709551615},
	"sql_slave_skip_counter":                                   {0, 4294967295},
	"ssl_session_cache_timeout":                                {0, 84600},
	"statement_id":                                             {0, 9223372036854775807},
	"stored_program_cache":                                     {16, 524288},
	"stored_program_definition_cache":                          {256, 524288},
	"sync_binlog":                                              {0, 4294967295},
	"sync_master_info":                                         {0, 4294967295},
	"sync_relay_log":                                           {0, 4294967295},
	"sync_relay_log_info":                                      {0, 4294967295},
	"sync_source_info":                                         {0, 4294967295},
	"table_definition_cache":                                   {400, 524288},
	"table_open_cache":                                         {1, 524288},
	"table_open_cache_instances":                               {1, 64},
	"tablespace_definition_cache":                              {256, 524288},
	"temptable_max_mmap":                                       {0, 18446744073709551615},
	"temptable_max_ram":                                        {2097152, 18446744073709551615},
	"thread_cache_size":                                        {0, 16384},
	"thread_stack":                                             {131072, 18446744073709550592},
	"tmp_table_size":                                           {1024, 18446744073709551615},
	"transaction_alloc_block_size":                             {1024, 131072},
	"transaction_prealloc_size":                                {1024, 131072},
	"wait_timeout":                                             {1, 31536000},
	"warning_count":                                            {0, 18446744073709551615},
}

// IntegerVariableValue checks v, assigned to system variable name, as
// MySQL checks an integer variable's value: a string, a fractional number
// or NULL is 1232, and a number outside the variable's range is clamped
// to it with warning 1292. Other variables' values are returned as they
// are.
func IntegerVariableValue(name string, v interface{}) (interface{}, error) {
	n := bareSystemVariable(name)
	r, ok := mysqlIntegerVariables[n]
	if !ok {
		return v, nil
	}
	refuse := func() (interface{}, error) {
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", n) //nolint:staticcheck // MySQL's message (1232)
	}
	clamp := func(text string, low bool) (interface{}, error) {
		NoteWarning(fmt.Errorf("Truncated incorrect %s value: '%s'", n, text)) //nolint:staticcheck // MySQL's message (1292)
		if low {
			return r.min, nil
		}
		if r.max > math.MaxInt64 {
			return r.max, nil
		}
		return int64(r.max), nil
	}
	switch x := v.(type) {
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	case int64:
		switch {
		case x < r.min:
			return clamp(strconv.FormatInt(x, 10), true)
		case x >= 0 && uint64(x) > r.max:
			return clamp(strconv.FormatInt(x, 10), false)
		}
		return x, nil
	case uint64:
		if x > r.max {
			return clamp(strconv.FormatUint(x, 10), false)
		}
		if x <= math.MaxInt64 {
			return int64(x), nil
		}
		return x, nil
	case int:
		return IntegerVariableValue(name, int64(x))
	}
	return refuse()
}

// BooleanVariableValue checks a value SET assigns to one of MySQL's
// switches (mysqlBooleanVariables): the integers 0 and 1, or the strings
// ON and OFF in any case (Sys_var_bool's typelib). Other strings and
// integers, '1' and 'true' included, and NULL are 1231; a fractional
// number is 1232.
func BooleanVariableValue(name string, v interface{}) (interface{}, error) {
	n := bareSystemVariable(name)
	if !mysqlBooleanVariables[n] {
		return v, nil
	}
	refuse := func(text string) (interface{}, error) {
		return nil, fmt.Errorf("Variable '%s' can't be set to the value of '%s'", n, errConvText(text)) //nolint:staticcheck // MySQL's message (1231)
	}
	switch x := v.(type) {
	case nil:
		return refuse("NULL")
	case bool:
		return v, nil
	case int64:
		if x != 0 && x != 1 {
			return refuse(strconv.FormatInt(x, 10))
		}
	case int:
		if x != 0 && x != 1 {
			return refuse(strconv.Itoa(x))
		}
	case uint64:
		if x > 1 {
			return refuse(strconv.FormatUint(x, 10))
		}
	case float64, float32, query.Decimal:
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", n) //nolint:staticcheck // MySQL's message (1232)
	case string:
		switch strings.ToUpper(x) {
		case "ON", "OFF":
		default:
			return refuse(x)
		}
	case StringBox:
		return BooleanVariableValue(name, x.String())
	}
	return v, nil
}

// errConvText writes a value in an error message as MySQL's err_conv
// does: control bytes as \xHH, and the bytes from 0x80 too when the text
// is no UTF-8 (a binary string's).
func errConvText(s string) string {
	valid := utf8.ValidString(s)
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || (c >= 0x80 && !valid) {
			fmt.Fprintf(&b, "\\x%02X", c)
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// mysqlEnumVariables are MySQL 8.4's session ENUM variables with their
// values in order (read from a MySQL server by assigning each index).
// transaction_isolation and sql_mode have checks of their own.
var mysqlEnumVariables = map[string][]string{
	"binlog_format":                   {"MIXED", "STATEMENT", "ROW"},
	"binlog_row_image":                {"MINIMAL", "NOBLOB", "FULL"},
	"completion_type":                 {"NO_CHAIN", "CHAIN", "RELEASE"},
	"explain_format":                  {"TRADITIONAL", "TRADITIONAL_STRICT", "TREE", "JSON"},
	"group_replication_consistency":   {"EVENTUAL", "BEFORE_ON_PRIMARY_FAILOVER", "BEFORE", "AFTER", "BEFORE_AND_AFTER"},
	"internal_tmp_mem_storage_engine": {"MEMORY", "TempTable"},
	"myisam_stats_method":             {"nulls_unequal", "nulls_equal", "nulls_ignored"},
	"rbr_exec_mode":                   {"STRICT", "IDEMPOTENT"},
	"resultset_metadata":              {"FULL", "NONE"},
	"session_track_gtids":             {"OFF", "OWN_GTID", "ALL_GTIDS"},
	"session_track_transaction_info":  {"OFF", "STATE", "CHARACTERISTICS"},
	"terminology_use_previous":        {"NONE", "BEFORE_8_0_26", "BEFORE_8_2_0"},
	"updatable_views_with_limit":      {"NO", "YES"},
	"use_secondary_engine":            {"OFF", "ON", "FORCED"},
}

// mysqlStorageEngines are the engines MySQL 8.4 runs, as it names them
// (default_storage_engine takes them in any case; others are 1286).
var mysqlStorageEngines = []string{"MEMORY", "InnoDB", "PERFORMANCE_SCHEMA", "MyISAM", "MRG_MYISAM", "BLACKHOLE", "CSV", "ARCHIVE"}

// EnumVariableValue checks a value SET assigns to one of MySQL's ENUM
// variables and returns the value as MySQL names it: a name in any case,
// or its index. Another string, a numeric string, an index out of range
// and NULL are 1231, a fraction 1232. default_storage_engine and
// default_tmp_storage_engine take an engine's name (1286 otherwise).
func EnumVariableValue(name string, v interface{}) (interface{}, error) {
	n := bareSystemVariable(name)
	if n == "default_storage_engine" || n == "default_tmp_storage_engine" {
		text, ok := v.(string)
		if sb, isBox := v.(StringBox); isBox {
			text, ok = sb.String(), true
		}
		if !ok {
			return v, nil
		}
		for _, e := range mysqlStorageEngines {
			if strings.EqualFold(e, text) {
				return e, nil
			}
		}
		return nil, fmt.Errorf("Unknown storage engine '%s'", text) //nolint:staticcheck // MySQL's message (1286)
	}
	values, ok := mysqlEnumVariables[n]
	if !ok {
		return v, nil
	}
	refuse := func(text string) (interface{}, error) {
		return nil, fmt.Errorf("Variable '%s' can't be set to the value of '%s'", n, errConvText(text)) //nolint:staticcheck // MySQL's message (1231)
	}
	index := func(i int64) (interface{}, error) {
		if i < 0 || i >= int64(len(values)) {
			return refuse(strconv.FormatInt(i, 10))
		}
		return values[i], nil
	}
	switch x := v.(type) {
	case nil:
		return refuse("NULL")
	case bool:
		if x {
			return index(1)
		}
		return index(0)
	case int64:
		return index(x)
	case int:
		return index(int64(x))
	case uint64:
		if x > uint64(len(values)) {
			return refuse(strconv.FormatUint(x, 10))
		}
		return index(int64(x))
	case float64, float32, query.Decimal:
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", n) //nolint:staticcheck // MySQL's message (1232)
	case StringBox:
		return EnumVariableValue(name, x.String())
	case string:
		for _, val := range values {
			if strings.EqualFold(val, x) {
				return val, nil
			}
		}
		return refuse(x)
	}
	return v, nil
}

// flagSetVariables are MySQL's flag-set variables (Sys_var_flagset),
// whose defaults name their flags in order.
var flagSetVariables = map[string]bool{"optimizer_switch": true, "optimizer_trace": true}

// FlagSetVariableValue applies a value SET assigns to a flag-set variable
// to its current value, as MySQL's Sys_var_flagset does: comma-separated
// items "flag=on|off|default" (flags in any case) or "default", which
// makes the defaults the base; a flag named twice, an unknown flag or
// value, and whitespace are 1231 naming the text from that item on; ""
// changes nothing; an integer is a bit mask of the flags in order; NULL
// is 1231 and a fraction 1232.
func FlagSetVariableValue(name, current string, v interface{}) (interface{}, error) {
	n := bareSystemVariable(name)
	if !flagSetVariables[n] {
		return v, nil
	}
	def, _ := mysqlVariableDefaults[n].(string)
	var flags []string
	defOn := map[string]bool{}
	for _, item := range strings.Split(def, ",") {
		f, val, _ := strings.Cut(item, "=")
		flags = append(flags, f)
		defOn[f] = val == "on"
	}
	refuse := func(text string) (interface{}, error) {
		return nil, fmt.Errorf("Variable '%s' can't be set to the value of '%s'", n, errConvText(text)) //nolint:staticcheck // MySQL's message (1231)
	}
	write := func(on map[string]bool) string {
		parts := make([]string, len(flags))
		for i, f := range flags {
			state := "off"
			if on[f] {
				state = "on"
			}
			parts[i] = f + "=" + state
		}
		return strings.Join(parts, ",")
	}
	switch x := v.(type) {
	case nil:
		return refuse("NULL")
	case float64, float32, query.Decimal:
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", n) //nolint:staticcheck // MySQL's message (1232)
	case int64, int, uint64, bool:
		var mask uint64
		switch y := x.(type) {
		case int64:
			if y < 0 {
				return refuse(strconv.FormatInt(y, 10))
			}
			mask = uint64(y)
		case int:
			if y < 0 {
				return refuse(strconv.Itoa(y))
			}
			mask = uint64(y)
		case uint64:
			mask = y
		case bool:
			if y {
				mask = 1
			}
		}
		if len(flags) < 64 && mask>>uint(len(flags)) != 0 {
			return refuse(strconv.FormatUint(mask, 10))
		}
		on := map[string]bool{}
		for i, f := range flags {
			on[f] = mask&(1<<uint(i)) != 0
		}
		return write(on), nil
	case StringBox:
		return FlagSetVariableValue(name, current, x.String())
	case string:
		if x == "" {
			return current, nil
		}
		base := map[string]bool{}
		for _, item := range strings.Split(current, ",") {
			f, val, _ := strings.Cut(item, "=")
			base[strings.ToLower(f)] = val == "on"
		}
		set, clear, seen := map[string]bool{}, map[string]bool{}, map[string]bool{}
		useDefault := false
		pos := 0
		for _, item := range strings.Split(x, ",") {
			rest := x[pos:]
			pos += len(item) + 1
			if strings.EqualFold(item, "default") {
				if useDefault {
					return refuse(rest)
				}
				useDefault = true
				continue
			}
			f, val, ok := strings.Cut(item, "=")
			f = strings.ToLower(f)
			if _, known := defOn[f]; !ok || !known || seen[f] {
				return refuse(rest)
			}
			seen[f] = true
			switch strings.ToLower(val) {
			case "on":
				set[f] = true
			case "off":
				clear[f] = true
			case "default":
				if defOn[f] {
					set[f] = true
				} else {
					clear[f] = true
				}
			default:
				return refuse(rest)
			}
		}
		if useDefault {
			base = defOn
		}
		on := map[string]bool{}
		for _, f := range flags {
			on[f] = (base[f] && !clear[f]) || set[f]
		}
		return write(on), nil
	}
	return v, nil
}

// BlockEncryptionModeValue checks a value SET assigns to
// block_encryption_mode: aes-128, aes-192 or aes-256 with a mode MySQL
// takes, any case, stored in lower case (1231 otherwise).
func BlockEncryptionModeValue(name string, v interface{}) (interface{}, error) {
	if bareSystemVariable(name) != "block_encryption_mode" {
		return v, nil
	}
	text, ok := v.(string)
	if sb, isBox := v.(StringBox); isBox {
		text, ok = sb.String(), true
	}
	if !ok {
		if v == nil {
			return nil, fmt.Errorf("Variable 'block_encryption_mode' can't be set to the value of 'NULL'") //nolint:staticcheck // MySQL's message (1231)
		}
		return v, nil
	}
	low := strings.ToLower(text)
	if key, mode, found := strings.Cut(strings.TrimPrefix(low, "aes-"), "-"); found && strings.HasPrefix(low, "aes-") {
		switch key {
		case "128", "192", "256":
			switch mode {
			case "ecb", "cbc", "cfb1", "cfb8", "cfb128", "ofb":
				return low, nil
			}
		}
	}
	return nil, fmt.Errorf("Variable 'block_encryption_mode' can't be set to the value of '%s'", errConvText(text)) //nolint:staticcheck // MySQL's message (1231)
}

// SystemVariableDefaultText is MySQL 8.4's default of a text system
// variable, "" for others.
func SystemVariableDefaultText(name string) string {
	s, _ := mysqlVariableDefaults[bareSystemVariable(name)].(string)
	return s
}

// VariableScopeError is MySQL's error for a SET of system variable name
// in scope ("" or SESSION/LOCAL, GLOBAL, PERSIST, PERSIST_ONLY) that the
// variable does not take, checked before its value: 1238 for a read-only
// variable (PERSIST_ONLY may set it), 1228 for a session variable set
// GLOBAL or PERSIST, 1229 for a global variable set in the session.
func VariableScopeError(name, scope string) error {
	n := bareSystemVariable(name)
	global := scope == "GLOBAL" || scope == "PERSIST" || scope == "PERSIST_ONLY"
	switch {
	case mysqlReadOnlyVariables[n] && scope != "PERSIST_ONLY":
		return fmt.Errorf("Variable '%s' is a read only variable", n) //nolint:staticcheck // MySQL's message (1238)
	case global && mysqlSessionOnlyVariables[n]:
		return fmt.Errorf("Variable '%s' is a SESSION variable and can't be used with SET GLOBAL", n) //nolint:staticcheck // MySQL's message (1228)
	case !global && mysqlGlobalOnlyVariables[n]:
		return fmt.Errorf("Variable '%s' is a GLOBAL variable and should be set with SET GLOBAL", n) //nolint:staticcheck // MySQL's message (1229)
	}
	return nil
}

// CharsetCollationVariableValue checks a value SET assigns to
// character_set_server/_database/_filesystem (a character set, 1115
// otherwise; utf8 is utf8mb3), collation_connection/_server/_database (a
// collation, 1273 otherwise; utf8_x is utf8mb3_x) or
// default_collation_for_utf8mb4 (utf8mb4_0900_ai_ci or
// utf8mb4_general_ci, 3721 for another collation), returning MySQL's
// name; NULL is 1231. A DOUBLE variable refuses text (1232). Integers
// (collation ids) are read by the engine first.
func CharsetCollationVariableValue(name string, v interface{}) (interface{}, error) {
	n := bareSystemVariable(name)
	if sb, ok := v.(StringBox); ok {
		v = sb.String()
	}
	text, isText := v.(string)
	if SystemVariableKind(n) == 'd' && isText {
		return nil, fmt.Errorf("Incorrect argument type to variable '%s'", n) //nolint:staticcheck // MySQL's message (1232)
	}
	collation := func(t string) (string, bool) {
		low := strings.ToLower(strings.TrimSpace(t))
		if rest, ok := strings.CutPrefix(low, "utf8_"); ok {
			low = "utf8mb3_" + rest
		}
		for _, c := range mysqlCollations {
			if c.name == low {
				return low, true
			}
		}
		return "", false
	}
	switch n {
	case "character_set_server", "character_set_database", "character_set_filesystem",
		"collation_connection", "collation_server", "collation_database", "default_collation_for_utf8mb4":
	default:
		return v, nil
	}
	if v == nil {
		return nil, fmt.Errorf("Variable '%s' can't be set to the value of 'NULL'", n) //nolint:staticcheck // MySQL's message (1231)
	}
	if !isText {
		return v, nil
	}
	switch n {
	case "character_set_server", "character_set_database", "character_set_filesystem":
		low := strings.ToLower(strings.TrimSpace(text))
		if low == "utf8" {
			low = "utf8mb3"
		}
		for _, cs := range mysqlCharacterSets {
			if cs.name == low {
				return low, nil
			}
		}
		return nil, fmt.Errorf("Unknown character set: '%s'", text) //nolint:staticcheck // MySQL's message (1115)
	case "default_collation_for_utf8mb4":
		c, ok := collation(text)
		if !ok {
			return nil, fmt.Errorf("Unknown collation: '%s'", text) //nolint:staticcheck // MySQL's message (1273)
		}
		if c != "utf8mb4_0900_ai_ci" && c != "utf8mb4_general_ci" {
			return nil, fmt.Errorf("Invalid default collation %s: utf8mb4_0900_ai_ci or utf8mb4_general_ci expected", c) //nolint:staticcheck // MySQL's message (3721)
		}
		return c, nil
	}
	c, ok := collation(text)
	if !ok {
		return nil, fmt.Errorf("Unknown collation: '%s'", text) //nolint:staticcheck // MySQL's message (1273)
	}
	return c, nil
}

// VariableReadScopeError is MySQL's 1238 for @@SESSION.x (or @@LOCAL.x)
// of a global variable and @@GLOBAL.x of a session-only one.
func VariableReadScopeError(name string) error {
	up := strings.ToUpper(strings.TrimPrefix(strings.TrimSpace(name), "@@"))
	n := bareSystemVariable(name)
	switch {
	case (strings.HasPrefix(up, "SESSION.") || strings.HasPrefix(up, "LOCAL.")) && mysqlGlobalScopeVariables[n]:
		return fmt.Errorf("Variable '%s' is a GLOBAL variable", n) //nolint:staticcheck // MySQL's message (1238)
	case strings.HasPrefix(up, "GLOBAL.") && mysqlSessionOnlyVariables[n]:
		return fmt.Errorf("Variable '%s' is a SESSION variable", n) //nolint:staticcheck // MySQL's message (1238)
	}
	return nil
}
