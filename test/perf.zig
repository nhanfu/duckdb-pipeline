comptime {
    _ = @import("perf/copy_csv_duckdb_only_throughput.zig");
    _ = @import("perf/duck_log_commit_overhead.zig");
    _ = @import("perf/duck_replica_lag.zig");
    _ = @import("perf/duck_replica_lag_rate.zig");
    _ = @import("perf/duck_replica_fanout_latency.zig");
    _ = @import("perf/copy_csv_throughput.zig");
    _ = @import("perf/copy_partition_duckdb_only_throughput.zig");
    _ = @import("perf/copy_partition_replication_throughput.zig");
    _ = @import("perf/duckdb_only_charge_discharge.zig");
    _ = @import("perf/endpoint_count_latency.zig");
    _ = @import("perf/partition_charge_discharge.zig");
    _ = @import("perf/snapshot_throughput_appender.zig");
    _ = @import("perf/stream_insert_throughput_appender.zig");
    _ = @import("perf/stream_mixed_dml_throughput_sql.zig");
    _ = @import("perf/stream_scattered_keys_sql.zig");
}
