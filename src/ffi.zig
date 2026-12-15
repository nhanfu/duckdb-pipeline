const std = @import("std");
const handlers = @import("handlers/handlers.zig");
const replog = @import("common/replog.zig");

extern fn duck_stop_requested() c_int;

fn stopRequested() bool {
    return duck_stop_requested() != 0;
}

fn span(p: [*:0]const u8) []const u8 {
    return std.mem.span(p);
}

/// Sets the duck log and replica settings before duck_replicator_run.
pub export fn duck_repl_configure(
    log: c_int,
    keep_mb: u64,
    lock_timeout_ms: c_int,
    sync_replicas: c_int,
    sync_timeout_ms: c_int,
    standby: c_int,
    primary_conninfo: ?[*:0]const u8,
    log_source_conninfo: ?[*:0]const u8,
    max_replicas: c_int,
) void {
    replog.settings = .{
        .log = log != 0,
        .keep_bytes = keep_mb * 1024 * 1024,
        .lock_timeout_ms = @intCast(@max(lock_timeout_ms, 0)),
        .sync_replicas = @intCast(@max(sync_replicas, 0)),
        .sync_timeout_ms = @intCast(@max(sync_timeout_ms, 0)),
        .standby = standby != 0,
        .primary_conninfo = if (primary_conninfo) |p| std.heap.c_allocator.dupe(u8, span(p)) catch "" else "",
        .log_source_conninfo = if (log_source_conninfo) |p| std.heap.c_allocator.dupe(u8, span(p)) catch "" else "",
        .max_replicas = @intCast(std.math.clamp(max_replicas, 1, 4096)),
        .sync_strict = g_sync_now != null,
    };
    replog.sync_replicas_now = g_sync_now;
    replog.should_stop = g_stop_now;
}

/// The extension's current duck.sync_replicas (it changes on a configuration reload) and its
/// stop check: commits then wait for their standbys as Postgres's synchronous_standby_names
/// does. Called before duck_repl_configure.
var g_sync_now: ?*const fn () callconv(.c) c_int = null;
var g_stop_now: ?*const fn () callconv(.c) c_int = null;
pub export fn duck_repl_set_sync_source(sync_now: ?*const fn () callconv(.c) c_int, stop_now: ?*const fn () callconv(.c) c_int) void {
    g_sync_now = sync_now;
    g_stop_now = stop_now;
}

/// The extension's check for "still a hot standby" (RecoveryInProgress), used by replicas to
/// notice a promotion.
pub export fn duck_repl_set_recovery_check(f: ?*const fn () callconv(.c) c_int) void {
    replog.in_recovery = f;
}

pub export fn duck_replicator_run(
    conn: [*:0]const u8,
    slot: [*:0]const u8,
    publication: [*:0]const u8,
    tables: [*:0]const u8,
    partitions: [*:0]const u8,
    bindings: [*:0]const u8,
    db_path: [*:0]const u8,
    group_rows: c_int,
    wtdo: c_int,
    enc_key: ?[*:0]const u8,
    delay_stream: c_int,
    memory_budget: u64,
) c_int {
    handlers.run(.{
        .conn = span(conn),
        .slot = span(slot),
        .pub_name = span(publication),
        .tables_spec = span(tables),
        .partitions_spec = span(partitions),
        .bindings_spec = span(bindings),
        .db_path = span(db_path),
        .group_max = @intCast(group_rows),
        .endpos = std.math.maxInt(u64),
        .should_stop = stopRequested,
        .wtdo = wtdo != 0,
        .enc_key = if (enc_key) |p| span(p) else "",
        .delay_stream = delay_stream != 0,
        .memory_budget = memory_budget,
    }) catch return 1;
    return 0;
}
