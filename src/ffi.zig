const std = @import("std");
const handlers = @import("handlers/handlers.zig");

extern fn duck_stop_requested() c_int;

fn stopRequested() bool {
    return duck_stop_requested() != 0;
}

fn span(p: [*:0]const u8) []const u8 {
    return std.mem.span(p);
}

pub export fn duck_replicator_run(
    conn: [*:0]const u8,
    slot: [*:0]const u8,
    publication: [*:0]const u8,
    tables: [*:0]const u8,
    partitions: [*:0]const u8,
    bindings: [*:0]const u8,
    db_path: [*:0]const u8,
    sql_listen: ?[*:0]const u8,
    token: ?[*:0]const u8,
    group_rows: c_int,
    duckdb_only: c_int,
    enc_key: ?[*:0]const u8,
    delay_stream: c_int,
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
        .sql_listen = if (sql_listen) |p| span(p) else null,
        .token = if (token) |p| span(p) else null,
        .should_stop = stopRequested,
        .duckdb_only = duckdb_only != 0,
        .enc_key = if (enc_key) |p| span(p) else "",
        .delay_stream = delay_stream != 0,
    }) catch return 1;
    return 0;
}
