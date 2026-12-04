//! Phần lõi thuần Zig của hệ thống đồng bộ Postgres -> DuckDB (ADR 0002).
//! Không phụ thuộc libpq, hiredis hay libduckdb: các lớp I/O sẽ gắn vào sau.
pub const lsn = @import("lsn.zig");
pub const pgoutput = @import("pgoutput.zig");
pub const sqlgen = @import("sqlgen.zig");
pub const typemap = @import("typemap.zig");
pub const ddl = @import("ddl.zig");
pub const txbatch = @import("txbatch.zig");
pub const redis = @import("redis.zig");
pub const node = @import("node.zig");
pub const dispatcher = @import("dispatcher.zig");
pub const relay = @import("relay.zig");
pub const bootstrap = @import("bootstrap.zig");
pub const pipeline = @import("pipeline.zig");
pub const route = @import("route.zig");
pub const resp = @import("resp.zig");
pub const event = @import("event.zig");
pub const ack = @import("ack.zig");
pub const config = @import("config.zig");
pub const yaml = @import("yaml.zig");
pub const appconfig = @import("appconfig.zig");
pub const scope = @import("scope.zig");
pub const ctl = @import("ctl.zig");
const c = @import("c");
test "translate-c hoạt động" {
    const std = @import("std");
    var db: c.duckdb_database = null;
    try std.testing.expect(c.duckdb_open(null, &db) == c.DuckDBSuccess);
    c.duckdb_close(&db);
    try std.testing.expect(c.PQlibVersion() > 0);
}

test {
    @import("std").testing.refAllDecls(@This());
}
