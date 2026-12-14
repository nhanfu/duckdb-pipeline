const std = @import("std");
const config = @import("config.zig");
const format = @import("format.zig");
const record = @import("record.zig");
const replay = @import("replay.zig");
const upstream = @import("upstream.zig");
const sync = @import("sync.zig");
const snapshot = @import("snapshot.zig");
const token = @import("token.zig");
const wire = @import("wire.zig");
const endpoint = @import("endpoint.zig");
const tls = @import("tls.zig");

pub const version = "0.1.0";

const gpa = std.heap.c_allocator;

pub fn main(init: std.process.Init) !void {
    const argv = try init.minimal.args.toSlice(init.arena.allocator());
    if (argv.len < 2) {
        std.debug.print("usage: duck-node [run|sync] <config file>\n", .{});
        std.process.exit(2);
    }
    const run_mode = std.mem.eql(u8, argv[1], "run");
    const sync_mode = std.mem.eql(u8, argv[1], "sync");
    const with_cmd = run_mode or sync_mode;
    if (with_cmd and argv.len < 3) {
        std.debug.print("usage: duck-node [run|sync] <config file>\n", .{});
        std.process.exit(2);
    }
    const path = if (with_cmd) argv[2] else argv[1];
    const text = std.Io.Dir.cwd().readFileAlloc(init.io, path, init.arena.allocator(), .limited(1 << 20)) catch |e| {
        std.debug.print("duck-node: cannot read {s}: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    const cfg = config.parse(text) catch |e| {
        std.debug.print("duck-node: {s}: bad config: {s}\n", .{ path, @errorName(e) });
        std.process.exit(1);
    };
    if (run_mode) {
        runNode(init.io, cfg) catch |e| {
            std.debug.print("duck-node: run failed: {s}\n", .{@errorName(e)});
            std.process.exit(1);
        };
        return;
    }
    if (sync_mode) {
        const pos = syncOnce(init.io, cfg) catch |e| {
            std.debug.print("duck-node: sync failed: {s}\n", .{@errorName(e)});
            std.process.exit(1);
        };
        std.debug.print("duck-node {s}: replayed the upstream log to position {d} into {s}\n", .{ version, pos, cfg.data_file });
        return;
    }
    std.debug.print("duck-node {s}: config ok, read endpoint {s}:{d} (format {d}); use `run` to serve\n", .{
        version, cfg.read_listen_host, cfg.read_listen_port, format.log_format_version,
    });
}

fn fetchKey(io: std.Io, cfg: config.Config) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const info = try a.allocSentinel(u8, cfg.upstream.len, 0);
    @memcpy(info[0..cfg.upstream.len], cfg.upstream);
    _ = io;
    const conn = try upstream.Conn.open(info);
    defer conn.close();
    return gpa.dupe(u8, try conn.keyHex(a));
}

fn syncOnce(io: std.Io, cfg: config.Config) !u64 {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const start = try sync.prepare(io, arena.allocator(), cfg);
    const key_hex = try fetchKey(io, cfg);
    defer gpa.free(key_hex);
    const db = try replay.Replay.openDb(cfg.data_file, key_hex);
    var db_handle = db;
    defer replay.Replay.closeDb(&db_handle);
    var rp = replay.Replay.attached(db);
    defer rp.close();
    var warena = std.heap.ArenaAllocator.init(gpa);
    defer warena.deinit();
    var w = try sync.Writer.open(io, &warena, cfg, start);
    defer w.close();
    var applied = std.atomic.Value(u64).init(start);
    while (true) {
        const n = try w.step(&rp, &applied);
        if (n == 0 and w.pending.items.len == 0) break;
    }
    if (w.pending.items.len != 0) return error.Unresolved;
    return applied.load(.acquire);
}

fn writerLoop(io: std.Io, w: *sync.Writer, rp: *replay.Replay, applied: *std.atomic.Value(u64)) void {
    while (true) {
        const n = w.step(rp, applied) catch |e| {
            std.debug.print("duck-node: replay stopped for now: {s}\n", .{@errorName(e)});
            io.sleep(.fromMilliseconds(1000), .real) catch {};
            continue;
        };
        if (n == 0) io.sleep(.fromMilliseconds(200), .real) catch {};
    }
}

/// One process: the writer replays the upstream's log into the database, and the read endpoint
/// serves clients from the same database instance.
fn runNode(io: std.Io, cfg: config.Config) !void {
    if (cfg.read_tls_cert.len == 0) return error.TlsRequired;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const tok = endpoint.loadToken(io, a, cfg.read_token_file) catch |e| {
        std.debug.print("duck-node: the read endpoint needs a token in duck.read_token_file: {s}\n", .{@errorName(e)});
        return e;
    };
    const start = try sync.prepare(io, a, cfg);
    const key_hex = try fetchKey(io, cfg);
    defer gpa.free(key_hex);
    var db = try replay.Replay.openDb(cfg.data_file, key_hex);
    defer replay.Replay.closeDb(&db);

    var applied = std.atomic.Value(u64).init(start);
    var rp = replay.Replay.attached(db);
    defer rp.close();
    var warena = std.heap.ArenaAllocator.init(gpa);
    defer warena.deinit();
    var w = try sync.Writer.open(io, &warena, cfg, start);
    defer w.close();
    _ = try std.Thread.spawn(.{}, writerLoop, .{ io, &w, &rp, &applied });

    var shared = endpoint.Shared{
        .db = db,
        .applied = &applied,
        .token = tok,
        .max_conn = cfg.read_max_connections,
        .idle_ms = cfg.read_idle_timeout_s * 1000,
    };
    std.debug.print("duck-node {s}: running from log position {d}\n", .{ version, start });
    try endpoint.serve(io, cfg, &shared);
}

test {
    _ = config;
    _ = format;
    _ = record;
    _ = replay;
    _ = upstream;
    _ = sync;
    _ = snapshot;
    _ = token;
    _ = wire;
    _ = endpoint;
    _ = tls;
}
