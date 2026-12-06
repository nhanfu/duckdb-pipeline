const std = @import("std");
const Allocator = std.mem.Allocator;

const magic = "PAR1";

const t_bool_true: u8 = 1;
const t_bool_false: u8 = 2;
const t_byte: u8 = 3;
const t_i16: u8 = 4;
const t_i32: u8 = 5;
const t_i64: u8 = 6;
const t_double: u8 = 7;
const t_binary: u8 = 8;
const t_list: u8 = 9;
const t_set: u8 = 10;
const t_map: u8 = 11;
const t_struct: u8 = 12;

const ty_int64: i32 = 2;
const ty_byte_array: i32 = 6;
const enc_plain: i32 = 0;
const enc_rle: i32 = 3;
const codec_uncompressed: i32 = 0;
const page_data: i32 = 0;
const rep_required: i32 = 0;

pub const Error = error{ BadParquet, OutOfMemory };

pub const Values = union(enum) {
    i64s: []const i64,
    blobs: []const []const u8,

    fn len(self: Values) usize {
        return switch (self) {
            .i64s => |v| v.len,
            .blobs => |v| v.len,
        };
    }
};

pub const Field = struct { name: []const u8, values: Values };

const Tw = struct {
    gpa: Allocator,
    out: std.ArrayList(u8) = .empty,
    stack: [16]i16 = undefined,
    depth: usize = 0,
    last: i16 = 0,

    fn deinit(self: *Tw) void {
        self.out.deinit(self.gpa);
    }

    fn byte(self: *Tw, b: u8) Error!void {
        self.out.append(self.gpa, b) catch return error.OutOfMemory;
    }

    fn varint(self: *Tw, v: u64) Error!void {
        var x = v;
        while (x >= 0x80) : (x >>= 7) try self.byte(@intCast((x & 0x7f) | 0x80));
        try self.byte(@intCast(x));
    }

    fn zigzag(self: *Tw, v: i64) Error!void {
        try self.varint(@bitCast((v << 1) ^ (v >> 63)));
    }

    fn field(self: *Tw, id: i16, t: u8) Error!void {
        const d = id - self.last;
        if (d > 0 and d <= 15) {
            try self.byte((@as(u8, @intCast(d)) << 4) | t);
        } else {
            try self.byte(t);
            try self.zigzag(id);
        }
        self.last = id;
    }

    fn i32f(self: *Tw, id: i16, v: i32) Error!void {
        try self.field(id, t_i32);
        try self.zigzag(v);
    }

    fn i64f(self: *Tw, id: i16, v: i64) Error!void {
        try self.field(id, t_i64);
        try self.zigzag(v);
    }

    fn binf(self: *Tw, id: i16, s: []const u8) Error!void {
        try self.field(id, t_binary);
        try self.bin(s);
    }

    fn bin(self: *Tw, s: []const u8) Error!void {
        try self.varint(s.len);
        self.out.appendSlice(self.gpa, s) catch return error.OutOfMemory;
    }

    fn listf(self: *Tw, id: i16, elem: u8, n: usize) Error!void {
        try self.field(id, t_list);
        try self.listHead(elem, n);
    }

    fn listHead(self: *Tw, elem: u8, n: usize) Error!void {
        if (n < 15) {
            try self.byte((@as(u8, @intCast(n)) << 4) | elem);
        } else {
            try self.byte(0xf0 | elem);
            try self.varint(n);
        }
    }

    fn structf(self: *Tw, id: i16) Error!void {
        try self.field(id, t_struct);
        self.enter();
    }

    fn enter(self: *Tw) void {
        self.stack[self.depth] = self.last;
        self.depth += 1;
        self.last = 0;
    }

    fn end(self: *Tw) Error!void {
        try self.byte(0);
        self.depth -= 1;
        self.last = self.stack[self.depth];
    }
};

fn pageHeader(tw: *Tw, uncompressed: usize, num_values: usize) Error!void {
    tw.enter();
    try tw.i32f(1, page_data);
    try tw.i32f(2, @intCast(uncompressed));
    try tw.i32f(3, @intCast(uncompressed));
    try tw.structf(5);
    try tw.i32f(1, @intCast(num_values));
    try tw.i32f(2, enc_plain);
    try tw.i32f(3, enc_rle);
    try tw.i32f(4, enc_rle);
    try tw.end();
    try tw.end();
}

fn physType(v: Values) i32 {
    return switch (v) {
        .i64s => ty_int64,
        .blobs => ty_byte_array,
    };
}

fn encodePage(gpa: Allocator, out: *std.ArrayList(u8), v: Values) Error!void {
    switch (v) {
        .i64s => |xs| {
            for (xs) |x| {
                var b: [8]u8 = undefined;
                std.mem.writeInt(i64, &b, x, .little);
                out.appendSlice(gpa, &b) catch return error.OutOfMemory;
            }
        },
        .blobs => |bs| {
            for (bs) |s| {
                var b: [4]u8 = undefined;
                std.mem.writeInt(u32, &b, @intCast(s.len), .little);
                out.appendSlice(gpa, &b) catch return error.OutOfMemory;
                out.appendSlice(gpa, s) catch return error.OutOfMemory;
            }
        },
    }
}

const Chunk = struct { offset: usize, size: usize };

pub fn encode(gpa: Allocator, fields: []const Field) Error![]u8 {
    const rows: usize = if (fields.len == 0) 0 else fields[0].values.len();
    for (fields) |f| if (f.values.len() != rows) return error.BadParquet;

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    out.appendSlice(gpa, magic) catch return error.OutOfMemory;

    const chunks = try gpa.alloc(Chunk, fields.len);
    defer gpa.free(chunks);
    var total: usize = 0;
    for (fields, 0..) |f, i| {
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(gpa);
        try encodePage(gpa, &body, f.values);
        var tw = Tw{ .gpa = gpa };
        defer tw.deinit();
        try pageHeader(&tw, body.items.len, rows);
        const off = out.items.len;
        out.appendSlice(gpa, tw.out.items) catch return error.OutOfMemory;
        out.appendSlice(gpa, body.items) catch return error.OutOfMemory;
        chunks[i] = .{ .offset = off, .size = tw.out.items.len + body.items.len };
        total += chunks[i].size;
    }

    var tw = Tw{ .gpa = gpa };
    defer tw.deinit();
    try tw.i32f(1, 1);
    try tw.listf(2, t_struct, fields.len + 1);
    tw.enter();
    try tw.binf(4, "schema");
    try tw.i32f(5, @intCast(fields.len));
    try tw.end();
    for (fields) |f| {
        tw.enter();
        try tw.i32f(1, physType(f.values));
        try tw.i32f(3, rep_required);
        try tw.binf(4, f.name);
        try tw.end();
    }
    try tw.i64f(3, @intCast(rows));
    try tw.listf(4, t_struct, 1);
    tw.enter();
    try tw.listf(1, t_struct, fields.len);
    for (fields, 0..) |f, i| {
        tw.enter();
        try tw.i64f(2, @intCast(chunks[i].offset));
        try tw.structf(3);
        try tw.i32f(1, physType(f.values));
        try tw.listf(2, t_i32, 1);
        try tw.zigzag(enc_plain);
        try tw.listf(3, t_binary, 1);
        try tw.bin(f.name);
        try tw.i32f(4, codec_uncompressed);
        try tw.i64f(5, @intCast(rows));
        try tw.i64f(6, @intCast(chunks[i].size));
        try tw.i64f(7, @intCast(chunks[i].size));
        try tw.i64f(9, @intCast(chunks[i].offset));
        try tw.end();
        try tw.end();
    }
    try tw.i64f(2, @intCast(total));
    try tw.i64f(3, @intCast(rows));
    try tw.end();
    try tw.binf(6, "duck");
    try tw.byte(0);

    out.appendSlice(gpa, tw.out.items) catch return error.OutOfMemory;
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(tw.out.items.len), .little);
    out.appendSlice(gpa, &lb) catch return error.OutOfMemory;
    out.appendSlice(gpa, magic) catch return error.OutOfMemory;
    return out.toOwnedSlice(gpa) catch return error.OutOfMemory;
}

pub const Decoded = struct {
    names: [][]const u8,
    values: []Values,
};

const Rd = struct {
    b: []const u8,
    pos: usize = 0,
    last: i16 = 0,

    fn byte(self: *Rd) Error!u8 {
        if (self.pos >= self.b.len) return error.BadParquet;
        self.pos += 1;
        return self.b[self.pos - 1];
    }

    fn varint(self: *Rd) Error!u64 {
        var shift: u6 = 0;
        var v: u64 = 0;
        while (true) {
            const b = try self.byte();
            if (shift >= 64) return error.BadParquet;
            v |= @as(u64, b & 0x7f) << shift;
            if (b & 0x80 == 0) return v;
            shift += 7;
        }
    }

    fn zigzag(self: *Rd) Error!i64 {
        const u = try self.varint();
        return @as(i64, @bitCast(u >> 1)) ^ -@as(i64, @bitCast(u & 1));
    }

    fn bytes(self: *Rd, n: usize) Error![]const u8 {
        if (n > self.b.len - self.pos) return error.BadParquet;
        self.pos += n;
        return self.b[self.pos - n .. self.pos];
    }

    fn bin(self: *Rd) Error![]const u8 {
        const n = try self.varint();
        if (n > self.b.len) return error.BadParquet;
        return self.bytes(@intCast(n));
    }

    fn skip(self: *Rd, t: u8) Error!void {
        switch (t) {
            t_bool_true, t_bool_false => {},
            t_byte => _ = try self.byte(),
            t_i16, t_i32, t_i64 => _ = try self.varint(),
            t_double => _ = try self.bytes(8),
            t_binary => _ = try self.bin(),
            t_list, t_set => {
                const h = try self.byte();
                const elem = h & 0x0f;
                var n: u64 = h >> 4;
                if (n == 15) n = try self.varint();
                var i: u64 = 0;
                while (i < n) : (i += 1) try self.skip(elem);
            },
            t_map => {
                const n = try self.varint();
                if (n > 0) {
                    const kv = try self.byte();
                    var i: u64 = 0;
                    while (i < n) : (i += 1) {
                        try self.skip(kv >> 4);
                        try self.skip(kv & 0x0f);
                    }
                }
            },
            t_struct => {
                const saved = self.last;
                self.last = 0;
                while (try self.field()) |f| try self.skip(f.t);
                self.last = saved;
            },
            else => return error.BadParquet,
        }
    }

    const Fh = struct { id: i16, t: u8 };

    fn field(self: *Rd) Error!?Fh {
        const h = try self.byte();
        if (h == 0) return null;
        const t = h & 0x0f;
        const d = h >> 4;
        const id: i16 = if (d == 0) @intCast(try self.zigzag()) else self.last + @as(i16, d);
        self.last = id;
        return .{ .id = id, .t = t };
    }

    fn int(self: *Rd, t: u8) Error!i64 {
        if (t == t_byte) return @as(i8, @bitCast(try self.byte()));
        return self.zigzag();
    }

    fn listHead(self: *Rd) Error!struct { n: usize, elem: u8 } {
        const h = try self.byte();
        var n: u64 = h >> 4;
        if (n == 15) n = try self.varint();
        if (n > self.b.len) return error.BadParquet;
        return .{ .n = @intCast(n), .elem = h & 0x0f };
    }
};

const Meta = struct {
    name: []const u8 = "",
    ptype: i32 = 0,
    codec: i32 = -1,
    num_values: i64 = 0,
    data_page_offset: i64 = -1,
};

fn beginStruct(r: *Rd) i16 {
    const saved = r.last;
    r.last = 0;
    return saved;
}

fn endStruct(r: *Rd, saved: i16) void {
    r.last = saved;
}

fn readColumnMeta(r: *Rd) Error!Meta {
    const sv = beginStruct(r);
    defer endStruct(r, sv);
    var m = Meta{};
    while (try r.field()) |f| switch (f.id) {
        1 => m.ptype = @intCast(try r.int(f.t)),
        3 => {
            const lh = try r.listHead();
            if (lh.n != 1) return error.BadParquet;
            m.name = try r.bin();
        },
        4 => m.codec = @intCast(try r.int(f.t)),
        5 => m.num_values = try r.int(f.t),
        9 => m.data_page_offset = try r.int(f.t),
        else => try r.skip(f.t),
    };
    return m;
}

fn readColumnChunk(r: *Rd) Error!Meta {
    const sv = beginStruct(r);
    defer endStruct(r, sv);
    var meta: ?Meta = null;
    while (try r.field()) |f| switch (f.id) {
        3 => meta = try readColumnMeta(r),
        else => try r.skip(f.t),
    };
    return meta orelse error.BadParquet;
}

fn readRowGroup(r: *Rd, arena: Allocator) Error![]Meta {
    const sv = beginStruct(r);
    defer endStruct(r, sv);
    var cols: std.ArrayList(Meta) = .empty;
    while (try r.field()) |f| switch (f.id) {
        1 => {
            const lh = try r.listHead();
            for (0..lh.n) |_| try cols.append(arena, try readColumnChunk(r));
        },
        else => try r.skip(f.t),
    };
    return cols.toOwnedSlice(arena) catch error.OutOfMemory;
}

const Footer = struct {
    names: [][]const u8,
    groups: [][]Meta,
};

fn readSchemaElement(r: *Rd) Error!struct { name: []const u8, root: bool } {
    const sv = beginStruct(r);
    defer endStruct(r, sv);
    var name: []const u8 = "";
    var root = false;
    while (try r.field()) |f| switch (f.id) {
        4 => name = try r.bin(),
        5 => {
            _ = try r.int(f.t);
            root = true;
        },
        else => try r.skip(f.t),
    };
    return .{ .name = name, .root = root };
}

fn readFooter(arena: Allocator, b: []const u8) Error!Footer {
    var r = Rd{ .b = b };
    var names: std.ArrayList([]const u8) = .empty;
    var groups: std.ArrayList([]Meta) = .empty;
    while (try r.field()) |fh| switch (fh.id) {
        2 => {
            const lh = try r.listHead();
            for (0..lh.n) |_| {
                const el = try readSchemaElement(&r);
                if (!el.root) try names.append(arena, el.name);
            }
        },
        4 => {
            const lh = try r.listHead();
            for (0..lh.n) |_| try groups.append(arena, try readRowGroup(&r, arena));
        },
        else => try r.skip(fh.t),
    };
    return .{ .names = try names.toOwnedSlice(arena), .groups = try groups.toOwnedSlice(arena) };
}

const PageHdr = struct { ty: i32 = -1, usize_: i64 = -1, csize: i64 = -1, nv: i64 = -1, enc: i32 = -1 };

fn readPageHeader(r: *Rd) Error!PageHdr {
    const sv = beginStruct(r);
    defer endStruct(r, sv);
    var h = PageHdr{};
    while (try r.field()) |f| switch (f.id) {
        1 => h.ty = @intCast(try r.int(f.t)),
        2 => h.usize_ = try r.int(f.t),
        3 => h.csize = try r.int(f.t),
        5 => {
            const dv = beginStruct(r);
            defer endStruct(r, dv);
            while (try r.field()) |df| switch (df.id) {
                1 => h.nv = try r.int(df.t),
                2 => h.enc = @intCast(try r.int(df.t)),
                else => try r.skip(df.t),
            };
        },
        else => try r.skip(f.t),
    };
    return h;
}

pub fn decode(arena: Allocator, b: []const u8) Error!Decoded {
    if (b.len < 12 or !std.mem.eql(u8, b[0..4], magic) or !std.mem.eql(u8, b[b.len - 4 ..], magic)) return error.BadParquet;
    const flen: usize = std.mem.readInt(u32, b[b.len - 8 ..][0..4], .little);
    if (flen > b.len - 12) return error.BadParquet;
    const foot = try readFooter(arena, b[b.len - 8 - flen .. b.len - 8]);

    const ncols = foot.names.len;
    if (foot.groups.len == 0 and ncols != 0) return error.BadParquet;
    const kinds: []Meta = if (foot.groups.len == 0) &.{} else foot.groups[0];
    if (foot.groups.len > 0 and kinds.len != ncols) return error.BadParquet;

    const ints = try arena.alloc(std.ArrayList(i64), ncols);
    const blobs = try arena.alloc(std.ArrayList([]const u8), ncols);
    for (ints, blobs) |*ci, *cb| {
        ci.* = .empty;
        cb.* = .empty;
    }

    for (foot.groups) |g| {
        if (g.len != ncols) return error.BadParquet;
        for (g, 0..) |m, c| {
            if (m.codec != codec_uncompressed or m.data_page_offset < 0 or m.num_values < 0) return error.BadParquet;
            if (m.ptype != kinds[c].ptype) return error.BadParquet;
            const n: usize = @intCast(m.num_values);
            const start: usize = @intCast(m.data_page_offset);
            if (start >= b.len) return error.BadParquet;
            var pr = Rd{ .b = b[start..] };
            const h = try readPageHeader(&pr);
            if (h.ty != page_data or h.enc != enc_plain or h.nv != m.num_values) return error.BadParquet;
            if (h.csize != h.usize_ or h.csize < 0) return error.BadParquet;
            const body_start = start + pr.pos;
            const size: usize = @intCast(h.csize);
            if (size > b.len - body_start) return error.BadParquet;
            const body = b[body_start .. body_start + size];
            switch (m.ptype) {
                ty_int64 => {
                    if (body.len != n * 8) return error.BadParquet;
                    for (0..n) |i| try ints[c].append(arena, std.mem.readInt(i64, body[i * 8 ..][0..8], .little));
                },
                ty_byte_array => {
                    var p: usize = 0;
                    for (0..n) |_| {
                        if (body.len - p < 4) return error.BadParquet;
                        const l: usize = std.mem.readInt(u32, body[p..][0..4], .little);
                        p += 4;
                        if (body.len - p < l) return error.BadParquet;
                        try blobs[c].append(arena, body[p .. p + l]);
                        p += l;
                    }
                    if (p != body.len) return error.BadParquet;
                },
                else => return error.BadParquet,
            }
        }
    }

    const vals = try arena.alloc(Values, ncols);
    for (vals, 0..) |*v, c| {
        const bytes_col = kinds.len > c and kinds[c].ptype == ty_byte_array;
        v.* = if (bytes_col)
            .{ .blobs = try blobs[c].toOwnedSlice(arena) }
        else
            .{ .i64s = try ints[c].toOwnedSlice(arena) };
    }
    return .{ .names = foot.names, .values = vals };
}

test "ghi rồi đọc lại giữ nguyên số và chuỗi" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const seqs = [_]i64{ 1, -2, 9_000_000_000, 0 };
    const msgs = [_][]const u8{ "một", "", "a\x00b", "xyz" };
    const bytes = try encode(std.testing.allocator, &.{
        .{ .name = "seq", .values = .{ .i64s = &seqs } },
        .{ .name = "msg", .values = .{ .blobs = &msgs } },
    });
    defer std.testing.allocator.free(bytes);
    const d = try decode(a, bytes);
    try std.testing.expectEqual(@as(usize, 2), d.names.len);
    try std.testing.expectEqualStrings("seq", d.names[0]);
    try std.testing.expectEqualStrings("msg", d.names[1]);
    try std.testing.expectEqualSlices(i64, &seqs, d.values[0].i64s);
    try std.testing.expectEqual(msgs.len, d.values[1].blobs.len);
    for (msgs, d.values[1].blobs) |m, got| try std.testing.expectEqualStrings(m, got);
}

test "file rỗng và cột rỗng" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const bytes = try encode(std.testing.allocator, &.{.{ .name = "raw", .values = .{ .blobs = &.{} } }});
    defer std.testing.allocator.free(bytes);
    const d = try decode(arena.allocator(), bytes);
    try std.testing.expectEqual(@as(usize, 0), d.values[0].blobs.len);
}

test "từ chối cột không cùng số dòng và file hỏng" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.BadParquet, encode(a, &.{
        .{ .name = "x", .values = .{ .i64s = &.{1} } },
        .{ .name = "y", .values = .{ .i64s = &.{ 1, 2 } } },
    }));
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.BadParquet, decode(arena.allocator(), "PAR1"));
    try std.testing.expectError(error.BadParquet, decode(arena.allocator(), "xxxxxxxxxxxxxxxxxxxx"));
    const good = try encode(a, &.{.{ .name = "x", .values = .{ .i64s = &.{ 7, 8 } } }});
    defer a.free(good);
    var bad = try a.dupe(u8, good);
    defer a.free(bad);
    bad[bad.len - 6] ^= 0x55;
    try std.testing.expectError(error.BadParquet, decode(arena.allocator(), bad[0 .. bad.len - 1]));
}
