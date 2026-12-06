const std = @import("std");
const Allocator = std.mem.Allocator;
const c = @import("c");

pub const Pair = struct { key: []const u8, value: Value };

pub const Value = union(enum) {
    scalar: []const u8,
    seq: []Value,
    map: []Pair,

    pub fn get(self: Value, key: []const u8) ?Value {
        const m = switch (self) {
            .map => |m| m,
            else => return null,
        };
        for (m) |p| if (std.mem.eql(u8, p.key, key)) return p.value;
        return null;
    }
};

pub const Diag = struct {
    line: usize = 0,
    msg: []const u8 = "",
};

pub const Error = error{BadYaml} || Allocator.Error;

const Builder = struct {
    arena: Allocator,
    parser: *c.yaml_parser_t,
    event: c.yaml_event_t,
    diag: *Diag,

    fn next(self: *Builder) Error!void {
        c.yaml_event_delete(&self.event);
        if (c.yaml_parser_parse(self.parser, &self.event) == 0) {
            self.diag.line = self.parser.problem_mark.line + 1;
            const problem: []const u8 = if (self.parser.problem != null)
                std.mem.span(@as([*:0]const u8, @ptrCast(self.parser.problem)))
            else
                "lỗi cú pháp YAML";
            if (self.parser.context != null) {
                const ctx = std.mem.span(@as([*:0]const u8, @ptrCast(self.parser.context)));
                self.diag.msg = std.fmt.allocPrint(self.arena, "{s} ({s})", .{ problem, ctx }) catch problem;
            } else {
                self.diag.msg = self.arena.dupe(u8, problem) catch problem;
            }
            return error.BadYaml;
        }
    }

    fn semantic(self: *Builder, msg: []const u8) Error {
        self.diag.line = self.event.start_mark.line + 1;
        self.diag.msg = msg;
        return error.BadYaml;
    }

    fn node(self: *Builder) Error!Value {
        switch (self.event.type) {
            c.YAML_SCALAR_EVENT => {
                const s = self.event.data.scalar;
                return .{ .scalar = try self.arena.dupe(u8, s.value[0..s.length]) };
            },
            c.YAML_SEQUENCE_START_EVENT => {
                var items: std.ArrayList(Value) = .empty;
                while (true) {
                    try self.next();
                    if (self.event.type == c.YAML_SEQUENCE_END_EVENT) break;
                    try items.append(self.arena, try self.node());
                }
                return .{ .seq = try items.toOwnedSlice(self.arena) };
            },
            c.YAML_MAPPING_START_EVENT => {
                var pairs: std.ArrayList(Pair) = .empty;
                while (true) {
                    try self.next();
                    if (self.event.type == c.YAML_MAPPING_END_EVENT) break;
                    const key = switch (try self.node()) {
                        .scalar => |s| s,
                        else => return self.semantic("khóa phải là chuỗi"),
                    };
                    for (pairs.items) |p| if (std.mem.eql(u8, p.key, key)) return self.semantic("trùng khóa");
                    try self.next();
                    try pairs.append(self.arena, .{ .key = key, .value = try self.node() });
                }
                return .{ .map = try pairs.toOwnedSlice(self.arena) };
            },
            c.YAML_ALIAS_EVENT => return self.semantic("không hỗ trợ alias"),
            else => return self.semantic("cấu trúc không hợp lệ"),
        }
    }
};

pub fn parse(arena: Allocator, text: []const u8, diag: *Diag) Error!Value {
    var parser: c.yaml_parser_t = undefined;
    if (c.yaml_parser_initialize(&parser) == 0) return error.OutOfMemory;
    defer c.yaml_parser_delete(&parser);
    c.yaml_parser_set_input_string(&parser, text.ptr, text.len);
    var b = Builder{ .arena = arena, .parser = &parser, .event = std.mem.zeroes(c.yaml_event_t), .diag = diag };
    defer c.yaml_event_delete(&b.event);
    try b.next();
    try b.next();
    if (b.event.type == c.YAML_STREAM_END_EVENT) return .{ .map = &.{} };
    try b.next();
    const root = try b.node();
    try b.next();
    return root;
}

test "map lồng, danh sách, chú thích, dấu nháy" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var d: Diag = .{};
    const v = try parse(a,
        \\postgres:
        \\  host: localhost   # chú thích
        \\  password: "a#b: c"
        \\schemas:
        \\  - public
        \\  - name: sales
        \\    tables: ['line items', orders]
        \\nodes:
        \\  - uri: "node:h:9494"
    , &d);
    try std.testing.expectEqualStrings("localhost", v.get("postgres").?.get("host").?.scalar);
    try std.testing.expectEqualStrings("a#b: c", v.get("postgres").?.get("password").?.scalar);
    const sch = v.get("schemas").?.seq;
    try std.testing.expectEqual(@as(usize, 2), sch.len);
    try std.testing.expectEqualStrings("public", sch[0].scalar);
    try std.testing.expectEqualStrings("sales", sch[1].get("name").?.scalar);
    const tb = sch[1].get("tables").?.seq;
    try std.testing.expectEqualStrings("line items", tb[0].scalar);
    const nodes = v.get("nodes").?.seq;
    try std.testing.expectEqualStrings("node:h:9494", nodes[0].get("uri").?.scalar);
}

test "map dòng đơn {..} và trong danh sách" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var d: Diag = .{};
    const v = try parse(a, "redis: { host: x, port: 6380 }\nnodes:\n  - { name: n1, token: \"a,b\" }\n  - { uri: x }", &d);
    try std.testing.expectEqualStrings("6380", v.get("redis").?.get("port").?.scalar);
    const n = v.get("nodes").?.seq;
    try std.testing.expectEqualStrings("a,b", n[0].get("token").?.scalar);
    try std.testing.expectEqualStrings("x", n[1].get("uri").?.scalar);
}

test "rỗng và lỗi" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var d: Diag = .{};
    try std.testing.expectEqual(@as(usize, 0), (try parse(a, "\n# chỉ chú thích\n", &d)).map.len);
    try std.testing.expectError(error.BadYaml, parse(a, "a: 1\n\tb: 2", &d));
    try std.testing.expectEqual(@as(usize, 2), d.line);
    try std.testing.expectError(error.BadYaml, parse(a, "a: 1\na: 2", &d));
    try std.testing.expectError(error.BadYaml, parse(a, "a:\n  b: 1\n c: 2", &d));
    try std.testing.expectError(error.BadYaml, parse(a, "a: [x, y", &d));
    try std.testing.expectError(error.BadYaml, parse(a, "a: \"x", &d));
}
