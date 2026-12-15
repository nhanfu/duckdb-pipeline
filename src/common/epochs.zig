const std = @import("std");
const builtin = @import("builtin");

/// One epoch of history: the epoch number and the log position where the epoch after it forked.
pub const Entry = [2]u64;

/// The file that keeps a relay's history across restarts. The in-memory list is the truth while
/// the relay runs; the file is written from it after each change.
pub const Store = struct {
    ctx: *anyopaque,
    save: *const fn (ctx: *anyopaque, text: []const u8) bool,
};

pub fn currentOf(items: []const Entry) u64 {
    return if (items.len == 0) 0 else items[items.len - 1][0];
}

fn render(items: []const Entry, a: std.mem.Allocator) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    for (items) |it| try out.print(a, "{d} {d}\n", .{ it[0], it[1] });
    return out.toOwnedSlice(a);
}

fn lock(mu: *anyopaque) void {
    _ = std.c.pthread_mutex_lock(@ptrCast(@alignCast(mu)));
}

fn unlock(mu: *anyopaque) void {
    _ = std.c.pthread_mutex_unlock(@ptrCast(@alignCast(mu)));
}

/// Records an epoch. The list and the file change under `mu`: the list first, so an allocation
/// failure leaves both unchanged, then the file is saved, and a failed save takes the entry back.
pub fn note(list: *std.ArrayList(Entry), list_a: std.mem.Allocator, tmp_a: std.mem.Allocator, store: Store, mu: *anyopaque, epoch: u64, fork: u64) !void {
    lock(mu);
    defer unlock(mu);
    if (currentOf(list.items) >= epoch) return;
    try list.append(list_a, .{ epoch, fork });
    errdefer _ = list.pop();
    const text = try render(list.items, tmp_a);
    defer tmp_a.free(text);
    if (!store.save(store.ctx, text)) return error.HistoryWrite;
}

/// A copy of the list for a reader, taken under `mu`.
pub fn copy(list: *std.ArrayList(Entry), a: std.mem.Allocator, mu: *anyopaque) ![]Entry {
    lock(mu);
    defer unlock(mu);
    return a.dupe(Entry, list.items);
}

/// Test-only helpers. Outside a test build this declaration is empty, so none of this code is
/// compiled into the library.
const support = if (builtin.is_test) struct {
    const testing = std.testing;

    /// A file kept in memory. Its own lock keeps the fake itself race-free, so only the code under
    /// test can produce a lost update.
    pub const FakeFile = struct {
        mu: std.c.pthread_mutex_t = std.mem.zeroes(std.c.pthread_mutex_t),
        text: []u8 = &.{},

        pub fn store(self: *FakeFile) Store {
            return .{ .ctx = self, .save = save };
        }

        fn save(ctx: *anyopaque, text: []const u8) bool {
            const self: *FakeFile = @ptrCast(@alignCast(ctx));
            lock(&self.mu);
            defer unlock(&self.mu);
            const copy_text = std.heap.c_allocator.dupe(u8, text) catch return false;
            if (self.text.len > 0) std.heap.c_allocator.free(self.text);
            self.text = copy_text;
            return true;
        }

        pub fn deinit(self: *FakeFile) void {
            if (self.text.len > 0) std.heap.c_allocator.free(self.text);
        }
    };

    pub fn zeroMutex() std.c.pthread_mutex_t {
        return std.mem.zeroes(std.c.pthread_mutex_t);
    }

    pub const RaceArgs = struct {
        list: *std.ArrayList(Entry),
        file: *FakeFile,
        mu: *std.c.pthread_mutex_t,
        epoch: u64,
        failed: *std.atomic.Value(bool),
    };

    pub fn raceMain(args: RaceArgs) void {
        note(args.list, testing.allocator, testing.allocator, args.file.store(), args.mu, args.epoch, 0) catch args.failed.store(true, .release);
    }

    pub const CopyArgs = struct {
        list: *std.ArrayList(Entry),
        mu: *std.c.pthread_mutex_t,
        count: usize,
    };

    pub fn writerMain(args: CopyArgs) void {
        var file: FakeFile = .{};
        defer file.deinit();
        var n: u64 = 1;
        while (n <= args.count) : (n += 1) {
            note(args.list, testing.allocator, testing.allocator, file.store(), args.mu, n, 0) catch return;
        }
    }

    pub fn readerMain(args: CopyArgs) void {
        for (0..args.count) |_| {
            const snap = copy(args.list, testing.allocator, args.mu) catch return;
            testing.allocator.free(snap);
        }
    }
} else struct {};

test "a failed in-memory append changes neither the list nor the file, and a retry records the epoch" {
    const testing = std.testing;
    var file: support.FakeFile = .{};
    defer file.deinit();
    var mu = support.zeroMutex();
    var list: std.ArrayList(Entry) = .empty;
    defer list.deinit(testing.allocator);
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });

    try testing.expectError(error.OutOfMemory, note(&list, failing.allocator(), testing.allocator, file.store(), &mu, 5, 0));
    try testing.expectEqual(@as(usize, 0), list.items.len);
    try testing.expectEqual(@as(usize, 0), file.text.len);
    try note(&list, testing.allocator, testing.allocator, file.store(), &mu, 5, 0);
    try testing.expectEqual(@as(u64, 5), currentOf(list.items));
    try testing.expect(std.mem.indexOf(u8, file.text, "5 0\n") != null);
}

test "a failed save takes the entry back out of the list" {
    const testing = std.testing;
    const Refuse = struct {
        fn save(_: *anyopaque, _: []const u8) bool {
            return false;
        }
    };
    var dummy: u8 = 0;
    const refuse = Store{ .ctx = &dummy, .save = Refuse.save };
    var mu = support.zeroMutex();
    var list: std.ArrayList(Entry) = .empty;
    defer list.deinit(testing.allocator);

    try testing.expectError(error.HistoryWrite, note(&list, testing.allocator, testing.allocator, refuse, &mu, 5, 0));
    try testing.expectEqual(@as(usize, 0), list.items.len);
}

test "two threads noting two epochs at once keep both in the file" {
    const testing = std.testing;
    var file: support.FakeFile = .{};
    defer file.deinit();
    var mu = support.zeroMutex();
    var list: std.ArrayList(Entry) = .empty;
    defer list.deinit(testing.allocator);
    var failed = std.atomic.Value(bool).init(false);

    const t1 = try std.Thread.spawn(.{}, support.raceMain, .{support.RaceArgs{ .list = &list, .file = &file, .mu = &mu, .epoch = 5, .failed = &failed }});
    const t2 = try std.Thread.spawn(.{}, support.raceMain, .{support.RaceArgs{ .list = &list, .file = &file, .mu = &mu, .epoch = 6, .failed = &failed }});
    t1.join();
    t2.join();

    try testing.expect(!failed.load(.acquire));
    try testing.expect(std.mem.indexOf(u8, file.text, "5 0\n") != null);
    try testing.expect(std.mem.indexOf(u8, file.text, "6 0\n") != null);
}

test "a reader copies the history while a writer appends" {
    const testing = std.testing;
    var mu = support.zeroMutex();
    var list: std.ArrayList(Entry) = .empty;
    defer list.deinit(testing.allocator);
    const args = support.CopyArgs{ .list = &list, .mu = &mu, .count = 200 };
    const w = try std.Thread.spawn(.{}, support.writerMain, .{args});
    const r = try std.Thread.spawn(.{}, support.readerMain, .{args});
    w.join();
    r.join();
    try testing.expectEqual(@as(u64, 200), currentOf(list.items));
}
