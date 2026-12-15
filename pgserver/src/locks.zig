const std = @import("std");

pub const Manager = struct {
    io: std.Io,
    mu: std.c.pthread_mutex_t = std.mem.zeroes(std.c.pthread_mutex_t),
    owners: std.StringHashMapUnmanaged(u64) = .empty,
    next_owner: u64 = 1,

    pub fn init(io: std.Io) Manager {
        return .{ .io = io };
    }

    pub fn begin(self: *Manager) u64 {
        _ = std.c.pthread_mutex_lock(&self.mu);
        defer _ = std.c.pthread_mutex_unlock(&self.mu);
        const id = self.next_owner;
        self.next_owner += 1;
        return id;
    }

    pub fn lock(self: *Manager, gpa: std.mem.Allocator, owner: u64, key: []const u8) !void {
        while (true) {
            _ = std.c.pthread_mutex_lock(&self.mu);
            const held = self.owners.get(key);
            if (held == null or held.? == owner) {
                if (held == null) try self.owners.put(gpa, try gpa.dupe(u8, key), owner);
                _ = std.c.pthread_mutex_unlock(&self.mu);
                return;
            }
            _ = std.c.pthread_mutex_unlock(&self.mu);
            std.Io.sleep(self.io, .fromMilliseconds(5), .awake) catch {};
        }
    }

    pub fn releaseAll(self: *Manager, gpa: std.mem.Allocator, owner: u64) void {
        _ = std.c.pthread_mutex_lock(&self.mu);
        defer _ = std.c.pthread_mutex_unlock(&self.mu);
        var mine: std.ArrayList([]const u8) = .empty;
        defer mine.deinit(gpa);
        var it = self.owners.iterator();
        while (it.next()) |e| {
            if (e.value_ptr.* == owner) mine.append(gpa, e.key_ptr.*) catch return;
        }
        for (mine.items) |key| {
            if (self.owners.fetchRemove(key)) |kv| gpa.free(kv.key);
        }
    }
};
