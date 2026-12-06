const c = @import("c");

pub const Mutex = struct {
    m: c.pthread_mutex_t,

    pub fn init() Mutex {
        var m: Mutex = .{ .m = undefined };
        _ = c.pthread_mutex_init(&m.m, null);
        return m;
    }

    pub fn deinit(self: *Mutex) void {
        _ = c.pthread_mutex_destroy(&self.m);
    }

    pub fn lock(self: *Mutex) void {
        _ = c.pthread_mutex_lock(&self.m);
    }

    pub fn unlock(self: *Mutex) void {
        _ = c.pthread_mutex_unlock(&self.m);
    }
};

pub const Cond = struct {
    cv: c.pthread_cond_t,

    pub fn init() Cond {
        var cv: Cond = .{ .cv = undefined };
        _ = c.pthread_cond_init(&cv.cv, null);
        return cv;
    }

    pub fn deinit(self: *Cond) void {
        _ = c.pthread_cond_destroy(&self.cv);
    }

    pub fn broadcast(self: *Cond) void {
        _ = c.pthread_cond_broadcast(&self.cv);
    }

    pub fn timedWait(self: *Cond, m: *Mutex, timeout_ms: i64) void {
        var ts: c.struct_timespec = undefined;
        _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
        const ns: i64 = @as(i64, ts.tv_nsec) + @rem(timeout_ms, 1000) * 1_000_000;
        ts.tv_sec += @intCast(@divTrunc(timeout_ms, 1000) + @divTrunc(ns, 1_000_000_000));
        ts.tv_nsec = @intCast(@rem(ns, 1_000_000_000));
        _ = c.pthread_cond_timedwait(&self.cv, &m.m, &ts);
    }
};
