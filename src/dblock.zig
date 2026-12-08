const c = @import("c");

var mu: c.pthread_mutex_t = undefined;

pub fn init() void {
    _ = c.pthread_mutex_init(&mu, null);
}

pub fn lock() void {
    _ = c.pthread_mutex_lock(&mu);
}

pub fn unlock() void {
    _ = c.pthread_mutex_unlock(&mu);
}
