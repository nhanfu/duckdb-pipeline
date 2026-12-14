const std = @import("std");
const builtin = @import("builtin");
const c = @import("c");

pub const windows = builtin.os.tag == .windows;

pub fn getpid() u32 {
    if (windows) return c.GetCurrentProcessId();
    return @intCast(std.c.getpid());
}

pub fn sleepMs(ms: u32) void {
    if (windows) {
        c.Sleep(ms);
        return;
    }
    var ts = c.struct_timespec{ .tv_sec = @intCast(ms / 1000), .tv_nsec = @intCast(@as(u64, ms % 1000) * 1_000_000) };
    _ = c.nanosleep(&ts, null);
}

pub fn monotonicMs() i64 {
    if (windows) return @intCast(c.GetTickCount64());
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_MONOTONIC, &ts);
    return @as(i64, ts.tv_sec) * 1000 + @divTrunc(ts.tv_nsec, 1_000_000);
}

pub fn realtimeUs() i64 {
    if (windows) {
        var ft: c.FILETIME = undefined;
        c.GetSystemTimePreciseAsFileTime(&ft);
        const ticks = (@as(u64, ft.dwHighDateTime) << 32) | ft.dwLowDateTime;
        return @as(i64, @intCast(ticks / 10)) - 11_644_473_600 * 1_000_000;
    }
    var ts: c.struct_timespec = undefined;
    _ = c.clock_gettime(c.CLOCK_REALTIME, &ts);
    return @as(i64, ts.tv_sec) * 1_000_000 + @divTrunc(ts.tv_nsec, 1000);
}

pub fn waitReadable(sock: c_int, timeout_ms: c_int) void {
    if (windows) {
        var pfd = c.WSAPOLLFD{ .fd = @intCast(sock), .events = c.POLLRDNORM, .revents = 0 };
        _ = c.WSAPoll(&pfd, 1, timeout_ms);
        return;
    }
    var pfd = c.struct_pollfd{ .fd = sock, .events = c.POLLIN, .revents = 0 };
    _ = c.poll(&pfd, 1, timeout_ms);
}

pub fn fileExists(path: [*:0]const u8) bool {
    if (windows) return c._access(path, 0) == 0;
    return std.c.access(path, 0) == 0;
}

pub fn unlink(path: [*:0]const u8) c_int {
    if (windows) return c._unlink(path);
    return std.c.unlink(path);
}

pub fn isSep(ch: u8) bool {
    return ch == '/' or (windows and ch == '\\');
}

pub fn makeDir(path: [*:0]const u8) bool {
    if (windows) {
        if (c._mkdir(path) == 0) return true;
        var st: c.struct_stat = undefined;
        return c.stat(path, &st) == 0 and (st.st_mode & c.S_IFMT) == c.S_IFDIR;
    }
    return std.c.mkdir(path, 0o755) == 0 or std.c._errno().* == @backingInt(std.c.E.EXIST);
}

pub fn isDriveRoot(part: []const u8) bool {
    return windows and part.len == 2 and part[1] == ':';
}

pub fn openLockFile(path: [*:0]const u8, create: bool) c_int {
    if (windows) {
        const flags: c_int = c._O_RDONLY | c._O_BINARY | c._O_NOINHERIT | (if (create) c._O_CREAT else 0);
        return c._open(path, flags, @as(c_int, c._S_IREAD | c._S_IWRITE));
    }
    if (create) return c.open(path, c.O_RDWR | c.O_CREAT | c.O_TRUNC | c.O_CLOEXEC, @as(c_uint, 0o600));
    return c.open(path, c.O_RDONLY | c.O_CLOEXEC);
}

pub fn tryLockExclusive(fd: c_int) bool {
    if (windows) {
        const h: c.HANDLE = @ptrFromInt(@as(usize, @bitCast(c._get_osfhandle(fd))));
        return c.LockFile(h, 0, 0x7fff_ffff, 1, 0) != 0;
    }
    return c.flock(fd, c.LOCK_EX | c.LOCK_NB) == 0;
}

pub fn closeFd(fd: c_int) void {
    if (windows) {
        _ = c._close(fd);
        return;
    }
    _ = c.close(fd);
}

pub fn killSelf() void {
    if (windows) {
        _ = c.TerminateProcess(c.GetCurrentProcess(), 9);
        return;
    }
    _ = std.c.kill(std.c.getpid(), .KILL);
}

pub fn raiseOpenFileLimit() void {
    if (windows) return;
    var lim: std.c.rlimit = undefined;
    if (std.c.getrlimit(.NOFILE, &lim) != 0) return;
    for ([_]std.c.rlim_t{ lim.max, 1 << 20, 10240 }) |want| {
        if (want <= lim.cur or want > lim.max) continue;
        var next = lim;
        next.cur = want;
        if (std.c.setrlimit(.NOFILE, &next) == 0) return;
    }
}

pub fn connRead(fd: c_int, buf: []u8) isize {
    if (windows) return @intCast(c._read(fd, buf.ptr, @intCast(@min(buf.len, 32768))));
    return c.recv(fd, @ptrCast(buf.ptr), buf.len, 0);
}

pub fn connWrite(fd: c_int, buf: []const u8) isize {
    if (windows) return @intCast(c._write(fd, buf.ptr, @intCast(@min(buf.len, 32768))));
    const n = c.send(fd, @ptrCast(buf.ptr), buf.len, if (@hasDecl(c, "MSG_NOSIGNAL")) c.MSG_NOSIGNAL else 0);
    // The SQL endpoint also writes responses into a capture file (duck log), which is no socket.
    if (n < 0 and std.c._errno().* == @backingInt(std.c.E.NOTSOCK)) return c.write(fd, buf.ptr, buf.len);
    return n;
}

pub fn pipeName(a: std.mem.Allocator, path: []const u8) ![:0]u8 {
    var h: u64 = 0xcbf29ce484222325;
    for (path) |ch| {
        h ^= @as(u64, ch);
        h *%= 0x100000001b3;
    }
    return std.fmt.allocPrintSentinel(a, "\\\\.\\pipe\\duck-{x:0>16}", .{h}, 0);
}

var owner_sd: c.PSECURITY_DESCRIPTOR = null;

pub fn pipeCreate(name: [:0]const u8, first: bool) c.HANDLE {
    if (owner_sd == null) {
        if (c.ConvertStringSecurityDescriptorToSecurityDescriptorA("D:P(A;;GA;;;OW)", c.SDDL_REVISION_1, &owner_sd, null) == 0) return c.INVALID_HANDLE_VALUE;
    }
    var sa = c.SECURITY_ATTRIBUTES{ .nLength = @sizeOf(c.SECURITY_ATTRIBUTES), .lpSecurityDescriptor = owner_sd, .bInheritHandle = 0 };
    var mode: c.DWORD = c.PIPE_ACCESS_DUPLEX;
    if (first) mode |= c.FILE_FLAG_FIRST_PIPE_INSTANCE;
    return c.CreateNamedPipeA(name.ptr, mode, c.PIPE_TYPE_BYTE | c.PIPE_READMODE_BYTE | c.PIPE_WAIT, c.PIPE_UNLIMITED_INSTANCES, 65536, 65536, 0, &sa);
}

pub fn pipeConnect(h: c.HANDLE) bool {
    if (c.ConnectNamedPipe(h, null) != 0) return true;
    return c.GetLastError() == c.ERROR_PIPE_CONNECTED;
}

fn tokenUserSid(tok: c.HANDLE, buf: []u8) ?c.PSID {
    var len: c.DWORD = 0;
    if (c.GetTokenInformation(tok, c.TokenUser, buf.ptr, @intCast(buf.len), &len) == 0) return null;
    const tu: *c.TOKEN_USER = @ptrCast(@alignCast(buf.ptr));
    return tu.User.Sid;
}

pub fn pipeClientIsOwner(h: c.HANDLE) bool {
    var client_buf: [512]u8 align(8) = undefined;
    var own_buf: [512]u8 align(8) = undefined;
    if (c.ImpersonateNamedPipeClient(h) == 0) return false;
    var client_tok: c.HANDLE = null;
    const opened = c.OpenThreadToken(c.GetCurrentThread(), c.TOKEN_QUERY, 1, &client_tok);
    _ = c.RevertToSelf();
    if (opened == 0) return false;
    defer _ = c.CloseHandle(client_tok);
    const client_sid = tokenUserSid(client_tok, &client_buf) orelse return false;

    var own_tok: c.HANDLE = null;
    if (c.OpenProcessToken(c.GetCurrentProcess(), c.TOKEN_QUERY, &own_tok) == 0) return false;
    defer _ = c.CloseHandle(own_tok);
    const own_sid = tokenUserSid(own_tok, &own_buf) orelse return false;
    return c.EqualSid(client_sid, own_sid) != 0;
}

pub fn handleToFd(h: c.HANDLE) c_int {
    return c._open_osfhandle(@intCast(@intFromPtr(h)), c._O_BINARY);
}

pub fn closeHandle(h: c.HANDLE) void {
    _ = c.CloseHandle(h);
}

pub fn suppressSigpipe(fd: c_int) void {
    if (comptime builtin.os.tag.isDarwin()) {
        var one: c_int = 1;
        _ = c.setsockopt(fd, c.SOL_SOCKET, c.SO_NOSIGPIPE, &one, @sizeOf(c_int));
    }
}
