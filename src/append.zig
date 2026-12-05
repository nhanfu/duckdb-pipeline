pub const Append = struct {
    at: usize,
    schema: []const u8,
    table: []const u8,
    ncols: usize,
    cells: []const []const ?[]const u8,
    pre: ?[]const u8 = null,
};
