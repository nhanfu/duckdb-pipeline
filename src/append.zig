pub const kind_scalar: u8 = 0;
pub const kind_text_array: u8 = 1;

pub const Append = struct {
    at: usize,
    schema: []const u8,
    table: []const u8,
    ncols: usize,
    cells: []const []const ?[]const u8,
    kinds: []const u8,
    upsert: bool = false,
};
