//! The modules of src/ that other libraries in this repository (compat/) build on.
//! Nothing here is exported to C; libduck keeps its own entry point in ffi.zig.
pub const partmanager = @import("common/partmanager.zig");
pub const sqlendpoint = @import("common/sqlendpoint.zig");
pub const os = @import("common/os.zig");
// The duck log (duck_compat replicates managed databases with it).
pub const dblock = @import("common/dblock.zig");
pub const dlog = @import("common/dlog.zig");
pub const replog = @import("common/replog.zig");
pub const wlog = @import("common/wlog.zig");
pub const replsrc = @import("common/replsrc.zig");
pub const replica = @import("common/replica.zig");
