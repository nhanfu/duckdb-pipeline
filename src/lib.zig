//! The modules of src/ that other libraries in this repository (compat/) build on.
//! Nothing here is exported to C; libduck keeps its own entry point in ffi.zig.
pub const partmanager = @import("common/partmanager.zig");
pub const sqlendpoint = @import("common/sqlendpoint.zig");
pub const os = @import("common/os.zig");
