/// Version of the duck log record format this node reads. It must match the primary's
/// `duck` extension; the node refuses any other version.
pub const log_format_version: u32 = 1;

pub const Mismatch = error{FormatMismatch};

/// Checks the format version a primary reports before the node reads its log.
pub fn check(primary_version: u32) Mismatch!void {
    if (primary_version != log_format_version) return error.FormatMismatch;
}

test "the same format version is accepted" {
    try check(log_format_version);
}

test "another format version is refused" {
    try @import("std").testing.expectError(error.FormatMismatch, check(log_format_version + 1));
}
