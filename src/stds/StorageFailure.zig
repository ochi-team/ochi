const std = @import("std");

const StorageFailure = @This();

code: std.atomic.Value(u16) = .init(0),

pub fn record(self: *StorageFailure, err: anyerror) void {
    const failure = switch (err) {
        error.NoSpaceLeft, error.DiskQuota => error.NoSpaceLeft,
        else => err,
    };
    _ = self.code.cmpxchgStrong(0, @intFromError(failure), .release, .monotonic);
}

pub fn check(self: *const StorageFailure) anyerror!void {
    const code = self.code.load(.acquire);
    if (code != 0) return @errorFromInt(code);
}
