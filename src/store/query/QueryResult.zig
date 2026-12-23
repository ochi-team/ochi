const std = @import("std");
const Allocator = std.mem.Allocator;

const Column = @import("../../store/data/Column.zig");
const Field = @import("../lines.zig").Field;

const QueryResult = @This();

/// matched lines slot of the block
hits: std.bit_set.DynamicBitSetUnmanaged,
len: usize,

// decoded block
timestamps: std.ArrayList(u64) = .empty,
columns: std.ArrayList(Column) = .empty,
// TODO: perhaps known invariants in the end don't have to be Column type, but Field
invariants: std.ArrayList(Column) = .empty,

// TODO: the pattern of fields usage is suboptimal,
// the caller copies the passed fields and then immediately frees it
pub fn rowFields(self: *const QueryResult, alloc: Allocator, row: usize, fields: *std.ArrayList(Field)) !void {
    std.debug.assert(row < self.len);
    fields.clearRetainingCapacity();
    try fields.ensureUnusedCapacity(alloc, self.invariants.items.len + self.columns.items.len);
    for (self.invariants.items) |col| {
        fields.appendAssumeCapacity(.{ .key = col.key, .value = col.values[0] });
    }
    for (self.columns.items) |col| {
        const value = col.values[row];
        if (value.len != 0) fields.appendAssumeCapacity(.{ .key = col.key, .value = value });
    }
}

pub fn deinit(self: *QueryResult, alloc: Allocator) void {
    self.hits.deinit(alloc);

    self.timestamps.deinit(alloc);

    for (self.columns.items) |col| alloc.free(col.values);
    self.columns.deinit(alloc);

    for (self.invariants.items) |col| alloc.free(col.values);
    self.invariants.deinit(alloc);
}
