const std = @import("std");
const Allocator = std.mem.Allocator;
const httpz = @import("httpz");
const AppContext = @import("../dispatch.zig").AppContext;
const Store = @import("../Store.zig");
const Field = @import("../store/lines.zig").Field;
const timedWait = @import("../stds/sem.zig").timedWait;
const ApiError = @import("../server/error.zig").ApiError;
const Fields = @import("../store/lines.zig").Fields;
const Loql = @import("../query/Loql.zig");
const ErrorReporter = @import("../query/ErrorReporter.zig");

pub fn exampleHandler(ctx: *AppContext, _: *httpz.Request, res: *httpz.Response) !void {
    timedWait(ctx.querySem, ctx.io, ctx.conf.queryTimeoutMs * std.time.ns_per_ms) catch return ApiError.Timeout;
    defer ctx.querySem.post(ctx.io);

    var queryBuf: [Loql.maxQueryLength]u8 = undefined;

    const ex = try ctx.store.example(ctx.io, res.arena, ctx.allocator, ctx.request.tenantID);
    const query = if (ex) |value| q: {
        const now: u64 = @intCast(std.Io.Timestamp.now(ctx.io, .real).nanoseconds);
        break :q try buildQuery(&queryBuf, value, now);
    } else null;
    try res.json(.{ .query = query }, .{});
}

fn buildQuery(buf: []u8, ex: Store.Example, now: u64) ![]const u8 {
    var writer = std.Io.Writer.fixed(buf);

    const age = now -| ex.line.timestampNs;
    if (age >= std.time.ns_per_hour) {
        try writer.print("[-{d}h,now] {{", .{age / std.time.ns_per_hour + 2});
    } else {
        // Round up after adding five minutes to keep the line away from the boundary.
        const step = 15 * std.time.ns_per_min;
        const minutes = ((age + 5 * std.time.ns_per_min + step - 1) / step) * 15;
        try writer.print("[-{d}m,now] {{", .{minutes});
    }
    try writeFilter(&writer, ex.tag);
    try writer.writeByte('}');
    for (ex.line.fields.items) |field| {
        if (field.key.len == 0 or std.mem.eql(u8, field.key, ex.tag.key)) continue;
        try writer.writeByte(' ');
        try writeFilter(&writer, field);
        break;
    }

    return writer.buffered();
}

fn writeFilter(writer: *std.Io.Writer, field: Field) !void {
    try writeLiteral(writer, field.key);
    try writer.writeByte('=');
    try writeLiteral(writer, field.value);
}

fn writeLiteral(writer: *std.Io.Writer, value: []const u8) !void {
    // TODO: it's very simplified approach, but must work,
    // if it ever breaks - move the API to scanner and implement something reliable
    // based on the literal allowed symbols
    const bareIsAllowed = value.len > 0 and allowed: {
        for (value) |char| {
            if (!std.ascii.isAlphanumeric(char) and char != '_' and char != '-' and char != '.') break :allowed false;
        }
        break :allowed true;
    };

    if (!bareIsAllowed) try writer.writeByte('"');
    for (value) |char| {
        if (char == '"' or char == '\\') try writer.writeByte('\\');
        try writer.writeByte(char);
    }
    if (!bareIsAllowed) try writer.writeByte('"');
}

const testing = std.testing;

test "example query range and filters" {
    const f = struct {
        fn f(ageMinutes: u64, fields: []Field, expected: []const u8) !void {
            const alloc = testing.allocator;
            const now = 100 * std.time.ns_per_hour;
            var buf: [1024]u8 = undefined;
            const query = try buildQuery(&buf, .{
                .tag = .{ .key = "service", .value = "api" },
                .line = .{ .timestampNs = now - ageMinutes * std.time.ns_per_min, .fields = Fields.view(fields) },
            }, now);
            try testing.expectEqualStrings(expected, query);
            var loql: Loql = .{};
            defer loql.deinit(alloc);
            var reporter: ErrorReporter = .{};
            const parsed = try loql.translateQuery(alloc, &reporter, query, now);
            try parsed.validate();
        }
    }.f;
    try f(0, &.{}, "[-15m,now] {service=api}");
    try f(10, &.{}, "[-15m,now] {service=api}");
    try f(11, &.{}, "[-30m,now] {service=api}");
    try f(26, &.{}, "[-45m,now] {service=api}");
    try f(56, &.{}, "[-75m,now] {service=api}");
    try f(60, &.{}, "[-3h,now] {service=api}");
    try f(121, &.{}, "[-4h,now] {service=api}");
    var fields = [_]Field{
        .{ .key = "service", .value = "api" },
        .{ .key = "", .value = "hello" },
        .{ .key = "level", .value = "warn\"\\" },
    };
    try f(5, &fields, "[-15m,now] {service=api} level=\"warn\\\"\\\\\"");
    try f(5, fields[0..2], "[-15m,now] {service=api}");
}
