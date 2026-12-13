const std = @import("std");
const testing = std.testing;
const Compression = @import("compression.zig").Compression;

test "request compression encoding" {
    const f = struct {
        fn run(encoding: []const u8, expected: Compression) !void {
            try testing.expectEqual(expected, try Compression.fromEncoding(encoding));
        }
    }.run;
    try f("", .none);
    try f(" \t", .none);
    try f("gzip", .gzip);
    try f(" GZip\t", .gzip);
    try f("snappy", .snappy);
    try testing.expectError(error.CompressingNotSupported, Compression.fromEncoding("br"));
    try testing.expectError(error.CompressingNotSupported, Compression.fromEncoding("gzip, snappy"));
}

const gzipEmpty = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00";
const gzipJson = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff\xab\x56\x2a\x2e\x29\x4a\x4d\xcc\x2d\x56\xb2\x8a\x8e\xad\x05\x00\xed\x95\xe0\x40\x0e\x00\x00\x00";

test "request compression decodes payloads" {
    const f = struct {
        fn run(compression: Compression, input: []const u8, expected: []const u8) !void {
            const alloc = testing.allocator;
            const decoded = try compression.decompress(alloc, input);
            defer if (compression != .none) alloc.free(decoded);
            try testing.expectEqualStrings(expected, decoded);
        }
    }.run;
    try f(.none, "{\"streams\":[]}", "{\"streams\":[]}");
    try f(.gzip, gzipEmpty, "");
    try f(.gzip, gzipJson, "{\"streams\":[]}");
    try f(.gzip, gzipEmpty ++ gzipJson, "{\"streams\":[]}");
    try f(.snappy, "\x05\x10hello", "hello");
}

