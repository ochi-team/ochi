const std = @import("std");
const snappy = @import("snappy").raw;

const tracy = @import("tracy");

pub const Compression = enum(u8) {
    snappy,
    gzip,
    none,

    pub fn fromEncoding(encoding: []const u8) !Compression {
        const name = std.mem.trim(u8, encoding, " \t");

        if (name.len == 0) return .none;
        if (std.ascii.eqlIgnoreCase(name, "gzip")) return .gzip;
        if (std.ascii.eqlIgnoreCase(name, "snappy")) return .snappy;

        return error.CompressingNotSupported;
    }

    pub fn decompress(compression: Compression, alloc: std.mem.Allocator, compressed: []const u8) ![]const u8 {
        const z = tracy.Zone.begin(.{
            .src = @src(),
            .name = "decompress",
        });
        defer z.end();
        z.text(@tagName(compression));

        return switch (compression) {
            .gzip => decompressGzip(alloc, compressed),
            .snappy => {
                const bound = try snappy.uncompressedLength(compressed);
                const decompressed = try alloc.alloc(u8, bound);
                errdefer alloc.free(decompressed);
                _ = try snappy.uncompress(compressed, decompressed);
                return decompressed;
            },
            .none => compressed,
        };
    }
};

fn decompressGzip(alloc: std.mem.Allocator, compressed: []const u8) ![]const u8 {
    if (compressed.len == 0) return error.InvalidGzip;

    var input: std.Io.Reader = .fixed(compressed);
    var output: std.Io.Writer.Allocating = .init(alloc);
    defer output.deinit();

    while (input.bufferedLen() > 0) {
        const start = output.written().len;
        var decoder: std.compress.flate.Decompress = .init(&input, .gzip, &.{});
        _ = try decoder.reader.streamRemaining(&output.writer);

        const member = output.written()[start..];
        const trailer = decoder.container_metadata.gzip;
        if (trailer.crc != std.hash.Crc32.hash(member) or
            trailer.count != @as(u32, @truncate(member.len)))
        {
            return error.InvalidGzipChecksum;
        }
    }

    return output.toOwnedSlice();
}
