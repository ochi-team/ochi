//! Deterministic log lines for the benchmarks,
//! the shape follows typical service logs ingested through the Loki API:
//! stream labels, structured metadata and a message.
const std = @import("std");
const Allocator = std.mem.Allocator;

const Field = @import("../store/lines.zig").Field;
const Line = @import("../store/lines.zig").Line;
const SID = @import("../store/lines.zig").SID;

pub const tenantID = 1;
/// 2025-06-15T14:13:20Z, a fixed start keeps the data the same across runs
pub const startNs: u64 = 1_750_000_000 * std.time.ns_per_s;
/// time between two lines of the same stream
pub const stepNs: u64 = std.time.ns_per_ms;

const apps = [_][]const u8{ "api", "auth", "billing", "search", "worker" };
const envs = [_][]const u8{ "prod", "staging" };
const levels = [_][]const u8{ "info", "info", "info", "info", "debug", "warn", "error" };
const statuses = [_][]const u8{ "200", "200", "200", "200", "201", "204", "301", "400", "404", "500", "503" };
const methods = [_][]const u8{ "GET", "GET", "GET", "POST", "PUT", "DELETE" };
const paths = [_][]const u8{
    "/api/v1/users",
    "/api/v1/orders",
    "/api/v1/products",
    "/api/v1/cart",
    "/api/v1/checkout",
    "/healthz",
    "/metrics",
};

/// Generates lines of `streams` streams with `linesPerStream` lines each,
/// all the memory belongs to the arena.
pub fn generate(arena: Allocator, streams: usize, linesPerStream: usize) !Lines {
    return generateFrom(arena, streams, linesPerStream, 0);
}

/// Generates the lines `firstLine..firstLine + linesPerStream` of every stream,
/// so the calls with consecutive ranges give the same streams in consecutive time ranges.
pub fn generateFrom(arena: Allocator, streams: usize, linesPerStream: usize, firstLine: usize) !Lines {
    var prng: std.Random.DefaultPrng = .init(0x0c41 +% firstLine);
    const rand = prng.random();

    const sids = try arena.alloc(SID, streams);
    const linesBySid = try arena.alloc([]Line, streams);

    for (sids, linesBySid, 0..) |*sid, *lines, s| {
        sid.* = .{ .tenantID = tenantID, .id = @as(u128, s) * 0x9e3779b97f4a7c15 + 1 };

        const app = apps[s % apps.len];
        const env = envs[(s / apps.len) % envs.len];
        const host = try std.fmt.allocPrint(arena, "{s}-{d}.{s}.internal", .{ app, s, env });

        lines.* = try arena.alloc(Line, linesPerStream);
        for (lines.*, 0..) |*line, i| {
            // lines come slightly out of order, as from concurrent clients
            const jitter = rand.uintLessThan(u64, stepNs);
            line.* = .{
                .timestampNs = startNs + (firstLine + i) * stepNs + jitter,
                .fields = .view(try generateFields(arena, rand, app, env, host)),
            };
        }
    }

    return .{ .sids = sids, .linesBySid = linesBySid };
}

pub const Lines = struct {
    sids: []SID,
    linesBySid: [][]Line,
};

fn generateFields(arena: Allocator, rand: std.Random, app: []const u8, env: []const u8, host: []const u8) ![]Field {
    const level = pick(rand, &levels);
    const status = pick(rand, &statuses);
    const method = pick(rand, &methods);
    const path = pick(rand, &paths);
    const userID = rand.uintLessThan(u32, 100_000);
    const durationMs = @as(f64, @floatFromInt(rand.uintLessThan(u32, 250_000))) / 1000;
    const ip = try std.fmt.allocPrint(arena, "10.{d}.{d}.{d}", .{
        rand.uintLessThan(u8, 16),
        rand.int(u8),
        rand.int(u8),
    });
    const traceID = try std.fmt.allocPrint(arena, "{x:0>16}", .{rand.int(u64)});

    const msg = switch (rand.uintLessThan(u8, 5)) {
        0 => try std.fmt.allocPrint(arena, "{s} {s} completed with status {s} in {d:.3}ms", .{ method, path, status, durationMs }),
        1 => try std.fmt.allocPrint(arena, "user {d} logged in from {s}", .{ userID, ip }),
        2 => try std.fmt.allocPrint(arena, "cache miss for key session:{d}, loading from database", .{userID}),
        3 => try std.fmt.allocPrint(arena, "failed to connect to upstream {s}:5432 after {d} retries: connection refused", .{ ip, rand.uintLessThan(u8, 5) + 1 }),
        else => try std.fmt.allocPrint(arena, "processed batch of {d} events for user {d}", .{ rand.uintLessThan(u16, 1000), userID }),
    };

    const fields = try arena.alloc(Field, 10);
    fields[0] = .{ .key = "app", .value = app };
    fields[1] = .{ .key = "env", .value = env };
    fields[2] = .{ .key = "host", .value = host };
    fields[3] = .{ .key = "level", .value = level };
    fields[4] = .{ .key = "status", .value = status };
    fields[5] = .{ .key = "path", .value = path };
    fields[6] = .{ .key = "duration_ms", .value = try std.fmt.allocPrint(arena, "{d:.3}", .{durationMs}) };
    fields[7] = .{ .key = "client_ip", .value = ip };
    fields[8] = .{ .key = "trace_id", .value = traceID };
    // the empty key is the message field
    fields[9] = .{ .key = "", .value = msg };
    return fields;
}

fn pick(rand: std.Random, values: []const []const u8) []const u8 {
    return values[rand.uintLessThan(usize, values.len)];
}
