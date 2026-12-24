//! By convention, root.zig is the root source file when making a library.
const std = @import("std");
const chdb_zig = @import("chdb.zig");
const udf = @import("udf.zig");

pub const Connection = chdb_zig.Connection;
pub const Error = chdb_zig.Error;
pub const Result = chdb_zig.Result;
pub const StreamingHandle = chdb_zig.StreamingHandle;
pub const Iterator = chdb_zig.Iterator;
pub const ConnectionOptions = chdb_zig.ConnectionOptions;

pub const initConnection = Connection.init;

// Scalar user-defined functions; see udf.zig.
pub const registerScalarFunction = udf.register;
pub const dropScalarFunction = udf.drop;
pub const ScalarFunctionOptions = udf.Options;
pub const Diagnostics = udf.Diagnostics;
pub const ScalarBatch = udf.Batch;
pub const ScalarColumn = udf.Column;
pub const ScalarResultBuilder = udf.ResultBuilder;
pub const Date = udf.Date;
pub const DateTime = udf.DateTime;
pub const DateTime64 = udf.DateTime64;
pub const ArrowSchema = udf.ArrowSchema;
pub const ArrowArray = udf.ArrowArray;

test {
    _ = @import("udf.zig");
    _ = @import("udf_test.zig");
}

test "the tests load the libchdb whose header they were built with" {
    const c = chdb_zig.chdb_headers;
    if (!@hasDecl(c, "chdb_version")) return error.SkipZigTest;
    try std.testing.expectEqualStrings(c.CHDB_VERSION, std.mem.span(c.chdb_version()));
}

test "basic connection initialization" {
    const allocator = std.testing.allocator;
    const options = chdb_zig.ConnectionOptions{ .UseMultiQuery = true };
    const cHandle = try chdb_zig.Connection.init(allocator, options);
    defer cHandle.deinit();
    try std.testing.expect(cHandle.conn != null);
}

test "a database on disk in a directory with a non-ASCII name" {
    const allocator = std.testing.allocator;
    // Runs after both connections are closed: Windows does not delete open files.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = ".zig-cache/tmp/" ++ tmp.sub_path ++ "/数据库 données";

    const options = chdb_zig.ConnectionOptions{ .UseMultiQuery = true, .Path = path };
    {
        const cHandle = try chdb_zig.Connection.init(allocator, options);
        defer cHandle.deinit();
        try cHandle.execute(@constCast("CREATE TABLE people (id Int32, name String) ENGINE = MergeTree() ORDER BY id"));
        try cHandle.execute(@constCast("INSERT INTO people VALUES (1, 'Zoë'), (2, '小明')"));
    }
    // chDB created this directory, not one with a garbled name.
    try std.fs.cwd().access(path ++ "/metadata", .{});

    const cHandle = try chdb_zig.Connection.init(allocator, options);
    defer cHandle.deinit();
    var result = try cHandle.query(@constCast("SELECT * FROM people ORDER BY id"));
    defer result.deinit();
    try std.testing.expectEqualStrings(
        \\{"id":1,"name":"Zoë"}
        \\{"id":2,"name":"小明"}
        \\
    , result.data());
}

test "typed rows with nextAs and findFirstAs" {
    const allocator = std.testing.allocator;
    const cHandle = try chdb_zig.Connection.init(allocator, .{ .UseMultiQuery = true });
    defer cHandle.deinit();
    var result = try cHandle.query(@constCast("SELECT number AS n FROM numbers(5)"));
    defer result.deinit();
    try std.testing.expect(result.isSuccess());

    const Row = struct { n: u64 };
    var it = result.iter(allocator);
    var expected: u64 = 0;
    while (try it.nextAs(Row)) |row| {
        defer row.deinit();
        try std.testing.expectEqual(expected, row.data.single.n);
        expected += 1;
    }
    try std.testing.expectEqual(@as(u64, 5), expected);

    // A row that does not fit the type is an error, and its arena is freed.
    it.reset();
    try std.testing.expectError(chdb_zig.Error.InvalidRow, it.nextAs(struct { n: []const u8 }));

    const atLeastThree = struct {
        fn f(row: Row) bool {
            return row.n >= 3;
        }
    }.f;
    it.reset();
    const found = (try it.findFirstAs(Row, atLeastThree)) orelse return error.TestUnexpectedResult;
    defer found.deinit();
    try std.testing.expectEqual(@as(u64, 3), found.data.single.n);

    const never = struct {
        fn f(row: Row) bool {
            return row.n > 100;
        }
    }.f;
    it.reset();
    try std.testing.expect((try it.findFirstAs(Row, never)) == null);
}
