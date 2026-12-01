//! Scalar user-defined functions against the engine. The registry is
//! process-wide, so every test registers the functions it calls under names of
//! its own and drops them again.

const std = @import("std");
const chdb = @import("root.zig");

const testing = std.testing;

fn connect() !*chdb.Connection {
    return chdb.initConnection(testing.allocator, .{});
}

fn register(conn: *chdb.Connection, name: []const u8, function: anytype, options: chdb.ScalarFunctionOptions) !void {
    var diagnostics: chdb.Diagnostics = .{};
    var with_diagnostics = options;
    with_diagnostics.diagnostics = &diagnostics;
    chdb.registerScalarFunction(conn, name, function, with_diagnostics) catch |err| {
        std.debug.print("registering {s} failed: {s}\n", .{ name, diagnostics.message() });
        return err;
    };
}

fn drop(name: []const u8) !void {
    var diagnostics: chdb.Diagnostics = .{};
    chdb.dropScalarFunction(name, &diagnostics) catch |err| {
        std.debug.print("dropping {s} failed: {s}\n", .{ name, diagnostics.message() });
        return err;
    };
}

fn expectRegistrationError(conn: *chdb.Connection, name: []const u8, function: anytype, options: chdb.ScalarFunctionOptions, fragment: []const u8) !void {
    var diagnostics: chdb.Diagnostics = .{};
    var with_diagnostics = options;
    with_diagnostics.diagnostics = &diagnostics;
    try testing.expectError(chdb.Error.RegistrationFailed, chdb.registerScalarFunction(conn, name, function, with_diagnostics));
    try expectContains(diagnostics.message(), fragment);
}

fn expectContains(haystack: []const u8, needle: []const u8) !void {
    if (std.mem.indexOf(u8, haystack, needle) == null) {
        std.debug.print("expected \"{s}\" in \"{s}\"\n", .{ needle, haystack });
        return error.TestExpectedSubstring;
    }
}

/// Runs `sql` and compares its JSONEachRow output with `expected`.
fn expectRows(conn: *chdb.Connection, sql: []const u8, expected: []const u8) !void {
    var result = try conn.query(@constCast(sql));
    defer result.deinit();
    if (result.getError()) |message| {
        std.debug.print("{s}\nfailed: {s}\n", .{ sql, message });
        return error.TestUnexpectedError;
    }
    try testing.expectEqualStrings(expected, result.data());
}

/// Runs `sql` and expects it to fail with a message containing `fragment`.
fn expectQueryError(conn: *chdb.Connection, sql: []const u8, fragment: []const u8) !void {
    var result = try conn.query(@constCast(sql));
    defer result.deinit();
    const message = result.getError() orelse {
        std.debug.print("{s}\nsucceeded: {s}\n", .{ sql, result.data() });
        return error.TestExpectedError;
    };
    try expectContains(message, fragment);
}

fn plusOne(x: i64) i64 {
    return x + 1;
}

test "a row function computes each row of every batch" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_plus_one", plusOne, .{});
    defer drop("zig_plus_one") catch {};

    try expectRows(conn, "SELECT zig_plus_one(41) AS v", "{\"v\":42}\n");
    try expectRows(conn, "SELECT zig_plus_one(toInt64(number)) AS v FROM numbers(3)", "{\"v\":1}\n{\"v\":2}\n{\"v\":3}\n");
    try expectRows(conn, "SELECT sum(zig_plus_one(toInt64(number))) AS v FROM numbers(200000)", "{\"v\":20000100000}\n");
    // An Int32 converts to the declared Int64 without loss; a UInt64 does not.
    try expectRows(conn, "SELECT zig_plus_one(toInt32(-5)) AS v, toTypeName(zig_plus_one(1)) AS t", "{\"v\":-4,\"t\":\"Int64\"}\n");
    try expectQueryError(conn, "SELECT zig_plus_one(number) FROM numbers(1)", "does not convert to the declared Int64");
    try expectQueryError(conn, "SELECT zig_plus_one(1, 2)", "NUMBER_OF_ARGUMENTS_DOESNT_MATCH");
}

test "a function runs in a streaming query, chunk by chunk" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_plus_one_streamed", plusOne, .{});
    defer drop("zig_plus_one_streamed") catch {};
    var stream = try conn.queryStreaming(@constCast("SELECT zig_plus_one_streamed(toInt64(number)) AS v FROM numbers(30000) SETTINGS max_block_size = 10000"));
    defer stream.deinit();
    try testing.expect(stream.isSuccess());
    var chunks: usize = 0;
    var rows: usize = 0;
    var sum: i64 = 0;
    while (true) {
        var chunk = try conn.nextStreamingChunk(&stream);
        defer chunk.deinit();
        try testing.expect(chunk.isSuccess());
        if (chunk.size() == 0) break;
        chunks += 1;
        var it = chunk.iter(testing.allocator);
        while (it.nextRow()) |row| {
            // {"v":N}
            sum += try std.fmt.parseInt(i64, row[5 .. row.len - 1], 10);
            rows += 1;
        }
    }
    try testing.expect(chunks > 1);
    try testing.expectEqual(@as(usize, 30000), rows);
    try testing.expectEqual(@as(i64, 450015000), sum);
}

fn Increment(comptime T: type) type {
    return struct {
        fn call(x: T) T {
            return x + 1;
        }
    };
}

fn not(x: bool) bool {
    return !x;
}

test "row functions take and return booleans, integers and floats" {
    const conn = try connect();
    defer conn.deinit();
    inline for (.{
        .{ i8, "Int8", "126", "127" },
        .{ i16, "Int16", "-32768", "-32767" },
        .{ i32, "Int32", "2147483646", "2147483647" },
        .{ i64, "Int64", "9223372036854775806", "9223372036854775807" },
        .{ u8, "UInt8", "254", "255" },
        .{ u16, "UInt16", "65534", "65535" },
        .{ u32, "UInt32", "4294967294", "4294967295" },
        .{ u64, "UInt64", "18446744073709551614", "18446744073709551615" },
        .{ f32, "Float32", "1.5", "2.5" },
        .{ f64, "Float64", "-0.25", "0.75" },
    }) |case| {
        const name = "zig_increment_" ++ @typeName(case[0]);
        try register(conn, name, Increment(case[0]).call, .{});
        defer drop(name) catch {};
        try expectRows(conn, "SELECT " ++ name ++ "(to" ++ case[1] ++ "('" ++ case[2] ++ "')) AS v, toTypeName(" ++ name ++ "(to" ++ case[1] ++ "(0))) AS t", "{\"v\":" ++ case[3] ++ ",\"t\":\"" ++ case[1] ++ "\"}\n");
    }
    // UInt64, which numbers() produces, needs no cast for a u64 parameter.
    try register(conn, "zig_increment_numbers", Increment(u64).call, .{});
    defer drop("zig_increment_numbers") catch {};
    try expectRows(conn, "SELECT sum(zig_increment_numbers(number)) AS v FROM numbers(1000)", "{\"v\":500500}\n");

    try register(conn, "zig_not", not, .{});
    defer drop("zig_not") catch {};
    try expectRows(conn, "SELECT zig_not(true) AS a, zig_not(false) AS b, toTypeName(zig_not(true)) AS t", "{\"a\":false,\"b\":true,\"t\":\"Bool\"}\n");
    // Bools are bits: a thousand of them span many bytes.
    try expectRows(conn, "SELECT countIf(zig_not(CAST(number % 3 = 0, 'Bool'))) AS v FROM numbers(1000)", "{\"v\":666}\n");
}

fn upper(allocator: std.mem.Allocator, s: []const u8) ![]const u8 {
    return std.ascii.allocUpperString(allocator, s);
}

fn trim(s: []const u8) []const u8 {
    return std.mem.trim(u8, s, " ");
}

fn byteLength(s: []const u8) u64 {
    return s.len;
}

fn invert(allocator: std.mem.Allocator, s: []const u8) ![]u8 {
    const out = try allocator.alloc(u8, s.len);
    for (out, s) |*o, b| o.* = ~b;
    return out;
}

test "row functions take and return strings and binary strings" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_upper", upper, .{});
    defer drop("zig_upper") catch {};
    try register(conn, "zig_trim", trim, .{});
    defer drop("zig_trim") catch {};
    try register(conn, "zig_byte_length", byteLength, .{});
    defer drop("zig_byte_length") catch {};
    try register(conn, "zig_byte_length_binary", byteLength, .{ .binary_strings = true });
    defer drop("zig_byte_length_binary") catch {};
    try register(conn, "zig_invert", invert, .{ .binary_strings = true });
    defer drop("zig_invert") catch {};

    try expectRows(conn, "SELECT zig_upper('héllo, world') AS v, toTypeName(zig_upper('')) AS t", "{\"v\":\"HéLLO, WORLD\",\"t\":\"String\"}\n");
    try expectRows(conn, "SELECT zig_upper(toString(number)) AS v FROM numbers(2)", "{\"v\":\"0\"}\n{\"v\":\"1\"}\n");
    // The allocator's memory is reused row after row.
    try expectRows(conn, "SELECT sum(length(zig_upper(toString(number)))) AS v FROM numbers(100000)", "{\"v\":488890}\n");
    try expectRows(conn, "SELECT length(zig_upper(repeat('a', 1000000))) AS v", "{\"v\":1000000}\n");
    // A returned slice of the argument is copied before the argument goes away.
    try expectRows(conn, "SELECT zig_trim('  a b  ') AS a, zig_trim('') AS b, zig_trim(toFixedString(' x', 2)) AS c, zig_trim(toLowCardinality('y ')) AS d", "{\"a\":\"a b\",\"b\":\"\",\"c\":\"x\",\"d\":\"y\"}\n");

    // A String that is not valid UTF-8 reaches the function only as a binary string.
    try expectQueryError(conn, "SELECT zig_byte_length(unhex('FF00FF'))", "not valid UTF-8");
    try expectRows(conn, "SELECT zig_byte_length_binary(unhex('FF00FF')) AS a, zig_byte_length_binary('héllo') AS b", "{\"a\":3,\"b\":6}\n");
    try expectRows(conn, "SELECT hex(zig_invert(unhex('00FF7F'))) AS v", "{\"v\":\"FF0080\"}\n");

    // FixedString and UUID arguments arrive as Arrow fixed-size binary.
    try register(conn, "zig_fixed_length", byteLength, .{ .argument_types = &.{"FixedString(3)"} });
    defer drop("zig_fixed_length") catch {};
    try register(conn, "zig_uuid_length", byteLength, .{ .argument_types = &.{"UUID"} });
    defer drop("zig_uuid_length") catch {};
    try expectRows(conn, "SELECT zig_fixed_length(toFixedString('ab', 3)) AS a, zig_uuid_length(toUUID('123e4567-e89b-12d3-a456-426614174000')) AS b", "{\"a\":3,\"b\":16}\n");
    // Enum and 128/256-bit integer arguments arrive as their text.
    try register(conn, "zig_enum_text", identity, .{ .argument_types = &.{"Enum8('red' = 1, 'green' = 2)"} });
    defer drop("zig_enum_text") catch {};
    try register(conn, "zig_int128_text", identity, .{ .argument_types = &.{"Int128"} });
    defer drop("zig_int128_text") catch {};
    try expectRows(conn, "SELECT zig_enum_text(CAST('green', 'Enum8(\\'red\\' = 1, \\'green\\' = 2)')) AS a, zig_int128_text(toInt128('-170141183460469231731687303715884105728')) AS b", "{\"a\":\"green\",\"b\":\"-170141183460469231731687303715884105728\"}\n");
}

fn nextDay(d: chdb.Date) chdb.Date {
    return .{ .days = d.days + 1 };
}

fn addHour(t: chdb.DateTime) chdb.DateTime {
    return .{ .seconds = t.seconds + 3600 };
}

fn addMillisecond(t: chdb.DateTime64(3)) chdb.DateTime64(3) {
    return .{ .ticks = t.ticks + 1 };
}

fn microseconds(t: chdb.DateTime64(6)) i64 {
    return t.ticks;
}

test "row functions take and return dates and times" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_next_day", nextDay, .{});
    defer drop("zig_next_day") catch {};
    try register(conn, "zig_next_date", nextDay, .{ .argument_types = &.{"Date"}, .return_type = "Date" });
    defer drop("zig_next_date") catch {};
    try register(conn, "zig_add_hour", addHour, .{});
    defer drop("zig_add_hour") catch {};
    try register(conn, "zig_add_millisecond", addMillisecond, .{});
    defer drop("zig_add_millisecond") catch {};
    try register(conn, "zig_microseconds", microseconds, .{ .argument_types = &.{"DateTime64(6, 'Asia/Shanghai')"} });
    defer drop("zig_microseconds") catch {};

    // Date and Date32 both convert to the Date32 a Date parameter declares.
    try expectRows(conn, "SELECT zig_next_day(toDate('2024-02-28')) AS a, zig_next_day(toDate32('1900-01-01')) AS b, toTypeName(zig_next_day(toDate32('2000-01-01'))) AS t", "{\"a\":\"2024-02-29\",\"b\":\"1900-01-02\",\"t\":\"Date32\"}\n");
    try expectRows(conn, "SELECT zig_next_date(toDate('2024-12-31')) AS v, toTypeName(zig_next_date(toDate('2024-12-31'))) AS t", "{\"v\":\"2025-01-01\",\"t\":\"Date\"}\n");
    // Seconds since the epoch, whatever the time zone a DateTime displays in.
    try expectRows(conn, "SELECT toUnixTimestamp(zig_add_hour(toDateTime('2024-01-02 03:04:05', 'UTC'))) AS a, toUnixTimestamp(zig_add_hour(toDateTime('2024-01-02 03:04:05', 'Asia/Shanghai'))) AS b, toTypeName(zig_add_hour(toDateTime(0))) AS t", "{\"a\":1704168245,\"b\":1704139445,\"t\":\"DateTime\"}\n");
    try expectRows(conn, "SELECT toUnixTimestamp64Milli(zig_add_millisecond(toDateTime64('2024-01-02 03:04:05.678', 3, 'UTC'))) AS v, toTypeName(zig_add_millisecond(toDateTime64(0, 3))) AS t", "{\"v\":1704164645679,\"t\":\"DateTime64(3)\"}\n");
    try expectRows(conn, "SELECT zig_microseconds(toDateTime64('2024-01-02 03:04:05.678901', 6, 'UTC')) AS v", "{\"v\":1704164645678901}\n");
}

fn identity(s: []const u8) []const u8 {
    return s;
}

fn timesHundred(x: i64) i64 {
    return x * 100;
}

test "explicit ClickHouse types and conversion of the result" {
    const conn = try connect();
    defer conn.deinit();
    // chDB converts a returned String to the declared type, parsing it.
    try register(conn, "zig_decimal", identity, .{ .return_type = "Decimal(10, 2)" });
    defer drop("zig_decimal") catch {};
    try expectRows(conn, "SELECT zig_decimal('12.34') AS v, toTypeName(zig_decimal('1')) AS t", "{\"v\":12.34,\"t\":\"Decimal(10, 2)\"}\n");
    // A result is narrowed to the declared type, and a value that does not fit is an error.
    try register(conn, "zig_times_hundred", timesHundred, .{ .return_type = "UInt8" });
    defer drop("zig_times_hundred") catch {};
    try expectRows(conn, "SELECT zig_times_hundred(2) AS v, toTypeName(zig_times_hundred(2)) AS t", "{\"v\":200,\"t\":\"UInt8\"}\n");
    try expectQueryError(conn, "SELECT zig_times_hundred(3)", "while converting the result of Scalar function 'zig_times_hundred'");
    // An argument type the parameter cannot read is named when the query runs.
    try register(conn, "zig_plus_one_int32", plusOne, .{ .argument_types = &.{"Int32"} });
    defer drop("zig_plus_one_int32") catch {};
    try expectQueryError(conn, "SELECT zig_plus_one_int32(1)", "argument 1 arrives as Arrow format 'i', which a i64 column cannot read (it reads ClickHouse Int64)");
}

fn halfOfEven(x: i64) ?i64 {
    return if (@rem(x, 2) == 0) @divExact(x, 2) else null;
}

fn nameOfOne(x: i64) ?[]const u8 {
    return if (x == 1) "one" else null;
}

test "an optional return type makes a Nullable result" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_half_of_even", halfOfEven, .{});
    defer drop("zig_half_of_even") catch {};
    try register(conn, "zig_name_of_one", nameOfOne, .{});
    defer drop("zig_name_of_one") catch {};
    try expectRows(conn, "SELECT zig_half_of_even(toInt64(number)) AS v FROM numbers(4)", "{\"v\":0}\n{\"v\":null}\n{\"v\":1}\n{\"v\":null}\n");
    try expectRows(conn, "SELECT zig_name_of_one(toInt64(number)) AS v, toTypeName(v) AS t FROM numbers(2)", "{\"v\":null,\"t\":\"Nullable(String)\"}\n{\"v\":\"one\",\"t\":\"Nullable(String)\"}\n");
    try expectRows(conn, "SELECT toTypeName(zig_half_of_even(1)) AS t", "{\"t\":\"Nullable(Int64)\"}\n");
}

var counted_rows = std.atomic.Value(u64).init(0);

const CountedTimesTen = struct {
    pub fn call(_: CountedTimesTen, x: i64) i64 {
        _ = counted_rows.fetchAdd(1, .monotonic);
        return x * 10;
    }
};

fn isNull(x: ?i64) bool {
    return x == null;
}

fn orDefault(x: ?[]const u8, fallback: []const u8) []const u8 {
    return x orelse fallback;
}

fn timesTen(x: i64) i64 {
    return x * 10;
}

test "NULL arguments skip the function unless it handles them" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_counted_times_ten", CountedTimesTen{}, .{});
    defer drop("zig_counted_times_ten") catch {};
    try register(conn, "zig_is_null", isNull, .{});
    defer drop("zig_is_null") catch {};
    try register(conn, "zig_or_default", orDefault, .{});
    defer drop("zig_or_default") catch {};
    try register(conn, "zig_times_ten_special", timesTen, .{ .special_null_handling = true });
    defer drop("zig_times_ten_special") catch {};

    // By default a row with a NULL argument yields NULL without a call.
    const before = counted_rows.load(.monotonic);
    try expectRows(conn, "SELECT zig_counted_times_ten(if(number % 2 = 0, NULL, toInt64(number))) AS v FROM numbers(4)", "{\"v\":null}\n{\"v\":10}\n{\"v\":null}\n{\"v\":30}\n");
    try testing.expectEqual(before + 2, counted_rows.load(.monotonic));
    try expectRows(conn, "SELECT zig_counted_times_ten(NULL) AS v, toTypeName(zig_counted_times_ten(toNullable(toInt64(1)))) AS t", "{\"v\":null,\"t\":\"Nullable(Int64)\"}\n");

    // An optional parameter receives NULL, and the result type stays as declared.
    try expectRows(conn, "SELECT zig_is_null(if(number = 1, NULL, toInt64(number))) AS v FROM numbers(3)", "{\"v\":false}\n{\"v\":true}\n{\"v\":false}\n");
    try expectRows(conn, "SELECT zig_is_null(NULL) AS v, toTypeName(zig_is_null(toNullable(toInt64(1)))) AS t", "{\"v\":true,\"t\":\"Bool\"}\n");
    try expectRows(conn, "SELECT zig_or_default(NULL, 'x') AS a, zig_or_default('y', 'x') AS b", "{\"a\":\"x\",\"b\":\"y\"}\n");
    // Then a NULL for a parameter that is not optional fails the query.
    try expectQueryError(conn, "SELECT zig_or_default('y', NULL)", "argument 2 is NULL, which a []const u8 parameter cannot take; declare it ?[]const u8 to receive NULLs");
    try expectRows(conn, "SELECT zig_times_ten_special(toNullable(toInt64(2))) AS v, toTypeName(v) AS t", "{\"v\":20,\"t\":\"Int64\"}\n");
    try expectQueryError(conn, "SELECT zig_times_ten_special(NULL)", "argument 1 is NULL, which a i64 parameter cannot take");
}

/// Hands out 0, 1, 2, ... to the rows it is called for.
const Counter = struct {
    next: std.atomic.Value(i64) = .init(0),

    pub fn call(self: *Counter) i64 {
        return self.next.fetchAdd(1, .monotonic);
    }
};

test "a deterministic function without arguments is folded; a volatile one runs per row" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_next", Counter{}, .{});
    defer drop("zig_next") catch {};
    try register(conn, "zig_next_volatile", Counter{}, .{ .is_volatile = true });
    defer drop("zig_next_volatile") catch {};
    try expectRows(conn, "SELECT count(DISTINCT zig_next()) AS a, count(DISTINCT zig_next_volatile()) AS b FROM numbers(5)", "{\"a\":1,\"b\":5}\n");
}

fn failOnZero(x: i64) !i64 {
    if (x == 0) return error.ZeroIsNotAllowed;
    return x;
}

test "an error the function returns fails the query with its name" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_fail_on_zero", failOnZero, .{});
    defer drop("zig_fail_on_zero") catch {};
    try expectQueryError(conn, "SELECT zig_fail_on_zero(toInt64(number)) FROM numbers(3)", "Scalar function 'zig_fail_on_zero' failed on a batch of 3 rows: ZeroIsNotAllowed");
    try expectQueryError(conn, "SELECT zig_fail_on_zero(toInt64(number)) FROM numbers(3)", "UDF_EXECUTION_FAILED");
    // The connection keeps working, and short-circuit evaluation hands the
    // function only the rows its branch takes.
    try expectRows(conn, "SELECT 1 AS v", "{\"v\":1}\n");
    try expectRows(conn, "SELECT if(number > 0, zig_fail_on_zero(toInt64(number)), -1) AS v FROM numbers(3)", "{\"v\":-1}\n{\"v\":1}\n{\"v\":2}\n");
    try expectQueryError(conn, "SELECT zig_fail_on_zero('x')", "does not convert to the declared Int64");
}

/// Queries chDB from inside the function, which must fail rather than wait for
/// the very query that runs it.
const Reentrant = struct {
    conn: *chdb.Connection,

    pub fn call(self: Reentrant, x: i64) !i64 {
        var result = try self.conn.query(@constCast("SELECT 1"));
        result.deinit();
        return x;
    }
};

const RegistersInside = struct {
    conn: *chdb.Connection,

    pub fn call(self: RegistersInside, x: i64) !i64 {
        try chdb.registerScalarFunction(self.conn, "zig_never_registered", plusOne, .{});
        return x;
    }
};

fn dropsInside(x: i64) !i64 {
    try chdb.dropScalarFunction("zig_plus_one", null);
    return x;
}

fn connectsInside(x: i64) !i64 {
    const conn = try chdb.initConnection(std.heap.c_allocator, .{});
    conn.deinit();
    return x;
}

test "a function calling back into chDB fails instead of deadlocking" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_reentrant", Reentrant{ .conn = conn }, .{});
    defer drop("zig_reentrant") catch {};
    try register(conn, "zig_registers_inside", RegistersInside{ .conn = conn }, .{});
    defer drop("zig_registers_inside") catch {};
    try register(conn, "zig_drops_inside", dropsInside, .{});
    defer drop("zig_drops_inside") catch {};
    try register(conn, "zig_connects_inside", connectsInside, .{});
    defer drop("zig_connects_inside") catch {};
    try expectQueryError(conn, "SELECT zig_reentrant(1)", "CalledFromScalarFunction");
    try expectQueryError(conn, "SELECT zig_registers_inside(1)", "CalledFromScalarFunction");
    try expectQueryError(conn, "SELECT zig_drops_inside(1)", "CalledFromScalarFunction");
    try expectQueryError(conn, "SELECT zig_connects_inside(1)", "CalledFromScalarFunction");
    try expectRows(conn, "SELECT 1 AS v", "{\"v\":1}\n");
}

var tracked_destroyed = std.atomic.Value(u32).init(0);

/// Counts how often chDB destroys a registration of it.
const Tracked = struct {
    pub fn call(_: *const Tracked, x: i64) i64 {
        return x;
    }

    pub fn deinit(_: *Tracked) void {
        _ = tracked_destroyed.fetchAdd(1, .seq_cst);
    }
};

test "registration rejects taken names and types chDB cannot use" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_taken", plusOne, .{});
    defer drop("zig_taken") catch {};

    try expectRegistrationError(conn, "zig_taken", plusOne, .{}, "is already registered");
    try expectRegistrationError(conn, "plus", plusOne, .{}, "a built-in function with that name already exists");
    try expectRegistrationError(conn, "LOWER", plusOne, .{}, "a built-in function with that name already exists");
    try expectRegistrationError(conn, "sum", plusOne, .{}, "an aggregate function with that name already exists");
    try expectRegistrationError(conn, "zig_bad_type", plusOne, .{ .argument_types = &.{"NotAType"} }, "NotAType");
    try expectRegistrationError(conn, "zig_bad_return", plusOne, .{ .return_type = "AggregateFunction(sum, UInt64)" }, "has no Arrow form");
    try expectRegistrationError(conn, "zig_too_many_types", plusOne, .{ .argument_types = &.{ "Int64", "Int64" } }, "argument_types names 2 types for a function of 1 arguments");
    try expectRegistrationError(conn, "zig_untyped_batch", weighted, .{}, "a batch function needs argument_types and return_type");
    try testing.expectError(chdb.Error.RegistrationFailed, chdb.registerScalarFunction(conn, "", plusOne, .{}));

    // A failed registration keeps nothing, and destroys nothing of the caller's.
    const destroyed = tracked_destroyed.load(.seq_cst);
    try testing.expectError(chdb.Error.RegistrationFailed, chdb.registerScalarFunction(conn, "zig_taken", Tracked{}, .{}));
    try testing.expectEqual(destroyed, tracked_destroyed.load(.seq_cst));
    try expectRows(conn, "SELECT zig_taken(1) AS v", "{\"v\":2}\n");
}

test "a dropped function is destroyed once, and its name can be registered again" {
    const conn = try connect();
    defer conn.deinit();
    const destroyed = tracked_destroyed.load(.seq_cst);
    try register(conn, "zig_tracked", Tracked{}, .{});
    try expectRows(conn, "SELECT zig_tracked(7) AS v", "{\"v\":7}\n");
    try testing.expectEqual(destroyed, tracked_destroyed.load(.seq_cst));

    try drop("zig_tracked");
    try testing.expectEqual(destroyed + 1, tracked_destroyed.load(.seq_cst));
    try expectQueryError(conn, "SELECT zig_tracked(7)", "UNKNOWN_FUNCTION");

    var diagnostics: chdb.Diagnostics = .{};
    try testing.expectError(chdb.Error.DropFailed, chdb.dropScalarFunction("zig_tracked", &diagnostics));
    try expectContains(diagnostics.message(), "is not registered");
    try testing.expectEqual(destroyed + 1, tracked_destroyed.load(.seq_cst));

    try register(conn, "zig_tracked", Tracked{}, .{});
    try expectRows(conn, "SELECT zig_tracked(8) AS v", "{\"v\":8}\n");
    try drop("zig_tracked");
    try testing.expectEqual(destroyed + 2, tracked_destroyed.load(.seq_cst));
}

test "registrations are process-wide and outlive the connection that made them" {
    defer drop("zig_everywhere") catch {};
    const second = try connect();
    defer second.deinit();
    {
        const first = try connect();
        defer first.deinit();
        try register(first, "zig_everywhere", plusOne, .{});
        try expectRows(second, "SELECT zig_everywhere(1) AS v", "{\"v\":2}\n");
    }
    try expectRows(second, "SELECT zig_everywhere(2) AS v", "{\"v\":3}\n");
}

test "a registration survives closing every connection, and drops without one" {
    {
        const conn = try connect();
        defer conn.deinit();
        try register(conn, "zig_without_connections", plusOne, .{});
    }
    {
        const conn = try connect();
        defer conn.deinit();
        try expectRows(conn, "SELECT zig_without_connections(3) AS v", "{\"v\":4}\n");
    }
    try drop("zig_without_connections");
    const conn = try connect();
    defer conn.deinit();
    try expectQueryError(conn, "SELECT zig_without_connections(3)", "UNKNOWN_FUNCTION");
}

/// Records the threads chDB calls it on.
const ThreadRecorder = struct {
    mutex: *std.Thread.Mutex,
    threads: *std.AutoHashMapUnmanaged(std.Thread.Id, void),

    pub fn call(self: ThreadRecorder, batch: *chdb.ScalarBatch) !void {
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            try self.threads.put(std.heap.c_allocator, std.Thread.getCurrentId(), {});
        }
        const numbers = try batch.column(i64, 0);
        const out = try batch.result(i64);
        for (0..batch.len) |row| try out.append(numbers.get(row).? + 1);
    }
};

test "chDB calls a function from several threads at once" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_plus_one_mt", plusOne, .{});
    defer drop("zig_plus_one_mt") catch {};
    try expectRows(conn, "SELECT sum(zig_plus_one_mt(toInt64(number))) AS v FROM numbers(2000000) SETTINGS max_threads = 8", "{\"v\":2000001000000}\n");

    var mutex: std.Thread.Mutex = .{};
    var threads: std.AutoHashMapUnmanaged(std.Thread.Id, void) = .empty;
    defer threads.deinit(std.heap.c_allocator);
    try register(conn, "zig_record_threads", ThreadRecorder{ .mutex = &mutex, .threads = &threads }, .{ .argument_types = &.{"Int64"}, .return_type = "Int64" });
    try expectRows(conn, "SELECT sum(zig_record_threads(toInt64(number))) AS v FROM numbers_mt(2000000) SETTINGS max_threads = 8, max_block_size = 8192", "{\"v\":2000001000000}\n");
    try drop("zig_record_threads");
    try testing.expect(threads.count() > 1);
}

fn queryRepeatedly(failures: *std.atomic.Value(u32)) void {
    const conn = connect() catch {
        _ = failures.fetchAdd(1, .monotonic);
        return;
    };
    defer conn.deinit();
    for (0..5) |_| {
        expectRows(conn, "SELECT sum(zig_plus_one_threads(toInt64(number))) AS v FROM numbers(300000) SETTINGS max_threads = 2", "{\"v\":45000150000}\n") catch {
            _ = failures.fetchAdd(1, .monotonic);
        };
    }
}

test "queries from several threads use a function concurrently" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_plus_one_threads", plusOne, .{});
    defer drop("zig_plus_one_threads") catch {};
    var failures = std.atomic.Value(u32).init(0);
    var threads: [4]std.Thread = undefined;
    for (&threads) |*thread| thread.* = try std.Thread.spawn(.{}, queryRepeatedly, .{&failures});
    for (threads) |thread| thread.join();
    try testing.expectEqual(@as(u32, 0), failures.load(.monotonic));
}

fn weighted(batch: *chdb.ScalarBatch) !void {
    const values = try batch.column(f64, 0);
    const weights = try batch.column(f64, 1);
    const out = try batch.result(f64);
    for (0..batch.len) |row| try out.append(values.get(row).? * weights.get(row).?);
}

fn evenLabel(batch: *chdb.ScalarBatch) !void {
    const numbers = try batch.column(u64, 0);
    const out = try batch.result([]const u8);
    var buffer: [32]u8 = undefined;
    for (0..batch.len) |row| {
        const n = numbers.get(row).?;
        if (n % 2 == 1) try out.appendNull() else try out.append(try std.fmt.bufPrint(&buffer, "even {d}", .{n}));
    }
}

fn batchIsNull(batch: *chdb.ScalarBatch) !void {
    const strings = try batch.column([]const u8, 0);
    const out = try batch.result(bool);
    for (0..batch.len) |row| try out.append(strings.isNull(row));
}

test "a batch function reads Arrow columns and builds the result" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_weighted", weighted, .{ .argument_types = &.{ "Float64", "Float64" }, .return_type = "Float64" });
    defer drop("zig_weighted") catch {};
    try register(conn, "zig_even_label", evenLabel, .{ .argument_types = &.{"UInt64"}, .return_type = "Nullable(String)" });
    defer drop("zig_even_label") catch {};
    try register(conn, "zig_batch_is_null", batchIsNull, .{ .argument_types = &.{"String"}, .return_type = "Bool", .special_null_handling = true });
    defer drop("zig_batch_is_null") catch {};

    try expectRows(conn, "SELECT zig_weighted(price, quantity) AS v FROM values('price Float64, quantity Float64', (3.5, 2), (4, 3))", "{\"v\":7}\n{\"v\":12}\n");
    try expectRows(conn, "SELECT sum(zig_weighted(toFloat64(number), 2)) AS v FROM numbers(200000)", "{\"v\":39999800000}\n");
    try expectRows(conn, "SELECT zig_even_label(number) AS v FROM numbers(3)", "{\"v\":\"even 0\"}\n{\"v\":null}\n{\"v\":\"even 2\"}\n");
    try expectRows(conn, "SELECT zig_batch_is_null(if(number = 1, NULL, 'a')) AS v FROM numbers(3)", "{\"v\":false}\n{\"v\":true}\n{\"v\":false}\n");
}

fn batchFails(batch: *chdb.ScalarBatch) !void {
    const numbers = try batch.column(i64, 0);
    return batch.fail("cannot take {d} rows starting with {d}", .{ batch.len, numbers.get(0).? });
}

fn batchTooShort(batch: *chdb.ScalarBatch) !void {
    _ = try batch.result(i64);
}

fn batchTooLong(batch: *chdb.ScalarBatch) !void {
    const out = try batch.result(i64);
    for (0..batch.len + 1) |_| try out.append(1);
}

fn batchReadsWrongType(batch: *chdb.ScalarBatch) !void {
    _ = try batch.column(i32, 0);
}

fn batchReadsMissingArgument(batch: *chdb.ScalarBatch) !void {
    _ = try batch.column(i64, 1);
}

fn batchWithoutResult(_: *chdb.ScalarBatch) !void {}

test "a batch function fails the query with a message" {
    const conn = try connect();
    defer conn.deinit();
    const options: chdb.ScalarFunctionOptions = .{ .argument_types = &.{"Int64"}, .return_type = "Int64" };
    inline for (.{
        .{ "zig_batch_fails", batchFails, "cannot take 1 rows starting with 7" },
        .{ "zig_batch_too_short", batchTooShort, "the function returned 0 values for a batch of 1 rows" },
        .{ "zig_batch_too_long", batchTooLong, "the result already holds a value for each of the 1 rows" },
        .{ "zig_batch_wrong_type", batchReadsWrongType, "argument 1 arrives as Arrow format 'l', which a i32 column cannot read (it reads ClickHouse Int32)" },
        .{ "zig_batch_missing_argument", batchReadsMissingArgument, "argument 2 does not exist: the function has 1" },
        .{ "zig_batch_without_result", batchWithoutResult, "the function returned without a result" },
    }) |case| {
        try register(conn, case[0], case[1], options);
        defer drop(case[0]) catch {};
        try expectQueryError(conn, "SELECT " ++ case[0] ++ "(7)", case[2]);
    }
}

var pair_calls = std.atomic.Value(u32).init(0);
var pair_releases = std.atomic.Value(u32).init(0);

/// Returns [n, n] for each n as an Arrow list array of its own making, which
/// `ScalarBatch.result` does not build.
const Pairs = struct {
    const ArrayMemory = struct {
        offsets: []i32,
        values: []u64,
        buffers: [2]?*const anyopaque,
        child_buffers: [2]?*const anyopaque,
        child: chdb.ArrowArray,
        children: [1]*chdb.ArrowArray,
    };

    const SchemaMemory = struct {
        child: chdb.ArrowSchema,
        children: [1]*chdb.ArrowSchema,
    };

    pub fn call(_: Pairs, batch: *chdb.ScalarBatch) !void {
        _ = pair_calls.fetchAdd(1, .seq_cst);
        const numbers = try batch.column(u64, 0);
        const allocator = std.heap.c_allocator;

        const array = try allocator.create(ArrayMemory);
        array.offsets = try allocator.alloc(i32, batch.len + 1);
        array.values = try allocator.alloc(u64, 2 * batch.len);
        for (0..batch.len) |row| {
            array.offsets[row] = @intCast(2 * row);
            array.values[2 * row] = numbers.get(row).?;
            array.values[2 * row + 1] = numbers.get(row).?;
        }
        array.offsets[batch.len] = @intCast(2 * batch.len);
        array.buffers = .{ null, array.offsets.ptr };
        array.child_buffers = .{ null, array.values.ptr };
        array.child = .{ .length = @intCast(2 * batch.len), .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 0, .buffers = &array.child_buffers, .children = null, .dictionary = null, .release = releaseChildArray, .private_data = null };
        array.children = .{&array.child};

        const schema = try allocator.create(SchemaMemory);
        schema.child = .{ .format = "L", .name = "item", .metadata = null, .flags = 0, .n_children = 0, .children = null, .dictionary = null, .release = releaseChildSchema, .private_data = null };
        schema.children = .{&schema.child};

        batch.result_schema.* = .{ .format = "+l", .name = null, .metadata = null, .flags = 0, .n_children = 1, .children = &schema.children, .dictionary = null, .release = releaseSchema, .private_data = schema };
        batch.result_array.* = .{ .length = @intCast(batch.len), .null_count = 0, .offset = 0, .n_buffers = 2, .n_children = 1, .buffers = &array.buffers, .children = &array.children, .dictionary = null, .release = releaseArray, .private_data = array };
    }

    fn releaseArray(array: *chdb.ArrowArray) callconv(.c) void {
        const memory: *ArrayMemory = @ptrCast(@alignCast(array.private_data.?));
        if (memory.child.release) |release| release(&memory.child);
        std.heap.c_allocator.free(memory.offsets);
        std.heap.c_allocator.free(memory.values);
        std.heap.c_allocator.destroy(memory);
        array.release = null;
        _ = pair_releases.fetchAdd(1, .seq_cst);
    }

    fn releaseSchema(schema: *chdb.ArrowSchema) callconv(.c) void {
        const memory: *SchemaMemory = @ptrCast(@alignCast(schema.private_data.?));
        if (memory.child.release) |release| release(&memory.child);
        std.heap.c_allocator.destroy(memory);
        schema.release = null;
        _ = pair_releases.fetchAdd(1, .seq_cst);
    }

    fn releaseChildArray(array: *chdb.ArrowArray) callconv(.c) void {
        array.release = null;
    }

    fn releaseChildSchema(schema: *chdb.ArrowSchema) callconv(.c) void {
        schema.release = null;
    }
};

test "a batch function can hand chDB an Arrow array of its own" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_pairs", Pairs{}, .{ .argument_types = &.{"UInt64"}, .return_type = "Array(UInt64)" });
    defer drop("zig_pairs") catch {};
    const calls = pair_calls.load(.seq_cst);
    const releases = pair_releases.load(.seq_cst);
    try expectRows(conn, "SELECT zig_pairs(number) AS v FROM numbers(3)", "{\"v\":[0,0]}\n{\"v\":[1,1]}\n{\"v\":[2,2]}\n");
    // chDB released the schema and the array of every call.
    const made = pair_calls.load(.seq_cst) - calls;
    try testing.expect(made > 0);
    try testing.expectEqual(releases + 2 * made, pair_releases.load(.seq_cst));
}

var split_calls = std.atomic.Value(u32).init(0);

fn splitLengths(batch: *chdb.ScalarBatch) !void {
    _ = split_calls.fetchAdd(1, .monotonic);
    const strings = try batch.column([]const u8, 0);
    const out = try batch.result(i64);
    for (0..batch.len) |row| try out.append(@intCast(strings.get(row).?.len));
}

test "a block too large for one Arrow batch takes several calls" {
    const conn = try connect();
    defer conn.deinit();
    try register(conn, "zig_split_lengths", splitLengths, .{ .argument_types = &.{"String"}, .return_type = "Int64" });
    defer drop("zig_split_lengths") catch {};
    const calls = split_calls.load(.monotonic);
    try expectRows(conn, "SELECT sum(zig_split_lengths(repeat('x', 100 + number % 2))) AS v, count() AS n FROM numbers(100000) SETTINGS output_format_arrow_max_record_batch_size_bytes = 65536, max_block_size = 65536, max_threads = 1", "{\"v\":10050000,\"n\":100000}\n");
    try testing.expect(split_calls.load(.monotonic) - calls >= 4);
}
