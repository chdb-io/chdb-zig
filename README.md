# chdb-zig

A Zig binding for [chdb](https://github.com/chdb-io/chdb) - the embedded ClickHouse database engine. This library provides a safe and convenient way to interact with ClickHouse directly from Zig, leveraging the language's memory safety features and type system.

## Overview

chdb-zig wraps the C API of chdb, giving you access to a full-featured SQL database that runs in-process without needing to manage a separate server. Whether you need to query Parquet files, create in-memory tables, or perform complex analytical queries, chdb-zig makes it straightforward.

## Basic Usage

Here's a simple example that creates a table and queries it:

```zig
const std = @import("std");
const chdb_zig = @import("chdb_zig");

pub fn main() !void {
    var gpa: std.heap.GeneralPurposeAllocator(.{}) = .{};
    const allocator = gpa.allocator();
    defer _ = gpa.deinit();

    // Initialize a connection with options
    const options = chdb_zig.ChdbConnectionOptions{
        .UseMultiQuery = true,
        .Path = "my_database.db",
    };

    const conn = try chdb_zig.initConnection(allocator, options);
    defer conn.deinit();

    // Create a table
    try conn.execute(@constCast("CREATE TABLE IF NOT EXISTS test (id Int32, name String) " ++
        "ENGINE = MergeTree() ORDER BY id"));

    try conn.execute(@constCast("INSERT INTO test (id,name) VALUES (1,'Alice'), (2,'Bob')"));
    // Query the database
    var result = try conn.query(@constCast("SELECT * FROM test"));
    if (!result.isSuccess()) {
        std.debug.print("Query failed: {?s}\n", .{result.getError()});
        return;
    }
    defer result.deinit();

    // Iterate through results
    var iter = result.iter(allocator);
    while (iter.nextRow()) |row| {
        std.debug.print("Row: {s}\n", .{row});
    }
}
```

## Working with Remote Data

One of the powerful features of chdb is the ability to query remote data sources directly. Here's an example using Parquet files from a URL:

```zig
const query = 
    \\CREATE TABLE IF NOT EXISTS parquet_data ENGINE = MergeTree() 
    \\ORDER BY tuple()
    \\AS SELECT * FROM url('https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet');
;

try conn.execute(@constCast(query));

// Now query the data
var result = try conn.query(@constCast(
    "SELECT URL, COUNT(*) FROM parquet_data " ++
    "GROUP BY URL ORDER BY COUNT(*) DESC LIMIT 10"
));

// Access query statistics
std.debug.print("Elapsed time: {d}ms\n", .{result.elapsedTime()});
std.debug.print("Rows read: {d}\n", .{result.rowsRead()});
std.debug.print("Bytes read: {d}\n", .{result.bytesRead()});
```

## Connection Options

The `ChdbConnectionOptions` struct allows you to configure how the connection behaves:

- `UseMultiQuery` - Enable support for multiple queries in a single statement
- `Path` - File path for persistent storage (omit for in-memory database)
- `LogLevel` - Set logging verbosity (e.g., "debug", "info")
- `CustomArgs` - Pass additional command-line arguments to chdb

## API Overview

### Executing Queries

- `execute()` - Run a query and discard the result
- `query()` - Run a query and return results
- `queryStreaming()` - Stream large result sets

### Working with Results

After executing a query, you get a `ChdbResult` object with the following methods:

- `iter()` - Get an iterator over result rows (NDJSON format)
- `isSuccess()` - Check if the query succeeded
- `getError()` - Retrieve error message if query failed
- `elapsedTime()` - Query execution time
- `rowsRead()` - Number of rows processed
- `bytesRead()` - Number of bytes read
- `storageRowsRead()` - Rows read from disk
- `storageBytesRead()` - Bytes read from disk

### Iterator Methods

The iterator returned by `result.iter()` provides several methods for traversing and processing query results. For optimal performance with multiple allocations, use an arena allocator:

```zig
var arena = std.heap.ArenaAllocator.init(allocator);
defer arena.deinit();

var iter = result.iter(arena.allocator());
```

**Basic Iteration:**

- `nextRow()` - Get next row as a raw slice (zero-copy, no allocation)
- `nextAs(T)` - Get next row parsed as type T (allocates)
- `rowCount()` - Total number of rows in result
- `reset()` - Reset iterator to beginning
- `rowAt(index)` - dGet row at specific inex (zero-copy)
- `maxMemoryUsage()` - Maximum memory needed for results

**Batch Operations:**

- `takeOwned(count)` - Take next N rows (allocates owned slice)
- `takeAsOwned(T, count)` - Take next N rows parsed as type T
- `sliceOwned(start, end)` - Get rows in range as owned slice
- `sliceAsOwned(T, start, end)` - Get rows in range parsed as type T
- `selectOwned(predicate)` - Filter rows with predicate function
- `selectAsOwned(T, predicate)` - Filter and parse rows with predicate

**Arena Allocators:**

Methods ending in `Owned` or using generic type parsing (`As`) perform allocations. For best performance, pass an arena allocator to `iter()`. This allows all allocations to be freed in a single call to `deinit()`, rather than fragmenting memory with individual allocations:

```zig
// Good - all allocations freed together
var arena = std.heap.ArenaAllocator.init(allocator);
defer arena.deinit();

var iter = result.iter(arena.allocator());
const rows = try iter.takeAsOwned(User, 100);
// rows is valid until arena.deinit()
```

Without an arena, allocations may fragment memory and you'll need to manage cleanup individually.

## Memory Management

This library uses Zig's allocator pattern. You should always defer cleanup:

```zig
var gpa: std.heap.GeneralPurposeAllocator(.{}) = .{};
const allocator = gpa.allocator();
defer _ = gpa.deinit();

const conn = try chdb_zig.initConnection(allocator, options);
defer conn.deinit();

var result = try conn.query(@constCast(query));
defer result.deinit();
```

## Scalar User-Defined Functions

`registerScalarFunction` makes a Zig function callable from SQL. chDB evaluates it a block of rows at a time and exchanges the rows with it as Arrow arrays, which the binding turns into Zig values. It needs chdb-core **v26.11.2-rc.3** or later, the engine this release pins.

```zig
const std = @import("std");
const chdb_zig = @import("chdb_zig");

fn plusOne(x: i64) i64 {
    return x + 1;
}

// A row function may take an allocator first. What it allocates is freed once
// the row's result has been copied.
fn shout(allocator: std.mem.Allocator, s: []const u8) ![]const u8 {
    return std.ascii.allocUpperString(allocator, s);
}

// A value with a `call` method carries state: `call` gets the registered
// value, then the SQL arguments.
const Scale = struct {
    factor: f64,

    pub fn call(self: *const Scale, x: f64) f64 {
        return x * self.factor;
    }
};

pub fn main() !void {
    var gpa: std.heap.GeneralPurposeAllocator(.{}) = .{};
    defer _ = gpa.deinit();
    const conn = try chdb_zig.initConnection(gpa.allocator(), .{});
    defer conn.deinit();

    // Callable from every connection of the process until dropped.
    try chdb_zig.registerScalarFunction(conn, "plus_one", plusOne, .{});
    defer chdb_zig.dropScalarFunction("plus_one", null) catch {};
    try chdb_zig.registerScalarFunction(conn, "shout", shout, .{});
    defer chdb_zig.dropScalarFunction("shout", null) catch {};
    try chdb_zig.registerScalarFunction(conn, "scale", Scale{ .factor = 2.5 }, .{});
    defer chdb_zig.dropScalarFunction("scale", null) catch {};

    var result = try conn.query(@constCast(
        "SELECT plus_one(toInt64(number)) AS n, shout('hi') AS s, scale(2) AS x FROM numbers(2)",
    ));
    defer result.deinit();
    // {"n":1,"s":"HI","x":5}
    // {"n":2,"s":"HI","x":5}
    std.debug.print("{s}", .{result.data()});
}
```

The parameter and return types choose the ClickHouse argument and result types:

| Zig type | ClickHouse type | Arrow format chDB passes | Arrow format returned |
| --- | --- | --- | --- |
| `bool` | `Bool` | `b` | `b` |
| `i8`, `i16`, `i32`, `i64` | `Int8` to `Int64` | `c`, `s`, `i`, `l` | the same |
| `u8`, `u16`, `u32`, `u64` | `UInt8` to `UInt64` | `C`, `S`, `I`, `L` | the same |
| `f32`, `f64` | `Float32`, `Float64` | `f`, `g` | the same |
| `[]const u8` (any u8 slice as a return type) | `String` | `u`, or `z` with `binary_strings`; `w:N` for a declared `FixedString(N)` or `UUID` | `Z` (large binary) |
| `chdb_zig.Date` (`days` since 1970-01-01) | `Date32`, which a `Date` converts to | `tdD` | `tdD` |
| `chdb_zig.DateTime` (`seconds` since the epoch) | `DateTime` | `tss:` and the column's time zone | `tss:UTC` |
| `chdb_zig.DateTime64(p)`, p = 0, 3, 6 or 9 (`ticks`) | `DateTime64(p)` | `tss:`, `tsm:`, `tsu:` or `tsn:` and the time zone | the same, with `UTC` |
| `?T` | as `T` for a parameter, which then receives NULL; `Nullable(T)` for a return type | | |

A row function's return type may also be an error union. Other ClickHouse types are named through the options: `argument_types` lists the arguments' types, and `return_type` gives the result's. A Nullable or LowCardinality argument type means its base type. chDB converts each argument to its declared type before the call when that loses nothing, so an `Int32` column works for an `Int64` parameter while a `UInt64` one fails the query; `numbers()` yields `UInt64`, so cast it with `toInt64`. It converts the result to the declared type like `CAST` does, and a value that does not fit fails the query. A `[]const u8` result can therefore fill a `Decimal(10, 2)` or a `UUID`, and an `Enum` or 128/256-bit integer argument arrives as its text in a `[]const u8`.

The other options:

- `is_volatile` - The function can return different results for the same arguments, like `rand()`. Otherwise chDB may evaluate a call with constant arguments, or without arguments, once for all rows.
- `special_null_handling` - By default a row with a NULL argument yields NULL without reaching the function, and the result type becomes Nullable. A function with an optional (`?T`) parameter, or registered with this option, receives every row and keeps its declared result type; a NULL for a parameter that is not optional then fails the query.
- `binary_strings` - Pass `String` arguments as Arrow binary rather than UTF-8. Without it, an argument that is not valid UTF-8 fails the query.
- `diagnostics` - A `*chdb_zig.Diagnostics` that receives the message when registration fails.

**Batch functions.** A function whose only parameter is a `*chdb_zig.ScalarBatch` is called once per block and needs `argument_types` and `return_type`. `batch.column(T, i)` reads argument `i` as `T` values, with `get(row)` returning null for NULL, and `batch.result(T)` builds the result with `append` and `appendNull`. `batch.fail(format, args)` sets the message the query fails with. To return a type that `result` does not build, such as an `Array`, fill `batch.result_schema` and `batch.result_array` with an Arrow array and release callbacks of your own; the raw arguments are in `batch.arguments` and `batch.argument_schema`.

```zig
fn weighted(batch: *chdb_zig.ScalarBatch) !void {
    const values = try batch.column(f64, 0);
    const weights = try batch.column(f64, 1);
    const out = try batch.result(f64);
    for (0..batch.len) |row| try out.append(values.get(row).? * weights.get(row).?);
}

try chdb_zig.registerScalarFunction(conn, "weighted", weighted, .{
    .argument_types = &.{ "Float64", "Float64" },
    .return_type = "Float64",
});
```

**Errors.** An error the function returns fails the query with the error's name, e.g. `Scalar function 'f' failed on a batch of 3 rows: ZeroIsNotAllowed`. A panic, including the integer overflow that Debug and ReleaseSafe builds check, is not an error: Zig prints the panic and its stack trace and ends the process, as anywhere else, and nothing unwinds into chDB. Registration fails with `error.RegistrationFailed`, and the diagnostics carry chDB's reason, when the name is taken by a built-in, aggregate or other user-defined function, or when a type is unknown or has no Arrow form. Names are case-sensitive, but a case-insensitive built-in such as `lower` takes every spelling, `LOWER` included. Dropping a name that is not registered fails with `error.DropFailed`.

**Threads.** chDB calls a function on its engine threads, from several at once, so the function must be safe to run concurrently: keep a function object's state immutable or guard it with `std.Thread.Mutex` or `std.atomic`. It runs directly on those threads, so a query that calls it works the same through `query`, `execute` and `queryStreaming`. It must not call into chDB itself. A query on the connection that is running it would wait for that very query, so the binding's query, connect and registration functions return `error.CalledFromScalarFunction` there, and `Connection.deinit` and `closeStreaming` panic. `[]const u8` arguments point into chDB's buffers, which are valid only during the call; copy what you keep.

**The registry is process-wide**, unlike DuckDB's per-connection functions: a registered function is callable from every connection, including ones opened later, and stays registered when every connection closes, until `dropScalarFunction(name, diagnostics)`, which needs no connection. A query already running it finishes with it. The registration owns a copy of the function value. chDB destroys it, calling its `deinit` if it has one, once the function is dropped and nothing uses it anymore; that may happen on any thread, and `deinit` must not call into chDB either. chDB does not destroy registered functions at process exit. A failed registration keeps nothing.

**Engine version.** The binding looks up `chdb_create_scalar_function` and `chdb_drop_scalar_function` at run time, so a program still loads and runs with an older libchdb. Registration then fails with `error.ScalarFunctionsUnavailable`, and the diagnostics say `this libchdb lacks the scalar function ABI (needs v26.11.2-rc.3 or later)` along with the loaded version.

## Installation

chdb-zig runs on Linux (x86_64 and aarch64) and on Windows (x86_64 only: Windows 10 1607 / Windows Server 2016 or later, and a CPU with AVX2). The first build downloads libchdb for the platform you build for.

### Add as a Dependency

Add chdb-zig to your `build.zig.zon`; `zig fetch --save` writes the `.chdb_zig` entry with its URL and hash:

```sh
zig fetch --save https://github.com/chdb-io/chdb-zig/archive/refs/tags/0.0.10.tar.gz
```

### Configure in build.zig

In your `build.zig`, add the dependency to your executable:

```zig
const chdb_dep = b.dependency("chdb_zig", .{
    .target = target,
    .optimize = optimize,
});

// Get the module from the dependency
const chdb_module = chdb_dep.module("chdb_zig");
chdb_module.link_libc = true;

// Add the module to your executable's imports
exe.root_module.addImport("chdb_zig", chdb_module);
```

Now you can import and use chdb-zig in your code:

```zig
const chdb_zig = @import("chdb_zig");
```

### Windows

Windows has no rpath: a program finds `libchdb.dll` next to its executable or on `PATH`. Add this to your `build.zig`, after the steps that `zig init` writes:

```zig
if (target.result.os.tag == .windows) {
    const libchdb = chdb_dep.namedLazyPath("libchdb.dll");
    // Next to the installed executable. `zig build run` uses that one when the
    // run step depends on the install step.
    b.getInstallStep().dependOn(&b.addInstallBinFile(libchdb, "libchdb.dll").step);
    // Tests run from the cache directory, so their run step needs it on PATH.
    run_exe_tests.addPathDir(libchdb.dirname().getPath(b));
}
```

In SQL a backslash starts an escape sequence, so write paths with forward slashes: `file('C:/data/data.parquet')`. Close every connection to a database directory before you delete it, because Windows does not delete open files.

## Contributing

Contributions are welcome. Feel free to open issues or submit pull requests.

## License

Licensed under the Apache License, Version 2.0. See the [LICENSE](LICENSE) file for details.
