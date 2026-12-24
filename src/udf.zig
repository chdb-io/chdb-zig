//! Scalar user-defined functions: Zig functions that SQL calls by name.
//!
//! chDB evaluates a registered function one batch of rows at a time. It hands
//! over the arguments as Arrow C Data, a struct array with one child per
//! argument, and takes the result back the same way. A row function sees each
//! row as typed Zig values and returns one; a batch function reads the Arrow
//! columns and builds the result itself. Both run on chDB's engine threads,
//! several at once. Registrations are process-wide: a function registered
//! through one connection is callable from every connection until dropped.

const std = @import("std");
const builtin = @import("builtin");
const chdb = @import("chdb.zig");

const c = chdb.chdb_headers;
const Connection = chdb.Connection;
const Error = chdb.Error;

/// Registrations and result buffers outlive the calls that make them and are
/// freed on chDB's threads, so they live in C memory.
const c_allocator = std.heap.c_allocator;

/// The first chdb-core release with the scalar function ABI.
const minimum_engine = "v26.11.2-rc.3";

/// struct ArrowSchema of the Arrow C Data Interface (arrow/c/abi.h).
pub const ArrowSchema = extern struct {
    format: ?[*:0]const u8,
    name: ?[*:0]const u8,
    metadata: ?[*]const u8,
    flags: i64,
    n_children: i64,
    children: ?[*]*ArrowSchema,
    dictionary: ?*ArrowSchema,
    release: ?*const fn (*ArrowSchema) callconv(.c) void,
    private_data: ?*anyopaque,
};

/// struct ArrowArray of the Arrow C Data Interface (arrow/c/abi.h).
pub const ArrowArray = extern struct {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: ?[*]?*const anyopaque,
    children: ?[*]*ArrowArray,
    dictionary: ?*ArrowArray,
    release: ?*const fn (*ArrowArray) callconv(.c) void,
    private_data: ?*anyopaque,
};

/// A Date32 value, which a Date also converts to: days since 1970-01-01.
pub const Date = extern struct { days: i32 };

/// A DateTime value: seconds since 1970-01-01 00:00:00 UTC. A DateTime's time
/// zone only changes how it is displayed, so it plays no part here.
pub const DateTime = extern struct { seconds: i64 };

/// A DateTime64 value with `precision` decimal digits of a second: ticks of
/// 10^-precision seconds since 1970-01-01 00:00:00 UTC. Arrow timestamps come
/// in seconds, milliseconds, microseconds and nanoseconds, so the precision is
/// 0, 3, 6 or 9; name other precisions with `argument_types`/`return_type`.
pub fn DateTime64(comptime precision: u4) type {
    const unit = switch (precision) {
        0 => "s",
        3 => "m",
        6 => "u",
        9 => "n",
        else => @compileError("DateTime64 precision must be 0, 3, 6 or 9"),
    };
    return extern struct {
        ticks: i64,

        pub const datetime64_precision = precision;
        pub const arrow_unit = unit;
    };
}

/// How `registerScalarFunction` registers a function.
pub const Options = struct {
    /// ClickHouse types of the arguments, e.g. "Int64" or "DateTime64(3, 'UTC')".
    /// A row function derives them from its parameter types unless given here;
    /// a batch function needs them. A Nullable or LowCardinality type means its
    /// base type. An argument of another type is accepted when it converts
    /// without loss, e.g. an Int32 for an Int64, and arrives converted.
    argument_types: ?[]const []const u8 = null,
    /// ClickHouse type of the result, e.g. "Nullable(String)". A row function
    /// derives it from its return type unless given here; a batch function needs
    /// it. chDB converts what the function returns to it like CAST does, except
    /// that a value which does not fit fails the query.
    return_type: ?[]const u8 = null,
    /// The function can return different results for the same arguments, like
    /// rand(). chDB then evaluates every row instead of folding a call with
    /// constant arguments, or without arguments, into one value.
    is_volatile: bool = false,
    /// Pass NULL arguments to the function and keep the return type as declared.
    /// Without it, a row with a NULL argument yields NULL without reaching the
    /// function, and the result becomes Nullable. A row function also gets it by
    /// declaring a parameter optional.
    special_null_handling: bool = false,
    /// Pass String arguments, at any depth, as Arrow binary instead of UTF-8, so
    /// that values which are not valid UTF-8 reach the function instead of
    /// failing the query.
    binary_strings: bool = false,
    /// Receives the message when registration fails.
    diagnostics: ?*Diagnostics = null,
};

/// The message of a failed registration or drop.
pub const Diagnostics = struct {
    buffer: [1024]u8 = undefined,
    len: usize = 0,

    /// chDB's or the binding's explanation, truncated to the buffer.
    pub fn message(self: *const Diagnostics) []const u8 {
        return self.buffer[0..self.len];
    }

    fn set(self: *Diagnostics, comptime format: []const u8, args: anytype) void {
        var writer = std.Io.Writer.fixed(&self.buffer);
        writer.print(format, args) catch {};
        self.len = writer.end;
    }
};

fn diagnose(diagnostics: ?*Diagnostics, comptime format: []const u8, args: anytype) void {
    if (diagnostics) |d| d.set(format, args);
}

// chdb_scalar_function_options and its flags, mirrored from chdb.h so that the
// binding still builds against a header that predates them.
const FunctionOptions = extern struct {
    struct_size: usize,
    argument_types: ?[*]const [*:0]const u8,
    argument_count: usize,
    return_type: [*:0]const u8,
    flags: u32,
    callback: *const Callback,
    user_data: ?*anyopaque,
    destroy: ?*const fn (?*anyopaque) callconv(.c) void,
};

const flag_volatile: u32 = 1 << 0;
const flag_special_null_handling: u32 = 1 << 1;
const flag_binary_strings: u32 = 1 << 2;

const Callback = fn (
    user_data: ?*anyopaque,
    argument_schema: *ArrowSchema,
    arguments: *ArrowArray,
    result_schema: *ArrowSchema,
    result: *ArrowArray,
    error_message: [*]u8,
    error_size: usize,
) callconv(.c) c_int;

/// The scalar function entry points of the loaded libchdb. They are looked up
/// when needed rather than linked, so that the binding still loads, and works
/// for everything else, with a libchdb that predates them.
const Abi = struct {
    create: *const fn (c.chdb_connection, [*:0]const u8, *const FunctionOptions) callconv(.c) [*c]c.chdb_result,
    drop: *const fn (c.chdb_connection, [*:0]const u8) callconv(.c) [*c]c.chdb_result,

    fn load() ?Abi {
        return .{
            .create = @ptrCast(@alignCast(lookup("chdb_create_scalar_function") orelse return null)),
            .drop = @ptrCast(@alignCast(lookup("chdb_drop_scalar_function") orelse return null)),
        };
    }
};

/// Looks a symbol up in every object the process has loaded, libchdb among
/// them: a null handle is RTLD_DEFAULT on Linux. Windows has no such handle, so
/// there it looks in libchdb.dll, which the program is linked against.
fn lookup(symbol: [*:0]const u8) ?*anyopaque {
    if (builtin.os.tag == .windows) {
        const libchdb = win32.GetModuleHandleA("libchdb.dll") orelse return null;
        return win32.GetProcAddress(libchdb, symbol);
    }
    return std.c.dlsym(null, symbol);
}

const win32 = struct {
    extern "kernel32" fn GetModuleHandleA(name: [*:0]const u8) callconv(.winapi) ?*anyopaque;
    extern "kernel32" fn GetProcAddress(module: *anyopaque, name: [*:0]const u8) callconv(.winapi) ?*anyopaque;
};

fn unavailable(diagnostics: ?*Diagnostics) Error {
    const reason = "this libchdb lacks the scalar function ABI (needs " ++ minimum_engine ++ " or later)";
    const version: ?*const fn () callconv(.c) [*:0]const u8 = @ptrCast(@alignCast(lookup("chdb_version")));
    if (version) |v| diagnose(diagnostics, reason ++ "; loaded {s}", .{std.mem.span(v())}) else diagnose(diagnostics, reason, .{});
    return Error.ScalarFunctionsUnavailable;
}

/// Set while this thread runs a scalar function or destroys one. Neither may
/// call into chDB: a query on the connection that is running the function
/// waits for the very query it is part of, forever.
threadlocal var in_scalar_function = false;

/// Whether a chDB call now would come from inside a scalar function.
pub fn insideScalarFunction() bool {
    return in_scalar_function;
}

/// Registers `function` as the scalar function `name`, callable from SQL in
/// every connection of the process, including ones opened later, until `drop`.
/// Closing connections does not unregister it. The name must not be taken by a
/// built-in, aggregate or other user-defined function.
///
/// `function` is a function, or a value of a struct with a `pub fn call` whose
/// first parameter is the struct, a pointer to it or a const pointer to it.
/// Its other parameters choose how chDB calls it:
///
/// - Row style: a parameter per SQL argument, after an optional
///   `std.mem.Allocator`, typed bool, i8 to i64, u8 to u64, f32, f64,
///   `[]const u8` (String), `Date`, `DateTime` or `DateTime64(p)`, or an
///   optional of one, which receives NULL. It returns one of those types (any
///   u8 slice for String), optionally in an error union. The allocator belongs
///   to the row: what it allocated is freed once the result is copied.
/// - Batch style: a single `*Batch` parameter and a void result, optionally in
///   an error union; `options` must name the argument and result types.
///
/// An error the function returns fails the query with the error's name, or
/// with the message `Batch.fail` wrote. chDB calls the function from several
/// threads at once, so it must be safe to run concurrently, and it must not
/// call into chDB: there the binding's functions that query or register
/// return `CalledFromScalarFunction`, and `Connection.deinit` and
/// `closeStreaming` panic. A panic in the function ends the process like any
/// Zig panic.
///
/// On success the registration owns a copy of `function`. chDB destroys it
/// once the function is dropped and nothing uses it anymore, calling its
/// `deinit`, if the struct has one, on any thread; `deinit` must not call into
/// chDB either. A failed registration keeps nothing.
pub fn register(conn: *Connection, name: []const u8, function: anytype, options: Options) Error!void {
    if (in_scalar_function) return Error.CalledFromScalarFunction;
    const Function = @TypeOf(function);
    const Impl = if (@typeInfo(Function) == .@"fn") Registration(Function, function) else Registration(Function, {});
    const abi = Abi.load() orelse return unavailable(options.diagnostics);

    var arena = std.heap.ArenaAllocator.init(conn.allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    const name_z = scratch.dupeZ(u8, name) catch return Error.AllocatorOutOfMemory;
    const argument_types = try Impl.argumentTypes(scratch, options);
    const return_type = try Impl.returnType(scratch, options);

    const registration = c_allocator.create(Impl) catch return Error.AllocatorOutOfMemory;
    registration.* = Impl.init(function);
    const ffi_options: FunctionOptions = .{
        .struct_size = @sizeOf(FunctionOptions),
        .argument_types = argument_types.ptr,
        .argument_count = argument_types.len,
        .return_type = return_type,
        .flags = Impl.flags(options),
        .callback = Impl.callback,
        .user_data = registration,
        .destroy = Impl.destroy,
    };
    check(abi.create(conn.conn.*, name_z, &ffi_options), options.diagnostics, Error.RegistrationFailed) catch |err| {
        c_allocator.destroy(registration);
        return err;
    };
}

/// Unregisters a function registered with `register`; a query already running
/// it finishes with it. Registrations outlive connections, so this needs none
/// and also works after every connection has closed.
pub fn drop(name: []const u8, diagnostics: ?*Diagnostics) Error!void {
    if (in_scalar_function) return Error.CalledFromScalarFunction;
    const abi = Abi.load() orelse return unavailable(diagnostics);
    const name_z = c_allocator.dupeZ(u8, name) catch return Error.AllocatorOutOfMemory;
    defer c_allocator.free(name_z);
    return check(abi.drop(null, name_z), diagnostics, Error.DropFailed);
}

/// Destroys a chdb_result that carries only an error, if any, and turns that
/// error into `failure`.
fn check(result: [*c]c.chdb_result, diagnostics: ?*Diagnostics, failure: Error) Error!void {
    if (result == null) {
        diagnose(diagnostics, "libchdb returned no result", .{});
        return failure;
    }
    defer c.chdb_destroy_query_result(result);
    const message = c.chdb_result_error(result);
    if (message == null) return;
    diagnose(diagnostics, "{s}", .{std.mem.span(message)});
    return failure;
}

fn misuse(diagnostics: ?*Diagnostics, comptime format: []const u8, args: anytype) Error {
    diagnose(diagnostics, format, args);
    return Error.RegistrationFailed;
}

/// What chDB keeps for one registered function: the function object, if any,
/// and the callbacks that run and destroy it.
fn Registration(comptime Function: type, comptime function: anytype) type {
    const is_object = switch (@typeInfo(Function)) {
        .@"fn" => false,
        .@"struct" => true,
        else => @compileError("a scalar function is a function or a struct with a pub fn call, not " ++ @typeName(Function)),
    };
    if (is_object and !@hasDecl(Function, "call")) @compileError(@typeName(Function) ++ " has no pub fn call");
    const call = if (is_object) Function.call else function;
    const info = @typeInfo(@TypeOf(call)).@"fn";

    // Parameters: the receiver, if an object; then an allocator, or the batch;
    // then the SQL arguments.
    if (is_object and info.params.len == 0) @compileError(@typeName(Function) ++ ".call needs the struct as its first parameter");
    const Receiver = if (is_object) (info.params[0].type orelse @compileError("call needs a typed receiver")) else void;
    if (is_object and Receiver != Function and Receiver != *Function and Receiver != *const Function)
        @compileError("the first parameter of " ++ @typeName(Function) ++ ".call must be the struct or a pointer to it");
    const first: usize = @intFromBool(is_object);
    const types = comptime blk: {
        var list: [info.params.len - first]type = undefined;
        for (info.params[first..], &list) |param, *T| T.* = param.type orelse @compileError("scalar function parameters need concrete types");
        break :blk list;
    };
    const batch_style = types.len == 1 and types[0] == *Batch;
    const takes_allocator = !batch_style and types.len > 0 and types[0] == std.mem.Allocator;
    const first_argument = first + @intFromBool(takes_allocator);
    const arguments: []const type = if (batch_style) &.{} else types[@intFromBool(takes_allocator)..];

    const Return = info.return_type orelse @compileError("scalar functions need a concrete return type");
    const Payload = switch (@typeInfo(Return)) {
        .error_union => |e| e.payload,
        else => Return,
    };
    if (batch_style and Payload != void) @compileError("a batch function returns void, or an error union of void");

    return struct {
        const Self = @This();

        object: if (is_object) Function else void,

        const column_types = blk: {
            var list: [arguments.len]type = undefined;
            for (arguments, &list) |T, *C| C.* = Column(Base(T));
            break :blk list;
        };
        const Columns = std.meta.Tuple(&column_types);

        const derived_argument_types = blk: {
            var names: [arguments.len][*:0]const u8 = undefined;
            for (arguments, &names) |T, *name| name.* = clickhouseType(Base(T)).ptr;
            break :blk names;
        };

        const derived_return_type: [:0]const u8 = if (batch_style) "" else switch (@typeInfo(Payload)) {
            .optional => |o| "Nullable(" ++ clickhouseType(Canonical(o.child)) ++ ")",
            else => clickhouseType(Canonical(Payload)),
        };

        /// Whether a parameter is optional, which takes special NULL handling.
        const receives_nulls = for (arguments) |T| {
            if (@typeInfo(T) == .optional) break true;
        } else false;

        fn init(value: anytype) Self {
            return .{ .object = if (is_object) value else {} };
        }

        fn argumentTypes(scratch: std.mem.Allocator, options: Options) Error![]const [*:0]const u8 {
            const given = options.argument_types orelse {
                if (batch_style) return misuse(options.diagnostics, "a batch function needs argument_types and return_type", .{});
                return &derived_argument_types;
            };
            if (!batch_style and given.len != arguments.len)
                return misuse(options.diagnostics, "argument_types names {d} types for a function of {d} arguments", .{ given.len, arguments.len });
            const names = scratch.alloc([*:0]const u8, given.len) catch return Error.AllocatorOutOfMemory;
            for (given, names) |type_name, *name| name.* = (scratch.dupeZ(u8, type_name) catch return Error.AllocatorOutOfMemory).ptr;
            return names;
        }

        fn returnType(scratch: std.mem.Allocator, options: Options) Error![*:0]const u8 {
            const given = options.return_type orelse {
                if (batch_style) return misuse(options.diagnostics, "a batch function needs argument_types and return_type", .{});
                return derived_return_type.ptr;
            };
            return (scratch.dupeZ(u8, given) catch return Error.AllocatorOutOfMemory).ptr;
        }

        fn flags(options: Options) u32 {
            var result: u32 = 0;
            if (options.is_volatile) result |= flag_volatile;
            if (options.special_null_handling or receives_nulls) result |= flag_special_null_handling;
            if (options.binary_strings) result |= flag_binary_strings;
            return result;
        }

        fn callback(
            user_data: ?*anyopaque,
            argument_schema: *ArrowSchema,
            arguments_array: *ArrowArray,
            result_schema: *ArrowSchema,
            result_array: *ArrowArray,
            error_message: [*]u8,
            error_size: usize,
        ) callconv(.c) c_int {
            const message = error_message[0..error_size];
            const self: *Self = @ptrCast(@alignCast(user_data.?));
            const outer = in_scalar_function;
            in_scalar_function = true;
            defer in_scalar_function = outer;
            var batch = Batch.init(argument_schema, arguments_array, result_schema, result_array, message) catch |err| return reportError(message, err);
            self.run(&batch) catch |err| return reportError(message, err);
            batch.finish() catch |err| return reportError(message, err);
            return 0;
        }

        fn destroy(user_data: ?*anyopaque) callconv(.c) void {
            const self: *Self = @ptrCast(@alignCast(user_data.?));
            const outer = in_scalar_function;
            in_scalar_function = true;
            defer in_scalar_function = outer;
            if (is_object and @hasDecl(Function, "deinit")) self.object.deinit();
            c_allocator.destroy(self);
        }

        fn receiver(self: *Self) Receiver {
            return if (Receiver == Function) self.object else &self.object;
        }

        fn run(self: *Self, batch: *Batch) !void {
            var call_args: std.meta.ArgsTuple(@TypeOf(call)) = undefined;
            if (is_object) call_args[0] = self.receiver();
            if (batch_style) {
                call_args[first] = batch;
                return @call(.auto, call, call_args);
            } else {
                return runRows(batch, call_args);
            }
        }

        /// Calls a row function for each row of `batch`; `receiver_args` holds
        /// the receiver of an object's call.
        fn runRows(batch: *Batch, receiver_args: std.meta.ArgsTuple(@TypeOf(call))) !void {
            var call_args = receiver_args;
            var columns: Columns = undefined;
            inline for (arguments, 0..) |T, i| columns[i] = try batch.column(Base(T), i);
            const out = try batch.result(Canonical(Base(Payload)));
            var arena: if (takes_allocator) std.heap.ArenaAllocator else void = if (takes_allocator) .init(c_allocator) else {};
            defer if (takes_allocator) arena.deinit();
            if (takes_allocator) call_args[first] = arena.allocator();

            for (0..batch.len) |row| {
                inline for (arguments, 0..) |T, i| {
                    const value = columns[i].get(row);
                    call_args[first_argument + i] = if (@typeInfo(T) == .optional) value else value orelse
                        return batch.fail("argument {d} is NULL, which a {s} parameter cannot take; declare it ?{s} to receive NULLs", .{ i + 1, @typeName(T), @typeName(T) });
                }
                const returned = @call(.auto, call, call_args);
                const value = if (@typeInfo(Return) == .error_union) try returned else returned;
                if (@typeInfo(Payload) == .optional) {
                    if (value) |v| try out.append(v) else try out.appendNull();
                } else {
                    try out.append(value);
                }
                if (takes_allocator) _ = arena.reset(.retain_capacity);
            }
        }
    };
}

/// Fails a call: chDB fails the query with what was written into `message`, or
/// with the error's name when nothing was.
fn reportError(message: []u8, err: anyerror) c_int {
    if (message.len > 0 and message[0] == 0) writeMessage(message, "{s}", .{@errorName(err)});
    return 1;
}

/// Writes a NUL-terminated message into chDB's error buffer, truncated to fit.
fn writeMessage(message: []u8, comptime format: []const u8, args: anytype) void {
    if (message.len == 0) return;
    var writer = std.Io.Writer.fixed(message[0 .. message.len - 1]);
    writer.print(format, args) catch {};
    message[writer.end] = 0;
}

/// The parameter type without its optional.
fn Base(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .optional => |o| o.child,
        else => T,
    };
}

/// A returned u8 slice of any kind, as the String it becomes.
fn Canonical(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .pointer => |p| if (p.size == .slice and p.child == u8) []const u8 else T,
        else => T,
    };
}

fn isDateTime64(comptime T: type) bool {
    return @typeInfo(T) == .@"struct" and @hasDecl(T, "datetime64_precision");
}

/// The ClickHouse type a value type maps to.
fn clickhouseType(comptime T: type) [:0]const u8 {
    return switch (T) {
        bool => "Bool",
        i8 => "Int8",
        i16 => "Int16",
        i32 => "Int32",
        i64 => "Int64",
        u8 => "UInt8",
        u16 => "UInt16",
        u32 => "UInt32",
        u64 => "UInt64",
        f32 => "Float32",
        f64 => "Float64",
        []const u8 => "String",
        Date => "Date32",
        DateTime => "DateTime",
        else => if (comptime isDateTime64(T))
            std.fmt.comptimePrint("DateTime64({d})", .{T.datetime64_precision})
        else
            @compileError(@typeName(T) ++ " has no ClickHouse type: scalar functions take and return bool, " ++
                "i8 to i64, u8 to u64, f32, f64, []const u8, Date, DateTime, DateTime64(p), or an optional of one"),
    };
}

/// The Arrow format a result of T values is built in. Strings are large binary:
/// a u8 slice holds any bytes, and 64-bit offsets have no 2 GiB limit.
/// Timestamps name UTC, because chDB reads one without a time zone as local
/// wall-clock time.
fn arrowFormat(comptime T: type) [:0]const u8 {
    return switch (T) {
        bool => "b",
        i8 => "c",
        i16 => "s",
        i32 => "i",
        i64 => "l",
        u8 => "C",
        u16 => "S",
        u32 => "I",
        u64 => "L",
        f32 => "f",
        f64 => "g",
        []const u8 => "Z",
        Date => "tdD",
        DateTime => "tss:UTC",
        else => "ts" ++ T.arrow_unit ++ ":UTC",
    };
}

/// How a column's values are laid out in its buffers.
const Layout = union(enum) {
    /// One fixed-width value per row, or a bit for a Bool.
    plain,
    /// Strings with 32-bit offsets (Arrow utf8 and binary).
    offsets32,
    /// Strings with 64-bit offsets (Arrow large utf8 and large binary).
    offsets64,
    /// Strings of one width (Arrow fixed-size binary: FixedString, UUID).
    fixed_size: usize,

    /// How a column of T values reads Arrow `format`, if it can.
    fn of(comptime T: type, format: []const u8) ?Layout {
        if (T == []const u8) {
            if (std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z")) return .offsets32;
            if (std.mem.eql(u8, format, "U") or std.mem.eql(u8, format, "Z")) return .offsets64;
            if (!std.mem.startsWith(u8, format, "w:")) return null;
            return .{ .fixed_size = std.fmt.parseInt(usize, format[2..], 10) catch return null };
        } else if (T == DateTime or comptime isDateTime64(T)) {
            // A timestamp's format ends in the column's time zone, which the value does not need.
            return if (std.mem.startsWith(u8, format, arrowFormat(T)[0..4])) .plain else null;
        } else {
            return if (std.mem.eql(u8, format, arrowFormat(T))) .plain else null;
        }
    }
};

/// The values of one argument of a batch, as T: a type a row function's
/// parameter can have, without the optional.
pub fn Column(comptime T: type) type {
    _ = clickhouseType(T);
    return struct {
        const Self = @This();

        /// Rows in the batch.
        len: usize,
        /// The validity bitmap, null when no value is NULL.
        _validity: ?[*]const u8,
        /// The buffers' index of the first row.
        _offset: usize,
        /// The values buffer, or a string's offsets.
        _values: [*]const u8,
        /// A string's bytes.
        _data: [*]const u8,
        _layout: Layout,

        /// Whether row `row` (below `len`) is NULL.
        pub fn isNull(self: Self, row: usize) bool {
            const bits = self._validity orelse return false;
            return !bit(bits, self._offset + row);
        }

        /// The value of row `row` (below `len`), or null for NULL. A string
        /// points into chDB's buffers, which are valid during the call only.
        pub fn get(self: Self, row: usize) ?T {
            std.debug.assert(row < self.len);
            if (self.isNull(row)) return null;
            const i = self._offset + row;
            if (T == bool) {
                return bit(self._values, i);
            } else if (T == []const u8) {
                return switch (self._layout) {
                    .offsets32 => self._data[@intCast(self.load(i32, i))..@intCast(self.load(i32, i + 1))],
                    .offsets64 => self._data[@intCast(self.load(i64, i))..@intCast(self.load(i64, i + 1))],
                    .fixed_size => |width| self._values[i * width ..][0..width],
                    .plain => unreachable,
                };
            } else {
                return self.load(T, i);
            }
        }

        fn load(self: Self, comptime V: type, i: usize) V {
            const values: [*]align(1) const V = @ptrCast(self._values);
            return values[i];
        }

        fn init(schema: *const ArrowSchema, array: *const ArrowArray, parent_offset: usize, len: usize, index: usize, message: []u8) error{ScalarFunctionFailed}!Self {
            const format = std.mem.span(schema.format orelse "");
            const layout = Layout.of(T, format) orelse {
                writeMessage(message, "argument {d} arrives as Arrow format '{s}', which a {s} column cannot read (it reads ClickHouse {s})", .{ index + 1, format, @typeName(T), clickhouseType(T) });
                return error.ScalarFunctionFailed;
            };
            const n_buffers: i64 = if (layout == .offsets32 or layout == .offsets64) 3 else 2;
            const offset = std.math.cast(usize, array.offset);
            const length = std.math.cast(usize, array.length);
            const buffers = array.buffers;
            if (offset == null or length == null or length.? < parent_offset + len or array.n_buffers != n_buffers or buffers == null) {
                writeMessage(message, "argument {d} is not a valid Arrow '{s}' array of {d} rows", .{ index + 1, format, len });
                return error.ScalarFunctionFailed;
            }
            const values = buffers.?[1];
            const data = if (n_buffers == 3) buffers.?[2] else values;
            if (len > 0 and (values == null or data == null)) {
                writeMessage(message, "argument {d} lacks a buffer of its Arrow '{s}' array", .{ index + 1, format });
                return error.ScalarFunctionFailed;
            }
            // Without rows a buffer may be missing, and nothing reads it.
            const nothing: [*]const u8 = &[_]u8{};
            return .{
                .len = len,
                ._validity = if (array.null_count != 0) @ptrCast(buffers.?[0]) else null,
                ._offset = offset.? + parent_offset,
                ._values = if (values) |pointer| @ptrCast(pointer) else nothing,
                ._data = if (data) |pointer| @ptrCast(pointer) else nothing,
                ._layout = layout,
            };
        }
    };
}

/// One batch of rows handed to a batch function.
pub const Batch = struct {
    /// Rows in the batch; the result has exactly as many values.
    len: usize,
    /// The arguments as chDB passed them: a struct array with one child per
    /// argument, readable during the call. `column` reads one.
    argument_schema: *const ArrowSchema,
    arguments: *const ArrowArray,
    /// The result chDB takes back, zeroed on entry. `result` fills them. A
    /// function returning what `result` does not build, e.g. an Array, fills
    /// them itself instead, with `len` values and release callbacks of its own
    /// as the Arrow C Data Interface describes; chDB converts any Arrow type it
    /// can read to the declared return type.
    result_schema: *ArrowSchema,
    result_array: *ArrowArray,
    _message: []u8,
    _output: ?*Output = null,
    /// What `result` builds in: C memory, which chDB frees through the
    /// result's release callback after the call.
    _allocator: std.mem.Allocator = c_allocator,

    fn init(argument_schema: *const ArrowSchema, arguments: *const ArrowArray, result_schema: *ArrowSchema, result_array: *ArrowArray, message: []u8) error{ScalarFunctionFailed}!Batch {
        const len = std.math.cast(usize, arguments.length);
        if (len == null or arguments.offset < 0 or arguments.n_children < 0 or arguments.n_children != argument_schema.n_children or
            (arguments.n_children > 0 and (arguments.children == null or argument_schema.children == null)))
        {
            writeMessage(message, "the arguments are not a valid Arrow struct array", .{});
            return error.ScalarFunctionFailed;
        }
        return .{
            .len = len.?,
            .argument_schema = argument_schema,
            .arguments = arguments,
            .result_schema = result_schema,
            .result_array = result_array,
            ._message = message,
        };
    }

    /// Argument `index` (from 0) as T values. Fails when the argument's Arrow
    /// format is not one T reads, i.e. when it is not of the ClickHouse type
    /// that T maps to.
    pub fn column(self: *const Batch, comptime T: type, index: usize) error{ScalarFunctionFailed}!Column(T) {
        const count: usize = @intCast(self.arguments.n_children);
        if (index >= count) return self.fail("argument {d} does not exist: the function has {d}", .{ index + 1, count });
        return Column(T).init(self.argument_schema.children.?[index], self.arguments.children.?[index], @intCast(self.arguments.offset), self.len, index, self._message);
    }

    /// Starts the result as T values, a type a row function can return, one
    /// to append per row. chDB converts them to the declared return type.
    pub fn result(self: *Batch, comptime T: type) error{ ScalarFunctionFailed, OutOfMemory }!ResultBuilder(T) {
        if (self.result_array.release != null) return self.fail("the batch already has a result", .{});
        const output = try Output.create(self._allocator, T, self.len);
        output.install(arrowFormat(T).ptr, self.result_schema, self.result_array);
        self._output = output;
        return .{ ._output = output, ._message = self._message };
    }

    /// Writes the message the query fails with and returns the error for the
    /// function to return: `return batch.fail("bad input {d}", .{x});`.
    pub fn fail(self: *const Batch, comptime format: []const u8, args: anytype) error{ScalarFunctionFailed} {
        writeMessage(self._message, format, args);
        return error.ScalarFunctionFailed;
    }

    fn finish(self: *Batch) error{ScalarFunctionFailed}!void {
        if (self._output) |output| {
            if (output.count != self.len) return self.fail("the function returned {d} values for a batch of {d} rows", .{ output.count, self.len });
            output.publish(self.result_schema, self.result_array);
        } else if (self.result_array.release == null) {
            return self.fail("the function returned without a result", .{});
        }
    }
};

/// Appends a batch's result values, one per row.
pub fn ResultBuilder(comptime T: type) type {
    _ = clickhouseType(T);
    return struct {
        const Self = @This();

        _output: *Output,
        _message: []u8,

        /// Appends the next row's value.
        pub fn append(self: Self, value: T) error{ ScalarFunctionFailed, OutOfMemory }!void {
            const out = self._output;
            if (out.count == out.capacity) return self.full();
            if (T == bool) {
                if (value) setBit(out.values, out.count);
            } else if (T == []const u8) {
                try out.data.appendSlice(out.allocator, value);
                out.offsets()[out.count + 1] = @intCast(out.data.items.len);
            } else {
                const values: [*]align(1) T = @ptrCast(out.values.ptr);
                values[out.count] = value;
            }
            out.count += 1;
        }

        /// Appends NULL as the next row's value; the declared return type has
        /// to hold it.
        pub fn appendNull(self: Self) error{ ScalarFunctionFailed, OutOfMemory }!void {
            const out = self._output;
            if (out.count == out.capacity) return self.full();
            try out.setNull(out.count);
            if (T == []const u8) out.offsets()[out.count + 1] = out.offsets()[out.count];
            out.count += 1;
        }

        fn full(self: Self) error{ScalarFunctionFailed} {
            writeMessage(self._message, "the result already holds a value for each of the {d} rows", .{self._output.capacity});
            return error.ScalarFunctionFailed;
        }
    };
}

/// A result array under construction and, once installed in the result
/// structs, the memory behind them, which chDB frees through releaseArray.
const Output = struct {
    /// Holds the buffers and the Output itself.
    allocator: std.mem.Allocator,
    capacity: usize,
    count: usize = 0,
    null_count: usize = 0,
    /// Fixed-width values, the bits of Bool values, or a string's offsets.
    values: []align(8) u8,
    /// Allocated on the first NULL.
    validity: ?[]u8 = null,
    /// A string's bytes.
    data: std.ArrayList(u8) = .empty,
    string: bool,
    /// What the ArrowArray's buffers point to.
    buffers: [3]?*const anyopaque = .{ null, null, null },

    fn create(allocator: std.mem.Allocator, comptime T: type, capacity: usize) error{OutOfMemory}!*Output {
        const value_bytes = switch (T) {
            bool => bitmapBytes(capacity),
            []const u8 => std.math.mul(usize, capacity + 1, @sizeOf(i64)) catch return error.OutOfMemory,
            else => std.math.mul(usize, capacity, @sizeOf(T)) catch return error.OutOfMemory,
        };
        // At least a byte, so that no buffer is null even for no rows.
        const values = try allocator.alignedAlloc(u8, .@"8", @max(value_bytes, 1));
        errdefer allocator.free(values);
        @memset(values, 0);
        const output = try allocator.create(Output);
        output.* = .{ .allocator = allocator, .capacity = capacity, .values = values, .string = T == []const u8 };
        errdefer allocator.destroy(output);
        if (output.string) try output.data.ensureTotalCapacity(allocator, 1);
        return output;
    }

    fn destroy(self: *Output) void {
        const allocator = self.allocator;
        allocator.free(self.values);
        if (self.validity) |validity| allocator.free(validity);
        self.data.deinit(allocator);
        allocator.destroy(self);
    }

    fn offsets(self: *Output) [*]i64 {
        return @ptrCast(self.values.ptr);
    }

    fn setNull(self: *Output, row: usize) error{OutOfMemory}!void {
        const validity = self.validity orelse blk: {
            const bits = try self.allocator.alloc(u8, bitmapBytes(self.capacity));
            @memset(bits, 0xff);
            self.validity = bits;
            break :blk bits;
        };
        validity[row / 8] &= ~(@as(u8, 1) << @intCast(row % 8));
        self.null_count += 1;
    }

    /// Puts the array into the zeroed result structs, from where chDB releases
    /// it whether the call succeeds or fails.
    fn install(self: *Output, format: [*:0]const u8, schema: *ArrowSchema, array: *ArrowArray) void {
        schema.* = .{
            .format = format,
            .name = null,
            .metadata = null,
            .flags = 0,
            .n_children = 0,
            .children = null,
            .dictionary = null,
            .release = releaseSchema,
            .private_data = null,
        };
        array.* = .{
            .length = 0,
            .null_count = 0,
            .offset = 0,
            .n_buffers = if (self.string) 3 else 2,
            .n_children = 0,
            .buffers = &self.buffers,
            .children = null,
            .dictionary = null,
            .release = releaseArray,
            .private_data = self,
        };
    }

    /// Fills in what was appended, for chDB to read.
    fn publish(self: *Output, schema: *ArrowSchema, array: *ArrowArray) void {
        self.buffers = .{
            if (self.validity) |validity| validity.ptr else null,
            self.values.ptr,
            if (self.string) self.data.items.ptr else null,
        };
        array.length = @intCast(self.count);
        array.null_count = @intCast(self.null_count);
        // ARROW_FLAG_NULLABLE
        if (self.null_count > 0) schema.flags = 2;
    }
};

fn releaseArray(array: *ArrowArray) callconv(.c) void {
    const output: *Output = @ptrCast(@alignCast(array.private_data.?));
    output.destroy();
    array.release = null;
}

/// The schema's strings are static.
fn releaseSchema(schema: *ArrowSchema) callconv(.c) void {
    schema.release = null;
}

fn bitmapBytes(bits: usize) usize {
    return bits / 8 + @intFromBool(bits % 8 != 0);
}

fn bit(bits: [*]const u8, i: usize) bool {
    return bits[i / 8] & (@as(u8, 1) << @intCast(i % 8)) != 0;
}

fn setBit(bits: []u8, i: usize) void {
    bits[i / 8] |= @as(u8, 1) << @intCast(i % 8);
}

test "the options struct and flags match chdb.h" {
    if (!@hasDecl(c, "chdb_scalar_function_options")) return error.SkipZigTest;
    const Header = c.chdb_scalar_function_options;
    try std.testing.expectEqual(@sizeOf(Header), @sizeOf(FunctionOptions));
    try std.testing.expectEqual(@alignOf(Header), @alignOf(FunctionOptions));
    try std.testing.expectEqual(@typeInfo(Header).@"struct".fields.len, @typeInfo(FunctionOptions).@"struct".fields.len);
    inline for (@typeInfo(FunctionOptions).@"struct".fields) |field| {
        try std.testing.expectEqual(@offsetOf(Header, field.name), @offsetOf(FunctionOptions, field.name));
        try std.testing.expectEqual(@sizeOf(@FieldType(Header, field.name)), @sizeOf(field.type));
    }
    try std.testing.expectEqual(@as(u32, c.CHDB_SCALAR_FUNCTION_VOLATILE), flag_volatile);
    try std.testing.expectEqual(@as(u32, c.CHDB_SCALAR_FUNCTION_SPECIAL_NULL_HANDLING), flag_special_null_handling);
    try std.testing.expectEqual(@as(u32, c.CHDB_SCALAR_FUNCTION_BINARY_STRINGS), flag_binary_strings);
}

fn testSchema(format: [*:0]const u8) ArrowSchema {
    return .{ .format = format, .name = null, .metadata = null, .flags = 0, .n_children = 0, .children = null, .dictionary = null, .release = null, .private_data = null };
}

fn testArray(length: i64, null_count: i64, offset: i64, buffers: []?*const anyopaque) ArrowArray {
    return .{ .length = length, .null_count = null_count, .offset = offset, .n_buffers = @intCast(buffers.len), .n_children = 0, .buffers = buffers.ptr, .children = null, .dictionary = null, .release = null, .private_data = null };
}

test "a column reads from its own and the struct's offset, and finds NULLs" {
    const values = [_]i64{ 0, 10, 20, 30, 40, 50 };
    // Values 0..5; index 3 is NULL.
    const validity = [_]u8{0b1111_0111};
    var buffers = [_]?*const anyopaque{ &validity, &values };
    const array = testArray(6, 1, 1, &buffers);
    const schema = testSchema("l");
    var message = [_]u8{0} ** 128;
    // Offset 1 in the column and 1 in the struct: rows 0..2 are values 2..4.
    const column = try Column(i64).init(&schema, &array, 1, 3, 0, &message);
    try std.testing.expectEqual(@as(?i64, 20), column.get(0));
    try std.testing.expect(column.isNull(1));
    try std.testing.expectEqual(@as(?i64, null), column.get(1));
    try std.testing.expectEqual(@as(?i64, 40), column.get(2));

    // A null count of 0 means no NULLs, whatever the bitmap holds.
    const without_nulls = testArray(6, 0, 0, &buffers);
    const all_valid = try Column(i64).init(&schema, &without_nulls, 0, 6, 0, &message);
    try std.testing.expectEqual(@as(?i64, 30), all_valid.get(3));
}

test "a column reads strings with 32-bit, 64-bit and fixed-size layouts, and Bools" {
    var message = [_]u8{0} ** 128;
    const data = "abcdef";
    const offsets32 = [_]i32{ 0, 1, 3, 6 };
    var buffers32 = [_]?*const anyopaque{ null, &offsets32, data };
    const narrow = try Column([]const u8).init(&testSchema("u"), &testArray(3, 0, 0, &buffers32), 0, 3, 0, &message);
    try std.testing.expectEqualStrings("bc", narrow.get(1).?);
    const binary = try Column([]const u8).init(&testSchema("z"), &testArray(3, 0, 1, &buffers32), 0, 2, 0, &message);
    try std.testing.expectEqualStrings("def", binary.get(1).?);

    const offsets64 = [_]i64{ 0, 4, 6 };
    var buffers64 = [_]?*const anyopaque{ null, &offsets64, data };
    const wide = try Column([]const u8).init(&testSchema("Z"), &testArray(2, 0, 0, &buffers64), 0, 2, 0, &message);
    try std.testing.expectEqualStrings("ef", wide.get(1).?);

    var fixed_buffers = [_]?*const anyopaque{ null, data };
    const fixed = try Column([]const u8).init(&testSchema("w:2"), &testArray(3, 0, 0, &fixed_buffers), 0, 3, 0, &message);
    try std.testing.expectEqualStrings("cd", fixed.get(1).?);

    // Bit 9 of 0b10, 0b10.
    const bits = [_]u8{ 0b10, 0b10 };
    var bool_buffers = [_]?*const anyopaque{ null, &bits };
    const bools = try Column(bool).init(&testSchema("b"), &testArray(16, 0, 0, &bool_buffers), 0, 16, 0, &message);
    try std.testing.expect(!bools.get(0).? and bools.get(1).? and !bools.get(8).? and bools.get(9).?);
}

test "a column checks the Arrow format, ignoring a timestamp's time zone" {
    var message = [_]u8{0} ** 160;
    const seconds = [_]i64{1704164645};
    var buffers = [_]?*const anyopaque{ null, &seconds };
    const array = testArray(1, 0, 0, &buffers);
    const shanghai = try Column(DateTime).init(&testSchema("tss:Asia/Shanghai"), &array, 0, 1, 0, &message);
    try std.testing.expectEqual(@as(i64, 1704164645), shanghai.get(0).?.seconds);
    const milliseconds = try Column(DateTime64(3)).init(&testSchema("tsm:UTC"), &array, 0, 1, 0, &message);
    try std.testing.expectEqual(@as(i64, 1704164645), milliseconds.get(0).?.ticks);

    try std.testing.expectError(error.ScalarFunctionFailed, Column(DateTime).init(&testSchema("tsm:UTC"), &array, 0, 1, 1, &message));
    try std.testing.expectEqualStrings("argument 2 arrives as Arrow format 'tsm:UTC', which a udf.DateTime column cannot read (it reads ClickHouse DateTime)", std.mem.sliceTo(&message, 0));
    // An array too short for the batch is refused rather than read past.
    try std.testing.expectError(error.ScalarFunctionFailed, Column(i64).init(&testSchema("l"), &array, 0, 2, 0, &message));
}

test "a result is built in chDB's layout and freed by its release callback" {
    var argument_schema = testSchema("+s");
    var no_buffers = [_]?*const anyopaque{null};
    var arguments = testArray(3, 0, 0, &no_buffers);
    var result_schema = std.mem.zeroes(ArrowSchema);
    var result_array = std.mem.zeroes(ArrowArray);
    var message = [_]u8{0} ** 128;
    var batch = try Batch.init(&argument_schema, &arguments, &result_schema, &result_array, &message);
    const out = try batch.result([]const u8);
    try std.testing.expectError(error.ScalarFunctionFailed, batch.result(i64));
    try out.append("ab");
    try out.appendNull();
    try out.append("c");
    try std.testing.expectError(error.ScalarFunctionFailed, out.append("d"));
    try batch.finish();

    try std.testing.expectEqualStrings("Z", std.mem.span(result_schema.format.?));
    try std.testing.expectEqual(@as(i64, 2), result_schema.flags);
    try std.testing.expectEqual(@as(i64, 3), result_array.length);
    try std.testing.expectEqual(@as(i64, 1), result_array.null_count);
    const buffers = result_array.buffers.?;
    const validity: [*]const u8 = @ptrCast(buffers[0].?);
    try std.testing.expectEqual(@as(u8, 0b101), validity[0] & 0b111);
    const offsets: [*]const i64 = @ptrCast(@alignCast(buffers[1].?));
    try std.testing.expectEqualSlices(i64, &.{ 0, 2, 2, 3 }, offsets[0..4]);
    const data: [*]const u8 = @ptrCast(buffers[2].?);
    try std.testing.expectEqualStrings("abc", data[0..3]);

    result_schema.release.?(&result_schema);
    result_array.release.?(&result_array);
    try std.testing.expect(result_schema.release == null and result_array.release == null);
}

test "a result short of the batch's rows fails the call" {
    var argument_schema = testSchema("+s");
    var no_buffers = [_]?*const anyopaque{null};
    var arguments = testArray(2, 0, 0, &no_buffers);
    var result_schema = std.mem.zeroes(ArrowSchema);
    var result_array = std.mem.zeroes(ArrowArray);
    var message = [_]u8{0} ** 128;
    var batch = try Batch.init(&argument_schema, &arguments, &result_schema, &result_array, &message);
    const out = try batch.result(bool);
    try out.append(true);
    try std.testing.expectError(error.ScalarFunctionFailed, batch.finish());
    try std.testing.expectEqualStrings("the function returned 1 values for a batch of 2 rows", std.mem.sliceTo(&message, 0));
    // chDB releases what a failed call leaves in the result.
    result_array.release.?(&result_array);
    result_schema.release.?(&result_schema);
}

test "messages are NUL-terminated and truncated to their buffer" {
    var message = [_]u8{0} ** 8;
    try std.testing.expectEqual(@as(c_int, 1), reportError(&message, error.SomethingWentWrong));
    try std.testing.expectEqualStrings("Somethi", std.mem.sliceTo(&message, 0));
    // A message the function wrote is kept.
    writeMessage(&message, "{s}", .{"mine"});
    _ = reportError(&message, error.Other);
    try std.testing.expectEqualStrings("mine", std.mem.sliceTo(&message, 0));

    var diagnostics: Diagnostics = .{};
    diagnostics.set("{s}", .{"x" ** 2000});
    try std.testing.expectEqual(@as(usize, 1024), diagnostics.message().len);
}

fn testStructSchema(children: []*ArrowSchema) ArrowSchema {
    var schema = testSchema("+s");
    schema.n_children = @intCast(children.len);
    schema.children = children.ptr;
    return schema;
}

fn testStructArray(length: i64, offset: i64, buffers: []?*const anyopaque, children: []*ArrowArray) ArrowArray {
    var array = testArray(length, 0, offset, buffers);
    array.n_children = @intCast(children.len);
    array.children = children.ptr;
    return array;
}

/// Releases a result the way chDB does after a call.
fn releaseResult(schema: *ArrowSchema, array: *ArrowArray) !void {
    if (array.release) |release| release(array);
    if (schema.release) |release| release(schema);
    try std.testing.expect(array.release == null and schema.release == null);
}

/// Bit `i` of an Arrow bitmap, least significant bit first, read without the
/// code under test.
fn testBit(bits: [*]const u8, i: usize) bool {
    return (bits[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

/// A batch of rows without arguments whose result the testing allocator holds,
/// so that a test fails if the release callbacks leave anything behind.
const TestBatch = struct {
    message: [128]u8 = [_]u8{0} ** 128,
    argument_schema: ArrowSchema = testSchema("+s"),
    no_buffers: [1]?*const anyopaque = .{null},
    arguments: ArrowArray = undefined,
    result_schema: ArrowSchema = std.mem.zeroes(ArrowSchema),
    result_array: ArrowArray = std.mem.zeroes(ArrowArray),

    fn init(self: *TestBatch, rows: i64) !Batch {
        self.arguments = testArray(rows, 0, 0, &self.no_buffers);
        var batch = try Batch.init(&self.argument_schema, &self.arguments, &self.result_schema, &self.result_array, &self.message);
        batch._allocator = std.testing.allocator;
        return batch;
    }

    fn release(self: *TestBatch) !void {
        try releaseResult(&self.result_schema, &self.result_array);
    }
};

fn expectTypeNames(expected: []const []const u8, actual: []const [*:0]const u8) !void {
    try std.testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |e, a| try std.testing.expectEqualStrings(e, std.mem.span(a));
}

/// Functions whose signatures the tests derive registrations from; never called.
const TestSignatures = struct {
    fn scalars(n: i64, s: ?[]const u8, flag: bool) f64 {
        _ = .{ s, flag };
        return @floatFromInt(n);
    }

    fn allocating(allocator: std.mem.Allocator, day: Date) error{OutOfMemory}!?[]u8 {
        _ = .{ allocator, day };
        return null;
    }

    fn times(at: DateTime64(9), since: ?DateTime64(0)) DateTime {
        _ = since;
        return .{ .seconds = @divTrunc(at.ticks, std.time.ns_per_s) };
    }

    fn constant() u8 {
        return 0;
    }

    const Object = struct {
        pub fn call(_: *const Object, x: u16) ?i32 {
            return x;
        }
    };

    fn batch(_: *Batch) !void {}
};

fn testIdentity(x: i64) i64 {
    return x;
}

fn testRefuse(x: i64) !i64 {
    _ = x;
    return error.Refused;
}

test "value types map to ClickHouse types and Arrow formats" {
    inline for (.{
        .{ bool, "Bool", "b" },
        .{ i8, "Int8", "c" },
        .{ i16, "Int16", "s" },
        .{ i32, "Int32", "i" },
        .{ i64, "Int64", "l" },
        .{ u8, "UInt8", "C" },
        .{ u16, "UInt16", "S" },
        .{ u32, "UInt32", "I" },
        .{ u64, "UInt64", "L" },
        .{ f32, "Float32", "f" },
        .{ f64, "Float64", "g" },
        .{ []const u8, "String", "Z" },
        .{ Date, "Date32", "tdD" },
        .{ DateTime, "DateTime", "tss:UTC" },
        .{ DateTime64(0), "DateTime64(0)", "tss:UTC" },
        .{ DateTime64(3), "DateTime64(3)", "tsm:UTC" },
        .{ DateTime64(6), "DateTime64(6)", "tsu:UTC" },
        .{ DateTime64(9), "DateTime64(9)", "tsn:UTC" },
    }) |case| {
        try std.testing.expectEqualStrings(case[1], clickhouseType(case[0]));
        try std.testing.expectEqualStrings(case[2], arrowFormat(case[0]));
    }
    // Columns and results move dates and times as the Arrow values themselves.
    try std.testing.expectEqual(@sizeOf(i32), @sizeOf(Date));
    try std.testing.expectEqual(@sizeOf(i64), @sizeOf(DateTime));
    try std.testing.expectEqual(@sizeOf(i64), @sizeOf(DateTime64(9)));
    // Any u8 slice a function returns is a String.
    try std.testing.expect(Canonical([]u8) == []const u8);
    try std.testing.expect(Canonical([:0]const u8) == []const u8);
    try std.testing.expect(Canonical(?i64) == ?i64);
}

test "a row function's signature gives its argument and result types" {
    const Scalars = Registration(@TypeOf(TestSignatures.scalars), TestSignatures.scalars);
    try expectTypeNames(&.{ "Int64", "String", "Bool" }, &Scalars.derived_argument_types);
    try std.testing.expectEqualStrings("Float64", Scalars.derived_return_type);

    // The allocator is no argument, and an optional u8 slice in an error union is a Nullable String.
    const Allocating = Registration(@TypeOf(TestSignatures.allocating), TestSignatures.allocating);
    try expectTypeNames(&.{"Date32"}, &Allocating.derived_argument_types);
    try std.testing.expectEqualStrings("Nullable(String)", Allocating.derived_return_type);

    const Times = Registration(@TypeOf(TestSignatures.times), TestSignatures.times);
    try expectTypeNames(&.{ "DateTime64(9)", "DateTime64(0)" }, &Times.derived_argument_types);
    try std.testing.expectEqualStrings("DateTime", Times.derived_return_type);

    const Constant = Registration(@TypeOf(TestSignatures.constant), TestSignatures.constant);
    try expectTypeNames(&.{}, &Constant.derived_argument_types);
    try std.testing.expectEqualStrings("UInt8", Constant.derived_return_type);

    // Neither is an object's receiver.
    const Object = Registration(TestSignatures.Object, {});
    try expectTypeNames(&.{"UInt16"}, &Object.derived_argument_types);
    try std.testing.expectEqualStrings("Nullable(Int32)", Object.derived_return_type);
}

test "explicit types replace the derived ones, and a batch function needs them" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    var diagnostics: Diagnostics = .{};
    const Scalars = Registration(@TypeOf(TestSignatures.scalars), TestSignatures.scalars);

    // The given names are copied with a NUL, which the caller's slices need not have.
    const text = "Int32Nullable(String)UInt8 and more";
    try expectTypeNames(&.{ "Int32", "Nullable(String)", "UInt8" }, try Scalars.argumentTypes(scratch, .{ .argument_types = &.{ text[0..5], text[5..21], text[21..26] } }));
    try std.testing.expectEqualStrings("Nullable(String)", std.mem.span(try Scalars.returnType(scratch, .{ .return_type = text[5..21] })));
    try expectTypeNames(&.{ "Int64", "String", "Bool" }, try Scalars.argumentTypes(scratch, .{}));
    try std.testing.expectEqualStrings("Float64", std.mem.span(try Scalars.returnType(scratch, .{})));

    // A row function needs one per argument.
    try std.testing.expectError(Error.RegistrationFailed, Scalars.argumentTypes(scratch, .{ .argument_types = &.{"Int64"}, .diagnostics = &diagnostics }));
    try std.testing.expectEqualStrings("argument_types names 1 types for a function of 3 arguments", diagnostics.message());

    // A batch function has no signature to derive them from, and takes any number.
    const Batched = Registration(@TypeOf(TestSignatures.batch), TestSignatures.batch);
    try std.testing.expectError(Error.RegistrationFailed, Batched.argumentTypes(scratch, .{ .return_type = "Int64", .diagnostics = &diagnostics }));
    try std.testing.expectEqualStrings("a batch function needs argument_types and return_type", diagnostics.message());
    try std.testing.expectError(Error.RegistrationFailed, Batched.returnType(scratch, .{ .argument_types = &.{"Int64"}, .diagnostics = &diagnostics }));
    try std.testing.expectEqualStrings("a batch function needs argument_types and return_type", diagnostics.message());
    try expectTypeNames(&.{ "Int64", "String" }, try Batched.argumentTypes(scratch, .{ .argument_types = &.{ "Int64", "String" } }));
}

test "flags come from the options, and an optional parameter adds special NULL handling" {
    const Plain = Registration(@TypeOf(TestSignatures.constant), TestSignatures.constant);
    try std.testing.expectEqual(@as(u32, 0), Plain.flags(.{}));
    try std.testing.expectEqual(flag_volatile, Plain.flags(.{ .is_volatile = true }));
    try std.testing.expectEqual(flag_special_null_handling, Plain.flags(.{ .special_null_handling = true }));
    try std.testing.expectEqual(flag_binary_strings, Plain.flags(.{ .binary_strings = true }));
    try std.testing.expectEqual(flag_volatile | flag_special_null_handling | flag_binary_strings, Plain.flags(.{ .is_volatile = true, .special_null_handling = true, .binary_strings = true }));

    // One optional parameter is enough; an optional result is not.
    const Optional = Registration(@TypeOf(TestSignatures.scalars), TestSignatures.scalars);
    try std.testing.expectEqual(flag_special_null_handling, Optional.flags(.{}));
    try std.testing.expectEqual(flag_volatile | flag_special_null_handling, Optional.flags(.{ .is_volatile = true }));
    try std.testing.expectEqual(@as(u32, 0), Registration(TestSignatures.Object, {}).flags(.{}));

    // A batch function asks for it.
    const Batched = Registration(@TypeOf(TestSignatures.batch), TestSignatures.batch);
    try std.testing.expectEqual(@as(u32, 0), Batched.flags(.{}));
    try std.testing.expectEqual(flag_special_null_handling, Batched.flags(.{ .special_null_handling = true }));
}

test "bitmaps are read across bytes at unaligned offsets: validity, an unknown null count, and Bools" {
    var message = [_]u8{0} ** 128;
    // Twenty Int32s, NULL where the index is a multiple of 3.
    var values: [20]i32 = undefined;
    var validity = [_]u8{0} ** 3;
    for (&values, 0..) |*value, i| {
        value.* = @intCast(i);
        if (i % 3 != 0) validity[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    var buffers = [_]?*const anyopaque{ &validity, &values };
    // The known count, and -1, which Arrow allows for a count not computed.
    for ([_]i64{ 5, -1 }) |null_count| {
        // Offsets 5 in the column and 4 in the struct: rows 0..7 are values 9..16,
        // across a byte boundary of the bitmap.
        const column = try Column(i32).init(&testSchema("i"), &testArray(15, null_count, 5, &buffers), 4, 8, 0, &message);
        for (0..8) |row| {
            const index = 9 + row;
            const expected: ?i32 = if (index % 3 == 0) null else @as(i32, @intCast(index));
            try std.testing.expectEqual(expected == null, column.isNull(row));
            try std.testing.expectEqual(expected, column.get(row));
        }
    }

    // Twenty Bools, true where the index is odd, NULL where it ends in 4.
    var bits = [_]u8{0} ** 3;
    var bool_validity = [_]u8{0} ** 3;
    for (0..20) |i| {
        if (i % 2 == 1) bits[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        if (i % 10 != 4) bool_validity[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    var bool_buffers = [_]?*const anyopaque{ &bool_validity, &bits };
    // Offsets 3 and 6: rows 0..9 are values 9..18.
    const bools = try Column(bool).init(&testSchema("b"), &testArray(17, 2, 3, &bool_buffers), 6, 10, 0, &message);
    for (0..10) |row| {
        const index = 9 + row;
        const expected: ?bool = if (index % 10 == 4) null else index % 2 == 1;
        try std.testing.expectEqual(expected, bools.get(row));
    }
}

test "string columns read empty strings, NULLs and offsets into a shared data buffer" {
    var message = [_]u8{0} ** 128;
    // "", "ab", "", "cde", NULL, "f", as a slice of a longer array whose data starts at byte 2.
    const data = "xxabcdef";
    const offsets32 = [_]i32{ 2, 2, 4, 4, 7, 7, 8 };
    const offsets64 = [_]i64{ 2, 2, 4, 4, 7, 7, 8 };
    const validity = [_]u8{0b10_1111};
    var buffers32 = [_]?*const anyopaque{ &validity, &offsets32, data };
    var buffers64 = [_]?*const anyopaque{ &validity, &offsets64, data };
    const expected = [_]?[]const u8{ "", "ab", "", "cde", null, "f" };
    for ([_]struct { [*:0]const u8, []?*const anyopaque }{
        .{ "u", &buffers32 },
        .{ "z", &buffers32 },
        .{ "U", &buffers64 },
        .{ "Z", &buffers64 },
    }) |case| {
        // Offsets 1 in the column and 1 in the struct: rows 0..3 are values 2..5.
        const column = try Column([]const u8).init(&testSchema(case[0]), &testArray(5, 1, 1, case[1]), 1, 4, 0, &message);
        for (0..4) |row| {
            if (expected[2 + row]) |want| try std.testing.expectEqualStrings(want, column.get(row).?) else try std.testing.expect(column.get(row) == null);
        }
    }

    // Three 16-byte values, as a UUID column holds them; offsets 1 and 1 select the third.
    var uuids: [48]u8 = undefined;
    for (&uuids, 0..) |*byte, i| byte.* = @intCast(i);
    var fixed_buffers = [_]?*const anyopaque{ null, &uuids };
    const fixed = try Column([]const u8).init(&testSchema("w:16"), &testArray(2, 0, 1, &fixed_buffers), 1, 1, 0, &message);
    try std.testing.expectEqualSlices(u8, uuids[32..48], fixed.get(0).?);
    // A width that is not a number is no fixed-size binary.
    for ([_][*:0]const u8{ "w:", "w:x", "w:16x", "w:-1" }) |format| {
        try std.testing.expectError(error.ScalarFunctionFailed, Column([]const u8).init(&testSchema(format), &testArray(2, 0, 1, &fixed_buffers), 0, 1, 0, &message));
    }
}

test "timestamps read with any time zone but only in their own unit, and dates as days" {
    var message = [_]u8{0} ** 160;
    const ticks = [_]i64{ -1, 1704164645678901234 };
    var buffers = [_]?*const anyopaque{ null, &ticks };
    const array = testArray(2, 0, 0, &buffers);
    try std.testing.expectEqual(@as(i64, 1704164645678901234), (try Column(DateTime64(9)).init(&testSchema("tsn:Europe/Berlin"), &array, 0, 2, 0, &message)).get(1).?.ticks);
    try std.testing.expectEqual(@as(i64, -1), (try Column(DateTime64(6)).init(&testSchema("tsu:"), &array, 0, 2, 0, &message)).get(0).?.ticks);
    try std.testing.expectEqual(@as(i64, -1), (try Column(DateTime64(0)).init(&testSchema("tss:+07:00"), &array, 0, 2, 0, &message)).get(0).?.ticks);
    try std.testing.expectEqual(@as(i64, -1), (try Column(DateTime).init(&testSchema("tss:America/New_York"), &array, 0, 2, 0, &message)).get(0).?.seconds);
    // Another unit would need rescaling, and a timestamp without the colon is no Arrow format.
    inline for (.{
        .{ DateTime64(9), "tsu:UTC" },
        .{ DateTime64(3), "tss:UTC" },
        .{ DateTime64(3), "tsm" },
        .{ DateTime, "tsm:UTC" },
        .{ DateTime, "tdD" },
        .{ Date, "tdm" },
        .{ i64, "tsn:UTC" },
    }) |case| {
        try std.testing.expectError(error.ScalarFunctionFailed, Column(case[0]).init(&testSchema(case[1]), &array, 0, 2, 0, &message));
    }
    try std.testing.expectEqualStrings("argument 1 arrives as Arrow format 'tsn:UTC', which a i64 column cannot read (it reads ClickHouse Int64)", std.mem.sliceTo(&message, 0));

    const days = [_]i32{ -25567, 19782 };
    var date_buffers = [_]?*const anyopaque{ null, &days };
    const dates = try Column(Date).init(&testSchema("tdD"), &testArray(2, 0, 0, &date_buffers), 0, 2, 0, &message);
    try std.testing.expectEqual(@as(i32, -25567), dates.get(0).?.days);
    try std.testing.expectEqual(@as(i32, 19782), dates.get(1).?.days);
}

test "a column rejects other types' formats and malformed arrays, but not an empty one" {
    var message = [_]u8{0} ** 160;
    const values = [_]i64{ 1, 2 };
    var buffers = [_]?*const anyopaque{ null, &values };
    const array = testArray(2, 0, 0, &buffers);
    // No narrower or differently signed integer, other float width, UInt8 for a Bool, or bytes for a number.
    inline for (.{
        .{ i64, "i" },
        .{ i64, "L" },
        .{ u64, "l" },
        .{ f64, "f" },
        .{ f32, "g" },
        .{ bool, "C" },
        .{ i32, "w:4" },
        .{ []const u8, "+l" },
    }) |case| {
        try std.testing.expectError(error.ScalarFunctionFailed, Column(case[0]).init(&testSchema(case[1]), &array, 0, 2, 0, &message));
    }
    try std.testing.expectEqualStrings("argument 1 arrives as Arrow format '+l', which a []const u8 column cannot read (it reads ClickHouse String)", std.mem.sliceTo(&message, 0));
    var no_format = testSchema("l");
    no_format.format = null;
    try std.testing.expectError(error.ScalarFunctionFailed, Column(i64).init(&no_format, &array, 0, 2, 2, &message));
    try std.testing.expectEqualStrings("argument 3 arrives as Arrow format '', which a i64 column cannot read (it reads ClickHouse Int64)", std.mem.sliceTo(&message, 0));

    // A string without its data buffer, a negative offset, and no buffers at all.
    const offsets = [_]i32{ 0, 1 };
    var two_buffers = [_]?*const anyopaque{ null, &offsets };
    try std.testing.expectError(error.ScalarFunctionFailed, Column([]const u8).init(&testSchema("u"), &testArray(1, 0, 0, &two_buffers), 0, 1, 0, &message));
    try std.testing.expectEqualStrings("argument 1 is not a valid Arrow 'u' array of 1 rows", std.mem.sliceTo(&message, 0));
    try std.testing.expectError(error.ScalarFunctionFailed, Column(i64).init(&testSchema("l"), &testArray(2, 0, -1, &buffers), 0, 1, 0, &message));
    var without_buffers = array;
    without_buffers.buffers = null;
    try std.testing.expectError(error.ScalarFunctionFailed, Column(i64).init(&testSchema("l"), &without_buffers, 0, 1, 0, &message));
    // Null buffer pointers where rows are to be read.
    var missing = [_]?*const anyopaque{ null, null };
    try std.testing.expectError(error.ScalarFunctionFailed, Column(i64).init(&testSchema("l"), &testArray(2, 0, 0, &missing), 0, 1, 0, &message));
    try std.testing.expectEqualStrings("argument 1 lacks a buffer of its Arrow 'l' array", std.mem.sliceTo(&message, 0));
    var missing_data = [_]?*const anyopaque{ null, &offsets, null };
    try std.testing.expectError(error.ScalarFunctionFailed, Column([]const u8).init(&testSchema("z"), &testArray(1, 0, 0, &missing_data), 0, 1, 0, &message));
    // Without rows nothing is read, so then they do no harm.
    try std.testing.expectEqual(@as(usize, 0), (try Column(i64).init(&testSchema("l"), &testArray(0, 0, 0, &missing), 0, 0, 0, &message)).len);
    try std.testing.expectEqual(@as(usize, 0), (try Column([]const u8).init(&testSchema("z"), &testArray(0, 0, 0, &missing_data), 0, 0, 0, &message)).len);
}

test "a batch checks its struct array and hands the struct's offset to each column" {
    var message = [_]u8{0} ** 128;
    var result_schema = std.mem.zeroes(ArrowSchema);
    var result_array = std.mem.zeroes(ArrowArray);
    const values = [_]i64{ 10, 11, 12, 13, 14 };
    var child_buffers = [_]?*const anyopaque{ null, &values };
    var child_schema = testSchema("l");
    // Offset 1 in the column, which so holds 11..14.
    var child_array = testArray(4, 0, 1, &child_buffers);
    var schemas = [_]*ArrowSchema{&child_schema};
    var arrays = [_]*ArrowArray{&child_array};
    var struct_buffers = [_]?*const anyopaque{null};
    const schema = testStructSchema(&schemas);
    // Offset 1 in the struct too: its rows 0..2 are 12..14.
    const array = testStructArray(3, 1, &struct_buffers, &arrays);
    const batch = try Batch.init(&schema, &array, &result_schema, &result_array, &message);
    try std.testing.expectEqual(@as(usize, 3), batch.len);
    const column = try batch.column(i64, 0);
    for (0..3) |row| try std.testing.expectEqual(@as(?i64, @as(i64, @intCast(12 + row))), column.get(row));
    try std.testing.expectError(error.ScalarFunctionFailed, batch.column(i64, 1));
    try std.testing.expectEqualStrings("argument 2 does not exist: the function has 1", std.mem.sliceTo(&message, 0));

    // A negative length or offset, a child count that differs from the schema's or is
    // negative, and missing children.
    var negative_schema = schema;
    negative_schema.n_children = -1;
    var bad: [5]ArrowArray = .{ array, array, array, array, array };
    bad[0].length = -1;
    bad[1].offset = -1;
    bad[2].n_children = 0;
    bad[3].children = null;
    bad[4].n_children = -1;
    for (&bad, 0..) |*malformed, i| {
        @memset(&message, 0);
        try std.testing.expectError(error.ScalarFunctionFailed, Batch.init(if (i == 4) &negative_schema else &schema, malformed, &result_schema, &result_array, &message));
        try std.testing.expectEqualStrings("the arguments are not a valid Arrow struct array", std.mem.sliceTo(&message, 0));
    }

    // A function without arguments gets a struct without children, as long as the batch.
    var no_schemas = [_]*ArrowSchema{};
    var no_arrays = [_]*ArrowArray{};
    const empty = try Batch.init(&testStructSchema(&no_schemas), &testStructArray(5, 0, &struct_buffers, &no_arrays), &result_schema, &result_array, &message);
    try std.testing.expectEqual(@as(usize, 5), empty.len);
    try std.testing.expectError(error.ScalarFunctionFailed, empty.column(i64, 0));
    try std.testing.expectEqualStrings("argument 1 does not exist: the function has 0", std.mem.sliceTo(&message, 0));
}

test "a string result grows over many appends, as large binary with 64-bit offsets, and is freed whole" {
    const rows = 5000;
    var t: TestBatch = .{};
    var batch = try t.init(rows);
    const out = try batch.result([]const u8);
    const text = "0123456789abcdef";
    for (0..rows) |row| {
        if (row % 7 == 3) try out.appendNull() else try out.append(text[0 .. row % 17]);
    }
    try batch.finish();

    try std.testing.expectEqualStrings("Z", std.mem.span(t.result_schema.format.?));
    try std.testing.expectEqual(@as(i64, 3), t.result_array.n_buffers);
    try std.testing.expectEqual(@as(i64, rows), t.result_array.length);
    // Read back as chDB reads it, through the buffers the struct points to.
    const buffers = t.result_array.buffers.?;
    const validity: [*]const u8 = @ptrCast(buffers[0].?);
    const offsets: [*]const i64 = @ptrCast(@alignCast(buffers[1].?));
    const data: [*]const u8 = @ptrCast(buffers[2].?);
    var nulls: i64 = 0;
    for (0..rows) |row| {
        const is_null = row % 7 == 3;
        if (is_null) nulls += 1;
        try std.testing.expectEqual(!is_null, testBit(validity, row));
        try std.testing.expectEqualStrings(if (is_null) "" else text[0 .. row % 17], data[@intCast(offsets[row])..@intCast(offsets[row + 1])]);
    }
    try std.testing.expectEqual(nulls, t.result_array.null_count);
    try t.release();
}

test "fixed-width and Bool results pack their values, with a validity bitmap only for NULLs" {
    {
        var t: TestBatch = .{};
        var batch = try t.init(10);
        const out = try batch.result(i64);
        for (0..10) |row| {
            if (row == 2 or row == 9) try out.appendNull() else try out.append(@as(i64, @intCast(row)) - 5);
        }
        try batch.finish();
        try std.testing.expectEqualStrings("l", std.mem.span(t.result_schema.format.?));
        // ARROW_FLAG_NULLABLE
        try std.testing.expectEqual(@as(i64, 2), t.result_schema.flags);
        try std.testing.expectEqual(@as(i64, 2), t.result_array.n_buffers);
        try std.testing.expectEqual(@as(i64, 2), t.result_array.null_count);
        const buffers = t.result_array.buffers.?;
        const validity: [*]const u8 = @ptrCast(buffers[0].?);
        try std.testing.expectEqual(@as(u8, 0b1111_1011), validity[0]);
        try std.testing.expectEqual(@as(u8, 0b01), validity[1] & 0b11);
        const values: [*]const i64 = @ptrCast(@alignCast(buffers[1].?));
        try std.testing.expectEqualSlices(i64, &.{ -5, -4 }, values[0..2]);
        try std.testing.expectEqualSlices(i64, &.{ -2, -1, 0, 1, 2, 3 }, values[3..9]);
        try t.release();
    }
    {
        var t: TestBatch = .{};
        var batch = try t.init(10);
        const out = try batch.result(bool);
        for (0..10) |row| try out.append(row % 3 == 0);
        try batch.finish();
        try std.testing.expectEqualStrings("b", std.mem.span(t.result_schema.format.?));
        try std.testing.expectEqual(@as(i64, 0), t.result_schema.flags);
        try std.testing.expectEqual(@as(i64, 0), t.result_array.null_count);
        const buffers = t.result_array.buffers.?;
        try std.testing.expect(buffers[0] == null);
        const bits: [*]const u8 = @ptrCast(buffers[1].?);
        try std.testing.expectEqualSlices(u8, &.{ 0b0100_1001, 0b10 }, bits[0..2]);
        try t.release();
    }
    // Dates are their days and timestamps their ticks, in the result as in the arguments.
    inline for (.{
        .{ Date, [_]Date{ .{ .days = -25567 }, .{ .days = 19782 } }, "tdD" },
        .{ DateTime64(6), [_]DateTime64(6){ .{ .ticks = -1 }, .{ .ticks = 1704164645678901 } }, "tsu:UTC" },
    }) |case| {
        var t: TestBatch = .{};
        var batch = try t.init(2);
        const out = try batch.result(case[0]);
        for (case[1]) |value| try out.append(value);
        try batch.finish();
        try std.testing.expectEqualStrings(case[2], std.mem.span(t.result_schema.format.?));
        const expected = case[1];
        const bytes: [*]const u8 = @ptrCast(t.result_array.buffers.?[1].?);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&expected), bytes[0 .. 2 * @sizeOf(case[0])]);
        try t.release();
    }
    // Without rows, every buffer but the validity bitmap still points somewhere.
    inline for (.{ i64, bool, []const u8 }) |T| {
        var t: TestBatch = .{};
        var batch = try t.init(0);
        _ = try batch.result(T);
        try batch.finish();
        try std.testing.expectEqual(@as(i64, 0), t.result_array.length);
        const buffers = t.result_array.buffers.?;
        try std.testing.expect(buffers[0] == null);
        for (buffers[1..@intCast(t.result_array.n_buffers)]) |buffer| try std.testing.expect(buffer != null);
        try t.release();
    }
}

test "a call that fails after building part of its result frees all of it on release" {
    // The function fails partway: chDB releases a result it never got to read.
    {
        var t: TestBatch = .{};
        var batch = try t.init(100);
        const out = try batch.result([]const u8);
        for (0..60) |row| {
            if (row % 2 == 0) try out.append("a string of some length") else try out.appendNull();
        }
        try std.testing.expectEqual(@as(i64, 0), t.result_array.length);
        try t.release();
    }
    // The batch finds the result short: the same.
    {
        var t: TestBatch = .{};
        var batch = try t.init(3);
        const out = try batch.result(i64);
        try out.appendNull();
        try std.testing.expectError(error.ScalarFunctionFailed, batch.finish());
        try t.release();
    }
    // A function that built nothing leaves nothing to release.
    {
        var t: TestBatch = .{};
        var batch = try t.init(1);
        try std.testing.expectError(error.ScalarFunctionFailed, batch.finish());
        try std.testing.expectEqualStrings("the function returned without a result", std.mem.sliceTo(&t.message, 0));
        try std.testing.expect(t.result_array.release == null and t.result_schema.release == null);
    }
}

test "writeMessage fits any buffer, ends in NUL, and leaves the rest alone" {
    // No room at all: nothing is written, and the error still fails the call.
    var none: [0]u8 = .{};
    writeMessage(&none, "{s}", .{"lost"});
    try std.testing.expectEqual(@as(c_int, 1), reportError(&none, error.Lost));
    // Room for the NUL only.
    var one = [_]u8{'x'};
    writeMessage(&one, "{s}", .{"lost"});
    try std.testing.expectEqual(@as(u8, 0), one[0]);
    // An exact fit, one byte too many, and a short message in a dirty buffer.
    var buffer = [_]u8{'x'} ** 8;
    writeMessage(&buffer, "{d}-{s}", .{ 12, "abcd" });
    try std.testing.expectEqualSlices(u8, "12-abcd\x00", &buffer);
    writeMessage(&buffer, "{d}-{s}", .{ 12, "abcde" });
    try std.testing.expectEqualSlices(u8, "12-abcd\x00", &buffer);
    @memset(&buffer, 'x');
    writeMessage(&buffer, "ab", .{});
    try std.testing.expectEqualSlices(u8, "ab\x00xxxxx", &buffer);

    // A later diagnostic replaces a longer earlier one, and none is kept without diagnostics.
    var diagnostics: Diagnostics = .{};
    diagnose(&diagnostics, "{s}", .{"a longer message"});
    diagnose(&diagnostics, "{s}", .{"short"});
    try std.testing.expectEqualStrings("short", diagnostics.message());
    diagnose(null, "{s}", .{"nowhere"});
}

/// What a C function takes or returns, as far as the ABI is concerned.
const CValue = union(enum) {
    pointer,
    int: std.builtin.Type.Int,
    void,

    fn of(comptime T: type) CValue {
        return switch (@typeInfo(T)) {
            .pointer => .pointer,
            .optional => |o| if (@typeInfo(o.child) == .pointer) .pointer else @compileError("no C value: " ++ @typeName(T)),
            .int => |int| .{ .int = int },
            .void => .void,
            else => @compileError("no C value: " ++ @typeName(T)),
        };
    }
};

/// The function type of a function or of a pointer, optional or not, to one.
fn FnOf(comptime T: type) std.builtin.Type.Fn {
    const Pointer = if (@typeInfo(T) == .optional) @typeInfo(T).optional.child else T;
    return switch (@typeInfo(Pointer)) {
        .pointer => |p| @typeInfo(p.child).@"fn",
        .@"fn" => |f| f,
        else => @compileError("no function: " ++ @typeName(T)),
    };
}

/// Fails unless both take and return the same kinds of C values, in the same order.
fn expectSameCSignature(comptime Expected: type, comptime Actual: type) !void {
    const expected = comptime FnOf(Expected);
    const actual = comptime FnOf(Actual);
    try std.testing.expect(std.meta.eql(expected.calling_convention, actual.calling_convention));
    try std.testing.expectEqual(expected.params.len, actual.params.len);
    inline for (0..@min(expected.params.len, actual.params.len)) |i| {
        try std.testing.expectEqual(CValue.of(expected.params[i].type.?), CValue.of(actual.params[i].type.?));
    }
    try std.testing.expectEqual(CValue.of(expected.return_type.?), CValue.of(actual.return_type.?));
}

test "the callback, destroy and entry point signatures match chdb.h" {
    if (!@hasDecl(c, "chdb_scalar_function_options")) return error.SkipZigTest;
    try expectSameCSignature(c.chdb_scalar_function_callback, @FieldType(FunctionOptions, "callback"));
    try expectSameCSignature(@FieldType(c.chdb_scalar_function_options, "destroy"), @FieldType(FunctionOptions, "destroy"));
    try expectSameCSignature(@TypeOf(c.chdb_create_scalar_function), @FieldType(Abi, "create"));
    try expectSameCSignature(@TypeOf(c.chdb_drop_scalar_function), @FieldType(Abi, "drop"));
}

test "the re-entrancy guard is up while a function or destroy runs, and restored after" {
    const Doomed = struct {
        seen_inside: *?bool,

        pub fn call(_: @This(), x: i64) i64 {
            return x;
        }

        pub fn deinit(self: *@This()) void {
            self.seen_inside.* = insideScalarFunction();
        }
    };
    const Probe = struct {
        doomed: *Registration(Doomed, {}),
        no_connection: *Connection,

        pub fn call(self: @This(), x: i64) !i64 {
            try std.testing.expect(insideScalarFunction());
            try std.testing.expectError(Error.CalledFromScalarFunction, drop("zig_never_registered", null));
            try std.testing.expectError(Error.CalledFromScalarFunction, register(self.no_connection, "zig_never_registered", testIdentity, .{}));
            try std.testing.expectError(Error.CalledFromScalarFunction, Connection.init(std.testing.allocator, .{}));
            try std.testing.expectError(Error.CalledFromScalarFunction, self.no_connection.query(@constCast("SELECT 1")));
            // chDB may destroy a function inside another call; destroy leaves the guard as it found it.
            Registration(Doomed, {}).destroy(self.doomed);
            try std.testing.expect(insideScalarFunction());
            return x;
        }
    };

    try std.testing.expect(!insideScalarFunction());
    var seen_inside: ?bool = null;
    const doomed = try c_allocator.create(Registration(Doomed, {}));
    doomed.* = Registration(Doomed, {}).init(Doomed{ .seen_inside = &seen_inside });
    // Never dereferenced: every entry point checks the guard first.
    var no_connection: Connection = .{ .conn = null, .allocator = std.testing.allocator, .defaultFormat = undefined };
    var probe = Registration(Probe, {}).init(Probe{ .doomed = doomed, .no_connection = &no_connection });

    const numbers = [_]i64{7};
    var child_buffers = [_]?*const anyopaque{ null, &numbers };
    var child_schema = testSchema("l");
    var child_array = testArray(1, 0, 0, &child_buffers);
    var schemas = [_]*ArrowSchema{&child_schema};
    var arrays = [_]*ArrowArray{&child_array};
    var struct_buffers = [_]?*const anyopaque{null};
    var schema = testStructSchema(&schemas);
    var array = testStructArray(1, 0, &struct_buffers, &arrays);
    var result_schema = std.mem.zeroes(ArrowSchema);
    var result_array = std.mem.zeroes(ArrowArray);
    var message = [_]u8{0} ** 128;

    const status = Registration(Probe, {}).callback(&probe, &schema, &array, &result_schema, &result_array, &message, message.len);
    if (status != 0) std.debug.print("the probe failed: {s}\n", .{std.mem.sliceTo(&message, 0)});
    try std.testing.expectEqual(@as(c_int, 0), status);
    try std.testing.expectEqual(@as(?bool, true), seen_inside);
    try std.testing.expect(!insideScalarFunction());
    try releaseResult(&result_schema, &result_array);

    // A call that fails puts it back too.
    var refuse = Registration(@TypeOf(testRefuse), testRefuse).init(testRefuse);
    try std.testing.expectEqual(@as(c_int, 1), Registration(@TypeOf(testRefuse), testRefuse).callback(&refuse, &schema, &array, &result_schema, &result_array, &message, message.len));
    try std.testing.expect(!insideScalarFunction());
    try releaseResult(&result_schema, &result_array);

    // So does destroy outside any call, as after a drop.
    seen_inside = null;
    const dropped = try c_allocator.create(Registration(Doomed, {}));
    dropped.* = Registration(Doomed, {}).init(Doomed{ .seen_inside = &seen_inside });
    Registration(Doomed, {}).destroy(dropped);
    try std.testing.expectEqual(@as(?bool, true), seen_inside);
    try std.testing.expect(!insideScalarFunction());
}

/// A row function with an allocator, an optional parameter and an optional
/// result in an error union, which counts the rows it is called for.
const Describe = struct {
    rows: usize = 0,

    pub fn call(self: *Describe, allocator: std.mem.Allocator, n: i64, s: ?[]const u8, flag: bool) !?[]const u8 {
        self.rows += 1;
        if (n < 0) return error.NegativeNumber;
        const text = s orelse return null;
        return try std.fmt.allocPrint(allocator, "{d}:{s}:{}", .{ n, text, flag });
    }
};

test "a row function runs through the C callback on hand-built arguments" {
    const Impl = Registration(Describe, {});
    var registration = Impl.init(Describe{});
    var message = [_]u8{0} ** 256;

    const numbers = [_]i64{ 1, 2, 3, 4 };
    // "a", NULL, "ccc", ""
    const offsets = [_]i32{ 0, 1, 1, 4, 4 };
    const string_validity = [_]u8{0b1101};
    // true, false, true, false
    const flag_bits = [_]u8{0b0101};
    var number_buffers = [_]?*const anyopaque{ null, &numbers };
    var string_buffers = [_]?*const anyopaque{ &string_validity, &offsets, "accc" };
    var flag_buffers = [_]?*const anyopaque{ null, &flag_bits };
    var schemas = [_]ArrowSchema{ testSchema("l"), testSchema("u"), testSchema("b") };
    var arrays = [_]ArrowArray{ testArray(4, 0, 0, &number_buffers), testArray(4, 1, 0, &string_buffers), testArray(4, 0, 0, &flag_buffers) };
    var schema_pointers = [_]*ArrowSchema{ &schemas[0], &schemas[1], &schemas[2] };
    var array_pointers = [_]*ArrowArray{ &arrays[0], &arrays[1], &arrays[2] };
    var struct_buffers = [_]?*const anyopaque{null};
    var schema = testStructSchema(&schema_pointers);
    var array = testStructArray(4, 0, &struct_buffers, &array_pointers);
    var result_schema = std.mem.zeroes(ArrowSchema);
    var result_array = std.mem.zeroes(ArrowArray);

    try std.testing.expectEqual(@as(c_int, 0), Impl.callback(&registration, &schema, &array, &result_schema, &result_array, &message, message.len));
    // The receiver is the registration's copy, which keeps what call changes.
    try std.testing.expectEqual(@as(usize, 4), registration.object.rows);
    try std.testing.expectEqualStrings("Z", std.mem.span(result_schema.format.?));
    try std.testing.expectEqual(@as(i64, 4), result_array.length);
    try std.testing.expectEqual(@as(i64, 1), result_array.null_count);
    const buffers = result_array.buffers.?;
    const validity: [*]const u8 = @ptrCast(buffers[0].?);
    const offsets_out: [*]const i64 = @ptrCast(@alignCast(buffers[1].?));
    const data: [*]const u8 = @ptrCast(buffers[2].?);
    for ([_]?[]const u8{ "1:a:true", null, "3:ccc:true", "4::false" }, 0..) |want, row| {
        try std.testing.expectEqual(want != null, testBit(validity, row));
        try std.testing.expectEqualStrings(want orelse "", data[@intCast(offsets_out[row])..@intCast(offsets_out[row + 1])]);
    }
    try releaseResult(&result_schema, &result_array);

    // An error fails the call with its name, at the row that returned it.
    const negative = [_]i64{ 5, -1, 6, 7 };
    number_buffers[1] = &negative;
    try std.testing.expectEqual(@as(c_int, 1), Impl.callback(&registration, &schema, &array, &result_schema, &result_array, &message, message.len));
    try std.testing.expectEqualStrings("NegativeNumber", std.mem.sliceTo(&message, 0));
    try std.testing.expectEqual(@as(usize, 6), registration.object.rows);
    try releaseResult(&result_schema, &result_array);

    // A NULL for a parameter that is not optional fails the call before the function sees the row.
    const number_validity = [_]u8{0b1110};
    number_buffers = .{ &number_validity, &numbers };
    arrays[0].null_count = 1;
    @memset(&message, 0);
    try std.testing.expectEqual(@as(c_int, 1), Impl.callback(&registration, &schema, &array, &result_schema, &result_array, &message, message.len));
    try std.testing.expectEqualStrings("argument 1 is NULL, which a i64 parameter cannot take; declare it ?i64 to receive NULLs", std.mem.sliceTo(&message, 0));
    try std.testing.expectEqual(@as(usize, 6), registration.object.rows);
    try releaseResult(&result_schema, &result_array);
}
