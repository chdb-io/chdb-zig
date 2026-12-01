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
/// them: a null handle is RTLD_DEFAULT on Linux.
fn lookup(symbol: [*:0]const u8) ?*anyopaque {
    return std.c.dlsym(null, symbol);
}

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
    const first = @intFromBool(is_object);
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
        const output = try Output.create(T, self.len);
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
                try out.data.appendSlice(c_allocator, value);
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

    fn create(comptime T: type, capacity: usize) error{OutOfMemory}!*Output {
        const value_bytes = switch (T) {
            bool => bitmapBytes(capacity),
            []const u8 => std.math.mul(usize, capacity + 1, @sizeOf(i64)) catch return error.OutOfMemory,
            else => std.math.mul(usize, capacity, @sizeOf(T)) catch return error.OutOfMemory,
        };
        // At least a byte, so that no buffer is null even for no rows.
        const values = try c_allocator.alignedAlloc(u8, .@"8", @max(value_bytes, 1));
        errdefer c_allocator.free(values);
        @memset(values, 0);
        const output = try c_allocator.create(Output);
        output.* = .{ .capacity = capacity, .values = values, .string = T == []const u8 };
        errdefer c_allocator.destroy(output);
        if (output.string) try output.data.ensureTotalCapacity(c_allocator, 1);
        return output;
    }

    fn destroy(self: *Output) void {
        c_allocator.free(self.values);
        if (self.validity) |validity| c_allocator.free(validity);
        self.data.deinit(c_allocator);
        c_allocator.destroy(self);
    }

    fn offsets(self: *Output) [*]i64 {
        return @ptrCast(self.values.ptr);
    }

    fn setNull(self: *Output, row: usize) error{OutOfMemory}!void {
        const validity = self.validity orelse blk: {
            const bits = try c_allocator.alloc(u8, bitmapBytes(self.capacity));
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
    inline for (@typeInfo(FunctionOptions).@"struct".fields) |field| {
        try std.testing.expectEqual(@offsetOf(Header, field.name), @offsetOf(FunctionOptions, field.name));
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
