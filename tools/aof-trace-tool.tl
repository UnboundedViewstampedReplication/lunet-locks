-- aof-trace-tool.tl — the LuaJIT twin of aof-trace-tool.py: read the
-- standby AOF traces (vendored TigerBeetle 0.17.9 format) through the
-- C ABI, one envelope at a time. LuaJIT is the lean runtime: one reused
-- RECORD_MAX buffer, cdata uint64 clocks (exact past 2^53), no
-- per-record tables. The python twin is the reference; the summaries
-- must have PARITY (same counts, same shape). Sketch source: the
-- upstream reader gist (handover 337b313e, aof-reader-tool-sketch.md).
--
-- Run the parity test: LUA_PATH='./?.tl;./?.lua;<tl-path>;;' luajit -l tl \
--   -e 'require("tl").loader(); require("tools.test_aof_trace_tool")'
--
-- The twins share two hard contracts:
-- - --kind is repeatable AND space-joined, with UNION semantics
--   ("--kind aof-noise --kind locks" == "--kind aof-noise locks");
--   the special names "all" and "both" expand to their kind sets and
--   union with any named kinds.
-- - distribution means use one documented summation algorithm: Neumaier
--   compensated summation over the sorted values (compensated_sum).
--
-- The log-derived kinds (`hb-spacing`, `leader-lag`) read the JSON log
-- series the observability contract produces (the leader's
-- `heartbeat-commit` lines, the standbys' `commit-in` lines) through
-- the repeatable `--logs PATH` flag — a log file, or a directory
-- contributing its sorted *.log entries. Reading is STRICT by default:
-- a line that is not one JSON object, or a JSON line missing a member
-- the requested kind needs, is a hard failure naming the file, the
-- line number and the reason (exit non-zero). The repeatable
-- `--allow-skips` flag opts into leniency: the line is skipped with a
-- warning on stderr and the skip count is reported in the summary. The
-- `log-integrity` kind scans the whole series for readability:
-- per-event counts and the parse-failure count, one row per file.
--
-- The CLI is tools/tl-driver.lua — tl gen of this module alone is NOT
-- a CLI (the generated file only runs under the Teal loader and a
-- plain luajit run silently no-ops). Run it from the repo root:
--   LUA_PATH="./?.tl;./?.lua;.rocks/share/lua/5.1/?.lua;;" \
--     luajit -l tl tools/tl-driver.lua [--kind KIND ...] DIR OUT.jsonl
local ffi = require("ffi")

ffi.cdef(
    [[
int32_t lunet_aof_iter_open(const char* path, size_t path_len, void** out);
int32_t lunet_aof_iter_next(void* it, char* out_data, size_t cap,
                            size_t* out_len, uint64_t* out_op);
void lunet_aof_iter_close(void* it);
int32_t lunet_aof_open(const char* path, size_t path_len, uint8_t force_flush, void** out);
int32_t lunet_aof_append(void* file, const char* data, size_t len, uint64_t* out_op);
int32_t lunet_aof_close(void* file);
]]
)

local RECORD_MAX = (1024 * 1024) - 256

-- The envelope markers. Unknown markers are rejected, never
-- guessed — the same rejection table the python twin enforces.
local MARKER_WIRE = 1
local MARKER_TIMEOUT = 2
local MARKER_TRANSITION = 3
local MARKER_OUTBOUND = 4

-- The uVR wire tags (marker-1 payload header, big-endian).
local TAG_NAMES: {number: string} = {
    [2] = "2 Prepare",
    [3] = "3 PrepareOk",
    [4] = "4 Commit",
    [5] = "5 StartViewChange",
    [6] = "6 DoViewChange",
    [7] = "7 StartView",
    [8] = "8 PlannedViewChange",
    [9] = "9 GetState",
    [10] = "10 NewState",
    [13] = "13 Reincarnation",
}

-- The sentinel a saturated field carries through to the JSON as null.
local JSON_NULL = "json-null"

-- Teal has no cdata type: LuaJIT cdata scalars are annotated `any` and
-- carry runtime-neutral `as integer`/`as number` no-op casts at their
-- arithmetic sites (tl gen compiles `as` away, so the runtime stays
-- exact cdata arithmetic past 2^53). cdata arrays carry the element
-- type, the same convention src/advisory_lock.tl uses.
local record Native
    lunet_aof_iter_open: function(string, number, {any}): number
    lunet_aof_iter_next: function(any, any, number, {number}, {any}): number
    lunet_aof_iter_close: function(any)
    lunet_aof_open: function(string, number, number, {any}): number
    lunet_aof_append: function(any, string, number, {any}): number
    lunet_aof_close: function(any): number
end

local record DebugInfo
    source: string
end

local function default_lib(): string
    local env = os.getenv("AOF_LIB")
    if env ~= nil and env ~= "" then
        return env
    end
    local dir = ((debug.getinfo(1, "S") as DebugInfo).source):match("^@(.+)/[^/]+$")
        or "."
    local suffix = ffi.os == "OSX" and "dylib" or "so"
    return dir .. "/../ext/lunet-locks-aof/zig/zig-out/lib/libtbio." .. suffix
end

local native = ffi.load(os.getenv("AOF_LIB") or default_lib()) as Native

-- The one reused read buffer (the memory trick: stream, never
-- materialise — a python list of 50k records costs the world; this
-- costs one MiB, and only what the analysis needs ever survives).
local buffer = ffi.new("char[?]", RECORD_MAX)
local len_out = ffi.new("size_t[1]") as {number}
local op_out = ffi.new("uint64_t[1]") as {any}

local record Summary
    files: integer
    records: integer
    by_marker: {string: integer}
    tags: {string: integer}
    first_ns: any
    last_ns: any
    span_s: string
    malformed: integer
end

local function iter_open(path: string): any
    local out = ffi.new("void*[1]") as {any}
    local rc = native.lunet_aof_iter_open(path, #path, out)
    if rc ~= 0 then
        error("lunet_aof_iter_open rc=" .. tostring(rc))
    end
    return out[0]
end

-- Big-endian ns of an envelope record: exact via cdata uint64.
local function ns_of(record: string): any
    local v = ffi.new("uint64_t", 0)
    local b = ffi.cast("const uint8_t*", record) as {integer}
    for i = 1, 8 do
        v = (v as integer) * 256 + b[i]
    end
    return v
end

local function bump(t: {string: integer}, key: string, by: integer)
    t[key] = (t[key] or 0) + by
end

local function summarize_one(path: string): Summary
    local by_marker: {string: integer} = {}
    local tags: {string: integer} = {}
    local first_ns: any = nil
    local last_ns: any = nil
    local records = 0
    local malformed = 0
    local it = iter_open(path)
    while true do
        -- rc: >0 = one record (the length is in len_out, NOT the return);
        -- 0 = EOF or torn tail; <0 = the named error code.
        local rc = native.lunet_aof_iter_next(it, buffer, RECORD_MAX, len_out, op_out)
        if rc <= 0 then
            native.lunet_aof_iter_close(it)
            break
        end
        local frame = ffi.string(buffer, len_out[0] as integer)
        records = records + 1
        local marker = frame:byte(1)
        if
            (
                marker ~= MARKER_WIRE
                and marker ~= MARKER_TIMEOUT
                and marker ~= MARKER_TRANSITION
                and marker ~= MARKER_OUTBOUND
            ) or #frame < 9
        then
            malformed = malformed + 1
        else
            bump(by_marker, tostring(marker), 1)
            local ns = ns_of(frame)
            if first_ns == nil or (ns as integer) < (first_ns as integer) then
                first_ns = ns
            end
            if last_ns == nil or (ns as integer) > (last_ns as integer) then
                last_ns = ns
            end
            if marker == MARKER_WIRE then
                if #frame < 21 then
                    malformed = malformed + 1
                else
                    -- payload starts at byte 10 (1-indexed): marker(1)+ns(8)
                    local tag = frame:byte(10) * 16777216 + frame:byte(
                        11
                    ) * 65536 + frame:byte(12) * 256 + frame:byte(13)
                    local name = TAG_NAMES[tag]
                    if name ~= nil then
                        bump(tags, name, 1)
                    else
                        malformed = malformed + 1
                    end
                end
            end
        end
    end
    local span_s = "0.000000"
    if first_ns ~= nil and last_ns ~= nil then
        span_s = string.format(
            "%.6f", tonumber((last_ns as integer) - (first_ns as integer)) / 1e9
        )
    end
    return {
        files = 1,
        records = records,
        by_marker = by_marker,
        tags = tags,
        first_ns = first_ns,
        last_ns = last_ns,
        span_s = span_s,
        malformed = malformed,
    }
end

local function merge_key(total: {string: integer}, part: {string: integer}, key: string)
    local v = part[key]
    if v ~= nil then
        bump(total, key, v)
    end
end

local function summarize_series(dir_path: string): Summary
    local total: Summary = {
        files = 0,
        records = 0,
        by_marker = {},
        tags = {},
        first_ns = nil,
        last_ns = nil,
        span_s = "0.000000",
        malformed = 0,
    }
    local names: {string} = {}
    local p = io.popen("ls -1 " .. dir_path .. "/*.aof 2>/dev/null")
    for f in p:lines() do
        names[#names + 1] = f
    end
    p:close()
    table.sort(names)
    total.files = #names
    for _, f in ipairs(names) do
        local s = summarize_one(f)
        total.records = total.records + s.records
        total.malformed = total.malformed + s.malformed
        merge_key(total.by_marker, s.by_marker, "1")
        merge_key(total.by_marker, s.by_marker, "2")
        merge_key(total.by_marker, s.by_marker, "3")
        merge_key(total.by_marker, s.by_marker, "4")
        for k, v in pairs(s.tags) do
            bump(total.tags, k, v)
        end
        if
            s.first_ns ~= nil
            and (
                total.first_ns == nil
                or (s.first_ns as integer) < (total.first_ns as integer)
            )
        then
            total.first_ns = s.first_ns
        end
        if
            s.last_ns ~= nil
            and (
                total.last_ns == nil
                or (s.last_ns as integer) > (total.last_ns as integer)
            )
        then
            total.last_ns = s.last_ns
        end
    end
    if total.first_ns ~= nil then
        total.span_s = string.format(
            "%.6f",
            tonumber((total.last_ns as integer) - (total.first_ns as integer)) / 1e9
        )
    end
    return total
end

-- The JSON in a FIXED key order (the parity contract with the python
-- twin's sort_keys output). ns values are cdata uint64 → tostring keeps
-- full precision past 2^53.
local function json_escape(s: string): string
    return (s:gsub("\\", "\\\\"):gsub('"', '\\"'))
end

local function sorted_map_json(m: {string: integer}): string
    local keys: {string} = {}
    for k, _ in pairs(m) do
        keys[#keys + 1] = k
    end
    table.sort(keys)
    local out: {string} = {}
    for _, k in ipairs(keys) do
        out[#out + 1] = ('"%s": %d'):format(json_escape(k), m[k])
    end
    return "{" .. table.concat(out, ", ") .. "}"
end

local function summarize_series_json(dir_path: string): string
    local total = summarize_series(dir_path)
    return (
        '{"files": %d, "records": %d, "by_marker": %s, "tags": %s, '
        .. '"first_ns": %s, "last_ns": %s, "span_s": %s, "malformed": %d}'
    ):format(
        total.files,
        total.records,
        sorted_map_json(total.by_marker),
        sorted_map_json(total.tags),
        tostring(total.first_ns),
        tostring(total.last_ns),
        total.span_s,
        total.malformed
    )
end

-- One file's summary: the same shape the python twin's summarize()
-- produces (no "files" key).
local function summarize_one_json(path: string): string
    local s = summarize_one(path)
    return (
        '{"records": %d, "by_marker": %s, "tags": %s, '
        .. '"first_ns": %s, "last_ns": %s, "span_s": %s, "malformed": %d}'
    ):format(
        s.records,
        sorted_map_json(s.by_marker),
        sorted_map_json(s.tags),
        tostring(s.first_ns),
        tostring(s.last_ns),
        s.span_s,
        s.malformed
    )
end

-- The test-fixture writer surface (the same C ABI the standby uses).
local function open_writer(path: string): any
    local out = ffi.new("void*[1]") as {any}
    local rc = native.lunet_aof_open(path, #path, 0, out)
    if rc ~= 0 then
        error("lunet_aof_open rc=" .. tostring(rc))
    end
    return out[0]
end

local function append(handle: any, data: string): number
    local op = ffi.new("uint64_t[1]") as {any}
    local rc = native.lunet_aof_append(handle, data, #data, op)
    if rc ~= 0 then
        error("lunet_aof_append rc=" .. tostring(rc))
    end
    return tonumber(op[0])
end

local function close_writer(handle: any)
    local rc = native.lunet_aof_close(handle)
    if rc ~= 0 then
        error("lunet_aof_close rc=" .. tostring(rc))
    end
end

local function fixture_dir(): string
    local tmpl = os.getenv("TMPDIR") or "/tmp"
    local name = tmpl
        .. "/aof-trace-tool-"
        .. tostring(os.time())
        .. "-"
        .. tostring(math.random(100000))
    os.execute("mkdir -p " .. name)
    return name
end

local function is_dir(path: string): boolean
    local p = io.open(path .. "/.", "r")
    if p ~= nil then
        p:close()
        return true
    end
    return false
end

-- -------------------------------------------------------------- export ----
-- The trace of what happened, as record tables: the ts at the AOF (the
-- standby's local ns clock), the command, the result.

local SYS_NAMES: {number: string} = {
    [1] = "Void",
    [2] = "Init",
    [3] = "Increment",
    [4] = "Decrement",
    [5] = "Double",
    [6] = "Halve",
    [7] = "Join",
    [8] = "Leave",
    [9] = "Batch",
}

-- All byte readers are 1-INDEXED like the string: the ffi cast is
-- 0-indexed, so every lookup lands at `at - 1`.
local function be_u32(buf: string, at: integer): integer
    local b = ffi.cast("const uint8_t*", buf) as {integer}
    return b[at - 1] * 16777216 + b[at] * 65536 + b[at + 1] * 256 + b[at + 2]
end

local function be_u64(buf: string, at: integer): any
    local v = ffi.new("uint64_t", 0)
    local b = ffi.cast("const uint8_t*", buf) as {integer}
    for i = 0, 7 do
        v = (v as integer) * 256 + b[at - 1 + i]
    end
    return v
end

-- One SystemOperation: (command string, bytes consumed) or (nil, 0).
local function parse_system(buf: string): (string, integer)
    if #buf == 0 then
        return nil, 0
    end
    local disc = buf:byte(1)
    local name = SYS_NAMES[disc]
    if name == nil then
        return nil, 0
    end
    if disc == 1 or disc == 5 or disc == 6 then
        return name, 1
    end
    if disc == 3 or disc == 4 or disc == 8 then
        if #buf < 5 then
            return nil, 0
        end
        return ("%s node=%d"):format(name, be_u32(buf, 2)), 5
    end
    if disc == 7 then
        if #buf < 9 then
            return nil, 0
        end
        return ("Join node=%d position=%d"):format(be_u32(buf, 2), be_u32(buf, 6)), 9
    end
    if disc == 2 then
        if #buf < 5 then
            return nil, 0
        end
        local count = be_u32(buf, 2)
        if #buf < 5 + 4 * count then
            return nil, 0
        end
        local nodes: {string} = {}
        for i = 0, count - 1 do
            nodes[#nodes + 1] = tostring(be_u32(buf, 6 + 4 * i))
        end
        return ("Init order=%s"):format(table.concat(nodes, ",")), 5 + 4 * count
    end
    if disc == 9 then
        if #buf < 5 then
            return nil, 0
        end
        local count = be_u32(buf, 2)
        local cursor = 6
        local parts: {string} = {}
        for _ = 0, count - 1 do
            local sub, consumed = parse_system(buf:sub(cursor))
            if sub == nil then
                return nil, 0
            end
            parts[#parts + 1] = sub
            cursor = cursor + consumed
        end
        return ("Batch[%s]"):format(table.concat(parts, "; ")), cursor - 1
    end
    return nil, 0
end

-- One uVR wire frame: (kind, tag, era, view, slot, entry, committed)
-- where entry is the {discriminant, payload} string pair —
-- {"operation", payload-json} or {"system", command} — a plain {string}
-- array (both payloads are strings; no table union to discriminate).
local function parse_wire(
    frame: string
): (string, integer, integer, integer, any, {string}, any)
    if #frame < 21 then
        return nil, nil, nil, nil, nil, nil, nil
    end
    local tag = be_u32(frame, 1)
    local era = be_u32(frame, 5)
    local view = be_u32(frame, 9)
    local slot = be_u64(frame, 13)
    local disc = frame:byte(21)
    if disc ~= tag % 256 then
        return nil, nil, nil, nil, nil, nil, nil
    end
    if tag == 2 then
        if #frame < 21 + 8 + 4 + 1 then
            return nil, nil, nil, nil, nil, nil, nil
        end
        local payload_disc = frame:byte(34)
        local entry: {string}
        local cursor = 35
        if payload_disc == 1 then
            if #frame < cursor + 16 + 4 then
                return nil, nil, nil, nil, nil, nil, nil
            end
            local jlen = be_u32(frame, cursor + 16)
            cursor = cursor + 16 + 4
            if #frame < cursor + jlen then
                return nil, nil, nil, nil, nil, nil, nil
            end
            entry = {"operation", frame:sub(cursor, cursor + jlen - 1)}
            cursor = cursor + jlen
        elseif payload_disc == 2 then
            local command, consumed = parse_system(frame:sub(cursor))
            if command == nil then
                return nil, nil, nil, nil, nil, nil, nil
            end
            entry = {"system", command}
            cursor = cursor + consumed
        else
            return nil, nil, nil, nil, nil, nil, nil
        end
        -- committed = the 8 bytes at cursor..cursor+7 (1-indexed inclusive)
        if #frame < cursor + 7 then
            return nil, nil, nil, nil, nil, nil, nil
        end
        local committed = be_u64(frame, cursor)
        return "prepare", tag, era, view, slot, entry, committed
    elseif tag == 4 then
        if #frame < 21 + 8 - 1 then
            return nil, nil, nil, nil, nil, nil, nil
        end
        return "commit", tag, era, view, slot, nil, be_u64(frame, 22)
    elseif tag == 3 or tag == 5 or tag == 8 then
        return "empty", tag, era, view, slot, nil, nil
    end
    return "other", tag, era, view, slot, nil, nil
end

-- The lock-op fields out of the tagged JSON (the same shapes the python
-- twin's json.loads extracts; both tools read the same bytes).
-- an integral decimal token read back as exact uint64 cdata (past
-- 2^53 too: digit-by-digit, no double intermediate)
local function require_ffi_u64(s: string): any
    local sign = true
    local body = s
    if s:byte(1) == string.byte("-") then
        sign = false
        body = s:sub(2)
    end
    local v = ffi.new("uint64_t", 0)
    for i = 1, #body do
        v = (v as integer) * 10 + (body:byte(i) - 48)
    end
    if not sign then
        v = -(v as integer)
    end
    return v
end

local function json_num(json: string, key: string): any
    local raw = json:match('"' .. key .. '":%s*(-?%d+%.?%d*)')
    if raw ~= nil then
        -- integral tokens stay exact (and int-typed on the wire: the
        -- reference dumps them as python ints); fractional ride as floats
        if raw:match("^-?%d+$") ~= nil then
            return require_ffi_u64(raw)
        end
        return tonumber(raw)
    end
    -- the detector's bare `inf`/`nan` saturations are not JSON: null
    if
        json:match('"' .. key .. '":%s*[-+]?inf') ~= nil
        or json:match('"' .. key .. '":%s*[Nn]a[Nn]') ~= nil
        or json:match('"' .. key .. '":%s*null') ~= nil
    then
        return JSON_NULL
    end
    return nil
end

local function json_str(json: string, key: string): string
    return json:match('"' .. key .. '":%s*"([^"]*)"')
end

local LOCK_OPS: {string: boolean} = {
    ["get"] = true,
    ["set"] = true,
    ["release"] = true,
    ["break"] = true,
}

local function lock_fields(json: string): ({string: any} | nil)
    local op = json:match('"op":%s*"([a-z]+)"')
    if op == nil or LOCK_OPS[op] ~= true then
        return nil
    end
    local fields: {string: any} = {
        op = op,
        lock_id = json_num(json, "lock_id"),
        message_id = json_str(json, "message_id"),
        client_id = json_num(json, "client_id"),
        request_num = json_num(json, "request_num"),
    }
    -- A set's lease object rides along: the holder uuid, the lease-id,
    -- and the committed expiry — the takeover's evidence of what the
    -- successor's acquire actually granted (absent without a lease).
    local at = json:find('"lease":')
    if at ~= nil then
        local tail = json:sub(at)
        fields.lease_id = json_num(tail, "lease_id")
        fields.lease_holder = json_str(tail, "holder")
        fields.expiry = json_num(tail, "expiry")
    end
    return fields
end

local function json_payload(frame: string): string
    -- the envelope: marker(1) + ns(8) + payload → the JSON starts at 10
    return frame:sub(10)
end

-- Nested aggregate serialisation: _stats tables and stall entries
-- carry their own key order in _o (the parity contract with the
-- python twin's dict construction order).
-- python-json-compatible float rendering: repr's shortest-round-trip
-- (integral floats keep the .0 the reference prints; %%g alone would
-- drop it and truncate the averaging fractions at 14 digits).
local function float_repr(v: number): string
    if v == math.floor(v) and math.abs(v) < 1e15 then
        return ("%d.0"):format(math.floor(v))
    end
    for p = 1, 17 do
        local s = string.format(("%." .. p .. "g"), v)
        if tonumber(s) == v then
            return s
        end
    end
    return string.format("%.17g", v)
end

-- ffi.istype is a LuaJIT ffi member Teal's stdlib declaration omits:
-- the extension record states it, cast through any (runtime-neutral).
local record FfiExt
    istype: function(string, any): boolean
end

local ffi_istype = (ffi as any as FfiExt).istype

local function scalar_json(key: string, v: any): string
    if v == JSON_NULL then
        return ('"%s": null'):format(key)
    elseif v == true or v == false then
        return ('"%s": %s'):format(key, tostring(v))
    elseif type(v) == "string" then
        return ('"%s": "%s"'):format(key, json_escape(v as string))
    elseif ffi_istype("uint64_t", v) then
        -- exact past 2^53: the cdata formats itself, no ULL suffix
        return ('"%s": %s'):format(key, string.format("%d", v as integer))
    elseif ffi_istype("int64_t", v) then
        -- the exact signed difference of two integral ts stamps (the
        -- python twin's int): prints as an integer, never a .0 float
        return ('"%s": %s'):format(key, string.format("%d", v as integer))
    elseif type(v) == "number" then
        return ('"%s": %s'):format(key, float_repr(v as number))
    else
        return ('"%s": %s'):format(key, tostring(v))
    end
end

local function nested_json(v: any): string
    if type(v) ~= "table" then
        return tostring(v)
    end
    local t = v as {string: any}
    if t["_o"] ~= nil then
        local parts: {string} = {}
        for _, key in ipairs(t["_o"] as {string}) do
            if t[key] ~= nil then
                parts[#parts + 1] = scalar_json(key, t[key])
            end
        end
        return "{" .. table.concat(parts, ", ") .. "}"
    end
    -- an array of nested objects (the stall list)
    local parts: {string} = {}
    for _, e in ipairs(v as {any}) do
        parts[#parts + 1] = nested_json(e)
    end
    return "[" .. table.concat(parts, ", ") .. "]"
end

-- Per-kind key order: each mirrors the python twin's dict
-- construction order so a raw line diff is the parity check.
local DEFAULT_ORDER: {string} = {
    "kind",
    "aof_ns",
    "slot",
    "result",
    "op",
    "lock_id",
    "message_id",
    "client_id",
    "request_num",
    "lease_id",
    "lease_holder",
    "expiry",
    "command",
    "now_ms",
    "prev_wait_ms",
    "next_wait_ms",
    "mean",
    "min_ms",
    "max_ms",
    "node",
    "era",
    "leader",
    "view",
    "addr",
    "holder",
    "dt_ms",
    "ts_ms",
    "t_rel_ms",
    "t_fmt",
    "anchor",
    "last_holder",
    "last_slot",
    "last_renew_t_rel",
    "break_seen_t_rel",
    "next_acquire_t_rel",
    "next_slot",
    "next_holder",
    "takeover_ms",
    "dir",
    "source",
    "min_ms",
    "mean_ms",
    "p50_ms",
    "p95_ms",
    "max_ms",
    "count",
    "gaps",
    "stalls",
}
local ROW_ORDER: {string: {string}} = {
    ["locks"] = {
        "kind",
        "aof_ns",
        "slot",
        "result",
        "op",
        "lock_id",
        "message_id",
        "client_id",
        "request_num",
        "lease_id",
        "lease_holder",
        "expiry",
        "t_rel_ms",
        "t_fmt",
    },
    ["reconfig"] = {
        "kind", "command", "aof_ns", "slot", "result", "t_rel_ms", "t_fmt"
    },
    ["timeouts"] = {
        "kind",
        "aof_ns",
        "now_ms",
        "prev_wait_ms",
        "next_wait_ms",
        "leader",
        "era",
        "view",
        "mean",
        "min_ms",
        "max_ms",
        "t_rel_ms",
        "t_fmt",
    },
    ["locks-timeline"] = {
        "kind",
        "op",
        "holder",
        "lock_id",
        "slot",
        "ts_ms",
        "aof_ns",
        "t_rel_ms",
        "t_fmt",
    },
    ["takeover"] = {
        "kind",
        "anchor",
        "last_holder",
        "last_slot",
        "last_renew_t_rel",
        "break_seen_t_rel",
        "next_acquire_t_rel",
        "next_slot",
        "next_holder",
        "takeover_ms",
    },
    ["anchor"] = {"kind", "anchor", "ts_ms", "t_rel_ms", "t_fmt"},
    ["aof-noise"] = {"kind", "dir", "gaps", "stalls", "t_rel_ms", "t_fmt"},
    ["hb-spacing"] = {
        "kind",
        "node",
        "event",
        "min_ms",
        "mean_ms",
        "p50_ms",
        "p95_ms",
        "max_ms",
        "count",
    },
    ["log-integrity"] = {
        "kind", "file", "lines", "events", "parse_failures", "skipped"
    },
    ["leader-lag"] = {"kind", "leader", "node", "era", "view", "slot", "leader_ms"},
}

local function ev_json(e: {string: any}): string
    local parts: {string} = {}
    local order = ROW_ORDER[e.kind as string] or DEFAULT_ORDER
    for _, key in ipairs(order) do
        local v = e[key]
        if v ~= nil then
            if type(v) == "table" then
                parts[#parts + 1] = ('"%s": %s'):format(key, nested_json(v))
            else
                parts[#parts + 1] = scalar_json(key, v)
            end
        end
    end
    return "{" .. table.concat(parts, ", ") .. "}"
end

-- Parity with the python twin's wanted-set: "all" is the base kinds
-- only (the new kinds ride under their own names). The kinds
-- string is a whitespace-joined UNION (the CLI accumulates repeatable
-- --kind values into it; "all"/"both" stay whole-string for the
-- library callers).
local function kind_wanted(kinds: string, kind: string): boolean
    if kinds == "all" then
        return kind == "locks" or kind == "reconfig" or kind == "timeouts"
    end
    if kinds == "both" then
        return kind == "locks" or kind == "reconfig"
    end
    for token in kinds:gmatch("%S+") do
        if token == kind then
            return true
        end
    end
    return false
end

-- The skip policy: strict raises the failure; allow warns on stderr and
-- counts. Every skip is counted in BOTH modes (a silent skip is the
-- same defect); strict only forbids the continue. The count is
-- DISTINCT file:line pairs — the kinds each pass the series once, and a
-- bad line is one bad line, not one per reader pass.
local record SkipPolicy
    allow: boolean
    count: number
    _seen: {string: boolean}
end

local function policy_new(allow: boolean): SkipPolicy
    return {allow = allow, count = 0, _seen = {}}
end

local STAMP_MAX = 60

local function policy_skip(
    policy: SkipPolicy, path: string, lineno: number, line: string, why: string
)
    local stamp = path .. ":" .. tostring(lineno)
    if policy._seen[stamp] then
        return
    end
    policy._seen[stamp] = true
    policy.count = policy.count + 1
    local text = line:gsub("^%s+", ""):gsub("%s+$", "")
    if #text > STAMP_MAX then
        text = text:sub(1, STAMP_MAX)
    end
    if policy.allow then
        io.stderr:write(("skipped line %s (%s): %s\n"):format(stamp, why, text))
    else
        error(("%s: %s (offending text: %q)"):format(stamp, why, text), 0)
    end
end

-- The module default: strict. A library caller that wants leniency
-- builds policy_new(true) and passes it as `ctx`.
local STRICT = policy_new(false)

-- Forward declarations: the extras (timeline/aof-noise/hb-spacing/
-- leader-lag) and the anchored export read export_series, but
-- export_series appends their rows — declared here, defined below.
local timeline_rows: function(string): {{string: any}}
local aof_noise_rows: function(string, number): {{string: any}}
local hb_spacing_rows: function({string}, SkipPolicy): {{string: any}}
local leader_lag_rows: function({string}, SkipPolicy): {{string: any}}
local log_integrity_rows: function({string}, SkipPolicy): {{string: any}}
local takeover_row: function({{string: any}}, number, string): {string: any}
local anchor_rows_and_takeovers: function({{string: any}}, {number}): {{string: any}}

local function export_series(
    dir_path: string,
    kinds: string,
    anchors: any,
    hb_ms: any,
    logs: any,
    policy: SkipPolicy
): {{string: any}}
    policy = policy or STRICT
    local wanted_names: {string} = {}
    local p = io.popen("ls -1 " .. dir_path .. "/*.aof 2>/dev/null")
    for f in p:lines() do
        wanted_names[#wanted_names + 1] = f
    end
    p:close()
    table.sort(wanted_names)
    local events: {{string: any}} = {}
    local pending: {number: {string: any}} = {}
    for _, path in ipairs(wanted_names) do
        local it = iter_open(path)
        while true do
            local rc = native.lunet_aof_iter_next(
                it, buffer, RECORD_MAX, len_out, op_out
            )
            if rc <= 0 then
                native.lunet_aof_iter_close(it)
                break
            end
            local frame = ffi.string(buffer, len_out[0] as integer)
            local aof_ns = ns_of(frame)
            local marker = frame:byte(1)
            if marker == MARKER_TIMEOUT then
                if kind_wanted(kinds, "timeouts") then
                    local e: {string: any} = {kind = "timeouts", aof_ns = aof_ns}
                    local j = json_payload(frame)
                    e.now_ms = json_num(j, "now_ms")
                    e.prev_wait_ms = json_num(j, "prev_wait_ms")
                    e.next_wait_ms = json_num(j, "next_wait_ms")
                    e.min_ms = json_num(j, "min_ms")
                    e.max_ms = json_num(j, "max_ms")
                    -- the reference dumps the whole payload: the
                    -- emitters also write a bare `mean` alias
                    e.mean = json_num(j, "mean")
                    e.leader = json_num(j, "leader")
                    e.era = json_num(j, "era")
                    e.view = json_num(j, "view")
                    events[#events + 1] = e
                end
            elseif marker == MARKER_WIRE then
                local wire_frame = json_payload(frame)
                local kind, _tag, _era, _view, slot, entry, committed = parse_wire(
                    wire_frame
                )
                if kind == "prepare" and entry ~= nil then
                    if entry[1] == "operation" then
                        local fields = lock_fields(entry[2])
                        if fields ~= nil then
                            pending[tonumber(slot)] = fields
                        end
                    elseif entry[1] == "system" then
                        pending[tonumber(slot)] = {
                            kind = "reconfig",
                            command = entry[2],
                        }
                    end
                    local frontier = tonumber(committed)
                    for s, fields in pairs(pending) do
                        if s <= frontier then
                            pending[s] = nil
                            if fields.op ~= nil then
                                if kind_wanted(kinds, "locks") then
                                    local e: {string: any} = {
                                        kind = "locks",
                                        aof_ns = aof_ns,
                                        slot = require_ffi_u64(tostring(s)),
                                        result = "committed",
                                    }
                                    for k, v in pairs(fields) do
                                        e[k] = v
                                    end
                                    events[#events + 1] = e
                                end
                            elseif kind_wanted(kinds, "reconfig") then
                                local e: {string: any} = {
                                    aof_ns = aof_ns,
                                    slot = require_ffi_u64(tostring(s)),
                                    result = "committed",
                                }
                                for k, v in pairs(fields) do
                                    e[k] = v
                                end
                                events[#events + 1] = e
                            end
                        end
                    end
                elseif kind == "commit" then
                    local frontier = tonumber(committed)
                    for s, fields in pairs(pending) do
                        if s <= frontier then
                            pending[s] = nil
                            if fields.op ~= nil then
                                if kind_wanted(kinds, "locks") then
                                    local e: {string: any} = {
                                        kind = "locks",
                                        aof_ns = aof_ns,
                                        slot = require_ffi_u64(tostring(s)),
                                        result = "committed",
                                    }
                                    for k, v in pairs(fields) do
                                        e[k] = v
                                    end
                                    events[#events + 1] = e
                                end
                            elseif kind_wanted(kinds, "reconfig") then
                                local e: {string: any} = {
                                    aof_ns = aof_ns,
                                    slot = require_ffi_u64(tostring(s)),
                                    result = "committed",
                                }
                                for k, v in pairs(fields) do
                                    e[k] = v
                                end
                                events[#events + 1] = e
                            end
                        end
                    end
                end
            end
        end
    end
    if kind_wanted(kinds, "locks-timeline") then
        for _, r in ipairs(timeline_rows(dir_path)) do
            events[#events + 1] = r
        end
    end
    if kind_wanted(kinds, "aof-noise") then
        local floor = hb_ms
        if floor == nil then
            floor = 5.0
        end
        for _, r in ipairs(aof_noise_rows(dir_path, floor as number)) do
            events[#events + 1] = r
        end
    end
    if type(logs) == "table" and kind_wanted(kinds, "hb-spacing") then
        for _, r in ipairs(hb_spacing_rows(logs as {string}, policy)) do
            events[#events + 1] = r
        end
    end
    if type(logs) == "table" and kind_wanted(kinds, "leader-lag") then
        for _, r in ipairs(leader_lag_rows(logs as {string}, policy)) do
            events[#events + 1] = r
        end
    end
    if type(logs) == "table" and kind_wanted(kinds, "log-integrity") then
        for _, r in ipairs(log_integrity_rows(logs as {string}, policy)) do
            events[#events + 1] = r
        end
    end
    if anchors ~= nil and type(anchors) == "table" then
        local anchor_list = anchors as {number}
        if #anchor_list > 0 then
            events = anchor_rows_and_takeovers(events, anchor_list)
        end
    end
    return events
end

-- ------------------------------------------------------- time columns ----
-- Readable times: an anchor is a kill/silence stamp in unix ms (the
-- acting host's date stamp), DIRECTLY comparable to a same-host AOF
-- envelope ns stamp. Every exported row gains t_rel_ms (relative to the
-- latest anchor at or before the row's ts; negative before the first
-- anchor) and t_fmt (HH:MM:SS.mmm of the row's ts, UTC).

local ABSENT = "absent"

-- Exact-enough ms: the whole-second part is well under 2^53, and the
-- sub-ms remainder rides in as its own fraction. All arithmetic on the
-- cdata uint64 stays exact (u64 div/mod); only the final conversion is
-- a double.
local function ns_to_ms(ns: any): number
    local rem = tonumber((ns as integer) % 1000000)
    local whole = tonumber((ns as integer) - (ns as integer) % 1000000) / 1000000
    return whole + rem / 1e6
end

-- HH:MM:SS.mmm (UTC) of a unix-ms stamp, epoch arithmetic only.
local function fmt_ts_ms(ts_ms: any): string
    local m = tonumber(ts_ms)
    if m == nil then
        return ABSENT
    end
    if m < 0 then
        return "-" .. fmt_ts_ms(-m)
    end
    local mi = math.floor(m)
    local frac = mi % 1000
    local tod = math.floor(mi / 1000)
    return string.format(
        "%02d:%02d:%02d.%03d",
        math.floor(tod / 3600) % 24,
        math.floor(tod / 60) % 60,
        tod % 60,
        frac
    )
end

-- The latest anchor at or before the ts; the first anchor before any ts
-- earlier than it (negative t_rel is legitimate and allowed).
local function anchor_of(ts_ms: number, anchors: {number}): number
    local chosen = anchors[1]
    for _, a in ipairs(anchors) do
        if a <= ts_ms then
            chosen = a
        else
            break
        end
    end
    return chosen
end

-- py's round(_, 3): half away from zero at the micro-second grain.
local function round3(v: number): number
    if v >= 0 then
        return math.floor(v * 1000 + 0.5) / 1000
    end
    return -math.floor(-v * 1000 + 0.5) / 1000
end

-- The distribution record: min/mean/p50/p95/max + count, nearest-rank
-- percentile over the sorted values (table.sort's contract is enough —
-- the sort is stable for the statistics read).
local STATS_ORDER: {string} = {
    "min_ms", "mean_ms", "p50_ms", "p95_ms", "max_ms", "count"
}

-- The one summation algorithm both twins share: Neumaier
-- compensated summation over the SORTED values — the python twin's
-- reference behaviour (its _compensated_sum; CPython >= 3.12's sum()
-- already compensates, the explicit loop pins it version-independently).
-- Naive left-to-right accumulation drifted the aof-noise mean ~1e-12 ms
-- on the 28k-gap real-w1b trace; min/p50/p95/max never drifted (they
-- are picks, not sums).
local function compensated_sum(s: {number}): number
    local total = 0.0
    local corr = 0.0
    for _, v in ipairs(s) do
        local t = total + v
        if math.abs(total) >= math.abs(v) then
            corr = corr + ((total - t) + v)
        else
            corr = corr + ((v - t) + total)
        end
        total = t
    end
    return total + corr
end

local function stats(values: {number}): {string: any}
    local s: {number} = {}
    for _, v in ipairs(values) do
        s[#s + 1] = v
    end
    table.sort(s)
    local n = #s
    if n == 0 then
        return {
            min_ms = ABSENT,
            mean_ms = ABSENT,
            p50_ms = ABSENT,
            p95_ms = ABSENT,
            max_ms = ABSENT,
            count = ffi.new("uint64_t", 0),
            _o = STATS_ORDER,
        }
    end
    return {
        min_ms = s[1],
        mean_ms = compensated_sum(s) / n,
        p50_ms = s[math.ceil(0.5 * n)],
        p95_ms = s[math.ceil(0.95 * n)],
        max_ms = s[n],
        count = ffi.new("uint64_t", n),
        _o = STATS_ORDER,
    }
end

-- The row's best ts in unix ms, or nil when the row is an aggregate
-- summary with no single ts.
local function row_ts_ms(row: {string: any}): any
    local k = row.kind
    if k == "locks" or k == "locks-timeline" or k == "reconfig" then
        return ns_to_ms(row.aof_ns)
    elseif k == "timeouts" then
        if row.now_ms ~= nil then
            return tonumber(row.now_ms)
        end
        if row.aof_ns ~= nil then
            return tonumber(ns_to_ms(row.aof_ns))
        end
    end
    return nil
end

-- One row per lock-operation event in trace order. set resolves to
-- acquire or renew against the holder in force; release/break clear it.
timeline_rows = function(dir_path: string): {{string: any}}
    local locks = export_series(dir_path, "locks", nil, nil, nil, STRICT)
    local rows: {{string: any}} = {}
    local tenure: {any: any} = {} -- lock_id -> holder in force
    for _, r in ipairs(locks) do
        local lid = tostring(r.lock_id)
        local holder = r.client_id
        local op: string
        if r.op == "set" then
            op = (tenure[lid] == holder) and "renew" or "acquire"
            tenure[lid] = holder
        elseif r.op == "release" then
            op = "release"
            tenure[lid] = nil
        elseif r.op == "break" then
            op = "break"
            tenure[lid] = nil
        else
            op = "get"
        end
        rows[#rows + 1] = {
            kind = "locks-timeline",
            op = op,
            holder = holder,
            lock_id = r.lock_id,
            slot = r.slot,
            ts_ms = ns_to_ms(r.aof_ns),
            aof_ns = r.aof_ns,
        }
    end
    return rows
end

-- The per-anchor takeover summary: the last sign of the outgoing
-- holder, the server break if seen, and the next holder's acquire.
-- Any fact not in this anchor's window states "absent" (never guessed).
takeover_row = function(
    window_rows: {{string: any}}, anchor: number, anchor_text: string
): {string: any}
    local anchor_out = require_ffi_u64(anchor_text)
    local function exactly(v: any): any
        if v == nil then
            return ABSENT
        end
        return round3(v as number)
    end
    local heres: {{string: any}} = {}
    local brk: {{string: any}} = nil
    brk = {}
    for _, r in ipairs(window_rows) do
        if r.op == "acquire" or r.op == "renew" then
            heres[#heres + 1] = r
        elseif r.op == "break" then
            brk[#brk + 1] = r
        end
    end
    local last: {string: any}
    local nxt: {string: any}
    if #brk > 0 then
        local b = brk[1]
        -- the last holder fact BEFORE the break, then the first
        -- acquire AFTER it
        for _, r in ipairs(heres) do
            if (r.ts_ms as number) < (b.ts_ms as number) + 0.0 then
                last = r
            end
        end
        for _, r in ipairs(heres) do
            if r.op == "acquire" and (r.ts_ms as number) > (b.ts_ms as number) then
                if nxt == nil then
                    nxt = r
                end
            end
        end
    else
        -- No break row: the handover is a holder change (natural TTL
        -- out; server-side break not recorded in this window).
        for j = 2, #heres do
            if heres[j].holder ~= heres[j - 1].holder then
                last = heres[j - 1]
                nxt = heres[j]
                break
            end
        end
        if last == nil and #heres > 0 then
            last = heres[#heres]
        end
    end
    return {
        kind = "takeover",
        anchor = anchor_out,
        last_holder = (last ~= nil) and last.holder or ABSENT,
        last_slot = (last ~= nil) and last.slot or ABSENT,
        last_renew_t_rel = (last ~= nil) and exactly((last.ts_ms as number) - anchor)
            or ABSENT,
        break_seen_t_rel = (#brk > 0) and exactly((brk[1].ts_ms as number) - anchor)
            or ABSENT,
        next_acquire_t_rel = (nxt ~= nil) and exactly((nxt.ts_ms as number) - anchor)
            or ABSENT,
        next_slot = (nxt ~= nil) and nxt.slot or ABSENT,
        next_holder = (nxt ~= nil) and nxt.holder or ABSENT,
        takeover_ms = (nxt ~= nil) and exactly((nxt.ts_ms as number) - anchor)
            or ABSENT,
    }
end

-- The anchored export: time columns on every row, anchor echoes first,
-- then takeover summary lines when the locks-timeline ran.
anchor_rows_and_takeovers = function(
    events: {{string: any}}, anchors_in: {number}
): {{string: any}}
    local anchors: {number} = {}
    for _, a in ipairs(anchors_in) do
        anchors[#anchors + 1] = a
    end
    table.sort(anchors)
    local timed: {{string: any}} = {}
    for _, row in ipairs(events) do
        local ts = row_ts_ms(row)
        if ts == nil then
            row.t_rel_ms = ABSENT
            row.t_fmt = ABSENT
        else
            row.t_rel_ms = round3((ts as number) - anchor_of(ts as number, anchors))
            row.t_fmt = fmt_ts_ms(ts)
        end
        timed[#timed + 1] = row
    end
    local out: {{string: any}} = {}
    for _, a in ipairs(anchors) do
        -- the anchor echoes as the int the reference keeps; the float
        -- rides on for the window arithmetic
        out[#out + 1] = {
            kind = "anchor",
            anchor = require_ffi_u64(tostring(a)),
            ts_ms = a + 0.0,
            t_rel_ms = 0.0,
            t_fmt = fmt_ts_ms(a),
        }
    end
    for _, row in ipairs(timed) do
        out[#out + 1] = row
    end
    local has_tl = false
    for _, row in ipairs(timed) do
        if row.kind == "locks-timeline" then
            has_tl = true
        end
    end
    if has_tl then
        local tl: {{string: any}} = {}
        for _, row in ipairs(timed) do
            if row.kind == "locks-timeline" then
                tl[#tl + 1] = row
            end
        end
        for i, a in ipairs(anchors) do
            local hi = anchors[i + 1]
            local window: {{string: any}} = {}
            for _, r in ipairs(tl) do
                if
                    (r.ts_ms as number) >= a and (hi == nil or (r.ts_ms as number) < hi)
                then
                    window[#window + 1] = r
                end
            end
            out[#out + 1] = takeover_row(window, a, tostring(a))
        end
    end
    return out
end

-- The dir's AOF series, sorted (file order = ns order contract).
local function aof_names(dir_path: string): {string}
    local names: {string} = {}
    local p = io.popen("ls -1 " .. dir_path .. "/*.aof 2>/dev/null")
    for f in p:lines() do
        names[#names + 1] = f
    end
    p:close()
    table.sort(names)
    return names
end

-- The AOF noise picture: the arrival-gap series between consecutive
-- marker-1 records (the envelope ns is stamped pre-queue, so
-- write-behind shows up here, not as latency), and the ns-gap stalls
-- over the floor min(hb_ms, 5p50).
aof_noise_rows = function(dir_path: string, hb_ms: number): {{string: any}}
    local ns_list: {any} = {}
    for _, path in ipairs(aof_names(dir_path)) do
        local it = iter_open(path)
        while true do
            local rc = native.lunet_aof_iter_next(
                it, buffer, RECORD_MAX, len_out, op_out
            )
            if rc <= 0 then
                native.lunet_aof_iter_close(it)
                break
            end
            local frame = ffi.string(buffer, len_out[0] as integer)
            local marker = frame:byte(1)
            if marker == MARKER_WIRE then
                ns_list[#ns_list + 1] = ns_of(frame)
            end
        end
    end
    local row: {string: any} = {kind = "aof-noise", dir = dir_path}
    local gaps_ms: {number} = {}
    for i = 2, #ns_list do
        -- signed ns delta: the u64 envelope stamps can DECREASE across
        -- the rolled files (no b>a filter here, mirroring the twin),
        -- so compute the magnitude on cdata and carry the sign
        local a, b = ns_list[i - 1], ns_list[i]
        local d: any
        local sign = 1.0
        if (b as integer) >= (a as integer) then
            d = (b as integer) - (a as integer)
        else
            d = (a as integer) - (b as integer)
            sign = -1.0
        end
        gaps_ms[#gaps_ms + 1] = tonumber(d) / 1e6 * sign
    end
    if #gaps_ms > 0 then
        local st = stats(gaps_ms)
        row.gaps = st
        local thr = math.min(hb_ms, 5 * (st.p50_ms as number))
        local stalls: {{string: any}} = {}
        for i, g in ipairs(gaps_ms) do
            if g > thr then
                stalls[#stalls + 1] = {
                    a_ns = ns_list[i],
                    b_ns = ns_list[i + 1],
                    gap_ms = g,
                    _o = {"a_ns", "b_ns", "gap_ms"},
                }
            end
        end
        row.stalls = stalls
    end
    return {row}
end

-- ------------------------------------------------------ JSON log series --
-- The observability contract's log lines (one JSON object per line):
-- the leader logs `event="heartbeat-commit"` per heartbeat Commit it
-- sends (its own clock in `ts`, the slot it put on the wire in `slot`),
-- a standby logs `event="commit-in"` per Commit it accepts from its
-- leader (its own clock in `ts`, the sender in `from`, the Commit's
-- (era, view, slot) it keys on). The two log-derived kinds read that
-- series; a line that is not one JSON object, or misses a member it
-- needs, is skipped — never guessed.
--
-- Reading is STRICT by default: a non-object line, or a line missing a
-- member a kind needs, is a hard failure (file, line number, reason).
-- --allow-skips restores the skip with a counted warning;
-- `log-integrity` is the first-class readability scan (per-event
-- counts, the parse-failure count).

local LOG_EVENTS: {string: boolean} = {
    ["heartbeat-commit"] = true,
    ["commit-in"] = true,
}

-- The --logs surface: a file contributes itself, a directory its
-- sorted *.log entries (the python twin's iterdir/sorted rule).
local function log_files(paths: {string}): {string}
    local out: {string} = {}
    for _, p in ipairs(paths) do
        if is_dir(p) then
            local ph = io.popen("ls -1 " .. p .. "/*.log 2>/dev/null")
            for f in ph:lines() do
                out[#out + 1] = f
            end
            ph:close()
        else
            out[#out + 1] = p
        end
    end
    return out
end

-- Every line of every log file, in file order (the producer emits one
-- JSON object per line; the builders gate on the members they need).
-- Strict by default: a line that is not exactly one JSON object is a
-- hard failure (file, line number, offending text truncated); under
-- the leniency policy it is a counted warning and the scan moves on.
-- The provenance (path, lineno, line) rides the returned record so the
-- member gates can name the line exactly.
local record LogLine
    path: string
    lineno: number
    line: string
end

local function log_is_object(line: string): boolean
    -- One compact check in the twins' shared dialect: the line's own
    -- scanner reads `{ ... }` with balanced quotes; a leading `{` with
    -- a trailing `}` and a member scan is the object test.
    return line:sub(1, 1) == "{" and line:sub(-1) == "}"
end

local function log_all_lines(paths: {string}, policy: SkipPolicy): {LogLine}
    local out: {LogLine} = {}
    for _, path in ipairs(log_files(paths)) do
        local fh = io.open(path, "r")
        if fh ~= nil then
            local data = fh:read("*a") as string
            fh:close()
            -- The python twin's read_text().splitlines(): a trailing
            -- newline does not add a phantom empty line; an interior
            -- blank line does. The old loop's (data .. "\n") created
            -- one phantom per file (an empty chunk before the added
            -- \n) — a line that is not one JSON object, warned and
            -- counted twice per file. The added \n only when absent.
            if data:sub(-1) ~= "\n" then
                data = data .. "\n"
            end
            local lineno = 0
            for line in data:gmatch("(.-)\n") do
                lineno = lineno + 1
                if log_is_object(line) then
                    out[#out + 1] = {path = path, lineno = lineno, line = line}
                else
                    policy_skip(policy, path, lineno, line, "not one JSON object")
                end
            end
        end
    end
    return out
end

-- One line's member as a non-null value, or nil: a null saturates the
-- same way an absent member does (the python twin's None gate). The
-- member gate a kind states as data: the value, or the named failure
-- (strict) / counted warning (leniency).
local function log_num(line: string, key: string): any
    local v = json_num(line, key)
    if v == JSON_NULL then
        return nil
    end
    return v
end

local function require_num(l: LogLine, policy: SkipPolicy, key: string): any
    local v = log_num(l.line, key)
    if v == nil then
        policy_skip(policy, l.path, l.lineno, l.line, "missing member '" .. key .. "'")
    end
    return v
end

-- The exact difference of two ts stamps: an integral stamp parses as
-- cdata (exact) and the difference of two integrals stays an exact
-- int64 (the python twin's int); a fractional stamp rides as a double
-- on both sides (the python twin's float).
local function ts_diff(a: any, b: any): any
    if type(a) == "number" or type(b) == "number" then
        return tonumber(a) - tonumber(b)
    end
    return (ffi.new("int64_t", tonumber(a)) as integer) - (
        ffi.new("int64_t", tonumber(b)) as integer
    )
end

-- leader_ms: the leader's own heartbeat-commit `ts` vs the standby's
-- commit-in `ts` for the SAME Commit exchange, joined on the
-- (era, view, slot) both lines carry — the leader's send clock and the
-- standby's record clock, measured, not inferred.
leader_lag_rows = function(logs: {string}, policy: SkipPolicy): {{string: any}}
    policy = policy or STRICT
    local heartbeat: {string: {any}} = {}
    local arrivals: {{string: any}} = {}
    for _, l in ipairs(log_all_lines(logs, policy)) do
        local event = json_str(l.line, "event")
        if LOG_EVENTS[event] == true then
            local ts = require_num(l, policy, "ts")
            local era = require_num(l, policy, "era")
            local view = require_num(l, policy, "view")
            local slot = require_num(l, policy, "slot")
            local node = require_num(l, policy, "node")
            if
                ts ~= nil and era ~= nil and view ~= nil and slot ~= nil and node ~= nil
            then
                local key = tostring(era)
                    .. "|"
                    .. tostring(view)
                    .. "|"
                    .. tostring(slot)
                if event == "heartbeat-commit" then
                    heartbeat[key] = {node, ts}
                else
                    local from = require_num(l, policy, "from")
                    if from ~= nil then
                        arrivals[#arrivals + 1] = {
                            leader = from,
                            node = node,
                            era = era,
                            view = view,
                            slot = slot,
                            key = key,
                            ts = ts,
                        }
                    end
                end
            end
        end
    end
    local rows: {{string: any}} = {}
    for _, arr in ipairs(arrivals) do
        local sent = heartbeat[arr.key as string]
        if sent ~= nil and sent[1] == arr.leader then
            rows[#rows + 1] = {
                kind = "leader-lag",
                leader = arr.leader,
                node = arr.node,
                era = arr.era,
                view = arr.view,
                slot = arr.slot,
                leader_ms = ts_diff(arr.ts, sent[2]),
            }
        end
    end
    table.sort(
        rows,
        function(x: {string: any}, y: {string: any}): boolean
            local xa = {
                tonumber(x.leader),
                tonumber(x.node),
                tonumber(x.era),
                tonumber(x.view),
                tonumber(x.slot),
            }
            local ya = {
                tonumber(y.leader),
                tonumber(y.node),
                tonumber(y.era),
                tonumber(y.view),
                tonumber(y.slot),
            }
            for i = 1, 5 do
                if xa[i] ~= ya[i] then
                    return (xa[i] as number) < (ya[i] as number)
                end
            end
            return false
        end
    )
    return rows
end

-- The cadence between successive heartbeat-commit / commit-in lines
-- per node: one stats row per (event, node) with two or more lines —
-- the leader's send cadence and the standby's arrival cadence, one
-- row each (two different clocks, never mixed).
hb_spacing_rows = function(logs: {string}, policy: SkipPolicy): {{string: any}}
    policy = policy or STRICT
    local ts_by: {string: {any}} = {}
    local meta_by: {string: {string: any}} = {}
    for _, l in ipairs(log_all_lines(logs, policy)) do
        local event = json_str(l.line, "event")
        if LOG_EVENTS[event] == true then
            local ts = require_num(l, policy, "ts")
            local node = require_num(l, policy, "node")
            if ts ~= nil and node ~= nil then
                local key = event .. "|" .. tostring(node)
                local list: {any} = ts_by[key]
                if list == nil then
                    list = {} as {any}
                    ts_by[key] = list
                    -- the original member values ride the key: the
                    -- row's node keeps its int typing (a re-parse of
                    -- the key string would widen it to a float)
                    meta_by[key] = {event = event, node = node}
                end
                list[#list + 1] = ts
            end
        end
    end
    local keys: {string} = {}
    for k, _ in pairs(ts_by) do
        keys[#keys + 1] = k
    end
    table.sort(
        keys,
        function(x: string, y: string): boolean
            local xe = (x:match("^([^|]+)") as string)
            local xn = (x:match("|(.+)$") as string)
            local ye = (y:match("^([^|]+)") as string)
            local yn = (y:match("|(.+)$") as string)
            if xe ~= ye then
                return xe < ye
            end
            return tonumber(xn) < tonumber(yn)
        end
    )
    local rows: {{string: any}} = {}
    for _, k in ipairs(keys) do
        local list = ts_by[k]
        if #list >= 2 then
            local meta = meta_by[k]
            table.sort(
                list,
                function(a: any, b: any): boolean return tonumber(a) < tonumber(b) end
            )
            local gaps: {number} = {}
            for i = 2, #list do
                gaps[#gaps + 1] = tonumber(list[i]) - tonumber(list[i - 1])
            end
            local st = stats(gaps)
            rows[#rows + 1] = {
                kind = "hb-spacing",
                node = meta.node,
                event = meta.event,
                min_ms = st.min_ms,
                mean_ms = st.mean_ms,
                p50_ms = st.p50_ms,
                p95_ms = st.p95_ms,
                max_ms = st.max_ms,
                count = st.count,
            }
        end
    end
    return rows
end

-- The first-class readability scan: every line of the --logs surface
-- one row per file — the total line count, the per-event member
-- counts, and the parse-failure count. The scan itself rides the
-- strict/lenient policy: in strict mode a bad line stops the whole
-- scan; under leniency the row's `skipped` carries the count. A JSON
-- object with no usable `event` member IS a parse failure of the
-- kind's contract (the emitters always name the event) — counted,
-- never guessed into another bucket. Every file in the surface gets
-- its row even when every line of it was skipped — the row is the
-- file's record, not the parsed lines'.
log_integrity_rows = function(logs: {string}, policy: SkipPolicy): {{string: any}}
    policy = policy or STRICT
    local files: {string} = log_files(logs)
    local by_file: {string: {string: any}} = {}
    for _, path in ipairs(files) do
        local fresh: {string: any} = {
            lines = 0,
            events = {} as {string: number},
            _order = {} as {string},
            parse_failures = 0,
        }
        by_file[path] = fresh
    end
    for _, l in ipairs(log_all_lines(logs, policy)) do
        local entry = by_file[l.path]
        if entry == nil then
            entry = {
                lines = 0,
                events = {} as {string: number},
                _order = {} as {string},
                parse_failures = 0,
            }
            by_file[l.path] = entry
        end
        local lines_n = entry.lines as number
        entry.lines = lines_n + 1
        local event = json_str(l.line, "event")
        if event ~= nil and event ~= "" then
            local events_map = entry.events as {string: number}
            if events_map[event] == nil then
                local order = entry._order as {string}
                order[#order + 1] = event
            end
            events_map[event] = (events_map[event] or 0) + 1
        else
            local pf = entry.parse_failures as number
            entry.parse_failures = pf + 1
        end
    end
    local rows: {{string: any}} = {}
    table.sort(files)
    for _, path in ipairs(files) do
        local entry = by_file[path]
        -- The nested events map serialises through the _o contract
        -- (the _stats machinery's shape): the key order is the
        -- FIRST-APPEARANCE order (the python twin's json.dumps
        -- insertion order — the parity contract), the values the
        -- counts, carried in the events record itself.
        local order = entry._order as {string}
        local events_out: {string: any} = {}
        events_out["_o"] = order
        local counts = entry.events as {string: number}
        for _, k in ipairs(order) do
            events_out[k] = require_ffi_u64(tostring(counts[k]))
        end
        rows[#rows + 1] = {
            kind = "log-integrity",
            file = path,
            lines = require_ffi_u64(tostring(entry.lines as number)),
            events = events_out,
            parse_failures = require_ffi_u64(tostring(entry.parse_failures as number)),
            skipped = require_ffi_u64(tostring(policy.count)),
        }
    end
    return rows
end

local function export_to(
    out_path: string,
    series_dir: string,
    kinds: string,
    anchors: any,
    hb_ms: any,
    logs: any,
    policy: SkipPolicy
): number
    local events = export_series(series_dir, kinds, anchors, hb_ms, logs, policy)
    local handle = io.open(out_path, "w")
    if handle == nil then
        error("cannot write " .. out_path)
    end
    for _, e in ipairs(events) do
        handle:write(ev_json(e) .. "\n")
    end
    handle:close()
    return #events
end

local function main(argv: {string}): number
    -- Usage parity with the python twin: --lib is accepted (the cdylib
    -- is loaded at require time), --json, --allow-skips (the log
    -- reading's opt-in leniency: skip with a counted warning instead of
    -- failing hard), --kind KIND (repeatable AND space-joined, union
    -- semantics — one contract with the python twin), repeatable
    -- --anchor EPOCHMS, repeatable --logs PATH (the JSON log series the
    -- hb-spacing and leader-lag kinds read), --hb-ms N, FILE_OR_DIR
    -- [OUT.jsonl].
    local allow_skips = false
    local anchors: {number} = {}
    local logs: {string} = {}
    local hb_ms = 5.0
    local paths: {string} = {}
    local kind_parts: {string} = {}
    local i = 2
    while i <= #argv do
        local a = argv[i]
        if a == "--lib" then
            i = i + 2
        elseif a == "--json" then
            i = i + 1
        elseif a == "--allow-skips" then
            allow_skips = true
            i = i + 1
        elseif a == "--kind" then
            for token in argv[i + 1]:gmatch("%S+") do
                if token == "all" then
                    kind_parts[#kind_parts + 1] = "locks"
                    kind_parts[#kind_parts + 1] = "reconfig"
                    kind_parts[#kind_parts + 1] = "timeouts"
                elseif token == "both" then
                    kind_parts[#kind_parts + 1] = "locks"
                    kind_parts[#kind_parts + 1] = "reconfig"
                else
                    kind_parts[#kind_parts + 1] = token
                end
            end
            i = i + 2
        elseif a == "--anchor" then
            anchors[#anchors + 1] = tonumber(argv[i + 1])
            i = i + 2
        elseif a == "--logs" then
            logs[#logs + 1] = argv[i + 1]
            i = i + 2
        elseif a == "--hb-ms" then
            hb_ms = tonumber(argv[i + 1])
            i = i + 2
        else
            paths[#paths + 1] = a
            i = i + 1
        end
    end
    local export_kinds = #kind_parts > 0 and table.concat(kind_parts, " ") or "all"
    if #paths < 1 then
        print(
            "usage: aof-trace-tool.tl [--lib PATH] [--json] "
                .. "[--allow-skips] [--kind KIND ...] [--anchor EPOCHMS ...] "
                .. "[--logs PATH ...] [--hb-ms N] FILE_OR_DIR [OUT.jsonl]"
        )
        return 2
    end
    local export_out: (string | nil) = nil
    if #paths > 1 then
        local second = paths[2]
        local second_exists = is_dir(second)
        if not second_exists then
            local fh = io.open(second, "r")
            if fh ~= nil then
                second_exists = true
                fh:close()
            end
        end
        if not second_exists then
            export_out = second
            paths = {paths[1]}
        end
    end
    if export_out ~= nil then
        table.sort(anchors)
        for _, a in ipairs(anchors) do
            print("anchor " .. fmt_ts_ms(a))
        end
        local policy = policy_new(allow_skips)
        local ok, n_or_err = pcall(
            export_to,
            export_out,
            paths[1],
            export_kinds,
            #anchors > 0 and anchors or nil,
            hb_ms,
            #logs > 0 and logs or nil,
            policy
        )
        if not ok then
            -- The strict reader's failure IS the tool's answer: the
            -- named line, on stderr, exit non-zero — never a traceback.
            io.stderr:write("aof-trace-tool: " .. tostring(n_or_err) .. "\n")
            return 1
        end
        print(
            ("exported %d events to %s"):format(
                math.floor(n_or_err as number), export_out
            )
        )
        print(("skipped lines: %d"):format(math.floor(policy.count)))
        if policy.count > 0 and not allow_skips then
            return 1
        end
        return 0
    end
    for _, p in ipairs(paths) do
        if is_dir(p) then
            print(summarize_series_json(p))
        else
            print(summarize_one_json(p))
        end
    end
    return 0
end

return {
    iterate = nil,
    ns_of = ns_of,
    parse_wire = parse_wire,
    lock_fields = lock_fields,
    summarize = summarize_one,
    summarize_series = summarize_series,
    summarize_series_json = summarize_series_json,
    export_series = export_series,
    export_to = export_to,
    fixture_dir = fixture_dir,
    open_writer = open_writer,
    append = append,
    close_writer = close_writer,
    is_dir = is_dir,
    policy_new = policy_new,
    main = main,
}
