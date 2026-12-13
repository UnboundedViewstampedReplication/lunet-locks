-- Integration test: the max-width (128-bit) identity round-trip across the
-- full native stack — Lua -> Rust uvr-core -> the Zig C ABI -> a temp file
-- on disk. The harness drives the uvr C ABI (the format/open/stop/crash
-- lifecycle) with satanic max-width values and compares every identity as a
-- hex string, never as an integer: 128-bit values do not survive Lua 5.1
-- numbers, so the words cross as cdata uint64 pairs and the hex is built
-- byte-exact from the cdata.
--
-- The suspected defect under test: the superblock header's incarnation slot
-- is one u64 while the Rust NodeId and the on-disk marker identity are
-- 128-bit. A full-width incarnation handed down the stack is truncated into
-- that u64 slot, so the read-back can never match the 128-bit hex. This
-- test is expected to FAIL on the incarnation round-trip until the slot is
-- widened; the red is the deliverable.
--
-- The ABI is declared with the incarnation as a lo/hi word pair: against
-- the current u64 slot the high word lands in a register the callee never
-- reads (dropped at the ABI — exactly the truncation under test), and
-- against a widened 128-bit slot the same declaration is the correct
-- SysV calling sequence, so the test goes green when the slot is fixed.

local ffi = require("ffi")
local tested = require("tested")

ffi.cdef(
    [[
    int32_t uvr_data_file_size(void);
    int32_t uvr_format(const char* dir_path, const char* file_name,
        uint64_t cluster_lo, uint64_t cluster_hi,
        uint64_t incarnation_lo, uint64_t incarnation_hi);
    int32_t uvr_open(const char* dir_path, const char* file_name,
        uint64_t cluster_lo, uint64_t cluster_hi);
    int32_t uvr_begin_stop(void);
    int32_t uvr_finish_stop(void);
    uint64_t uvr_sequence(void);
    int32_t uvr_incarnation(uint64_t* incarnation_lo,
        uint64_t* incarnation_hi);
    int32_t uvr_marker(void);
    uint32_t uvr_member_count(void);
    int32_t uvr_member(uint32_t index, uint64_t* identity_lo,
        uint64_t* identity_hi, uint16_t* weight, int32_t* learner);
    int32_t uvr_op(int32_t op, uint64_t identity_lo, uint64_t identity_hi,
        uint16_t weight, int32_t learner);
    void uvr_close(void);
]]
)

-- Marker tags per the C ABI: 0 stopping, 1 stopped, 2 restarting,
-- 3 joining.
local MARKER_STOPPING = 0
local MARKER_STOPPED = 1
local MARKER_RESTARTING = 2
local MARKER_JOINING = 3

local record Native
    uvr_data_file_size: function(): any
    uvr_format: function(string, string, any, any, any, any): number
    uvr_open: function(string, string, any, any): number
    uvr_begin_stop: function(): number
    uvr_finish_stop: function(): number
    uvr_sequence: function(): any
    uvr_incarnation: function({any}, {any}): number
    uvr_marker: function(): number
    uvr_member_count: function(): number
    uvr_member: function(number, {any}, {any}, {any}, {any}): number
    uvr_op: function(number, any, any, any, number): number
    uvr_close: function()
end

local record DebugInfo
    source: string
end

local function repo_root(): string
    local source = (debug.getinfo(1, "S") as DebugInfo).source
    -- This file lives at tests/integration/, two levels below the root.
    local dir = source:match("^@(.+)/[^/]+$") or "."
    return dir .. "/../.."
end

-- Resolve the uvr C ABI cdylib the way the native loader resolves the
-- lock library: an operator override first, then the checkout's build and
-- cargo target layouts, then any cargo deps artifact. A candidate only
-- counts if it actually exports the capi symbols.
local function capi_candidates(): {string}
    local root = repo_root()
    local suffix = ffi.os == "OSX" and "dylib" or "so"
    local candidates: {string} = {}
    local override = os.getenv("UVR_LIB")
    if override ~= nil and override ~= "" then
        table.insert(candidates, override)
    end
    table.insert(candidates, root .. "/build/libuvr." .. suffix)
    table.insert(
        candidates, root .. "/ext/advisory_lock/target/release/libuvr." .. suffix
    )
    table.insert(
        candidates, root .. "/ext/advisory_lock/target/debug/libuvr." .. suffix
    )
    local listing = io.popen(
        "ls "
            .. root
            .. "/ext/*/target/release/deps/libuvr-*."
            .. suffix
            .. " 2>/dev/null"
    )
    if listing ~= nil then
        for line in listing:lines() do
            table.insert(candidates, line)
        end
        listing:close()
    end
    return candidates
end

local function exports_capi(library: any): boolean
    local probe = library as {string: any}
    -- Indexing a loaded library with a missing symbol raises a dlsym
    -- error, so each probe is pcall-guarded.
    local names = {
        "uvr_format",
        "uvr_open",
        "uvr_begin_stop",
        "uvr_finish_stop",
        "uvr_incarnation",
        "uvr_marker",
        "uvr_sequence",
        "uvr_close",
    }
    for _, name in ipairs(names) do
        local ok = pcall(function(): any return probe[name] end)
        if not ok then
            return false
        end
    end
    return true
end

local function load_capi(): Native
    local tried: {string} = {}
    for _, path in ipairs(capi_candidates()) do
        table.insert(tried, path)
        local ok, library = pcall(ffi.load, path)
        if ok and exports_capi(library) then
            return library as Native
        end
    end
    return error(
        "superblock round-trip: no loadable artifact exports the uvr C ABI "
            .. "(the native stack does not build in this tree); tried: "
            .. table.concat(tried, ", ")
    ) as Native
end

local native = load_capi()

-- Word constructors and hex: every 128-bit value is a (lo, hi) u64 cdata
-- pair; the hex string is built byte-exact from the cdata so the comparison
-- never passes through a Lua number.
local function u64(hex_text: string): any
    -- LuaJIT's uint64_t constructor rejects hex strings ("cannot convert
    -- 'string' to 'uint64_t'"), so the word is assembled byte-exact from
    -- the hex text itself: two hex digits per byte, digit order
    -- big-endian, in-memory order little-endian on the u64 cell.
    local digits = (hex_text:gsub("^0x", "")) as string
    assert(#digits == 16, "u64: want a 0x-prefixed 16-digit hex word")
    local cell = ffi.new("uint64_t[1]") as {any}
    local bytes = ffi.cast("uint8_t*", cell) as {integer}
    for i = 0, 7 do
        local value = tonumber(digits:sub(16 - i * 2, 17 - i * 2), 16)
        bytes[i] = value as integer
    end
    return cell[0]
end

local ALL_ONES = u64("0xFFFFFFFFFFFFFFFF")

local function u64_hex(word: any): string
    local cell = ffi.new("uint64_t[1]") as {any}
    cell[0] = word
    local bytes = ffi.cast("const uint8_t*", cell) as {integer}
    local parts: {string} = {}
    for i = 0, 7 do
        table.insert(parts, string.format("%02x", bytes[i]))
    end
    return table.concat(parts)
end

local function hex128(lo: any, hi: any): string
    return u64_hex(hi) .. u64_hex(lo)
end

local function complement(word: any): any
    -- The `as number` casts are runtime-neutral (tl gen erases them), so
    -- the u64 subtraction stays exact cdata arithmetic past 2^53.
    return ((ALL_ONES as number) - (word as number)) as any
end

-- The max-width test data: cluster all ones, system id 0xDEADBEEF x4,
-- incarnation full 128-bit all ones, plus a random-UUID variant.
local CLUSTER_LO = ALL_ONES
local CLUSTER_HI = ALL_ONES
local SYSTEM_LO = u64("0xDEADBEEFDEADBEEF")
local SYSTEM_HI = u64("0xDEADBEEFDEADBEEF")
local INCARNATION_LO = ALL_ONES
local INCARNATION_HI = ALL_ONES

local function random_uuid_words(): (any, any)
    math.randomseed(20261213)
    local bytes = ffi.new("uint8_t[16]") as {integer}
    for i = 0, 15 do
        bytes[i] = math.random(0, 255)
    end
    local words = ffi.cast("uint64_t*", bytes) as {any}
    return words[0], words[1]
end

local function shell_ok(cmd: string): boolean
    local res: any = os.execute(cmd)
    if type(res) == "boolean" then
        return res as boolean
    end
    return (res as number) == 0
end

local function scratch_dir(tag: string): string
    local dir = ".tmp/superblock-roundtrip/"
        .. tag
        .. "-"
        .. tostring(os.time())
        .. "-"
        .. tostring(math.random(1000000))
    shell_ok("mkdir -p " .. dir)
    return dir
end

-- Read the working identity back as a (lo, hi) pair: the fixed ABI's
-- incarnation getter writes both words out through pointers, so the full
-- 128-bit value crosses the boundary byte-exact.
local function read_incarnation_hex(): string
    local lo = ffi.new("uint64_t[1]") as {any}
    local hi = ffi.new("uint64_t[1]") as {any}
    local rc = native.uvr_incarnation(lo, hi)
    assert(rc == 0, "uvr_incarnation failed with rc " .. tostring(rc))
    return hex128(lo[0], hi[0])
end

local function read_member_hex(index: number): (string, number)
    local lo = ffi.new("uint64_t[1]") as {any}
    local hi = ffi.new("uint64_t[1]") as {any}
    local weight = ffi.new("uint16_t[1]") as {any}
    local learner = ffi.new("int32_t[1]") as {any}
    local rc = native.uvr_member(index, lo, hi, weight, learner)
    return hex128(lo[0], hi[0]), rc
end

-- Phase A: format a fresh temp file with the max-width values, open it,
-- and assert the returned cluster/system/incarnation match bit-exact.
tested.test(
    "phase A: format and open round-trip the max-width identities",
    function()
        local dir = scratch_dir("phase-a")
        local fmt = native.uvr_format(
            dir, "max.tbio", CLUSTER_LO, CLUSTER_HI, INCARNATION_LO, INCARNATION_HI
        )
        tested.assert(
            {
                given = "a fresh temp file formatted with cluster/system/incarnation at 128-bit max width",
                should = "format rc 0",
                expected = "0",
                actual = tostring(fmt),
            }
        )
        local opened = native.uvr_open(dir, "max.tbio", CLUSTER_LO, CLUSTER_HI)
        tested.assert(
            {
                given = "the freshly formatted file opened under the same 128-bit cluster",
                should = "open rc 0 (the cluster gate accepts)",
                expected = "0",
                actual = tostring(opened),
            }
        )
        -- The member/system identity round-trip through the membership WAL.
        local op = native.uvr_op(0, SYSTEM_LO, SYSTEM_HI, 1, 0)
        local member_hex, member_rc = read_member_hex(0)
        tested.assert(
            {
                given = "member identity 0xDEADBEEF x4 added with one voting weight",
                should = "op rc 0 and the member read back bit-exact",
                expected = "0:" .. hex128(SYSTEM_LO, SYSTEM_HI) .. ":0",
                actual = tostring(op)
                    .. ":"
                    .. member_hex
                    .. ":"
                    .. tostring(member_rc),
            }
        )
        -- THE EXPECTED RED: the 128-bit incarnation read back through the
        -- u64 slot.
        tested.assert(
            {
                given = "incarnation 0xFFFF...FF (full 128-bit) written at format",
                should = "the open's returned incarnation matches the 128-bit hex bit-exact",
                expected = hex128(INCARNATION_LO, INCARNATION_HI),
                actual = read_incarnation_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase A variant: a random-UUID incarnation takes the same round-trip.
tested.test(
    "phase A variant: a random-UUID incarnation round-trips bit-exact",
    function()
        local uuid_lo, uuid_hi = random_uuid_words()
        local dir = scratch_dir("phase-a-uuid")
        local fmt = native.uvr_format(
            dir, "uuid.tbio", CLUSTER_LO, CLUSTER_HI, uuid_lo, uuid_hi
        )
        local opened = native.uvr_open(dir, "uuid.tbio", CLUSTER_LO, CLUSTER_HI)
        tested.assert(
            {
                given = "a fresh temp file formatted with a random 128-bit UUID incarnation",
                should = "format and open rc 0, then the incarnation matches bit-exact",
                expected = "0:0:" .. hex128(uuid_lo, uuid_hi),
                actual = tostring(fmt)
                    .. ":"
                    .. tostring(opened)
                    .. ":"
                    .. read_incarnation_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase B: begin_stop/finish_stop — the identities are unchanged and the
-- marker advances through stopping -> stopped with the sequence moving.
tested.test(
    "phase B: begin_stop/finish_stop keep the identity and advance the marker",
    function()
        local dir = scratch_dir("phase-b")
        native.uvr_format(
            dir, "stop.tbio", CLUSTER_LO, CLUSTER_HI, INCARNATION_LO, INCARNATION_HI
        )
        native.uvr_open(dir, "stop.tbio", CLUSTER_LO, CLUSTER_HI)
        local seq_before = native.uvr_sequence()
        local inc_before = read_incarnation_hex()
        local began = native.uvr_begin_stop()
        local marker_stopping = native.uvr_marker()
        local finished = native.uvr_finish_stop()
        local marker_stopped = native.uvr_marker()
        local seq_after = native.uvr_sequence()
        tested.assert(
            {
                given = "a formatted and opened store driven through begin_stop then finish_stop",
                should = "both halves rc 0, marker stopping then stopped, sequence advanced, incarnation unchanged",
                expected = "0:0:"
                    .. tostring(MARKER_STOPPING)
                    .. ":"
                    .. tostring(MARKER_STOPPED),
                actual = tostring(began)
                    .. ":"
                    .. tostring(finished)
                    .. ":"
                    .. tostring(marker_stopping)
                    .. ":"
                    .. tostring(marker_stopped),
            }
        )
        tested.assert(
            {
                given = "the stop round's sequence and identity",
                should = "the sequence strictly advanced (true) and the incarnation hex is unchanged",
                expected = "true:" .. inc_before,
                actual = (tostring((seq_after as number) > (seq_before as number)))
                    .. ":"
                    .. read_incarnation_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase C: drop the handle without finish_stop (the simulated crash),
-- reopen under the same cluster, and assert the classification. The clean
-- stop's reopen is the control: same identity, marker restarting.
tested.test(
    "phase C: crash-reopen classifies joining; clean-stop reopen keeps the old identity",
    function()
        local clean_dir = scratch_dir("phase-c-clean")
        native.uvr_format(
            clean_dir,
            "clean.tbio",
            CLUSTER_LO,
            CLUSTER_HI,
            INCARNATION_LO,
            INCARNATION_HI
        )
        native.uvr_open(clean_dir, "clean.tbio", CLUSTER_LO, CLUSTER_HI)
        local inc_before = read_incarnation_hex()
        native.uvr_begin_stop()
        native.uvr_finish_stop()
        native.uvr_close()
        local clean_rc = native.uvr_open(
            clean_dir, "clean.tbio", CLUSTER_LO, CLUSTER_HI
        )
        tested.assert(
            {
                given = "a clean-stopped store reopened under the same cluster",
                should = "open rc 0, marker restarting, incarnation identical to the pre-stop read",
                expected = "0:" .. tostring(MARKER_RESTARTING) .. ":" .. inc_before,
                actual = tostring(clean_rc)
                    .. ":"
                    .. tostring(native.uvr_marker())
                    .. ":"
                    .. read_incarnation_hex(),
            }
        )
        native.uvr_close()

        local crash_dir = scratch_dir("phase-c-crash")
        native.uvr_format(
            crash_dir,
            "crash.tbio",
            CLUSTER_LO,
            CLUSTER_HI,
            INCARNATION_LO,
            INCARNATION_HI
        )
        native.uvr_open(crash_dir, "crash.tbio", CLUSTER_LO, CLUSTER_HI)
        native.uvr_begin_stop()
        -- The crash: the handle is dropped with the copies mid-stop.
        native.uvr_close()
        local crash_rc = native.uvr_open(
            crash_dir, "crash.tbio", CLUSTER_LO, CLUSTER_HI
        )
        tested.assert(
            {
                given = "a store whose handle was dropped after begin_stop without finish_stop, reopened under the same cluster",
                should = "open rc 0 and the classification is joining (the identity was bumped)",
                expected = "0:" .. tostring(MARKER_JOINING),
                actual = tostring(crash_rc) .. ":" .. tostring(native.uvr_marker()),
            }
        )
        native.uvr_close()
    end
)

-- Phase D: ones-complement the ids, write them back to a fresh file, read
-- them back, and assert bit-exact with valid checksums (a corrupt copy
-- would refuse the open).
tested.test(
    "phase D: ones-complemented ids round-trip bit-exact with valid checksums",
    function()
        local uuid_lo, uuid_hi = random_uuid_words()
        local comp_cluster_lo = complement(CLUSTER_LO)
        local comp_cluster_hi = complement(CLUSTER_HI)
        local comp_inc_lo = complement(uuid_lo)
        local comp_inc_hi = complement(uuid_hi)
        local comp_system_lo = complement(SYSTEM_LO)
        local comp_system_hi = complement(SYSTEM_HI)
        local dir = scratch_dir("phase-d")
        local fmt = native.uvr_format(
            dir,
            "complement.tbio",
            comp_cluster_lo,
            comp_cluster_hi,
            comp_inc_lo,
            comp_inc_hi
        )
        local opened = native.uvr_open(
            dir, "complement.tbio", comp_cluster_lo, comp_cluster_hi
        )
        local op = native.uvr_op(0, comp_system_lo, comp_system_hi, 1, 0)
        local member_hex, member_rc = read_member_hex(0)
        tested.assert(
            {
                given = "the ones-complemented cluster, incarnation and system id written back to a fresh file",
                should = "format/open/op rc 0 (checksums valid) and every id reads back bit-exact",
                expected = "0:0:0:"
                    .. hex128(comp_inc_lo, comp_inc_hi)
                    .. ":"
                    .. hex128(comp_system_lo, comp_system_hi)
                    .. ":0",
                actual = tostring(fmt)
                    .. ":"
                    .. tostring(opened)
                    .. ":"
                    .. tostring(op)
                    .. ":"
                    .. read_incarnation_hex()
                    .. ":"
                    .. member_hex
                    .. ":"
                    .. tostring(member_rc),
            }
        )
        native.uvr_close()
    end
)

return tested
