-- Integration test: the max-width (128-bit) identity round-trip across the
-- full native stack — Lua -> the Zig C ABI -> a temp file on disk. The
-- harness drives the uvr C ABI (the format/open/stop/crash lifecycle)
-- with satanic max-width values and compares every identity as a hex
-- string, never as an integer: 128-bit values do not survive Lua 5.1
-- numbers, so the words cross inside the ABI's extern-struct entities and
-- the hex is built byte-exact from the cdata.
--
-- The ABI carries the two struct entities `HostCoordinates { cluster
-- u128, system u128 }` and `Identity { value u128 }` by pointer — there
-- is no lo/hi parameter pair anywhere in the boundary. LuaJIT's cdef has
-- no u128, so each entity is declared as the byte-identical little-endian
-- u64 word quad and bound as an ffi metatype: the words live only inside
-- the struct bindings (constructed from hex strings, read back as hex
-- strings), never as Lua integers.
--
-- The defect this file keeps red: the superblock's identity seats are u128
-- at full width (the incarnation and the host coordinates), so any
-- re-truncation (a u64 slot), any lo/hi word exchange, or any
-- sign-extension of an MSB-set high word fails the byte-exact hex
-- compare below.
--
-- The crash path MINTS a fresh random UUIDv7 identity — never a "+1"
-- bump, never anything derived from the dead identity. The crash fixture
-- asserts the mint directly: the new identity differs from the dead one,
-- differs from the dead one plus one, and is UUIDv7-shaped. The former
-- max-minus-one workaround (dodging an overflow at the all-ones maximum)
-- is gone with the bump.
--
-- The default suite walk runs this file everywhere; a tree without a
-- loadable uvr C ABI artifact (no sibling uvr-core checkout, no built
-- dylib) skips the phases instead of failing the suite. The named lane
-- (make uvr-roundtrip, and its CI job) builds the dylib first, so a
-- sibling-present tree runs the phases for real.

local ffi = require("ffi")
local tested = require("tested")

-- The ABI's two extern-struct entities, declared as their byte-identical
-- little-endian word quads: a u128 at offset N is the u64 pair (lo at
-- N, hi at N+8) on every supported host, so the sixteen-byte image the
-- pointer carries is exactly the Zig `extern struct` image.
ffi.cdef(
    [[
    typedef struct __attribute__((aligned(16))) {
        uint64_t cluster_lo;
        uint64_t cluster_hi;
        uint64_t system_lo;
        uint64_t system_hi;
    } HostCoordinates;
    typedef struct __attribute__((aligned(16))) {
        uint64_t value_lo;
        uint64_t value_hi;
    } Identity;
    int32_t uvr_data_file_size(void);
    int32_t uvr_format(const char* dir_path, const char* file_name,
        const HostCoordinates* coordinates, const Identity* incarnation);
    int32_t uvr_open(const char* dir_path, const char* file_name,
        const HostCoordinates* coordinates);
    int32_t uvr_begin_stop(void);
    int32_t uvr_finish_stop(void);
    uint64_t uvr_sequence(void);
    int32_t uvr_incarnation(Identity* incarnation);
    int32_t uvr_marker(void);
    uint32_t uvr_member_count(void);
    int32_t uvr_member(uint32_t index, Identity* identity,
        uint16_t* weight, int32_t* learner);
    int32_t uvr_op(int32_t op, const Identity* identity,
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
    uvr_format: function(string, string, any, any): number
    uvr_open: function(string, string, any): number
    uvr_begin_stop: function(): number
    uvr_finish_stop: function(): number
    uvr_sequence: function(): any
    uvr_incarnation: function(any): number
    uvr_marker: function(): number
    uvr_member_count: function(): number
    uvr_member: function(number, any, any, any): number
    uvr_op: function(number, any, any, number): number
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

-- Returns the loaded library, or nil plus the reason. The default suite
-- walk includes this file on every runner — including trees without the
-- sibling uvr-core checkout — so a missing artifact is a skip, not a
-- failure; the explicit lane (make uvr-roundtrip) resolves the artifact
-- first and runs the phases for real.
local function load_capi(): (any, string)
    local tried: {string} = {}
    for _, path in ipairs(capi_candidates()) do
        table.insert(tried, path)
        local ok, library = pcall(ffi.load, path)
        if ok and exports_capi(library) then
            return library, ""
        end
    end
    return nil,
        "no loadable artifact exports the uvr C ABI "
            .. "(the native stack does not build in this tree); tried: "
            .. table.concat(tried, ", ")
end

local capi, capi_error = load_capi()
if capi == nil then
    -- The walk runs this file everywhere; a tree without a loadable uvr
    -- C ABI artifact skips the phases rather than failing the suite.
    tested.skip("superblock round-trip: " .. capi_error, function() end)
    return tested
end
local native = capi as Native

-- Word constructors and hex: every 128-bit value lives inside the struct
-- entities as a pair of u64 cdata words; the hex strings are built
-- byte-exact from the cdata so no comparison ever passes through a Lua
-- number.
local function u64(hex_text: string): any
    -- LuaJIT's uint64_t constructor rejects hex strings ("cannot convert
    -- 'string' to 'uint64_t'"), so the word is assembled byte-exact from
    -- the hex text itself: two hex digits per byte, digit order
    -- big-endian, in-memory order little-endian on the u64 cell — byte i
    -- is the hex pair ending at digit 16-2i.
    local digits = (hex_text:gsub("^0x", "")) as string
    assert(#digits == 16, "u64: want a 0x-prefixed 16-digit hex word")
    local cell = ffi.new("uint64_t[1]") as {any}
    local bytes = ffi.cast("uint8_t*", cell) as {integer}
    for i = 0, 7 do
        local value = tonumber(digits:sub(15 - i * 2, 16 - i * 2), 16)
        assert(value ~= nil, "u64: want two hex digits per byte")
        bytes[i] = value as integer
    end
    return cell[0]
end

local ALL_ONES = u64("0xFFFFFFFFFFFFFFFF")

local function u64_hex(word: any): string
    -- Big-endian hex digits: the most significant byte prints first, so
    -- the string is the conventional hex spelling of the word (the byte
    -- order in the u64 cell is little-endian on every supported host).
    local cell = ffi.new("uint64_t[1]") as {any}
    cell[0] = word
    local bytes = ffi.cast("const uint8_t*", cell) as {integer}
    local parts: {string} = {}
    for i = 7, 0, -1 do
        table.insert(parts, string.format("%02x", bytes[i]))
    end
    return table.concat(parts)
end

local function complement(word: any): any
    -- The `as number` casts are runtime-neutral (tl gen erases them), so
    -- the u64 subtraction stays exact cdata arithmetic past 2^53.
    return ((ALL_ONES as number) - (word as number)) as any
end

-- The two struct entities as ffi metatypes: the constructor takes the
-- conventional big-endian hex spelling (with or without the 0x), so no
-- lo/hi pair ever surfaces at the call boundary, and the hex reader
-- rebuilds the same spelling from the cdata words.
local function split128(hex_text: string): (string, string)
    local digits = ((hex_text:gsub("^0x", "")):gsub("^0+", "")) as string
    if #digits == 0 then
        digits = "0"
    end
    assert(
        #digits <= 32 and digits:match("^%x+$") ~= nil,
        "want a hex spelling of at most 32 digits"
    )
    digits = ("0"):rep(32 - #digits) .. digits
    return digits:sub(1, 16), digits:sub(17, 32)
end

local function words_to_pair(digits: string): (any, any)
    return u64("0x" .. digits:sub(17, 32)), u64("0x" .. digits:sub(1, 16))
end

-- The ones-complement of a full 128-bit hex spelling, seat by seat.
local function complement_hex128(hex_text: string): string
    local hi_digits, lo_digits = split128(hex_text)
    return u64_hex(complement(u64("0x" .. hi_digits)))
        .. u64_hex(complement(u64("0x" .. lo_digits)))
end

-- The typed views of the two cdata entities: the metatype constructor
-- and its bound methods are `any` to the checker, so every call site
-- goes through these records (the casts are runtime-neutral; tl gen
-- erases them).
local record IdentityCdata
    value_lo: any
    value_hi: any
    hex: function(IdentityCdata): string
end

local record CoordinatesCdata
    cluster_lo: any
    cluster_hi: any
    system_lo: any
    system_hi: any
    cluster_hex: function(CoordinatesCdata): string
    system_hex: function(CoordinatesCdata): string
end

-- Allocated entity storage: the cdef pins both entities to a 16-byte
-- boundary (`__attribute__((aligned(16)))`), because the Zig capi
-- dereferences the u128 seats with 16-byte-aligned vector loads — the
-- x86_64 build emits vmovaps straight off the caller's HostCoordinates /
-- Identity pointers (verified in the cross-compiled object) — and
-- LuaJIT's plain ffi.new allocations are only 8-aligned in the general
-- case. An 8-aligned entity faults with SIGSEGV on x86_64; arm64's
-- register-pair loads tolerate it, which is why the mac lane passes and
-- the linux lane segfaulted. The attribute only over-aligns the cdata
-- allocation; the struct byte image the pointer carries is unchanged
-- (each is a u64 word quad either side of the capi seam). The assert
-- pins the invariant at construction time: the address is far below
-- 2^53, so the check is exact arithmetic — it cannot false-fire, and it
-- turns a future allocator change into a loud failure instead of a
-- silent segfault.
local function entity(kind: string, self: any): any
    assert(
        tonumber(ffi.cast("uintptr_t", ffi.cast(kind .. "*", self))) % 16 == 0,
        "entity: the "
            .. kind
            .. " cdata must sit on a 16-byte boundary (the capi's u128 loads are 16-aligned)"
    )
    return self
end

local identity_metatype = ffi.metatype(
    "Identity",
    {
        __new = function(ctype: any, hex_text: string): any
            local self = entity("Identity", ffi.new(ctype as string)) as {string: any}
            if hex_text ~= nil then
                local hi, lo = split128(hex_text)
                self.value_lo, self.value_hi = words_to_pair(hi .. lo)
            end
            return self
        end,
        __index = {
            hex = function(self: {string: any}): string
                return u64_hex(self.value_hi) .. u64_hex(self.value_lo)
            end,
        },
    }
)

local host_coordinates_metatype = ffi.metatype(
    "HostCoordinates",
    {
        __new = function(ctype: any, cluster_hex: string, system_hex: string): any
            local self = entity("HostCoordinates", ffi.new(ctype as string))
                as {string: any}
            if cluster_hex ~= nil then
                local cluster_hi, cluster_lo = split128(cluster_hex)
                self.cluster_lo, self.cluster_hi = words_to_pair(
                    cluster_hi .. cluster_lo
                )
            end
            if system_hex ~= nil then
                local system_hi, system_lo = split128(system_hex)
                self.system_lo, self.system_hi = words_to_pair(system_hi .. system_lo)
            end
            return self
        end,
        __index = {
            cluster_hex = function(self: {string: any}): string
                return u64_hex(self.cluster_hi) .. u64_hex(self.cluster_lo)
            end,
            system_hex = function(self: {string: any}): string
                return u64_hex(self.system_hi) .. u64_hex(self.system_lo)
            end,
        },
    }
)

-- The struct-binding constructors: hex strings in (never a Lua integer,
-- never a lo/hi pair), cdata entity out.
local function identity(hex_text: string | nil): IdentityCdata
    local construct = identity_metatype as function(string | nil): IdentityCdata
    return construct(hex_text)
end

local function coordinates(cluster_hex: string, system_hex: string): CoordinatesCdata
    local construct = host_coordinates_metatype
        as function(string, string): CoordinatesCdata
    return construct(cluster_hex, system_hex)
end

local function identity_hex(): string
    local inc = identity(nil)
    local rc = native.uvr_incarnation(inc)
    assert(rc == 0, "uvr_incarnation failed with rc " .. tostring(rc))
    return inc:hex()
end

-- The satanic max-width test data, as hex only.
-- Cluster: the full 128-bit all-ones maximum.
local CLUSTER_ALL_ONES = "0xffffffffffffffffffffffffffffffff"
-- The deployment seat (system u128): the repeating dead-beef word.
local SYSTEM_DEAD_BEEF = "0xdeadbeefdeadbeefdeadbeefdeadbeef"
-- Incarnation: the full 128-bit all-ones maximum (the format seeds it
-- verbatim; nothing bumps it on this path).
local INCARNATION_ALL_ONES = "0xffffffffffffffffffffffffffffffff"
-- The alternating-bit pair: 0xAAAA...A / 0x5555...5 at full 128-bit
-- width. Any bit-flip or word exchange lands on a bit the two patterns
-- disagree about, so a corrupted round-trip cannot pass.
local AAAA = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
local FIVE = "0x55555555555555555555555555555555"
-- The sign-extension seat: every high word MSB-set. A sign-extending
-- u64->u128 cast (an i64 detour) smears 0xFF... over the high word and
-- fails the hex compare; the alternating pair cannot catch this (its
-- high words have the MSB clear).
local MSB_SET = "0x80000000000000018000000000000001"
-- A nonzero uuid-shaped identity for the lifecycle fixtures (the crash
-- fixture's dead identity; also the +1 spelling the mint must NOT be).
local DEAD_INCARNATION = "0xfeedfacecafebabedeadc0debabe0001"
local DEAD_INCARNATION_PLUS_ONE = "0xfeedfacecafebabedeadc0debabe0002"

-- A UUIDv7 shape check over the 128-bit image, per the landed Rust twin:
-- the version nibble is 7 (bits 79..76 — the 13th hex digit of the high
-- word, the high nibble of its byte 6) and the variant bits are 0b10
-- (bits 63..62 — the top bit pair of the low word, hex digits 8 through
-- b).
local function is_uuidv7_hex(hex_text: string): boolean
    local hi_digits, lo_digits = split128(hex_text)
    local version = tonumber(hi_digits:sub(13, 13), 16)
    local variant = tonumber(lo_digits:sub(1, 1), 16)
    return version == 7 and variant ~= nil and variant >= 8 and variant <= 11
end

local function random_uuid_hex(): string
    math.randomseed(20261213)
    local bytes = ffi.new("uint8_t[16]") as {integer}
    for i = 0, 15 do
        bytes[i] = math.random(0, 255)
    end
    local words = ffi.cast("uint64_t*", bytes) as {any}
    return u64_hex(words[1]) .. u64_hex(words[0])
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

local function read_member(index: number): (string, number, number, number)
    local member = identity(nil)
    local weight = ffi.new("uint16_t[1]") as {any}
    local learner = ffi.new("int32_t[1]") as {any}
    local rc = native.uvr_member(index, member, weight, learner)
    return member:hex(), tonumber(weight[0]), tonumber(learner[0]), rc
end

-- Phase A: format a fresh temp file with the max-width values, open it,
-- and assert the returned incarnation matches bit-exact. The system seat
-- is the full-width u128 coordinate; the member identity rides the
-- membership WAL through the same struct entity.
tested.test(
    "phase A: format and open round-trip the max-width identities",
    function()
        local dir = scratch_dir("phase-a")
        local coords = coordinates(CLUSTER_ALL_ONES, SYSTEM_DEAD_BEEF)
        local fmt = native.uvr_format(
            dir, "max.tbio", coords, identity(INCARNATION_ALL_ONES)
        )
        tested.assert(
            {
                given = "a fresh temp file formatted with cluster/system/incarnation at 128-bit max width",
                should = "format rc 0",
                expected = "0",
                actual = tostring(fmt),
            }
        )
        local opened = native.uvr_open(dir, "max.tbio", coords)
        tested.assert(
            {
                given = "the freshly formatted file opened under the same u128 coordinate pair",
                should = "open rc 0 (the coordinate gate accepts)",
                expected = "0",
                actual = tostring(opened),
            }
        )
        -- The member identity round-trips through the membership WAL.
        local op = native.uvr_op(0, identity(SYSTEM_DEAD_BEEF), 1, 0)
        local member_hex, weight, learner, member_rc = read_member(0)
        tested.assert(
            {
                given = "member identity 0xDEADBEEF x4 added with one voting weight",
                should = "op rc 0 and the member read back bit-exact",
                expected = "0:" .. SYSTEM_DEAD_BEEF:sub(3) .. ":1:0:0",
                actual = tostring(op)
                    .. ":"
                    .. member_hex
                    .. ":"
                    .. tostring(weight)
                    .. ":"
                    .. tostring(learner)
                    .. ":"
                    .. tostring(member_rc),
            }
        )
        -- THE EXPECTED RED: the full 128-bit incarnation read back
        -- through the struct entity, byte-exact.
        tested.assert(
            {
                given = "incarnation 0xFFFF...FF (full 128-bit) written at format",
                should = "the open's returned incarnation matches the 128-bit hex bit-exact",
                expected = INCARNATION_ALL_ONES:sub(3),
                actual = identity_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase A variant: a random-UUID incarnation takes the same round-trip.
tested.test(
    "phase A variant: a random-UUID incarnation round-trips bit-exact",
    function()
        local uuid_hex = random_uuid_hex()
        local dir = scratch_dir("phase-a-uuid")
        local coords = coordinates(CLUSTER_ALL_ONES, SYSTEM_DEAD_BEEF)
        local fmt = native.uvr_format(
            dir, "uuid.tbio", coords, identity("0x" .. uuid_hex)
        )
        local opened = native.uvr_open(dir, "uuid.tbio", coords)
        tested.assert(
            {
                given = "a fresh temp file formatted with a random 128-bit UUID incarnation",
                should = "format and open rc 0, then the incarnation matches bit-exact",
                expected = "0:0:" .. uuid_hex,
                actual = tostring(fmt)
                    .. ":"
                    .. tostring(opened)
                    .. ":"
                    .. identity_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase A alternating-bit variant: the 0xAAAA...A / 0x5555...5 satanic
-- pair, both seats swapped, as a round-trip. Any bit-flip flips a bit
-- the two patterns disagree about; the swap catches a lo/hi word
-- exchange the first seat cannot see (both words are the same there).
tested.test(
    "phase A variant: alternating-bit 0xAAAA/0x5555 identities round-trip bit-exact",
    function()
        -- Seat one: cluster 0xAAAA...A, incarnation 0x5555...5.
        local dir_a = scratch_dir("phase-a-alt-a")
        local coords_a = coordinates(AAAA, SYSTEM_DEAD_BEEF)
        local fmt_a = native.uvr_format(dir_a, "alt-a.tbio", coords_a, identity(FIVE))
        local opened_a = native.uvr_open(dir_a, "alt-a.tbio", coords_a)
        tested.assert(
            {
                given = "cluster 0xAAAA...A with incarnation 0x5555...5 at full 128-bit width",
                should = "format and open rc 0, then the incarnation matches bit-exact",
                expected = "0:0:55555555555555555555555555555555",
                actual = tostring(fmt_a)
                    .. ":"
                    .. tostring(opened_a)
                    .. ":"
                    .. identity_hex(),
            }
        )
        native.uvr_close()
        -- Seat two: the complementary assignment — cluster 0x5555...5,
        -- incarnation 0xAAAA...A.
        local dir_b = scratch_dir("phase-a-alt-b")
        local coords_b = coordinates(FIVE, SYSTEM_DEAD_BEEF)
        local fmt_b = native.uvr_format(dir_b, "alt-b.tbio", coords_b, identity(AAAA))
        local opened_b = native.uvr_open(dir_b, "alt-b.tbio", coords_b)
        tested.assert(
            {
                given = "cluster 0x5555...5 with incarnation 0xAAAA...A at full 128-bit width",
                should = "format and open rc 0, then the incarnation matches bit-exact",
                expected = "0:0:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                actual = tostring(fmt_b)
                    .. ":"
                    .. tostring(opened_b)
                    .. ":"
                    .. identity_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase A sign-extension variant: every seat's high word MSB-set. A
-- sign-extending detour through a signed 64-bit view of the high word
-- (or of the whole u128) smears 0xFF... over the value and fails the
-- byte-exact hex compare; the alternating pair cannot catch this
-- because its high words carry the MSB clear.
tested.test(
    "phase A variant: MSB-set high words round-trip without sign-extension",
    function()
        local dir = scratch_dir("phase-a-sign")
        local coords = coordinates(MSB_SET, MSB_SET)
        local fmt = native.uvr_format(dir, "sign.tbio", coords, identity(MSB_SET))
        local opened = native.uvr_open(dir, "sign.tbio", coords)
        local op = native.uvr_op(0, identity(MSB_SET), 1, 0)
        local member_hex, _, _, member_rc = read_member(0)
        tested.assert(
            {
                given = "cluster/system/incarnation/member all 0x80000000000000018000000000000001 (every high word MSB-set)",
                should = "format/open/op rc 0 and every seat reads back bit-exact (no sign smear)",
                expected = "0:0:0:" .. MSB_SET:sub(3) .. ":" .. MSB_SET:sub(3) .. ":0",
                actual = tostring(fmt)
                    .. ":"
                    .. tostring(opened)
                    .. ":"
                    .. tostring(op)
                    .. ":"
                    .. identity_hex()
                    .. ":"
                    .. member_hex
                    .. ":"
                    .. tostring(member_rc),
            }
        )
        native.uvr_close()
    end
)

-- Phase A refusal variant: the widened u128 system coordinate. Format
-- with a cluster/system pair, then open with the SAME cluster but the
-- system off by one bit (a flip in the system's HIGH word — the bit a
-- u64-only seat could never carry): the boot's refusal is the capi
-- error path (uvr_open returns -1), proving the HostMismatch refusal
-- crosses the FFI rather than living only in the zig tests. The
-- refused boot rewrote nothing: the correct coordinates still open.
tested.test(
    "phase A variant: a u128 system off by one bit refuses the open across the FFI",
    function()
        local dir = scratch_dir("phase-a-refusal")
        local coords = coordinates(CLUSTER_ALL_ONES, SYSTEM_DEAD_BEEF)
        native.uvr_format(dir, "refusal.tbio", coords, identity(INCARNATION_ALL_ONES))
        -- The system id off by exactly one bit: the low bit of the high
        -- word flipped (0x...DEADBEEF -> 0x...DEADBEEE).
        local wrong = coordinates(
            CLUSTER_ALL_ONES, "0xdeadbeefdeadbeefdeadbeefdeadbeee"
        )
        local refused = native.uvr_open(dir, "refusal.tbio", wrong)
        tested.assert(
            {
                given = "an open of the formatted store with the same cluster but the u128 system id off by one bit in its high word",
                should = "the refusal crosses the FFI: open rc -1, nothing rewritten",
                expected = "-1",
                actual = tostring(refused),
            }
        )
        -- The refusal must not have rewritten the pristine copyset: the
        -- correct coordinate pair still boots clean under the old
        -- identity (marker restarting, incarnation unchanged).
        native.uvr_close()
        local clean = native.uvr_open(dir, "refusal.tbio", coords)
        tested.assert(
            {
                given = "the same store reopened with the correct cluster/system pair after the refusal",
                should = "open rc 0, marker restarting, incarnation the formatted one",
                expected = "0:"
                    .. tostring(MARKER_RESTARTING)
                    .. ":"
                    .. INCARNATION_ALL_ONES:sub(3),
                actual = tostring(clean)
                    .. ":"
                    .. tostring(native.uvr_marker())
                    .. ":"
                    .. identity_hex(),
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
        local coords = coordinates(CLUSTER_ALL_ONES, SYSTEM_DEAD_BEEF)
        native.uvr_format(dir, "stop.tbio", coords, identity(INCARNATION_ALL_ONES))
        native.uvr_open(dir, "stop.tbio", coords)
        local seq_before = native.uvr_sequence()
        local inc_before = identity_hex()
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
                    .. identity_hex(),
            }
        )
        native.uvr_close()
    end
)

-- Phase C: the crash fixture. The clean stop's reopen is the control:
-- same identity, marker restarting. The crash (the handle dropped with
-- the copies mid-stop) MINTS: the reopened store carries a FRESH
-- identity — different from the dead one, different from the dead one
-- plus one (no bump, no derivation), and UUIDv7-shaped — with the
-- marker joining. The dead identity is an arbitrary uuid-shaped value:
-- the all-ones maximum needs no workaround any more because nothing
-- increments it.
tested.test(
    "phase C: crash-reopen mints a fresh identity; clean-stop reopen keeps the old one",
    function()
        local clean_dir = scratch_dir("phase-c-clean")
        local coords = coordinates(CLUSTER_ALL_ONES, SYSTEM_DEAD_BEEF)
        native.uvr_format(clean_dir, "clean.tbio", coords, identity(DEAD_INCARNATION))
        native.uvr_open(clean_dir, "clean.tbio", coords)
        local inc_before = identity_hex()
        native.uvr_begin_stop()
        native.uvr_finish_stop()
        native.uvr_close()
        local clean_rc = native.uvr_open(clean_dir, "clean.tbio", coords)
        tested.assert(
            {
                given = "a clean-stopped store reopened under the same coordinate pair",
                should = "open rc 0, marker restarting, incarnation identical to the pre-stop read",
                expected = "0:" .. tostring(MARKER_RESTARTING) .. ":" .. inc_before,
                actual = tostring(clean_rc)
                    .. ":"
                    .. tostring(native.uvr_marker())
                    .. ":"
                    .. identity_hex(),
            }
        )
        native.uvr_close()

        local crash_dir = scratch_dir("phase-c-crash")
        native.uvr_format(crash_dir, "crash.tbio", coords, identity(DEAD_INCARNATION))
        native.uvr_open(crash_dir, "crash.tbio", coords)
        native.uvr_begin_stop()
        -- The crash: the handle is dropped with the copies mid-stop.
        native.uvr_close()
        local crash_rc = native.uvr_open(crash_dir, "crash.tbio", coords)
        local minted_hex = identity_hex()
        local fresh = minted_hex ~= DEAD_INCARNATION:sub(3)
        local not_bumped = minted_hex ~= DEAD_INCARNATION_PLUS_ONE:sub(3)
        local uuidv7 = is_uuidv7_hex(minted_hex)
        tested.assert(
            {
                given = "a store whose handle was dropped after begin_stop without finish_stop, reopened under the same coordinate pair",
                should = "open rc 0, marker joining (the boot mints)",
                expected = "0:" .. tostring(MARKER_JOINING),
                actual = tostring(crash_rc) .. ":" .. tostring(native.uvr_marker()),
            }
        )
        tested.assert(
            {
                given = "the minted identity of the crashed store",
                should = "a fresh mint: different from the dead identity, different from dead+1 (not derived), and UUIDv7-shaped",
                expected = "true:true:true",
                actual = tostring(fresh)
                    .. ":"
                    .. tostring(not_bumped)
                    .. ":"
                    .. tostring(uuidv7),
            }
        )
        native.uvr_close()
    end
)

-- Phase D: ones-complement every seat (cluster, system, incarnation,
-- member identity) — including the widened system u128 coordinate —
-- write them back to a fresh file, read them back, and assert bit-exact
-- with valid checksums (a corrupt copy would refuse the open).
tested.test(
    "phase D: ones-complemented ids round-trip bit-exact with valid checksums",
    function()
        local uuid_hex = random_uuid_hex()
        local comp_coordinates = coordinates(
            complement_hex128(CLUSTER_ALL_ONES), complement_hex128(SYSTEM_DEAD_BEEF)
        )
        local comp_incarnation = identity(complement_hex128("0x" .. uuid_hex))
        local comp_member = identity(complement_hex128(SYSTEM_DEAD_BEEF))
        local dir = scratch_dir("phase-d")
        local fmt = native.uvr_format(
            dir, "complement.tbio", comp_coordinates, comp_incarnation
        )
        local opened = native.uvr_open(dir, "complement.tbio", comp_coordinates)
        local op = native.uvr_op(0, comp_member, 1, 0)
        local member_hex, _, _, member_rc = read_member(0)
        tested.assert(
            {
                given = "the ones-complemented cluster, system, incarnation and member identity written back to a fresh file",
                should = "format/open/op rc 0 (checksums valid) and every seat reads back bit-exact",
                expected = "0:0:0:"
                    .. comp_incarnation:hex()
                    .. ":"
                    .. comp_member:hex()
                    .. ":0",
                actual = tostring(fmt)
                    .. ":"
                    .. tostring(opened)
                    .. ":"
                    .. tostring(op)
                    .. ":"
                    .. identity_hex()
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
