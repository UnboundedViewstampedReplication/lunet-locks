local cluster_config = require("cluster_config")
local ffi = require("ffi")
local native_loader = require("native_loader")

ffi.cdef(
    [[
    typedef struct lunet_lock_state_status {
        uint64_t eph_completed_generations;
        uint64_t eph_completed_records;
        uint64_t eph_refusals;
        uint32_t eph_in_flight;
        uint64_t dur_completed_generations;
        uint64_t dur_completed_records;
        uint64_t dur_refusals;
        uint32_t dur_in_flight;
        uint64_t last_completed_unix_ns;
        uint32_t present;
    } lunet_lock_state_status;
    int32_t lunet_lock_node_new(
        size_t members_len, const uint8_t* members,
        size_t own_len, const uint8_t* own,
        uint32_t cluster_w0, uint32_t cluster_w1,
        uint32_t cluster_w2, uint32_t cluster_w3,
        size_t state_len, const uint8_t* state,
        size_t journal_dir_len, const uint8_t* journal_dir,
        uint32_t roll_bytes,
        void** out);
    int32_t lunet_lock_node_new_aof(
        size_t members_len, const uint8_t* members,
        size_t own_len, const uint8_t* own,
        uint32_t cluster_w0, uint32_t cluster_w1,
        uint32_t cluster_w2, uint32_t cluster_w3,
        size_t state_len, const uint8_t* state,
        size_t aof_dir_len, const uint8_t* aof_dir,
        uint64_t flush_ms,
        void** out);
    void lunet_lock_node_free(void* node);
    int32_t lunet_lock_node_request(void* node, size_t json_len, const uint8_t* json);
    int32_t lunet_lock_node_bind_member(
        void* node, uint32_t transport,
        uint32_t system_w0, uint32_t system_w1,
        uint32_t system_w2, uint32_t system_w3,
        const uint8_t* identity);
    int32_t lunet_lock_node_unbind_member(void* node, uint32_t transport);
    int32_t lunet_lock_node_reconfigure(
        void* node, uint32_t op, uint32_t transport,
        uint32_t system_w0, uint32_t system_w1,
        uint32_t system_w2, uint32_t system_w3,
        const uint8_t* identity, uint32_t position);
    int32_t lunet_lock_node_receive(
        void* node, uint32_t transport, size_t len, const uint8_t* data);
    int32_t lunet_lock_node_idle(void* node);
    int32_t lunet_lock_node_leader_timeout(void* node);
    int32_t lunet_lock_node_recover(void* node);
    int32_t lunet_lock_node_own_id(void* node, uint32_t* id);
    int32_t lunet_lock_node_status(
        void* node, uint32_t* out_status, uint32_t* out_leader,
        uint32_t* out_leader_known, uint32_t* out_era, uint32_t* out_view);
    int32_t lunet_lock_node_leader_for_view(
        void* node, uint32_t era, uint32_t view, uint32_t* out_leader,
        uint32_t* out_known);
    int32_t lunet_lock_node_next(
        void* node,
        uint32_t* kind, uint32_t* to,
        uint32_t* era, uint32_t* view,
        uint32_t* slot_hi, uint32_t* slot_lo,
        uint8_t* message_id,
        size_t capacity, size_t* len, uint8_t* data);
    int32_t lunet_lock_node_state_tick(void* node);
    int32_t lunet_lock_node_state_status(
        void* node, struct lunet_lock_state_status* out);
    int32_t lunet_lock_node_stop(void* node);
    int32_t lunet_lock_version_properties(uint8_t* data, size_t capacity, size_t* len);
]]
)

local MAX_DATAGRAM = 65507
local MESSAGE_ID_BYTES = 16
local NOT_LEADER = -8
local TOO_LARGE = -6
-- `lunet_lock_node_reconfigure` operation codes: Join at weight 0, weight
-- Increment (learner to voter), Decrement (voter to learner), Leave (only
-- at weight 0, per the core's rules). The position sentinel means "append
-- at the core's succession end".
local RECONFIGURE_JOIN = 1
local RECONFIGURE_INCREMENT = 2
local RECONFIGURE_LEAVE = 3
local RECONFIGURE_DECREMENT = 4
local POSITION_APPEND = 4294967295
-- The cluster coordinate as the four u32 words the C ABI takes: the
-- number's own 16-byte big-endian wire form, grouped limb by limb, so
-- the words compose back to the exact decimal the operator wrote. The
-- byte-wise decimal-to-binary conversion is exact over the full u128
-- range (Lua numbers are doubles, so no whole-number arithmetic rides
-- this path).
local function decimal_words(text: string, what: string): {integer}
    assert(
        text:match("^[0-9]+$") ~= nil,
        "advisory_lock: " .. what .. " must be a non-negative decimal integer"
    )
    local digits = text:gsub("^0+", "")
    if digits == "" then
        digits = "0"
    end
    assert(
        cluster_config.u128_digits_valid(digits),
        "advisory_lock: " .. what .. " exceeds u128"
    )
    if digits == "0" then
        return {0, 0, 0, 0}
    end
    local bytes = cluster_config.identity_bytes(digits)
    local words: {integer} = {}
    for limb = 1, 4 do
        local base = (limb - 1) * 4
        words[limb] = bytes:byte(base + 1) * 16777216 + bytes:byte(
            base + 2
        ) * 65536 + bytes:byte(base + 3) * 256 + bytes:byte(base + 4)
    end
    return words
end

-- The cluster coordinate's four C-ABI words.
local function cluster_words(text: string): {integer}
    return decimal_words(text, "cluster")
end

-- The system coordinate's four C-ABI words: the full-width host
-- identifier crosses the C ABI exactly as the cluster does.
local function system_words(text: string): {integer}
    return decimal_words(text, "system")
end

local errors: {integer: string} = {
    [-1] = "invalid argument",
    [-2] = "invalid configuration or recovery state",
    [-4] = "invalid client JSON",
    [-5] = "invalid replication message",
    [-6] = "message exceeds one UDP packet",
    [-7] = "lock service execution failed",
    [-8] = "not the leader",
    [-9] = "replica faulted",
    [-10] = "node stopped",
    [-127] = "native panic",
}

local record Native
    lunet_lock_node_new: function(
        integer,
        any,
        integer,
        any,
        integer,
        integer,
        integer,
        integer,
        integer,
        any,
        integer,
        any,
        integer,
        {any}
    ): number
    lunet_lock_node_new_aof: function(
        integer,
        any,
        integer,
        any,
        integer,
        integer,
        integer,
        integer,
        integer,
        any,
        integer,
        any,
        integer,
        {any}
    ): number
    lunet_lock_node_free: function(any)
    lunet_lock_node_request: function(any, integer, any): number
    lunet_lock_node_bind_member: function(
        any, integer, integer, integer, integer, integer, any
    ): number
    lunet_lock_node_unbind_member: function(any, integer): number
    lunet_lock_node_reconfigure: function(
        any, integer, integer, integer, integer, integer, integer, any, integer
    ): number
    lunet_lock_node_receive: function(any, integer, integer, any): number
    lunet_lock_node_idle: function(any): number
    lunet_lock_node_leader_timeout: function(any): number
    lunet_lock_node_recover: function(any): number
    lunet_lock_node_own_id: function(any, {number}): number
    lunet_lock_node_status: function(
        any, {number}, {number}, {number}, {number}, {number}
    ): number
    lunet_lock_node_leader_for_view: function(
        any, integer, integer, {number}, {number}
    ): number
    lunet_lock_node_next: function(
        any,
        {number},
        {number},
        {number},
        {number},
        {number},
        {number},
        any,
        integer,
        {number},
        any
    ): number
    lunet_lock_node_state_tick: function(any): number
    lunet_lock_node_state_status: function(any, any): number
    lunet_lock_node_stop: function(any): number
    lunet_lock_version_properties: function(any, integer, {number}): number
end

local record DebugInfo
    source: string
end

local function load_native(): Native
    local source = (debug.getinfo(1, "S") as DebugInfo).source
    local path = native_loader.resolve(
        source, os.getenv("LUNET_ADVISORY_LOCK_LIB"), ffi.os
    )
    -- LuaJIT's loader includes the attempted path in its native error. Keep
    -- the resolved path explicit here so a package or operator override is
    -- always diagnosable from the call site.
    local library = ffi.load(path)
    return library as Native
end

local native = load_native()

local record advisory_lock
    record Node
        _handle: any
        _kind: {number}
        _to: {number}
        _era: {number}
        _view: {number}
        _slot_hi: {number}
        _slot_lo: {number}
        _message_id: any
        _len: {number}
        _buffer: any
        _status: {number}
        _leader: {number}
        _leader_known: {number}
        _state_status: {any}

        request: function(Node, string): boolean, string
        bind_member: function(Node, integer, string, string): boolean
        unbind_member: function(Node, integer): boolean
        reconfigure: function(Node, string, integer, string, string): boolean, string
        receive: function(Node, integer, string): boolean
        idle: function(Node): boolean
        leader_timeout: function(Node): boolean
        recover: function(Node): boolean
        own_id: function(Node): integer
        status: function(Node): Status
        state_tick: function(Node): boolean, string
        state_status: function(Node): (StateStatus, boolean, string)
        leader_for_view: function(Node, integer, integer): integer
        outputs: function(Node): {Output}
        close: function(Node): boolean
        stop: function(Node): boolean
    end

    record Output
        kind: string
        replica: integer
        era: integer
        view: integer
        slot: integer
        message_id: string
        bytes: string
    end

    record Status
        state: string
        leader: integer
        leader_known: boolean
        era: integer
        view: integer
    end

    record StateStream
        completed_generations: integer
        completed_records: integer
        refusals: integer
        in_flight: integer
    end

    record StateStatus
        ephemeral: StateStream
        durable: StateStream
        last_completed_unix_ns: integer
    end

    new: function(
        {cluster_config.ClusterNode}, string, string, string, string, integer
    ): Node
    new_aof: function(
        {cluster_config.ClusterNode}, string, string, string, string, integer
    ): Node
    version_properties: function(): {string: string}
end

local Node = advisory_lock.Node
local Output = advisory_lock.Output
local Status = advisory_lock.Status

-- The cdata mirror of the FFI's `lunet_lock_state_status` (the fields
-- the Rust `StateStatusRaw` declares; LuaJIT reads the u64s as cdata).
local record RawStateStatus
    eph_completed_generations: any
    eph_completed_records: any
    eph_refusals: any
    eph_in_flight: any
    dur_completed_generations: any
    dur_completed_records: any
    dur_refusals: any
    dur_in_flight: any
    last_completed_unix_ns: any
    present: any
end

local function check(rc: integer): boolean
    if rc < 0 then
        error("advisory_lock: " .. (errors[rc] or ("native error " .. tostring(rc))), 3)
    end
    return true
end

local function output_kind(kind_number: integer): string
    if kind_number == 1 then
        return "send"
    elseif kind_number == 2 then
        return "reply"
    end
    error("advisory_lock: invalid output kind " .. tostring(kind_number), 3)
end

function Node:request(json: string): boolean, string
    local rc = (
        tonumber(native.lunet_lock_node_request(self._handle, #json, json)) or -127
    ) as integer
    if rc == NOT_LEADER then
        return nil, "not_leader"
    end
    return check(rc)
end

-- Bind a live member's addressing coordinate before any protocol drive.
-- This host-only operation records the opaque identity and emits nothing;
-- every peer does it from the decoded admin JOIN broadcast.
function Node:bind_member(id: integer, system: string, identity: string): boolean
    assert(
        id >= 1 and id <= 4294967295 and id == math.floor(id),
        "advisory_lock: bind id must be a non-zero u32 transport id"
    )
    assert(
        cluster_config.identity_valid(system),
        "advisory_lock: bind system must be a non-zero u128 decimal string"
    )
    local words = system_words(system)
    local bytes = cluster_config.identity_bytes(identity)
    return check(
        (
            tonumber(
                native.lunet_lock_node_bind_member(
                    self._handle, id, words[1], words[2], words[3], words[4], bytes
                )
            ) or -127
        ) as integer
    )
end

-- Remove a committed departure's transport binding. No protocol frame is
-- emitted; the core has already stopped addressing the identity.
function Node:unbind_member(id: integer): boolean
    assert(
        id >= 1 and id <= 4294967295 and id == math.floor(id),
        "advisory_lock: unbind id must be a non-zero u32 transport id"
    )
    return check(
        (tonumber(native.lunet_lock_node_unbind_member(self._handle, id)) or -127)
            as integer
    )
end

-- Proposes a membership reconfiguration on this node. `id` is the
-- descriptor's stable addressing id, `system` the non-zero u16 system
-- identifier, and `identity` the member's non-zero 128-bit decimal string.
-- All three are mandatory on a join; the native adapter retains them for
-- subsequent weight and departure operations. The system is also passed
-- on every operation because the C ABI takes it for every opcode.
-- The adapter drives `Input::Reconfigure` through the ordinary pipeline,
-- the era advances exactly at the establishing operation's commit, and
-- every refusal except NotPrimary reports as a raised error (NotPrimary
-- returns the non-raising "not_leader" so the caller re-forwards to the
-- named primary, exactly as for lock requests).
function Node:reconfigure(
    action: string, id: integer, system: string, identity: string
): boolean, string
    local op: integer
    if action == "join" then
        op = RECONFIGURE_JOIN
    elseif action == "increment" then
        op = RECONFIGURE_INCREMENT
    elseif action == "decrement" then
        op = RECONFIGURE_DECREMENT
    elseif action == "leave" then
        op = RECONFIGURE_LEAVE
    else
        error("advisory_lock: unknown reconfigure action " .. action, 2)
    end
    assert(
        id >= 1 and id <= 4294967295 and id == math.floor(id),
        "advisory_lock: reconfigure id must be a non-zero u32 transport id"
    )
    assert(
        cluster_config.identity_valid(system),
        "advisory_lock: reconfigure system must be a non-zero u128 decimal string"
    )
    local words = system_words(system)
    local bytes: any = nil
    if action == "join" then
        bytes = cluster_config.identity_bytes(identity)
    end
    local rc = (
        tonumber(
            native.lunet_lock_node_reconfigure(
                self._handle,
                op,
                id,
                words[1],
                words[2],
                words[3],
                words[4],
                bytes,
                POSITION_APPEND
            )
        ) or -127
    ) as integer
    if rc == NOT_LEADER then
        return nil, "not_leader"
    end
    return check(rc)
end

function Node:receive(from: integer, bytes: string): boolean
    return check(
        (
            tonumber(native.lunet_lock_node_receive(self._handle, from, #bytes, bytes))
            or -127
        ) as integer
    )
end

function Node:idle(): boolean
    return check(
        (tonumber(native.lunet_lock_node_idle(self._handle)) or -127) as integer
    )
end

function Node:leader_timeout(): boolean
    return check(
        (tonumber(native.lunet_lock_node_leader_timeout(self._handle)) or -127)
            as integer
    )
end

function Node:recover(): boolean
    return check(
        (tonumber(native.lunet_lock_node_recover(self._handle)) or -127) as integer
    )
end

-- The node's live transport id: the stable addressing row, unchanged by a
-- dirty restart. Opaque 128-bit identities never cross this Lua boundary.
function Node:own_id(): integer
    check(
        (tonumber(native.lunet_lock_node_own_id(self._handle, self._leader)) or -127)
            as integer
    )
    return (tonumber(self._leader[0]) or -1) as integer
end

function Node:status(): Status
    check(
        (
            tonumber(
                native.lunet_lock_node_status(
                    self._handle,
                    self._status,
                    self._leader,
                    self._leader_known,
                    self._era,
                    self._view
                )
            ) or -127
        ) as integer
    )
    local state_number = (tonumber(self._status[0]) or 0) as integer
    local state: string
    if state_number == 0 then
        state = "normal"
    elseif state_number == 1 then
        state = "view_change"
    elseif state_number == 2 then
        -- Restarting: the fenced boot of a later life (resume/reincarnate).
        state = "recovering"
    elseif state_number == 3 then
        state = "replaying"
    elseif state_number == 4 then
        -- Joining: the fenced boot of the first life (provision). Both
        -- fenced boot words drive the recovery loop's recover() ticks.
        state = "recovering"
    else
        error("advisory_lock: invalid native status " .. tostring(state_number), 2)
    end
    return {
        state = state,
        leader = (tonumber(self._leader[0]) or 0) as integer,
        leader_known = (tonumber(self._leader_known[0]) or 0) ~= 0,
        era = (tonumber(self._era[0]) or 0) as integer,
        view = (tonumber(self._view[0]) or 0) as integer,
    }
end

-- The steady tick, reporting its outcome instead of raising: the store's
-- own refusals (a capacity overrun, an outstanding batch, a backend IO
-- failure) never reach this call at all — the native tick counts them in
-- the per-stream `refusals` and answers OK, because a steady tick's
-- failure mode is the store's business and the serving path must not see
-- it. What can come back is the node's own state: OK, `node stopped` past
-- the drain point, and the ABI's own failures. So the tick reports a
-- boolean and the refusal's name, and the counters on `state_status` are
-- where a store refusal is read.
function Node:state_tick(): boolean, string
    local rc = (tonumber(native.lunet_lock_node_state_tick(self._handle)) or -127)
        as integer
    if rc == 0 then
        return true, ""
    end
    return false, errors[rc] or ("native error " .. tostring(rc))
end

-- The store's per-stream counters (ephemeral and durable generations,
-- records, refusals, in flight, and the last completion's wall
-- timestamp), plus an ok flag and, on a refusal, its name — the same
-- never-raises discipline as `state_tick`: a failed status read is a
-- reported outcome, never a raise that would kill the caller's tick
-- loop. On a refusal the counters read all zeros and the ok flag is
-- false; a caller must read the flag, not the zeros (a store without
-- counters — the file store the construction-refusal fallback boots
-- with — reads all zeros WITH the flag true). The u64 fields cross as
-- LuaJIT cdata; tonumber is the honest narrowing for every counter a
-- node can actually carry.
function Node:state_status(): advisory_lock.StateStatus, boolean, string
    local rc = (
        tonumber(native.lunet_lock_node_state_status(self._handle, self._state_status))
        or -127
    ) as integer
    if rc ~= 0 then
        return {
            ephemeral = {
                completed_generations = 0,
                completed_records = 0,
                refusals = 0,
                in_flight = 0,
            },
            durable = {
                completed_generations = 0,
                completed_records = 0,
                refusals = 0,
                in_flight = 0,
            },
            last_completed_unix_ns = 0,
        }, false, errors[rc] or ("native error " .. tostring(rc))
    end
    local raw = self._state_status[0] as RawStateStatus
    local function counters(
        generations: any, records: any, refusals: any, in_flight: any
    ): advisory_lock.StateStream
        return {
            completed_generations = (tonumber(generations) or 0) as integer,
            completed_records = (tonumber(records) or 0) as integer,
            refusals = (tonumber(refusals) or 0) as integer,
            in_flight = (tonumber(in_flight) or 0) as integer,
        }
    end
    return {
        ephemeral = counters(
            raw.eph_completed_generations,
            raw.eph_completed_records,
            raw.eph_refusals,
            raw.eph_in_flight
        ),
        durable = counters(
            raw.dur_completed_generations,
            raw.dur_completed_records,
            raw.dur_refusals,
            raw.dur_in_flight
        ),
        last_completed_unix_ns = (tonumber(raw.last_completed_unix_ns) or 0)
            as integer,
    }, true, ""
end

function Node:leader_for_view(era: integer, view: integer): integer
    assert(era >= 0, "advisory_lock: era must be non-negative")
    assert(view >= 0, "advisory_lock: view must be non-negative")
    check(
        (
            tonumber(
                native.lunet_lock_node_leader_for_view(
                    self._handle, era, view, self._leader, self._leader_known
                )
            ) or -127
        ) as integer
    )
    if (tonumber(self._leader_known[0]) or 0) == 0 then
        return -1
    end
    return (tonumber(self._leader[0]) or -1) as integer
end

function Node:outputs(): {Output}
    local outputs: {Output} = {}
    while true do
        local rc = (
            tonumber(
                native.lunet_lock_node_next(
                    self._handle,
                    self._kind,
                    self._to,
                    self._era,
                    self._view,
                    self._slot_hi,
                    self._slot_lo,
                    self._message_id,
                    MAX_DATAGRAM,
                    self._len,
                    self._buffer
                )
            ) or -127
        ) as integer
        check(rc)
        if rc == 0 then
            return outputs
        end
        local len = (tonumber(self._len[0]) or 0) as integer
        local slot_hi = (tonumber(self._slot_hi[0]) or 0) as integer
        local slot_lo = (tonumber(self._slot_lo[0]) or 0) as integer
        table.insert(
            outputs,
            {
                kind = output_kind((tonumber(self._kind[0]) or 0) as integer),
                replica = (tonumber(self._to[0]) or 0) as integer,
                era = (tonumber(self._era[0]) or 0) as integer,
                view = (tonumber(self._view[0]) or 0) as integer,
                slot = slot_hi * 4294967296 + slot_lo,
                message_id = ffi.string(self._message_id, MESSAGE_ID_BYTES),
                bytes = ffi.string(self._buffer, len),
            }
        )
    end
end

-- The graceful stop, run ON the reference runtime's teardown machinery:
-- the on_stop hook is the trigger, this FFI call is the implementation
-- (the uVR termination obligations host-side). The wire closes BEFORE
-- any marker write, then the five writes land in order: the Stopping
-- round, the view record, the sink drain to quiescence, the state tick
-- and flush, and the Stopped round (the architecture doc's "Time,
-- reincarnation, and durability" section states the order).
-- Synchronous and idempotent: a second call reports OK without
-- rewriting anything.
function Node:stop(): boolean
    if self._handle == nil then
        return true
    end
    return check(
        (tonumber(native.lunet_lock_node_stop(self._handle)) or -127) as integer
    )
end

function Node:close(): boolean
    if self._handle ~= nil then
        ffi.gc(self._handle, nil)
        native.lunet_lock_node_free(self._handle)
        self._handle = nil
    end
    return true
end

local M: advisory_lock = {}

-- The ABI member buffer carries explicit rows, one NUL-separated
-- "<transport-u32>:<identity-u128>:<system-u16>:<name>[:j]" entry per
-- member, in deployment-descriptor order. Descriptor order is the genesis
-- succession sequence; a ":j" suffix sits outside it and boots the joiner
-- way. Transport ids address endpoints; identities remain opaque u128 text.
local function pack_members(members: {cluster_config.ClusterNode}): string
    assert(#members >= 3, "advisory_lock: at least three members are required")
    local entries: {string} = {}
    for _, member in ipairs(members) do
        assert(
            member.id >= 1 and member.id <= 4294967295,
            "advisory_lock: membership transport must be a non-zero u32"
        )
        assert(
            cluster_config.identity_valid(member.identity),
            "advisory_lock: membership identity must be a non-zero u128 decimal string"
        )
        local entry = tostring(member.id)
            .. ":"
            .. member.identity
            .. ":"
            .. tostring(member.system)
            .. ":"
            .. member.name
        if not member.genesis then
            entry = entry .. ":j"
        end
        assert(
            entry:find("\0", 1, true) == nil, "advisory_lock: membership contains NUL"
        )
        table.insert(entries, entry)
    end
    return table.concat(entries, "\0")
end

local function node_record(handle: any): Node
    return {
        _handle = handle,
        _kind = ffi.new("uint32_t[1]") as {number},
        _to = ffi.new("uint32_t[1]") as {number},
        _era = ffi.new("uint32_t[1]") as {number},
        _view = ffi.new("uint32_t[1]") as {number},
        _slot_hi = ffi.new("uint32_t[1]") as {number},
        _slot_lo = ffi.new("uint32_t[1]") as {number},
        _message_id = ffi.new("uint8_t[?]", MESSAGE_ID_BYTES),
        _len = ffi.new("size_t[1]") as {number},
        _buffer = ffi.new("uint8_t[?]", MAX_DATAGRAM),
        _status = ffi.new("uint32_t[1]") as {number},
        _leader = ffi.new("uint32_t[1]") as {number},
        _leader_known = ffi.new("uint32_t[1]") as {number},
        _state_status = ffi.new("lunet_lock_state_status[1]") as {any},
        request = Node.request,
        bind_member = Node.bind_member,
        unbind_member = Node.unbind_member,
        reconfigure = Node.reconfigure,
        receive = Node.receive,
        idle = Node.idle,
        leader_timeout = Node.leader_timeout,
        recover = Node.recover,
        own_id = Node.own_id,
        status = Node.status,
        state_tick = Node.state_tick,
        state_status = Node.state_status,
        leader_for_view = Node.leader_for_view,
        outputs = Node.outputs,
        close = Node.close,
        stop = Node.stop,
    }
end

function M.new(
    members: {cluster_config.ClusterNode},
    own: string,
    cluster_text: string,
    state_path: string,
    journal_dir: string,
    journal_roll_bytes: integer
): Node
    local packed = pack_members(members)
    local cluster = cluster_words(cluster_text)
    assert(own:find("\0", 1, true) == nil, "advisory_lock: own member contains NUL")
    assert(
        state_path ~= "" and state_path:find("\0", 1, true) == nil,
        "advisory_lock: invalid state path"
    )
    assert(
        journal_dir:find("\0", 1, true) == nil,
        "advisory_lock: journal dir contains NUL"
    )
    assert(
        journal_roll_bytes >= 0,
        "advisory_lock: journal roll bytes must be non-negative"
    )
    local out = ffi.new("void*[1]") as {any}
    check(
        (
            tonumber(
                native.lunet_lock_node_new(
                    #packed,
                    packed,
                    #own,
                    own,
                    cluster[1],
                    cluster[2],
                    cluster[3],
                    cluster[4],
                    #state_path,
                    state_path,
                    #journal_dir,
                    journal_dir,
                    journal_roll_bytes,
                    out
                )
            ) or -127
        ) as integer
    )
    return node_record(ffi.gc(out[0], native.lunet_lock_node_free))
end

-- The AOF-backed mount: the committed transitions enqueue to the
-- write-behind AOF writer instead of the blocking journal. `aof_dir` is
-- required (the ABI refuses an empty directory rather than falling back to
-- the journal); `flush_ms` is the periodic fsync cadence, 0 fsyncing only
-- at roll and shutdown.
function M.new_aof(
    members: {cluster_config.ClusterNode},
    own: string,
    cluster_text: string,
    state_path: string,
    aof_dir: string,
    flush_ms: integer
): Node
    local packed = pack_members(members)
    local cluster = cluster_words(cluster_text)
    assert(own:find("\0", 1, true) == nil, "advisory_lock: own member contains NUL")
    assert(
        state_path ~= "" and state_path:find("\0", 1, true) == nil,
        "advisory_lock: invalid state path"
    )
    assert(
        aof_dir ~= "" and aof_dir:find("\0", 1, true) == nil,
        "advisory_lock: invalid AOF directory"
    )
    assert(flush_ms >= 0, "advisory_lock: AOF flush ms must be non-negative")
    local out = ffi.new("void*[1]") as {any}
    check(
        (
            tonumber(
                native.lunet_lock_node_new_aof(
                    #packed,
                    packed,
                    #own,
                    own,
                    cluster[1],
                    cluster[2],
                    cluster[3],
                    cluster[4],
                    #state_path,
                    state_path,
                    #aof_dir,
                    aof_dir,
                    flush_ms,
                    out
                )
            ) or -127
        ) as integer
    )
    return node_record(ffi.gc(out[0], native.lunet_lock_node_free))
end

-- The read-only information console: this build's own identity facts as
-- the native `version.properties` payload, parsed. The keys are `version`
-- (the release tag naming this build, or `unknown`), `sha`, `dirty`, and
-- `feature_shape`, all stamped at build time from git facts.
--
-- The native call takes NO node handle, so nothing reachable from here
-- writes protocol state; this map is the whole of the surface a
-- production build adds. The native side
-- answers the pull-style sizing call first, so the buffer is the size
-- the library itself reports.
function M.version_properties(): {string: string}
    local needed = ffi.new("size_t[1]") as {number}
    local probe = (
        tonumber(native.lunet_lock_version_properties(nil, 0, needed)) or -127
    ) as integer
    assert(
        probe == TOO_LARGE,
        "advisory_lock: the version properties sizing call reported " .. tostring(probe)
    )
    local size = needed[0] as integer
    local data = ffi.new("uint8_t[?]", size + 1) as any
    check(
        (tonumber(native.lunet_lock_version_properties(data, size + 1, needed)) or -127)
            as integer
    )
    local properties: {string: string} = {}
    for line in (ffi.string(data, size) as string):gmatch("[^\n]+") do
        local key, value = line:match("^([^=]+)=(.*)$")
        if key ~= nil and value ~= nil then
            properties[key] = value
        end
    end
    return properties
end

-- The two FFI calls with more than eight arguments are excluded from
-- tracing: LuaJIT's arm64 JIT compiles their on-stack argument area
-- incorrectly under GC pressure, which corrupts the callee's `out` pointer
-- and crashes at an ~20-60% rate on identical binaries (SIGSEGV/SIGBUS in
-- `lunet_lock_node_new+` and GC marking during `Node:outputs`). Trace exits
-- fall back to the interpreter, where the calls measure clean. The jit
-- module is a LuaJIT builtin with no Teal defs, so the type checker must
-- not resolve it as a module dependency; it is loaded dynamically.
local builtin = "ji" .. "t"
local ok, jit_any = pcall(require, builtin)
if ok then
    local record JitApi
        off: function(any, boolean)
    end
    local jit_module: JitApi = jit_any as JitApi
    jit_module.off(M.new, true)
    jit_module.off(Node.outputs, true)
end

return M
