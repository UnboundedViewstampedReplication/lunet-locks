-- The cluster membership snapshot: a new LAL peer kind alongside the VRR
-- and application packets, the era-qualified request/response pair, the
-- era+slot total comparison, the weighted quorum over agreeing snapshots,
-- and the membership sidecar codec. Pure: no sockets, no FFI, no clock --
-- the whole contract is testable without a runtime.
--
-- Contract:
-- - Snapshots are ADVISORY evidence and never a consensus mechanism:
--   safety stays with the replicated configuration commands. A discovered
--   configuration is adopted in memory and feeds the existing fenced-boot
--   path; nothing here bypasses a gate.
-- - The wire payloads are strict, fixed-shape, big-endian, and small. A
--   payload that does not decode exactly is dropped, never partially
--   applied. The response carries era, slot, members {id, system,
--   identity, weight, endpoint} and nothing else; the deployment
--   fingerprint rides the peer envelope (a foreign fingerprint drops
--   without ceremony at the receive boundary, not here).
-- - `era` is the host membership model's configuration generation: a
--   monotone counter that starts at 0 over the deployment descriptor and
--   advances exactly once per reconfiguration commit the node itself
--   drives, and by adoption whenever an observed snapshot is newer. The
--   core's folded configuration remains the commit truth; a lagging host
--   model catches up from the snapshot + commit pair and never regresses.
-- - `slot` is the log slot at which that configuration was chosen: the
--   establishing operation's entry slot, captured from the reconfiguration
--   drive's own sends. The genesis configuration is slot 0. Era plus slot
--   make the up-to-dateness comparison total.
-- - Quorum arithmetic follows the deployment's weight rules: the
--   threshold is half the configuration's total weight plus one, and the
--   sum is taken over the AGREEING responders' weights. Weight-0 learners'
--   snapshots are collected but contribute nothing, so they never satisfy
--   a quorum.
-- - The sidecar is the lazy write-behind target next to the incarnation
--   marker: one JSONL header line, then one member line per member. It is
--   written on a routine tick, never on the message hot path; its last
--   bytes may be lost on power loss (documented loss window) and nothing
--   depends on it for safety. The marker's bump semantics are untouched.

local record SnapshotMember
    id: integer
    system: string
    identity: string
    weight: integer
    endpoint: string
end

local record Snapshot
    era: integer
    slot: integer
    members: {SnapshotMember}
end

local SNAPSHOT_REQUEST = "\1"
local SNAPSHOT_RESPONSE = "\2"
-- The core bounds a configuration's membership at MAX_MEMBERS = 16
-- (`uvr-core/src/configuration.rs`); a snapshot carries at most that.
local MAX_MEMBERS = 16
local MAX_U32 = 4294967295
local MAX_U16 = 65535
local U32_BASE = 4294967296

local cluster_config = require("cluster_config")
local config = require("config")
local word_codec = require("word_codec")

local function valid_member(
    id: integer, system: string, identity: string, weight: integer, endpoint: string
): boolean
    if
        id < 1
        or id > MAX_U32
        or not cluster_config.identity_valid(system)
        or not cluster_config.identity_valid(identity)
        or weight < 0
        or weight > MAX_U32
    then
        return false
    end
    local ok = pcall(function() config.endpoint(endpoint) end)
    return ok
end

-- The request is one tag byte: the requester needs no state of its own;
-- every responder answers from its current membership model.
local function encode_request(): string
    return SNAPSHOT_REQUEST
end

local function decode_request(payload: string): boolean
    return payload == SNAPSHOT_REQUEST
end

-- Members ride in canonical order: strictly ascending ids, unique. One
-- shape per membership, no second representation to reconcile.
local function canonical(members: {SnapshotMember}): boolean
    local previous = -1
    for _, member in ipairs(members) do
        if member.id <= previous then
            return false
        end
        previous = member.id
    end
    return true
end

local function encode_response(snap: Snapshot): string
    assert(snap.era >= 0 and snap.era <= MAX_U32, "snapshot: era must be a u32")
    assert(snap.slot >= 0, "snapshot: slot must be non-negative")
    assert(
        #snap.members >= 1 and #snap.members <= MAX_MEMBERS,
        "snapshot: membership must carry 1..16 members"
    )
    assert(canonical(snap.members), "snapshot: members must ascend by id")
    local encoded = SNAPSHOT_RESPONSE
        .. word_codec.u32_bytes(snap.era)
        .. word_codec.u32_bytes(math.floor(snap.slot / U32_BASE))
        .. word_codec.u32_bytes(snap.slot % U32_BASE)
        .. word_codec.u16_bytes(#snap.members)
    for _, member in ipairs(snap.members) do
        assert(
            valid_member(
                member.id,
                member.system,
                member.identity,
                member.weight,
                member.endpoint
            ),
            "snapshot: invalid member "
                .. tostring(member.id)
                .. " (system "
                .. tostring(member.system)
                .. ", identity "
                .. member.identity
                .. ", weight "
                .. tostring(member.weight)
                .. ", endpoint "
                .. member.endpoint
                .. ")"
        )
        assert(#member.endpoint <= MAX_U16, "snapshot: endpoint too long")
        encoded = encoded
            .. word_codec.u32_bytes(member.id)
            .. cluster_config.identity_bytes(member.system)
            .. cluster_config.identity_bytes(member.identity)
            .. word_codec.u32_bytes(member.weight)
            .. word_codec.u16_bytes(#member.endpoint)
            .. member.endpoint
    end
    return encoded
end

local function decode_response(payload: string): (boolean, Snapshot)
    local nothing: Snapshot = {era = 0, slot = 0, members = {}}
    if #payload < 1 + 4 + 8 + 2 or payload:sub(1, 1) ~= SNAPSHOT_RESPONSE then
        return false, nothing
    end
    local era = word_codec.parse_u32(payload:sub(2, 5))
    local slot = word_codec.parse_u32(
        payload:sub(6, 9)
    ) * U32_BASE + word_codec.parse_u32(payload:sub(10, 13))
    local count = word_codec.parse_u16(payload:sub(14, 15))
    if count < 1 or count > MAX_MEMBERS then
        return false, nothing
    end
    local members: {SnapshotMember} = {}
    local cursor = 16
    local previous = -1
    for _ = 1, count do
        if #payload < cursor + 4 + 16 + 16 + 4 + 2 then
            return false, nothing
        end
        local id = word_codec.parse_u32(payload:sub(cursor, cursor + 3))
        local system = cluster_config.identity_text(
            payload:sub(cursor + 4, cursor + 19)
        )
        local identity = cluster_config.identity_text(
            payload:sub(cursor + 20, cursor + 35)
        )
        local weight = word_codec.parse_u32(payload:sub(cursor + 36, cursor + 39))
        local endpoint_len = word_codec.parse_u16(payload:sub(cursor + 40, cursor + 41))
        local endpoint_start = cursor + 42
        if #payload < endpoint_start - 1 + endpoint_len then
            return false, nothing
        end
        local endpoint = payload:sub(endpoint_start, endpoint_start - 1 + endpoint_len)
        cursor = endpoint_start + endpoint_len
        if
            id <= previous or not valid_member(id, system, identity, weight, endpoint)
        then
            return false, nothing
        end
        previous = id
        table.insert(
            members,
            {
                id = id,
                system = system,
                identity = identity,
                weight = weight,
                endpoint = endpoint,
            }
        )
    end
    if cursor ~= #payload + 1 then
        return false, nothing
    end
    return true, {era = era, slot = slot, members = members}
end

-- The up-to-dateness comparison: era plus slot, lexicographic -- every
-- configuration knows the slot at which it was chosen, so the pair is
-- total. `newer(a, b)` is true when the first names a configuration the
-- second does not cover yet.
local function newer(
    era: integer, slot: integer, own_era: integer, own_slot: integer
): boolean
    return era > own_era or (era == own_era and slot > own_slot)
end

-- Two snapshots agree when they name the same configuration: the same
-- era, the same choosing slot, and the same member set in the same
-- canonical order.
local function agreeing(a: Snapshot, b: Snapshot): boolean
    if a.era ~= b.era or a.slot ~= b.slot or #a.members ~= #b.members then
        return false
    end
    for index, member in ipairs(a.members) do
        local other = b.members[index]
        if
            other == nil
            or member.id ~= other.id
            or member.system ~= other.system
            or member.identity ~= other.identity
            or member.weight ~= other.weight
            or member.endpoint ~= other.endpoint
        then
            return false
        end
    end
    return true
end

local function member_weight(members: {SnapshotMember}, id: integer): integer
    for _, member in ipairs(members) do
        if member.id == id then
            return member.weight
        end
    end
    return -1
end

-- The member's system as the membership model carries it. Non-join admin
-- verbs carry no system on the wire: the target's system is resolved from
-- the model here, the same facts every adopted and disseminated snapshot
-- preserves. An id the model does not know yields "" and the adapter's
-- reconfigure gate refuses the verb at the drive, exactly like a member
-- the configuration does not know.
local function member_system(members: {SnapshotMember}, id: integer): string
    for _, member in ipairs(members) do
        if member.id == id then
            return member.system
        end
    end
    return ""
end

-- The weighted majority the deployment's configurations vote with
-- (`WeightedMajority`): the threshold is half the total weight plus one,
-- and the sum runs over the responders whose snapshots agree. A weight-0
-- learner's agreement is collected and contributes nothing, so learners
-- never satisfy a quorum.
local function quorum_reached(
    members: {SnapshotMember}, responded: {integer: boolean}
): boolean
    local total = 0
    for _, member in ipairs(members) do
        total = total + member.weight
    end
    local threshold = math.floor(total / 2) + 1
    local sum = 0
    for _, member in ipairs(members) do
        if responded[member.id] then
            sum = sum + member.weight
        end
    end
    return sum >= threshold
end

-- The boot state a node's descriptor gives it: era 1 (the founding
-- configuration the core folds, chosen at slot 0), the descriptor's
-- GENESIS lines in line order at weight 1. A post-genesis descriptor line
-- is an addressing row, not a membership fact: the node can talk to the
-- member, and snapshots and dissemination teach whether it is still in
-- the live configuration and at what weight.
local function descriptor_model(nodes: {cluster_config.ClusterNode}): Snapshot
    local members: {SnapshotMember} = {}
    for _, node in ipairs(nodes) do
        if node.genesis then
            table.insert(
                members,
                {
                    id = node.id,
                    system = node.system,
                    identity = node.identity,
                    weight = 1,
                    endpoint = node.host .. ":" .. tostring(node.port),
                }
            )
        end
    end
    table.sort(
        members,
        function(a: SnapshotMember, b: SnapshotMember): boolean return a.id < b.id end
    )
    return {era = 1, slot = 0, members = members}
end

local function sorted(members: {SnapshotMember}): {SnapshotMember}
    local copy: {SnapshotMember} = {}
    for _, member in ipairs(members) do
        table.insert(copy, member)
    end
    table.sort(
        copy,
        function(a: SnapshotMember, b: SnapshotMember): boolean return a.id < b.id end
    )
    return copy
end

-- The leader-side application of one committed admin verb to the
-- membership model: a join appends the member at weight 0 (additive and
-- idempotent), an increment promotes it to a voter, a decrement returns
-- it to weight 0, and a leave removes it. Refused changes report false
-- and touch nothing.
--
-- The ruling (docs/src/decisions.md): a cluster never runs with fewer than
-- three VOTING members. The leader refuses a floor-crossing verb at
-- admission, BEFORE the adapter drive: `crosses_the_floor` below is the
-- host's own authority over its membership model, so a decrement of a
-- voter and a leave of a voter are refused before the adapter is ever
-- asked, never inherited from the adapter's after-the-fact refusal. A
-- member already at weight 0 is not a voter and its departure moves the
-- count not at all, so it proceeds. The adapter holds the same floor at
-- its reconfigure gate (defence in depth: a lagging model admits, the
-- core's folded configuration still refuses), and the model's recorder
-- (`apply_change`) refuses a floor-crossing change as its own invariant:
-- the model never records a sub-three configuration, whatever path
-- reaches it.
local VOTING_MINIMUM: integer = 3

local function voting_members(members: {SnapshotMember}): integer
    local voting = 0
    for _, member in ipairs(members) do
        if member.weight > 0 then
            voting = voting + 1
        end
    end
    return voting
end

-- The admission predicate: true when the verb must be refused before the
-- adapter drive -- a departure or demotion of a voter at or below the
-- voting minimum would leave fewer than three voters.
local function crosses_the_floor(
    members: {SnapshotMember}, action: string, id: integer
): boolean
    if action ~= "decrement" and action ~= "leave" then
        return false
    end
    local is_voter = false
    for _, member in ipairs(members) do
        if member.id == id then
            is_voter = member.weight > 0
        end
    end
    return is_voter and voting_members(members) <= VOTING_MINIMUM
end

local function apply_change(
    members: {SnapshotMember},
    action: string,
    id: integer,
    system: string,
    identity: string,
    endpoint: string
): (boolean, {SnapshotMember})
    if crosses_the_floor(members, action, id) then
        return false, members
    end
    local updated: {SnapshotMember} = {}
    local exists = false
    for _, member in ipairs(members) do
        if member.id == id then
            exists = true
        else
            table.insert(updated, member)
        end
    end
    if action == "join" then
        if exists or not valid_member(id, system, identity, 0, endpoint) then
            return false, members
        end
        table.insert(
            updated,
            {
                id = id,
                system = system,
                identity = identity,
                weight = 0,
                endpoint = endpoint,
            }
        )
        return true, sorted(updated)
    elseif action == "increment" then
        if not exists then
            return false, members
        end
        local existing = members[1]
        for _, member in ipairs(members) do
            if member.id == id then
                existing = member
            end
        end
        table.insert(
            updated,
            {
                id = id,
                system = existing.system,
                identity = existing.identity,
                weight = 1,
                endpoint = existing.endpoint,
            }
        )
        return true, sorted(updated)
    elseif action == "decrement" then
        if not exists then
            return false, members
        end
        local existing = members[1]
        for _, member in ipairs(members) do
            if member.id == id then
                existing = member
            end
        end
        table.insert(
            updated,
            {
                id = id,
                system = existing.system,
                identity = existing.identity,
                weight = 0,
                endpoint = existing.endpoint,
            }
        )
        return true, sorted(updated)
    elseif action == "leave" then
        if not exists then
            return false, members
        end
        return true, sorted(updated)
    else
        return false, members
    end
end

-- The membership sidecar next to the incarnation marker: line 1 is the
-- header `{"format":"membership-sidecar","era":N,"slot":N}`, then one
-- line per member `{"id":N,"system":N,"identity":"N","weight":N,"endpoint":"host:port"}`
-- in canonical ascending-transport order. Written atomically (temporary
-- file, rename); read back strictly at boot, and a sidecar that does not
-- parse is ignored entirely -- the node falls back to its descriptor and
-- re-learns through discovery.
local function encode_sidecar(snap: Snapshot): string
    assert(
        snap.era >= 0 and snap.era <= MAX_U32 and snap.slot >= 0,
        "snapshot: invalid sidecar generation"
    )
    assert(canonical(snap.members), "snapshot: members must ascend by id")
    local lines: {string} = {
        string.format(
            '{"format":"membership-sidecar","era":%d,"slot":%d}', snap.era, snap.slot
        ),
    }
    for _, member in ipairs(snap.members) do
        table.insert(
            lines,
            string.format(
                '{"id":%d,"system":%s,"identity":%s,"weight":%d,"endpoint":%s}',
                member.id,
                string.format("%q", member.system),
                string.format("%q", member.identity),
                member.weight,
                string.format("%q", member.endpoint)
            )
        )
    end
    return table.concat(lines, "\n") .. "\n"
end

local function parse_sidecar_member(line: string, line_no: integer): SnapshotMember
    local id_text = line:match('"id"%s*:%s*(%d+)')
    local system_text = line:match('"system"%s*:%s*"([0-9]+)"')
    local identity_text = line:match('"identity"%s*:%s*"([^"]*)"')
    local weight_text = line:match('"weight"%s*:%s*(%d+)')
    local endpoint_text = line:match('"endpoint"%s*:%s*"([^"]*)"')
    assert(
        id_text ~= nil
            and system_text ~= nil
            and identity_text ~= nil
            and weight_text ~= nil
            and endpoint_text ~= nil,
        "snapshot: sidecar line "
            .. tostring(line_no)
            .. ' must be {"id":N,"system":"N","identity":"N","weight":N,"endpoint":"host:port"}'
    )
    local id = tonumber(id_text) as integer
    local system = system_text
    local weight = tonumber(weight_text) as integer
    assert(
        valid_member(id, system, identity_text, weight, endpoint_text),
        "snapshot: sidecar line " .. tostring(line_no) .. " carries an invalid member"
    )
    return {
        id = id,
        system = system,
        identity = identity_text,
        weight = weight,
        endpoint = endpoint_text,
    }
end

local function decode_sidecar(text: string): (boolean, Snapshot)
    local nothing: Snapshot = {era = 0, slot = 0, members = {}}
    local lines: {string} = {}
    for line in (text .. "\n"):gmatch("([^\n]*)\n") do
        local trimmed = line:match("^%s*(.-)%s*$")
        if trimmed ~= "" then
            table.insert(lines, trimmed)
        end
    end
    if #lines < 2 then
        return false, nothing
    end
    local format = lines[1]:match('"format"%s*:%s*"([^"]*)"')
    local era_text = lines[1]:match('"era"%s*:%s*(%d+)')
    local slot_text = lines[1]:match('"slot"%s*:%s*(%d+)')
    if format ~= "membership-sidecar" or era_text == nil or slot_text == nil then
        return false, nothing
    end
    local era = tonumber(era_text) as integer
    local slot = tonumber(slot_text) as integer
    if era > MAX_U32 then
        return false, nothing
    end
    local members: {SnapshotMember} = {}
    for index = 2, #lines do
        local member = parse_sidecar_member(lines[index], index)
        if #members > 0 and member.id <= members[#members].id then
            return false, nothing
        end
        table.insert(members, member)
    end
    if #members > MAX_MEMBERS then
        return false, nothing
    end
    return true, {era = era, slot = slot, members = members}
end

return {
    Snapshot = Snapshot,
    SnapshotMember = SnapshotMember,
    SNAPSHOT_REQUEST = SNAPSHOT_REQUEST,
    SNAPSHOT_RESPONSE = SNAPSHOT_RESPONSE,
    MAX_MEMBERS = MAX_MEMBERS,
    encode_request = encode_request,
    decode_request = decode_request,
    encode_response = encode_response,
    decode_response = decode_response,
    newer = newer,
    agreeing = agreeing,
    member_weight = member_weight,
    member_system = member_system,
    quorum_reached = quorum_reached,
    voting_members = voting_members,
    crosses_the_floor = crosses_the_floor,
    VOTING_MINIMUM = VOTING_MINIMUM,
    descriptor_model = descriptor_model,
    apply_change = apply_change,
    encode_sidecar = encode_sidecar,
    decode_sidecar = decode_sidecar,
}
