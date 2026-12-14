-- The cluster deployment descriptor and THE live membership-addressing
-- scheme: a sparse, admin-assigned integer transport id -> {system,
-- identity, name, host, port, genesis} map, one flattened JSON object per
-- line (JSONL) so the file diffs and greps like a log, not a blob.
--
-- Contract:
-- - `id` is the host transport/address id, never a protocol identity.
--   `system` is the non-zero u128 host identifier (a decimal string,
--   the same text grammar as the identity) checked against the
--   marker on every boot. `identity` is the non-zero 128-bit genesis
--   identity in canonical decimal-string form; Lua numbers cannot hold
--   u128. Dirty boots mint an opaque replacement identity known only
--   through reincarnation, while transport rows remain keyed by `id`.
-- - Genesis lines carry identities shared identically by every replica's
--   descriptor. Transport ids and names are unique; identities are unique
--   within a descriptor so no two processes can claim one genesis life.
-- - The `genesis` field marks the deployment's founding membership. The
--   genesis lines (in line order) are the explicit genesis succession
--   sequence the core folds as the founding configuration
--   (`primary(v) = order[v mod N]` in the core); every replica must carry
--   the identical genesis lines. A member that joined a live cluster
--   through a committed reconfiguration is appended after the genesis lines
--   with `"genesis":false` — the descriptor relation between processes is a
--   superset with the new member appended and identical line order for
--   shared members. Running processes never reload the file; live members
--   learn a joining member's endpoint and identity through the admin
--   broadcast.
-- - The membership fingerprint (config.tl) is over the genesis lines only:
--   the deployment's identity is its founding membership, stable across
--   live superset growth and across reincarnations.
--
-- This module only reads/writes the deployment descriptor file; it never
-- opens sockets and stays pure for the test suite.

local record ClusterNode
    id: integer
    system: string
    identity: string
    name: string
    host: string
    port: integer
    genesis: boolean
end

local MAX_U128_TEXT = "340282366920938463463374607431768211455"

-- Whether a digits-only decimal text names a u128, zero included: the
-- range check every decimal u128 gate in the tree runs.
local function u128_digits_valid(text: string): boolean
    return #text < #MAX_U128_TEXT or (#text == #MAX_U128_TEXT and text <= MAX_U128_TEXT)
end

local function identity_valid(text: string): boolean
    if text:match("^[1-9][0-9]*$") == nil then
        return false
    end
    return u128_digits_valid(text)
end

-- The identity's 16-byte big-endian wire form, the same bytes the Rust
-- adapter's C ABI takes and the peer frames carry. Lua numbers are
-- doubles, so the conversion is byte-wise arithmetic, exact over the full
-- range: multiply the accumulator by ten per decimal digit (encode), or
-- divide by ten collecting remainders (decode).
local IDENTITY_LENGTH = 16

local function identity_bytes(text: string): string
    assert(
        identity_valid(text),
        "cluster_config: identity must be a non-zero u128 decimal string"
    )
    local buf: {integer} = {}
    for _ = 1, IDENTITY_LENGTH do
        buf[#buf + 1] = 0
    end
    for index = 1, #text do
        local carry = tonumber(text:sub(index, index), 10) as integer
        for position = IDENTITY_LENGTH, 1, -1 do
            local value = buf[position] * 10 + carry
            buf[position] = value % 256
            carry = math.floor(value / 256)
        end
    end
    return string.char(
        buf[1],
        buf[2],
        buf[3],
        buf[4],
        buf[5],
        buf[6],
        buf[7],
        buf[8],
        buf[9],
        buf[10],
        buf[11],
        buf[12],
        buf[13],
        buf[14],
        buf[15],
        buf[16]
    )
end

local function identity_text(bytes: string): string
    if #bytes ~= IDENTITY_LENGTH or bytes:find("[^%z]") == nil then
        return ""
    end
    local buf: {integer} = {bytes:byte(1, IDENTITY_LENGTH)}
    local digits: {integer} = {}
    local remaining = true
    while remaining do
        local carry = 0
        remaining = false
        for position = 1, IDENTITY_LENGTH do
            local value = carry * 256 + buf[position]
            buf[position] = math.floor(value / 10)
            if buf[position] > 0 then
                remaining = true
            end
            carry = value % 10
        end
        digits[#digits + 1] = carry
    end
    local text = ""
    for index = #digits, 1, -1 do
        text = text .. tostring(digits[index])
    end
    return text
end

local function ipv4(host: string): boolean
    local count = 0
    for part in host:gmatch("[^.]+") do
        if part:find("[^0-9]") ~= nil or #part == 0 or #part > 3 then
            return false
        end
        local value = tonumber(part)
        if
            value == nil
            or value < 0
            or value > 255
            or (#part > 1 and part:sub(1, 1) == "0")
        then
            return false
        end
        count = count + 1
    end
    return count == 4 and host:find("%.") ~= nil
end

-- Minimal single-line JSON encode/decode restricted to this record's seven
-- known keys. No general JSON support is needed (or wanted): a fixed,
-- typed schema keeps this module dependency-free and trivially auditable.
local function encode_line(node: ClusterNode): string
    return string.format(
        '{"id":%d,"system":%s,"identity":%s,"name":%s,"host":%s,"port":%d,"genesis":%s}',
        node.id,
        string.format("%q", node.system),
        string.format("%q", node.identity),
        string.format("%q", node.name),
        string.format("%q", node.host),
        node.port,
        node.genesis and "true" or "false"
    )
end

local function parse_line(line: string, line_no: integer): ClusterNode
    local id_text = line:match('"id"%s*:%s*(%d+)')
    local system_text = line:match('"system"%s*:%s*"([0-9]+)"')
    local identity_field = line:match('"identity"%s*:%s*"([^"]*)"')
    local name_text = line:match('"name"%s*:%s*"([^"]*)"')
    local host_text = line:match('"host"%s*:%s*"([^"]*)"')
    local port_text = line:match('"port"%s*:%s*(%d+)')
    local genesis_text = line:match('"genesis"%s*:%s*(%a+)')
    assert(
        id_text ~= nil
            and system_text ~= nil
            and identity_field ~= nil
            and name_text ~= nil
            and host_text ~= nil
            and port_text ~= nil
            and genesis_text ~= nil,
        "cluster_config: line "
            .. tostring(line_no)
            .. ' must be {"id":N,"system":"N","identity":"N","name":"...","host":"...","port":N,"genesis":bool}'
    )
    assert(
        genesis_text == "true" or genesis_text == "false",
        "cluster_config: line " .. tostring(line_no) .. " genesis must be true or false"
    )
    local id = tonumber(id_text) as integer
    local system = system_text
    local port = tonumber(port_text) as integer
    assert(
        id >= 1 and id <= 4294967295,
        "cluster_config: line " .. tostring(line_no) .. " id must be a non-zero u32"
    )
    assert(
        identity_valid(system_text),
        "cluster_config: line "
            .. tostring(line_no)
            .. " system must be a non-zero u128 decimal string"
    )
    assert(
        identity_valid(identity_field),
        "cluster_config: line "
            .. tostring(line_no)
            .. " identity must be a non-zero u128 decimal string"
    )
    assert(
        name_text:match("^[%w_-]+$") ~= nil,
        "cluster_config: line " .. tostring(line_no) .. " name must be [%w_-]+"
    )
    assert(
        ipv4(host_text),
        "cluster_config: line " .. tostring(line_no) .. " host must be literal IPv4"
    )
    assert(
        port >= 1 and port <= 65535,
        "cluster_config: line " .. tostring(line_no) .. " port must be 1..65535"
    )
    return {
        id = id,
        system = system,
        identity = identity_field,
        name = name_text,
        host = host_text,
        port = port,
        genesis = genesis_text == "true",
    }
end

-- Parses JSONL text: one node per non-blank, non-comment (#...) line.
-- Rejects duplicate transport ids, systems, names and identities. Recycling
-- any of them across deployments would alias an addressing row or a life.
local function parse_jsonl(text: string): {ClusterNode}
    local nodes: {ClusterNode} = {}
    local seen_ids: {integer: boolean} = {}
    local seen_systems: {string: boolean} = {}
    local seen_names: {string: boolean} = {}
    local seen_identities: {string: boolean} = {}
    local line_no = 0
    for line in (text .. "\n"):gmatch("([^\n]*)\n") do
        line_no = line_no + 1
        local trimmed = line:match("^%s*(.-)%s*$")
        if trimmed ~= "" and trimmed:sub(1, 1) ~= "#" then
            local node = parse_line(trimmed, line_no)
            assert(
                not seen_ids[node.id]
                    and not seen_systems[node.system]
                    and not seen_names[node.name]
                    and not seen_identities[node.identity],
                "cluster_config: duplicate id, system, name or identity at line "
                    .. tostring(line_no)
            )
            seen_ids[node.id] = true
            seen_systems[node.system] = true
            seen_names[node.name] = true
            seen_identities[node.identity] = true
            table.insert(nodes, node)
        end
    end
    assert(#nodes > 0, "cluster_config: at least one node is required")
    return nodes
end

-- The genesis succession: the descriptor's genesis lines, in line order.
-- This is the founding membership every replica must carry identically and
-- the order the core folds as the genesis configuration.
--
-- The ruling (docs/src/decisions.md): a cluster never runs with fewer than
-- three VOTING members. In a descriptor the genesis flag IS the voting
-- weight -- genesis lines fold at weight 1 and a post-genesis line is an
-- addressing row at weight 0, contributing nothing to a quorum -- so the
-- genesis count and the voting count are the same count here, and this one
-- assert is the boot-time floor. A descriptor cannot express a demoted
-- member, so the running floor is enforced where weights do exist: on the
-- committed reconfiguration (the adapter's reconfigure guard) and in the
-- membership model that records it (snapshot.tl's apply_change).
local VOTING_MINIMUM: integer = 3

local function genesis_members(nodes: {ClusterNode}): {ClusterNode}
    local genesis: {ClusterNode} = {}
    for _, node in ipairs(nodes) do
        if node.genesis then
            table.insert(genesis, node)
        end
    end
    assert(
        #genesis >= VOTING_MINIMUM,
        "cluster_config: at least "
            .. tostring(VOTING_MINIMUM)
            .. " genesis (voting) members are required; a cluster with fewer cannot commit a quorum"
    )
    return genesis
end

-- The superset relation between two deployments' descriptors: every genesis
-- line of the second appears, in order, as a line of the first (transport id,
-- system, identity, name and endpoint identical). A live superset growth
-- appends joining members; shared lines never move or change.
local function superset_of(larger: {ClusterNode}, smaller: {ClusterNode}): boolean
    local cursor = 1
    for _, node in ipairs(smaller) do
        local found = false
        while cursor <= #larger and not found do
            local candidate = larger[cursor]
            cursor = cursor + 1
            if
                candidate.id == node.id
                and candidate.system == node.system
                and candidate.identity == node.identity
                and candidate.name == node.name
                and candidate.host == node.host
                and candidate.port == node.port
            then
                found = true
            end
        end
        if not found then
            return false
        end
    end
    return true
end

local function encode_jsonl(nodes: {ClusterNode}): string
    local lines: {string} = {}
    for _, node in ipairs(nodes) do
        table.insert(lines, encode_line(node))
    end
    return table.concat(lines, "\n") .. "\n"
end

return {
    ClusterNode = ClusterNode,
    u128_digits_valid = u128_digits_valid,
    identity_valid = identity_valid,
    identity_bytes = identity_bytes,
    identity_text = identity_text,
    parse_jsonl = parse_jsonl,
    encode_jsonl = encode_jsonl,
    encode_line = encode_line,
    genesis_members = genesis_members,
    superset_of = superset_of,
}
