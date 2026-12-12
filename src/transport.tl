local MAX_DATAGRAM = 65507
local PEER_MAGIC = "\0LUNET_ADVISORY_LOCK_PEER\0"
local PEER_VRR = "\1"
local PEER_APPLICATION = "\2"
-- The membership snapshot pair (era-qualified boot-time discovery and
-- post-commit dissemination): the request is one tag byte, the response
-- era+slot+members. See `snapshot.tl` for the payload shapes.
local PEER_SNAPSHOT = "\3"
local FORWARD_REQUEST = "\1"
local FORWARD_RESPONSE = "\2"
local FORWARD_NOT_LEADER = "\3"
local MESSAGE_ID_BYTES = 16
local MAX_U32 = 4294967295
local MEMBERSHIP_FINGERPRINT_HEX_BYTES = 16
local PEER_HEADER_BYTES = #PEER_MAGIC + 1 + MEMBERSHIP_FINGERPRINT_HEX_BYTES

local cluster_config = require("cluster_config")

local function endpoint_key(host: string, port: integer): string
    return host .. ":" .. tostring(port)
end

-- Peer sources are authenticated against the deployment descriptor's
-- endpoints: a datagram from an unlisted host:port never reaches the
-- fingerprint gate.
local function source_is_member(
    host: string, port: integer, members: {cluster_config.ClusterNode}
): boolean
    local source = endpoint_key(host, port)
    for _, member in ipairs(members) do
        if member.host .. ":" .. tostring(member.port) == source then
            return true
        end
    end
    return false
end

local function valid_fingerprint(fingerprint: string): boolean
    return #fingerprint == MEMBERSHIP_FINGERPRINT_HEX_BYTES
        and fingerprint:find("[^0-9a-f]") == nil
end

local function encode_peer(kind: string, fingerprint: string, payload: string): string
    assert(
        kind == PEER_VRR or kind == PEER_APPLICATION or kind == PEER_SNAPSHOT,
        "transport: invalid peer packet kind"
    )
    assert(valid_fingerprint(fingerprint), "transport: invalid membership fingerprint")
    assert(
        #payload + PEER_HEADER_BYTES <= MAX_DATAGRAM,
        "transport: peer payload exceeds UDP limit"
    )
    return PEER_MAGIC .. kind .. fingerprint .. payload
end

local function decode_peer(packet: string): (boolean, string, string, string)
    if #packet < PEER_HEADER_BYTES or packet:sub(1, #PEER_MAGIC) ~= PEER_MAGIC then
        return false, "", "", ""
    end
    local kind = packet:sub(#PEER_MAGIC + 1, #PEER_MAGIC + 1)
    local fingerprint = packet:sub(
        #PEER_MAGIC + 2, #PEER_MAGIC + 1 + MEMBERSHIP_FINGERPRINT_HEX_BYTES
    )
    if
        (kind ~= PEER_VRR and kind ~= PEER_APPLICATION and kind ~= PEER_SNAPSHOT)
        or not valid_fingerprint(fingerprint)
    then
        return false, "", "", ""
    end
    return true, kind, fingerprint, packet:sub(PEER_HEADER_BYTES + 1)
end

-- A redirect is deliberately a small fixed-size application packet. It carries
-- no leader id: every replica maps the supplied era+view to its leader id
-- through the local replica adapter and the deployment descriptor.
local function u32_bytes(value: integer): string
    return string.char(
        math.floor(value / 16777216) % 256,
        math.floor(value / 65536) % 256,
        math.floor(value / 256) % 256,
        value % 256
    )
end

local function parse_u32(bytes: string): integer
    return (
        (bytes:byte(1) or 0) * 16777216 + (bytes:byte(2) or 0) * 65536 + (
            bytes:byte(3) or 0
        ) * 256 + (bytes:byte(4) or 0)
    ) as integer
end

local function encode_not_leader(
    message_id: string, era: integer, view: integer
): string
    assert(#message_id == MESSAGE_ID_BYTES, "transport: invalid redirect message ID")
    assert(
        era >= 0 and era <= MAX_U32 and era == math.floor(era),
        "transport: invalid redirect era"
    )
    assert(
        view >= 0 and view <= MAX_U32 and view == math.floor(view),
        "transport: invalid redirect view"
    )
    return FORWARD_NOT_LEADER .. message_id .. u32_bytes(era) .. u32_bytes(view)
end

local function decode_not_leader(payload: string): (boolean, string, integer, integer)
    if
        #payload ~= 1 + MESSAGE_ID_BYTES + 4 + 4
        or payload:sub(1, 1) ~= FORWARD_NOT_LEADER
    then
        return false, "", 0, 0
    end
    local era = parse_u32(payload:sub(2 + MESSAGE_ID_BYTES, 1 + MESSAGE_ID_BYTES + 4))
    local view = parse_u32(
        payload:sub(2 + MESSAGE_ID_BYTES + 4, 1 + MESSAGE_ID_BYTES + 4 + 4)
    )
    return true, payload:sub(2, 1 + MESSAGE_ID_BYTES), era, view
end

local function valid_not_leader(
    expected_source: integer, actual_source: integer
): boolean
    return expected_source >= 0 and actual_source == expected_source
end

-- The `Reincarnate` announcement's header tag and body discriminant: the
-- discriminant mirrors the tag and is written before the body fields.
local REINCARNATION_TAG = 13

-- The core's exact frame: a 20-byte big-endian (tag, era, view, slot)
-- header, a 1-byte body discriminant (= tag), a u16 system, a one-byte
-- present flag (0 = no old identity, 1 = present), an optional
-- sixteen-byte opaque identity, a sixteen-byte new identity, and u64
-- committed/prepared slots. Transport ids never appear. The lengths are
-- pinned by the core's own round-trip test: 56 bytes without the old
-- identity, 72 with it.
local REINCARNATION_BYTES = 56
local REINCARNATION_WITH_OLD_BYTES = 72

-- A lawful old identity is a non-zero opaque u128 decimal string.
local function identity_lawful(identity: string): boolean
    return identity:match("^[1-9][0-9]*$") ~= nil
end

-- The `{system, old}` fields inside a `Reincarnate` announcement. The
-- system keys reincarnation; `old` is opaque and has no transport id to
-- remap. Source attribution stays with the descriptor's endpoint row.
local function reincarnation(payload: string): (boolean, integer, string)
    if #payload ~= REINCARNATION_BYTES and #payload ~= REINCARNATION_WITH_OLD_BYTES then
        return false, 0, ""
    end
    if parse_u32(payload:sub(1, 4)) ~= REINCARNATION_TAG then
        return false, 0, ""
    end
    if payload:byte(21) ~= REINCARNATION_TAG then
        return false, 0, ""
    end
    local system = ((payload:byte(22) or 0) * 256 + (payload:byte(23) or 0)) as integer
    if system < 1 or system > 65535 then
        return false, 0, ""
    end
    local old = ""
    if #payload == REINCARNATION_WITH_OLD_BYTES then
        if payload:byte(24) ~= 0 and payload:byte(24) ~= 1 then
            return false, 0, ""
        end
        old = payload:byte(24) == 1
            and cluster_config.identity_text(payload:sub(25, 40)) or ""
        if not identity_lawful(old) then
            return false, 0, ""
        end
    elseif payload:byte(24) ~= 0 then
        return false, 0, ""
    end
    return true, system, old
end

-- The one-outstanding refusal's name, spelled once in the tree. A client
-- connection holds one outstanding command: a second command bearing a
-- DIFFERENT `message_id` is refused by name on the same socket and never
-- queued behind the first, because the command-to-socket nexus holds exactly
-- one entry per connection and a second would make the reply's socket
-- ambiguous.
local CLIENT_REQUEST_OUTSTANDING = "request_outstanding"

-- The command's UUID as the client wrote it: the text form the client
-- recognises its own command by, which is what a refusal must quote back.
local function message_id_text(json: string): string
    local uuid = json:match('"message_id"%s*:%s*"([0-9a-fA-F%-]+)"')
    assert(uuid ~= nil and #uuid == 36, "transport: request has no UUID message_id")
    return uuid
end

-- The one-outstanding decision, a pure function of the connection's
-- outstanding uuid and the arriving command's. A re-send of the uuid already
-- outstanding is admitted: a retry attaches to the entry already held rather
-- than opening a second one, so it is not a second outstanding request.
local function one_outstanding(
    outstanding: string, message_id: string
): (boolean, string)
    if outstanding == "" or outstanding == message_id then
        return true, ""
    end
    return false, CLIENT_REQUEST_OUTSTANDING
end

-- The refusal line: the protocol's own error shape, naming the refused
-- command's uuid so the client can tell which of its commands was refused
-- and which is still in flight on the socket.
local function encode_outstanding_refusal(message_id: string): string
    return '{"error":"'
        .. CLIENT_REQUEST_OUTSTANDING
        .. '","message_id":"'
        .. message_id
        .. '"}'
end

local function feed_ndjson(
    buffer: string, chunk: string, max_size: integer
): ({string}, string)
    assert(
        max_size > 0 and max_size <= MAX_DATAGRAM, "transport: invalid message limit"
    )
    local pending = buffer .. chunk
    local messages: {string} = {}
    while true do
        local newline = pending:find("\n", 1, true)
        if newline == nil then
            assert(
                #pending <= max_size, "transport: incomplete request exceeds UDP limit"
            )
            return messages, pending
        end
        local message = pending:sub(1, newline - 1)
        pending = pending:sub(newline + 1)
        if message:sub(-1) == "\r" then
            message = message:sub(1, -2)
        end
        assert(
            #message > 0 and #message <= max_size,
            "transport: invalid NDJSON request size"
        )
        table.insert(messages, message)
    end
end

return {
    MAX_DATAGRAM = MAX_DATAGRAM,
    PEER_MAGIC = PEER_MAGIC,
    PEER_VRR = PEER_VRR,
    PEER_APPLICATION = PEER_APPLICATION,
    PEER_SNAPSHOT = PEER_SNAPSHOT,
    PEER_HEADER_BYTES = PEER_HEADER_BYTES,
    FORWARD_REQUEST = FORWARD_REQUEST,
    FORWARD_RESPONSE = FORWARD_RESPONSE,
    FORWARD_NOT_LEADER = FORWARD_NOT_LEADER,
    MESSAGE_ID_BYTES = MESSAGE_ID_BYTES,
    MEMBERSHIP_FINGERPRINT_HEX_BYTES = MEMBERSHIP_FINGERPRINT_HEX_BYTES,
    source_is_member = source_is_member,
    encode_peer = encode_peer,
    decode_peer = decode_peer,
    encode_not_leader = encode_not_leader,
    decode_not_leader = decode_not_leader,
    valid_not_leader = valid_not_leader,
    reincarnation = reincarnation,
    message_id_text = message_id_text,
    one_outstanding = one_outstanding,
    encode_outstanding_refusal = encode_outstanding_refusal,
    CLIENT_REQUEST_OUTSTANDING = CLIENT_REQUEST_OUTSTANDING,
    feed_ndjson = feed_ndjson,
}
