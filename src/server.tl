-- Runnable lunet entrypoint for the advisory-lock service.
--
-- This file intentionally owns only transport and client correlation.  Lock
-- ordering, duplicate suppression, clock sampling, and the durable
-- incarnation marker stay in the native adapter.
--
-- The reconfiguration admin verbs (join/increment/decrement/leave) ride the
-- same TCP client channel, the same forward/redirect machinery, and the same
-- peer envelope as the lock operations. They are operator-trusted at exactly
-- the same level as the lock verbs: no separate authentication exists on either
-- channel, and this is the deployment's stated trust model, not a gap. The
-- leader drives the reconfiguration through the native adapter; the peers
-- learn an endpoint change through the application-level ADMIN broadcast
-- (a join adds the addressing row before the commit, a leave removes it
-- after).
--
-- A restarted replica reincarnates (the core's Crash-Stop-Self-Evict
-- protocol): the native adapter classifies the durable marker dirty,
-- mints an opaque 128-bit identity, and announces `{system, old}` on
-- the VRR channel. The source socket keeps the descriptor's stable
-- transport id; no opaque identity is ever a Lua number or an endpoint
-- row key. The genesis membership fingerprint is untouched: a restart
-- changes no descriptor line.
--
-- Admin verbs carry the same host robustness the lock path gets from the
-- native adapter's exactly-once handling, at the Teal layer: the leader
-- claims each driven verb by message_id in a dedup cache and settles its
-- FIRST outcome there, so a duplicate forward (the forwarder's heartbeat
-- re-submits, a re-driven line) replays the same ack instead of racing a
-- refusal ahead of the true one. A verb whose establishing commit does not
-- land within the client deadline is answered honestly — accepted:false
-- with a reason, since the verb may still commit later; the operator
-- re-drives with a fresh message_id and duplicates of the old one replay
-- the cached outcome truthfully. On the forwarder side, a non-leader
-- retries an unacknowledged verb with the same bounded, ordered rotation
-- over the live member list the lock path uses: it never re-submits a
-- message_id while its redirect/ack is in flight, and a NOT_LEADER
-- redirect or a silent-leader window just advances the rotation.

-- The deliberate-stop exit code the runtime reports at shutdown: 1 is the
-- "no clean stop ran" default; only the signal bridge (below — TERM, INT,
-- and QUIT) records 0 at the moment it hands the process to the v0.21.6
-- stop contract.
global __lunet_exit_code: integer = 1

local record DebugInfo
    source: string
end

-- lunet-run does not add the script directory to package.path.  The service
-- is invoked as `lunet-run build/server.lua`, so make sibling Cyan output
-- available before loading it.
local source = (debug.getinfo(1, "S") as DebugInfo).source
local directory = source:match("^@(.+)/[^/]+$") or "."
package.path = directory .. "/?.lua;" .. package.path

local advisory_lock = require("advisory_lock")
local admin = require("admin")
local cluster_config = require("cluster_config")
local config = require("config")
local lunet = require("lunet")
local membership_guard = require("membership_guard")
local signal = require("lunet.signal")
local snapshot = require("snapshot")
local socket = require("lunet.socket")
local udp = require("lunet.udp")
local transport = require("transport")

local FORWARD_REQUEST = transport.FORWARD_REQUEST
local FORWARD_RESPONSE = transport.FORWARD_RESPONSE
local FORWARD_NOT_LEADER = transport.FORWARD_NOT_LEADER
local MESSAGE_ID_BYTES = transport.MESSAGE_ID_BYTES
local CLIENT_DEADLINE_MS = 30000
local POLL_MS = 10
-- The leader's per-process verb dedup cache bound (settled entries evict
-- first-in-first-out; in-flight drives are never evicted).
local ADMIN_CACHE_LIMIT = 1024
-- The membership snapshot protocol's host cadence (all advisory evidence,
-- never a gate): the boot-time discovery loop re-requests across the
-- remembered set on the heartbeat-ish round cadence, gives up after the
-- bounded deadline (the ordinary fenced boot proceeds regardless), and the
-- adopted membership facts write behind on the routine write-behind tick.
local DISCOVERY_ROUND_TICKS = 20
local DISCOVERY_DEADLINE_TICKS = 1500
local WRITE_BEHIND_MS = 500
-- The WAL snapshot store's steady tick (docs/src/wal-snapshot.md): the
-- changed set rides the store's tick path on this cadence, completions
-- drained either side. The choice, stated: the pinned Lunet v0.21.6
-- runtime exposes no raw-fd polling surface (lunet.sleep/spawn/stop/
-- on_stop only), so there is no uv_poll seat for the Linux eventfd —
-- completions are reaped ON THE TICK, which is also the submit cadence:
-- each tick drains the previous generation before submitting the next,
-- and no generation can sit outstanding past the next beat. On darwin
-- the writes complete inline at submit and the pump is a no-op.
local STATE_TICK_MS = 1000
local MAX_CLIENT_REQUEST = transport.MAX_DATAGRAM - transport.PEER_HEADER_BYTES - 1 - MESSAGE_ID_BYTES
-- The native adapter reports no known leader for an era/view with its
-- explicit leader-known flag; Lua represents that as -1.
local LEADER_UNKNOWN = -1

local record Options
    node: string
    client: string
    state: string
    cluster: string
    descriptor: string
    nodes: {cluster_config.ClusterNode}
    heartbeat_ms: integer
    election_ms: integer
    recovery_ms: integer
    event_journal_dir: string
    event_journal_roll_bytes: integer
    aof_dir: string
    aof_flush_ms: integer
end

local record Pending
    client: any
    json: string
    result: string
    done: boolean
    forwarded_to: integer
    -- Admin-verb forwarder state: the replica id the verb was last
    -- forwarded to (-1 until the first forward).
    verb_cursor: integer
end

local record DiscoveryTally
    ids: {integer: boolean}
    weight: integer
end

local record Output
    kind: string
    replica: integer
    era: integer
    view: integer
    slot: integer
    message_id: string
    bytes: string
end

-- One re-announceable commit: the bytes the core released, and the
-- ballot that authorised them. A commit from a ballot the node has left
-- is history, never a frontier to announce.
local record Commit
    era: integer
    view: integer
    slot: integer
    bytes: string
end

-- The core's Commit tag (`Tag::Commit` in the wire vocabulary): a
-- commit-frontier advance carrying no new operation — the heartbeat's own
-- datagram.
local COMMIT_TAG = 4

-- A VRR datagram's header tag: the first four bytes, big-endian, read
-- off the bytes the core released. -1 when the payload is too short to
-- carry a header, and never a guess past what the bytes carry.
local function vrr_tag(payload: string): integer
    if #payload < 4 then
        return -1
    end
    local b1, b2, b3, b4 = string.byte(payload, 1, 4)
    return b1 * 16777216 + b2 * 65536 + b3 * 256 + b4
end

local function usage(): string
    return "usage: lunet-run build/server.lua --node NAME --client IPv4:PORT "
        .. "--state PATH --cluster N --descriptor PATH (JSONL deployment descriptor, "
        .. "at least three entries) "
        .. "[--heartbeat-ms N] [--election-ms N] [--recovery-ms N] "
        .. "[--event-journal-dir PATH] [--event-journal-roll-bytes N] "
        .. "[--aof-dir PATH] [--aof-flush-ms N]"
end

local function positive(value: string, name: string): integer
    local parsed = tonumber(value)
    assert(
        parsed ~= nil and parsed >= 1 and parsed == math.floor(parsed),
        name .. " must be positive"
    )
    return parsed as integer
end

local function cluster_number(value: string): string
    assert(
        value:match("^[0-9]+$") ~= nil,
        "server: --cluster must be a non-negative decimal u128"
    )
    local digits = value:gsub("^0+", "")
    if digits == "" then
        digits = "0"
    end
    assert(
        cluster_config.u128_digits_valid(digits),
        "server: --cluster must be a non-negative decimal u128"
    )
    return digits
end

-- The deployment descriptor is the live membership: each id is a stable
-- transport row, with explicit system and opaque identity fields. Genesis
-- line order is the succession sequence.
local function read_descriptor(path: string): {cluster_config.ClusterNode}
    local file = io.open(path, "r")
    assert(file ~= nil, "server: cannot read cluster descriptor " .. path)
    local text = file:read("a")
    file:close()
    return cluster_config.parse_jsonl(text)
end

local function parse_options(argv: {string}): Options
    local node: string = ""
    local client: string = ""
    local state: string = ""
    local cluster = ""
    local cluster_seen = false
    local descriptor: string = ""
    local heartbeat_ms: integer = 200
    local election_ms: integer = 1200
    local recovery_ms: integer = 2500
    local event_journal_dir: string = ""
    local event_journal_roll_bytes: integer = 8388608
    local aof_dir: string = ""
    local aof_flush_ms: integer = 0
    local index = 1
    while index <= #argv do
        local flag = argv[index]
        local value = argv[index + 1]
        assert(value ~= nil, "server: missing value for " .. flag)
        if flag == "--node" then
            assert(node == "", "server: --node may appear once")
            node = value
        elseif flag == "--client" then
            assert(client == "", "server: --client may appear once")
            client = value
        elseif flag == "--state" then
            assert(state == "", "server: --state may appear once")
            state = value
        elseif flag == "--cluster" then
            assert(not cluster_seen, "server: --cluster may appear once")
            cluster_seen = true
            cluster = cluster_number(value)
        elseif flag == "--descriptor" then
            assert(descriptor == "", "server: --descriptor may appear once")
            descriptor = value
        elseif flag == "--heartbeat-ms" then
            heartbeat_ms = positive(value, "server: --heartbeat-ms")
        elseif flag == "--election-ms" then
            election_ms = positive(value, "server: --election-ms")
        elseif flag == "--recovery-ms" then
            recovery_ms = positive(value, "server: --recovery-ms")
        elseif flag == "--event-journal-dir" then
            assert(
                event_journal_dir == "", "server: --event-journal-dir may appear once"
            )
            event_journal_dir = value
        elseif flag == "--event-journal-roll-bytes" then
            event_journal_roll_bytes = positive(
                value, "server: --event-journal-roll-bytes"
            )
        elseif flag == "--aof-dir" then
            assert(aof_dir == "", "server: --aof-dir may appear once")
            aof_dir = value
        elseif flag == "--aof-flush-ms" then
            aof_flush_ms = positive(value, "server: --aof-flush-ms")
        else
            error("server: unknown option " .. flag)
        end
        index = index + 2
    end
    assert(
        cluster_seen and client ~= "" and state ~= "" and descriptor ~= "",
        "server: required options missing"
    )
    config.endpoint(client)
    local nodes = read_descriptor(descriptor)
    config.members(node, nodes)
    assert(
        election_ms >= heartbeat_ms,
        "server: election timeout must be at least heartbeat"
    )
    assert(
        aof_dir == "" or event_journal_dir == "",
        "server: --aof-dir and --event-journal-dir are exclusive mounts"
    )
    return {
        node = node,
        client = client,
        state = state,
        cluster = cluster,
        descriptor = descriptor,
        nodes = nodes,
        heartbeat_ms = heartbeat_ms,
        election_ms = election_ms,
        recovery_ms = recovery_ms,
        event_journal_dir = event_journal_dir,
        event_journal_roll_bytes = event_journal_roll_bytes,
        aof_dir = aof_dir,
        aof_flush_ms = aof_flush_ms,
    }
end

local function uuid_bytes(json: string): string
    local uuid = transport.message_id_text(json)
    local hex = uuid:gsub("-", "")
    assert(#hex == 32 and hex:find("[^0-9a-fA-F]") == nil, "server: invalid message_id")
    local bytes = ""
    for index = 1, #hex, 2 do
        local value = tonumber(hex:sub(index, index + 1), 16)
        assert(value ~= nil, "server: invalid message_id")
        bytes = bytes .. string.char(value)
    end
    return bytes
end

local function split_endpoint(value: string): (string, integer)
    local parsed = config.endpoint(value)
    return parsed.host, parsed.port
end

local function log_membership(message: string)
    io.stdout:write(message .. "\n")
    io.stdout:flush()
    io.stderr:write(message .. "\n")
    io.stderr:flush()
end

-- The observability contract's protocol stream: one JSON object per line,
-- `era` and `view` read from the adapter's own status and never defaulted
-- (docs/src/test-scaffold.md). The members arrive pre-formatted
-- `"name":value` at the one call site that has them in hand, so the shape is
-- stated where the values are, not rebuilt from a table here. The membership
-- fingerprint and the lifecycle notices keep their own free-text channel; this
-- is the named-event stream.
local function log_event(event: string, members: {string})
    local line = '{"ts":'
        .. tostring(os.time() * 1000)
        .. ',"level":"INFO","event":"'
        .. event
        .. '"'
    for _, member in ipairs(members) do
        line = line .. "," .. member
    end
    io.stdout:write(line .. "}\n")
    io.stdout:flush()
end

local function main(options: Options)
    local client_host, client_port = split_endpoint(options.client)
    local members = config.members(options.node, options.nodes)
    -- The deployment fingerprint is over the GENESIS membership in
    -- descriptor line order (membership): stable across live superset
    -- growth, so a joining replica's descriptor never quarantines the
    -- peers it joins; a differently-founded deployment still does.
    local fingerprint = config.genesis_fingerprint(options.nodes)
    local membership_log = "advisory-lock membership fingerprint="
        .. fingerprint
        .. " encoding=lunet-advisory-lock/membership scope=genesis"
    -- Live addressing is the descriptor's admin-assigned transport ids:
    -- the native adapter maps each stable row to its current opaque
    -- identity on receive, send and status. The descriptor and admin JOIN
    -- broadcast carry the explicit system and identity needed to bind a
    -- live member before its first datagram. A dirty restart changes the
    -- identity, never the transport row.
    local endpoint_by_id: {integer: string} = {}
    local id_by_endpoint: {string: integer} = {}
    local own_id = 0
    local own_rank = 0
    local udp_host = ""
    local udp_port = 0
    for rank, member in ipairs(members) do
        local key = member.endpoint.host .. ":" .. tostring(member.endpoint.port)
        endpoint_by_id[member.id] = key
        id_by_endpoint[key] = member.id
        if member.name == options.node then
            own_rank = rank - 1
            udp_host = member.endpoint.host
            udp_port = member.endpoint.port
        end
    end
    assert(udp_host ~= "", "server: own member missing")

    local node: advisory_lock.Node
    if options.aof_dir ~= "" then
        node = advisory_lock.new_aof(
            options.nodes,
            options.node,
            options.cluster,
            options.state,
            options.aof_dir,
            options.aof_flush_ms
        )
    else
        node = advisory_lock.new(
            options.nodes,
            options.node,
            options.cluster,
            options.state,
            options.event_journal_dir,
            options.event_journal_roll_bytes
        )
    end
    own_id = node:own_id()
    log_membership(membership_log)
    -- The stop contract's drain point, wired to the reference
    -- runtime's teardown machinery: the on_stop hook runs exactly once,
    -- synchronous only, and the hosted node's graceful stop executes
    -- there — the wire closes first, then the Stopping round, the view
    -- record, the sink drain, the state tick and flush, and the
    -- Stopped round (the write order lives in the architecture doc's
    -- "Time, reincarnation, and durability" section). No Teal-side
    -- close machinery of our own runs outside this hook.
    lunet.on_stop(
        function()
            log_membership(
                "advisory-lock " .. options.node .. " stop: drain point reached"
            )
            node:stop()
            node:close()
            log_membership(
                "advisory-lock " .. options.node .. " stop: node drained and flushed"
            )
        end
    )
    local peer, peer_error = udp.bind(udp_host, udp_port)
    assert(peer ~= nil, "server: UDP bind failed: " .. (peer_error or "unknown"))
    local listener, listen_error = socket.listen("tcp", client_host, client_port)
    assert(
        listener ~= nil, "server: TCP listen failed: " .. (listen_error or "unknown")
    )
    -- The bound client endpoint is the one addressing fact the process owns
    -- itself: a config whose client endpoint disagrees with the descriptor
    -- shows up here, before any replication traffic is attempted.
    log_membership(
        "advisory-lock "
            .. options.node
            .. " start: serving clients on "
            .. client_host
            .. ":"
            .. tostring(client_port)
    )

    local pending: {string: Pending} = {}
    local forwarded_from: {string: string} = {}
    local active_clients: {string: any} = {}
    local admin_cache = admin.new_cache(ADMIN_CACHE_LIMIT)
    local leader_elapsed_ms = 0
    -- The heartbeat of a commit: the leader's LAST commit per peer, with
    -- the ballot that authorised it, and whether the last beat interval
    -- carried a Commit out of this node. The idle beat re-announces
    -- those bytes instead of opening a client transaction, so an idle
    -- leader costs the journal no slots.
    local last_commit: {integer: Commit} = {}
    local commit_since_beat = false
    -- Forward declarations: the discovery loop and the admin drive are
    -- defined before the send helpers they route through.
    local send_endpoint: function(string, string)
    local flush: function({Output})

    local guard = membership_guard.new(fingerprint)
    local listener_open = true

    -- The membership model: advisory evidence, never a consensus
    -- mechanism. It boots from the membership sidecar next to the
    -- incarnation marker, else from the descriptor, and moves only
    -- forward: a snapshot with a newer (era, slot) is adopted in memory,
    -- teaches the addressing rows its membership names, and writes behind
    -- on the routine tick. The core's folded configuration remains the
    -- commit truth; nothing here bypasses a gate.
    local model_era = 0
    local model_slot = 0
    local model_members: {snapshot.SnapshotMember} = {}
    local membership_dirty = false
    local membership_write_failed = false

    local function add_member_row(id: integer, endpoint: string)
        if endpoint_by_id[id] == nil then
            endpoint_by_id[id] = endpoint
            id_by_endpoint[endpoint] = id
        end
    end

    local function adopt_snapshot(snap: snapshot.Snapshot, origin: string): boolean
        if not snapshot.newer(snap.era, snap.slot, model_era, model_slot) then
            return false
        end
        model_era = snap.era
        model_slot = snap.slot
        model_members = snap.members
        for _, member in ipairs(snap.members) do
            add_member_row(member.id, member.endpoint)
        end
        membership_dirty = true
        log_membership(
            "advisory-lock membership snapshot adopted era="
                .. tostring(model_era)
                .. " slot="
                .. tostring(model_slot)
                .. " members="
                .. tostring(#model_members)
                .. " source="
                .. origin
        )
        return true
    end

    -- The membership sidecar: the lazy write-behind copy of the adopted
    -- facts, next to the incarnation marker (whose identity and clean-stop
    -- writes are authoritative). A sidecar that does not parse is ignored
    -- entirely: the model falls back to the descriptor and discovery
    -- re-learns.
    local sidecar_path = options.state .. ".membership"
    local boot_source = "descriptor"
    local sidecar_file = io.open(sidecar_path, "r")
    if sidecar_file ~= nil then
        local sidecar_text = sidecar_file:read("a")
        sidecar_file:close()
        local sidecar_valid, sidecar = snapshot.decode_sidecar(sidecar_text)
        if sidecar_valid then
            model_era = sidecar.era
            model_slot = sidecar.slot
            model_members = sidecar.members
            boot_source = "sidecar"
        end
    end
    if boot_source == "descriptor" then
        local model = snapshot.descriptor_model(options.nodes)
        model_era = model.era
        model_slot = model.slot
        model_members = model.members
    end
    log_membership(
        "advisory-lock membership model era="
            .. tostring(model_era)
            .. " slot="
            .. tostring(model_slot)
            .. " members="
            .. tostring(#model_members)
            .. " source="
            .. boot_source
    )

    -- Boot-time era-qualified discovery. The loop requests a snapshot from
    -- every node it remembers (its addressing tables; no leader has to be
    -- known first), needs a quorum within what it thought was the old
    -- cluster, escalates on any newer (era, slot) -- every escalation
    -- drops the older-era responses and re-requests across that era's
    -- membership -- and stops at a weighted quorum of agreeing snapshots.
    -- Bounded: a timeout abandons discovery and the ordinary fenced boot
    -- proceeds regardless (snapshots never gate the boot).
    local discovery_done = false
    local discovery_era = model_era
    local discovery_slot = model_slot
    local discovery_tallies: {string: DiscoveryTally} = {}

    local function agreement_key(snap: snapshot.Snapshot): string
        local key = tostring(snap.era) .. ":" .. tostring(snap.slot)
        for _, member in ipairs(snap.members) do
            key = key
                .. "|"
                .. tostring(member.id)
                .. ":"
                .. tostring(member.weight)
                .. ":"
                .. member.endpoint
                .. ":"
                .. member.identity
        end
        return key
    end

    -- One snapshot response, from a discovery answer or from the leader's
    -- post-commit dissemination (the same wire shape serves both). While
    -- discovery is running the response only escalates the era or tallies
    -- agreement within it -- the model adopts at a quorum, not from one
    -- node's word. Afterwards the dissemination semantics apply: only the
    -- up-to-dateness check, newer (era, slot) adopted immediately, equal
    -- or older ignored everywhere.
    local function handle_snapshot_response(
        source_endpoint: string, snap: snapshot.Snapshot
    )
        local attributed = id_by_endpoint[source_endpoint]
        if attributed == nil then
            return
        end
        if not discovery_done then
            if snapshot.newer(snap.era, snap.slot, discovery_era, discovery_slot) then
                discovery_era = snap.era
                discovery_slot = snap.slot
                discovery_tallies = {}
                for _, member in ipairs(snap.members) do
                    add_member_row(member.id, member.endpoint)
                end
            elseif snap.era == discovery_era and snap.slot == discovery_slot then
                local key = agreement_key(snap)
                local tally = discovery_tallies[key]
                if tally == nil then
                    tally = {ids = {}, weight = 0}
                    discovery_tallies[key] = tally
                end
                local weight = snapshot.member_weight(snap.members, attributed)
                if weight >= 0 and not tally.ids[attributed] then
                    tally.ids[attributed] = true
                    tally.weight = tally.weight + weight
                    if snapshot.quorum_reached(snap.members, tally.ids) then
                        adopt_snapshot(snap, "discovery")
                        discovery_done = true
                    end
                end
            end
        else
            adopt_snapshot(snap, "dissemination")
        end
    end

    local function discovery_loop()
        local ticks = 0
        while
            not guard.dirty and not discovery_done and ticks < DISCOVERY_DEADLINE_TICKS
        do
            local targets: {string} = {}
            for id, endpoint in pairs(endpoint_by_id) do
                if id ~= own_id then
                    table.insert(targets, endpoint)
                end
            end
            for _, endpoint in ipairs(targets) do
                pcall(
                    function()
                        send_endpoint(
                            endpoint,
                            transport.encode_peer(
                                transport.PEER_SNAPSHOT,
                                fingerprint,
                                snapshot.encode_request()
                            )
                        )
                    end
                )
            end
            local round = 0
            while
                round < DISCOVERY_ROUND_TICKS and not guard.dirty and not discovery_done
            do
                lunet.sleep(POLL_MS)
                round = round + 1
                ticks = ticks + 1
            end
        end
        discovery_done = true
    end

    -- The lazy write-behind: adopted membership facts persist on this
    -- routine tick, never on the message path. The sidecar is rewritten
    -- atomically (temporary file, rename) with no fsync -- the same
    -- documented loss window the AOF writer carries, and nothing depends
    -- on the file for safety.
    local function write_behind_loop()
        while true do
            lunet.sleep(WRITE_BEHIND_MS)
            if membership_dirty and not membership_write_failed and not guard.dirty then
                local written = pcall(
                    function()
                        local temporary = io.open(sidecar_path .. ".new", "w")
                        assert(
                            temporary ~= nil,
                            "server: cannot write membership sidecar " .. sidecar_path
                        )
                        temporary:write(
                            snapshot.encode_sidecar(
                                {
                                    era = model_era,
                                    slot = model_slot,
                                    members = model_members,
                                }
                            )
                        )
                        temporary:close()
                        assert(
                            os.rename(sidecar_path .. ".new", sidecar_path),
                            "server: membership sidecar rename failed"
                        )
                    end
                )
                if written then
                    membership_dirty = false
                else
                    membership_write_failed = true
                    log_membership(
                        "advisory-lock membership sidecar write failed;"
                            .. " write-behind disabled for this process"
                    )
                end
            end
        end
    end

    -- The steady state tick: the WAL snapshot store's ~1000 ms cadence.
    -- A refusal is a counted steady-tick refusal (the serving state is
    -- untouched, the changed set retries) — said once per outcome
    -- change, never silently and never as a crash. The per-stream
    -- counters ride the status surface: a `state-status` event names
    -- them every time a generation lands or a refusal is counted, so an
    -- operator (or the console) can answer "when did this node last get
    -- its lock table to disk".
    local last_state_report = -1
    local last_tick_outcome = ""
    local last_status_outcome = ""
    local function state_tick_loop()
        while true do
            lunet.sleep(STATE_TICK_MS)
            local ok, outcome = node:state_tick()
            if not ok and outcome ~= last_tick_outcome then
                log_membership(
                    "advisory-lock "
                        .. options.node
                        .. " state tick refused: "
                        .. outcome
                )
            end
            last_tick_outcome = ok and "" or outcome
            -- The status read never raises and never kills the loop: a
            -- refused read is said once per outcome change, and the tick
            -- keeps beating — the counters are telemetry, the writes are
            -- the work.
            local counters, status_ok, status_error = node:state_status()
            if not status_ok then
                if status_error ~= last_status_outcome then
                    log_membership(
                        "advisory-lock "
                            .. options.node
                            .. " state status unavailable: "
                            .. status_error
                    )
                end
                last_status_outcome = status_error
            else
                last_status_outcome = ""
                -- One number for the change test: the generations landed and
                -- the refusals counted, across both streams. The event rides
                -- only when one of them moves.
                local moved = counters.ephemeral.completed_generations + counters.durable.completed_generations + counters.ephemeral.refusals + counters.durable.refusals
                if moved ~= last_state_report then
                    last_state_report = moved
                    log_event(
                        "state-status",
                        {
                            '"node":' .. tostring(own_id),
                            '"eph_completed_generations":'
                                .. tostring(counters.ephemeral.completed_generations),
                            '"eph_completed_records":'
                                .. tostring(counters.ephemeral.completed_records),
                            '"eph_refusals":' .. tostring(counters.ephemeral.refusals),
                            '"dur_completed_generations":'
                                .. tostring(counters.durable.completed_generations),
                            '"dur_completed_records":'
                                .. tostring(counters.durable.completed_records),
                            '"dur_refusals":' .. tostring(counters.durable.refusals),
                            '"last_completed_ms":'
                                .. tostring(
                                    math.floor(
                                        counters.last_completed_unix_ns / 1000000
                                    )
                                ),
                        }
                    )
                end
            end
        end
    end

    local function close_client(client: any)
        pcall(function() socket.close(client) end)
    end

    local function quarantine(received_fingerprint: string)
        if guard.dirty then
            return
        end
        guard.dirty = true
        local message = "advisory-lock dirty membership configured="
            .. fingerprint
            .. " received="
            .. received_fingerprint
            .. "; closing client listener"
        log_membership(message)
        if listener_open then
            listener_open = false
            close_client(listener)
        end
        for _, client in pairs(active_clients) do
            close_client(client)
        end
        for message_id, waiter in pairs(pending) do
            close_client(waiter.client)
            pending[message_id] = nil
        end
    end

    function send_endpoint(endpoint: string, payload: string)
        local host, port = split_endpoint(endpoint)
        local ok, send_error = udp.send(peer, host, port, payload)
        assert(ok ~= nil, "server: UDP send failed: " .. (send_error or "unknown"))
    end

    local function send_vrr(replica: integer, payload: string)
        local endpoint = endpoint_by_id[replica]
        -- A replica this process cannot address yet (a joining member whose
        -- row the admin broadcast has not reached us) is unsendable, not
        -- fatal: the datagram is dropped with a note and the core's
        -- retransmission/timers carry the protocol. The pre-broadcast race
        -- window is the only producer of such a send.
        if endpoint == nil then
            log_membership(
                "advisory-lock cannot address replica "
                    .. tostring(replica)
                    .. "; datagram dropped"
            )
            return
        end
        send_endpoint(
            endpoint, transport.encode_peer(transport.PEER_VRR, fingerprint, payload)
        )
    end

    local function send_application(endpoint: string, payload: string)
        send_endpoint(
            endpoint,
            transport.encode_peer(transport.PEER_APPLICATION, fingerprint, payload)
        )
    end

    local function send_application_peer(replica: integer, payload: string)
        local endpoint = endpoint_by_id[replica]
        assert(endpoint ~= nil, "server: application output has unknown replica")
        send_application(endpoint, payload)
    end

    -- The membership change, carried to every replica this process can
    -- address. Operator-trusted: the admin verbs travel the same
    -- unauthenticated TCP client channel and the same peer envelope as the
    -- lock operations — no separate auth exists; that is the deployment's
    -- trust model, stated here as fact.
    local function broadcast_member(payload: string)
        for id, endpoint in pairs(endpoint_by_id) do
            if id ~= own_id then
                send_application(endpoint, payload)
            end
        end
    end

    -- Drives one admin verb on this node. A floor-crossing verb -- a
    -- decrement or leave of a voter that would leave fewer than three
    -- voters -- is refused at admission, over the leader's own
    -- membership model, BEFORE the adapter drive: the host's own
    -- authority, never the adapter's after-the-fact refusal inherited
    -- past acceptance. Returns (true, ack) when the reconfiguration
    -- was proposed and either its establishing operation
    -- committed (the era advances at the commit — the core's folded
    -- configuration is the commit truth) or the client deadline expired
    -- first (the honest ack: accepted:false with a reason, since the verb
    -- may still commit later), (false, "not_leader") when this node must
    -- redirect, and raises through the ABI's other refusals. A join adds
    -- the joining member's addressing row before the drive (the core's
    -- first send to the new member must resolve) and broadcasts it at
    -- proposal time — additive and idempotent at the peers, safe because
    -- the core sends nothing to a pre-commit non-member. A leave
    -- broadcasts after the COMMIT (never at deadline expiry, where the
    -- departure may still be uncommitted), so a proposal that dies never
    -- strands a streaming member. A decrement moves no endpoint and
    -- broadcasts nothing (the increment path); the operator's departure
    -- sequence is decrement, wait for the era to commit, then leave — a
    -- leave of a weight>0 member is refused by the core's fold gate and
    -- reported as a rejected verb. The adapter keeps its own voting
    -- floor at the reconfigure gate (defence in depth: a lagging model
    -- admits, the core's folded configuration still refuses).
    local function handle_admin(
        action: string,
        id: integer,
        system: string,
        identity: string,
        name: string,
        endpoint: string
    ): (boolean, string)
        -- Non-join verbs carry no system on the wire (the grammar's join
        -- is the only verb the client names the system on): the target's
        -- system resolves from the up-to-date membership model, whose
        -- rows carried a system from the descriptor forward and which
        -- every disseminated and adopted snapshot preserves. A target the
        -- model does not know resolves to "" and the adapter's reconfigure
        -- gate refuses the verb at the drive, reported like every core
        -- refusal -- nothing entered the log.
        if action ~= "join" then
            system = snapshot.member_system(model_members, id)
        end
        -- The admission floor, before anything moves: no addressing row,
        -- no adapter drive, nothing in the log. The refusal settles in
        -- the dedup cache like every driven outcome, so duplicates
        -- replay the same refused ack.
        if snapshot.crosses_the_floor(model_members, action, id) then
            return true, admin.encode_refused_ack(action, id)
        end
        if action == "join" and endpoint_by_id[id] == nil then
            endpoint_by_id[id] = endpoint
            id_by_endpoint[endpoint] = id
        end
        local driven, proposed, leader_error = pcall(
            function(): (boolean, string)
                return node:reconfigure(action, id, system, identity)
            end
        )
        if not driven then
            -- A core refusal (fold gate, transition-outstanding, poisoned
            -- replica) is reported to the operator as a rejected verb, the
            -- same honesty the lock errors get: the operation never entered
            -- the log.
            return true,
                '{"action":"'
                    .. action
                    .. '","id":'
                    .. tostring(id)
                    .. ',"accepted":false}'
        end
        if proposed == nil then
            -- NotPrimary: the one actionable refusal; the caller redirects.
            return false, leader_error or "not_leader"
        end
        -- The establishing operation's entry slot is the slot at which the
        -- new configuration was chosen: the reconfiguration drive's sends
        -- are the establishing Prepare(s), all stamped with that entry
        -- slot. The drive and the scan run in the same coroutine slice
        -- (no yield between them), so the capture races nothing; the
        -- drained outputs are routed on to their destinations.
        local outputs = node:outputs() as {Output}
        local establishing_slot = 0
        for _, output in ipairs(outputs) do
            if output.kind == "send" and output.slot > establishing_slot then
                establishing_slot = output.slot
            end
        end
        flush(outputs)
        if action == "join" then
            broadcast_member(admin.encode_join(id, system, identity, name, endpoint))
        end
        local era = node:status().era
        local waited = 0
        while node:status().era <= era and waited < CLIENT_DEADLINE_MS do
            lunet.sleep(POLL_MS)
            waited = waited + POLL_MS
        end
        if node:status().era > era then
            -- Post-commit dissemination: the leader's membership model
            -- takes the committed verb's change, moves to its next
            -- generation at the establishing slot, and sends the
            -- as-at-new-generation snapshot to the (new) membership.
            -- Recipients only check up-to-dateness (era plus slot); a
            -- lower-era snapshot is ignored everywhere.
            local change_ok, changed = snapshot.apply_change(
                model_members, action, id, system, identity, endpoint
            )
            if change_ok then
                model_members = changed
                model_era = model_era + 1
                model_slot = establishing_slot
                membership_dirty = true
            end
            if action == "leave" then
                node:unbind_member(id)
                broadcast_member(admin.encode_leave(id))
                local departed = endpoint_by_id[id]
                endpoint_by_id[id] = nil
                if departed ~= nil then
                    id_by_endpoint[departed] = nil
                end
            end
            if change_ok then
                -- The as-at-new-generation snapshot goes to the (new)
                -- membership: the departed member's addressing row is
                -- already gone for a leave, the joining member's row was
                -- added before the drive.
                local disseminated = snapshot.encode_response(
                    {
                        era = model_era,
                        slot = model_slot,
                        members = model_members,
                    }
                )
                local targets: {string} = {}
                for replica, member_endpoint in pairs(endpoint_by_id) do
                    if replica ~= own_id then
                        table.insert(targets, member_endpoint)
                    end
                end
                for _, member_endpoint in ipairs(targets) do
                    pcall(
                        function()
                            send_endpoint(
                                member_endpoint,
                                transport.encode_peer(
                                    transport.PEER_SNAPSHOT, fingerprint, disseminated
                                )
                            )
                        end
                    )
                end
            end
            return true, admin.encode_ack(action, id)
        end
        -- The establishing commit did not land within the client deadline.
        -- The verb may still commit later; this ack refuses honestly and
        -- the dedup cache replays it truthfully for duplicates.
        return true, admin.encode_deadline_ack(action, id)
    end

    -- The forwarder rotation's candidate list: the live member ids in
    -- ascending order, self excluded (this replica only reaches this list
    -- as a non-leader, and forwarding a verb to itself would only loop).
    local function rotation_candidates(): {integer}
        local ids: {integer} = {}
        for id, _ in pairs(endpoint_by_id) do
            if id ~= own_id then
                table.insert(ids, id)
            end
        end
        table.sort(ids)
        return ids
    end

    function flush(outputs: {Output})
        for _, output in ipairs(outputs) do
            if output.kind == "send" then
                -- The core emits one unicast send per destination; route as
                -- addressed (a self-addressed send is delivered like any other).
                send_vrr(output.replica, output.bytes)
                -- The heartbeat of a commit: the last Commit this node put
                -- on the wire, kept per peer for the idle beat to
                -- re-announce. The tag is the header's own first word
                -- (the 20-byte big-endian `(tag, era, view, slot)`).
                if vrr_tag(output.bytes) == COMMIT_TAG then
                    last_commit[output.replica] = {
                        era = output.era,
                        view = output.view,
                        slot = output.slot,
                        bytes = output.bytes,
                    }
                    commit_since_beat = true
                end
            elseif output.kind == "reply" then
                local origin = forwarded_from[output.message_id]
                if origin ~= nil then
                    forwarded_from[output.message_id] = nil
                    send_application(
                        origin, FORWARD_RESPONSE .. output.message_id .. output.bytes
                    )
                else
                    local waiter = pending[output.message_id]
                    if waiter ~= nil then
                        waiter.result = output.bytes
                        waiter.done = true
                    end
                end
            end
        end
    end

    -- A bumped boot queued its `Reincarnation(old, new)` announcement at
    -- construction (the wire phase always follows the bump); it goes out
    -- here, before any loop runs.
    flush(node:outputs() as {Output})

    local function forward_to(waiter: Pending, leader: integer, message_id: string)
        -- A booting/recovering cluster may have no known leader; leave the
        -- waiter for the deadline loop to retry rather than asserting.
        if leader == LEADER_UNKNOWN or endpoint_by_id[leader] == nil then
            return
        end
        waiter.forwarded_to = leader
        send_application_peer(leader, FORWARD_REQUEST .. message_id .. waiter.json)
    end

    local function submit(waiter: Pending, message_id: string)
        assert(
            guard:allows_client_operation(), "server: membership configuration is dirty"
        )
        -- The admin verbs (join/increment/decrement/leave) ride the same
        -- client channel and the same redirect machinery as the lock
        -- operations, with the dedup/rotation discipline on top.
        local is_verb, verb = admin.decode_verb(waiter.json)
        if is_verb then
            local status = node:status()
            if status.leader == own_id then
                local cache_state = admin_cache:seen(message_id)
                if cache_state == "settled" then
                    -- A re-driven verb is answered from the cache with the
                    -- FIRST outcome: no re-drive, no racing refusal.
                    local _, ack = admin_cache:replay(message_id)
                    waiter.result = ack
                    waiter.done = true
                    waiter.forwarded_to = -1
                    return
                elseif cache_state == "in_flight" then
                    -- Another drive of this message_id is running (a
                    -- forwarded copy); its outcome settles the cache.
                    return
                end
                admin_cache:claim(message_id)
                local driven, ack = handle_admin(
                    verb.action,
                    verb.id,
                    verb.system,
                    verb.identity,
                    verb.name,
                    verb.endpoint
                )
                if driven then
                    admin_cache:settle(message_id, ack)
                    waiter.result = ack
                    waiter.done = true
                    waiter.forwarded_to = -1
                    return
                end
                -- NotPrimary: nothing was proposed by this drive; the
                -- claim is released and the rotation below carries the
                -- verb onward.
                admin_cache:release(message_id)
            end
            -- Forwarder rotation: the same bounded, ordered retry-over-
            -- members discipline the lock path gets from the adapter. The
            -- forwarder never re-submits a message_id while its redirect/
            -- ack is in flight; a NOT_LEADER redirect (handled in the
            -- receive loop) advances the rotation, and so does a
            -- silent-leader window. The rotation is keyed on the
            -- forwarded-to leader's SILENCE — the same clock the election
            -- loop drives, reset by every datagram from the leader — and
            -- never on the verb's age: an establishing verb's
            -- acknowledgment is legitimately slow (the poll waits for the
            -- establishing era's commit and its view entry), and an
            -- age-keyed rotation abandons the in-flight forward, whose
            -- acknowledgment then fails the source correlation and the
            -- accepted verb is answered with the client's deadline
            -- instead.
            local stale = leader_elapsed_ms >= options.election_ms
            if waiter.verb_cursor < 0 or stale then
                if
                    not stale
                    and status.leader ~= own_id
                    and status.leader ~= LEADER_UNKNOWN
                    and endpoint_by_id[status.leader] ~= nil
                then
                    waiter.verb_cursor = status.leader
                else
                    waiter.verb_cursor = admin.next_in_rotation(
                        rotation_candidates(), waiter.verb_cursor
                    )
                end
                forward_to(waiter, waiter.verb_cursor, message_id)
            end
            return
        end
        local accepted, request_error = node:request(waiter.json)
        flush(node:outputs() as {Output})
        if accepted then
            waiter.forwarded_to = -1
            return
        end
        -- NOT_LEADER is non-raising: re-read status and re-forward when a
        -- valid leader is known; otherwise the deadline loop retries.
        if request_error ~= "not_leader" then
            error("server: request failed: " .. (request_error or "unknown"), 2)
        end
        local status = node:status()
        if
            status.leader ~= own_id
            and status.leader ~= LEADER_UNKNOWN
            and endpoint_by_id[status.leader] ~= nil
        then
            forward_to(waiter, status.leader, message_id)
        end
    end

    local function receive_loop()
        while true do
            local packet, host, port = udp.recv(peer)
            if packet ~= nil and host ~= nil and port ~= nil then
                local source_endpoint = host .. ":" .. tostring(port)
                -- Peer sources are authenticated against the descriptor's
                -- endpoints and against the addressing rows the live
                -- cluster taught this process (the admin broadcast
                -- and an adopted snapshot's membership): a datagram
                -- from an unlisted host:port never reaches the
                -- fingerprint gate.
                if
                    transport.source_is_member(host, port, options.nodes)
                    or id_by_endpoint[source_endpoint] ~= nil
                then
                    local valid, kind, received_fingerprint, payload = transport.decode_peer(
                        packet
                    )
                    if valid and kind == transport.PEER_SNAPSHOT then
                        -- Membership snapshots are advisory evidence: a
                        -- foreign deployment's fingerprint drops the
                        -- datagram without ceremony (no quarantine), and
                        -- a quarantined node neither answers nor adopts.
                        if received_fingerprint == fingerprint and not guard.dirty then
                            if snapshot.decode_request(payload) then
                                send_endpoint(
                                    source_endpoint,
                                    transport.encode_peer(
                                        transport.PEER_SNAPSHOT,
                                        fingerprint,
                                        snapshot.encode_response(
                                            {
                                                era = model_era,
                                                slot = model_slot,
                                                members = model_members,
                                            }
                                        )
                                    )
                                )
                            else
                                local response_valid, response = snapshot.decode_response(
                                    payload
                                )
                                if response_valid then
                                    handle_snapshot_response(source_endpoint, response)
                                end
                            end
                        end
                    elseif
                        valid and not guard:accept_fingerprint(received_fingerprint)
                    then
                        quarantine(received_fingerprint)
                    elseif valid and kind == transport.PEER_APPLICATION then
                        local direction = payload:sub(1, 1)
                        if direction == admin.ADMIN_DIRECTION then
                            -- A membership change from a peer (the leader's
                            -- broadcast of a live reconfiguration). Same
                            -- validation class as the lock ops: decode
                            -- strictly, apply idempotently; a payload that does
                            -- not decode is dropped, never partially applied.
                            local change_valid, change = admin.decode_change(payload)
                            if change_valid then
                                if change.kind == "join" then
                                    -- Bind before any replicated datagram
                                    -- from the new member can arrive. The
                                    -- binding is host-only and emits nothing.
                                    local bound = pcall(
                                        function()
                                            node:bind_member(
                                                change.id,
                                                change.system,
                                                change.identity
                                            )
                                        end
                                    )
                                    if bound then
                                        endpoint_by_id[change.id] = change.endpoint
                                        id_by_endpoint[change.endpoint] = change.id
                                    end
                                elseif change.kind == "leave" then
                                    node:unbind_member(change.id)
                                    local departed = endpoint_by_id[change.id]
                                    endpoint_by_id[change.id] = nil
                                    if departed ~= nil then
                                        id_by_endpoint[departed] = nil
                                    end
                                end
                            end
                        elseif
                            direction == FORWARD_REQUEST
                            and #payload > 1 + MESSAGE_ID_BYTES
                        then
                            local message_id = payload:sub(2, 1 + MESSAGE_ID_BYTES)
                            local json = payload:sub(2 + MESSAGE_ID_BYTES)
                            local status = node:status()
                            local is_verb, verb = admin.decode_verb(json)
                            if
                                is_verb
                                and guard:allows_client_operation()
                                and status.leader ~= own_id
                            then
                                -- A forwarded admin verb reaches the
                                -- leader only: redirect through the
                                -- existing machinery so the forwarder
                                -- re-resolves and re-forwards.
                                send_application(
                                    source_endpoint,
                                    transport.encode_not_leader(
                                        message_id, status.era, status.view
                                    )
                                )
                            elseif is_verb and guard:allows_client_operation() then
                                -- The dedup cache keeps every forward of
                                -- this message_id answered exactly once:
                                -- a settled duplicate replays the FIRST
                                -- ack; an in-flight duplicate is dropped
                                -- (the first drive's response serves this
                                -- forwarder's same message_id); only the
                                -- first copy is driven.
                                local cache_state = admin_cache:seen(message_id)
                                if cache_state == "settled" then
                                    local _, ack = admin_cache:replay(message_id)
                                    send_application(
                                        source_endpoint,
                                        transport.FORWARD_RESPONSE .. message_id .. ack
                                    )
                                elseif cache_state == "new" then
                                    admin_cache:claim(message_id)
                                    -- The poll for the establishing commit
                                    -- must not stall the receive loop: the
                                    -- commit's own round trip runs there.
                                    lunet.spawn(
                                        function()
                                            local driven, ack = handle_admin(
                                                verb.action,
                                                verb.id,
                                                verb.system,
                                                verb.identity,
                                                verb.name,
                                                verb.endpoint
                                            )
                                            if driven then
                                                admin_cache:settle(message_id, ack)
                                                send_application(
                                                    source_endpoint,
                                                    transport.FORWARD_RESPONSE
                                                        .. message_id
                                                        .. ack
                                                )
                                            else
                                                admin_cache:release(message_id)
                                                send_application(
                                                    source_endpoint,
                                                    transport.encode_not_leader(
                                                        message_id,
                                                        status.era,
                                                        status.view
                                                    )
                                                )
                                            end
                                        end
                                    )
                                end
                            elseif
                                guard:allows_client_operation()
                                and status.leader == own_id
                            then
                                forwarded_from[message_id] = source_endpoint
                                local ok = pcall(
                                    function()
                                        node:request(json)
                                        flush(node:outputs() as {Output})
                                    end
                                )
                                if not ok then
                                    forwarded_from[message_id] = nil
                                end
                            elseif guard:allows_client_operation() then
                                send_application(
                                    source_endpoint,
                                    transport.encode_not_leader(
                                        message_id, status.era, status.view
                                    )
                                )
                            end
                        elseif
                            direction == FORWARD_RESPONSE
                            and #payload > 1 + MESSAGE_ID_BYTES
                        then
                            local message_id = payload:sub(2, 1 + MESSAGE_ID_BYTES)
                            local waiter = pending[message_id]
                            local source_id = id_by_endpoint[source_endpoint]
                            if waiter ~= nil and source_id == waiter.forwarded_to then
                                waiter.result = payload:sub(2 + MESSAGE_ID_BYTES)
                                waiter.done = true
                            end
                        elseif direction == FORWARD_NOT_LEADER then
                            local redirect_valid, message_id, era, view = transport.decode_not_leader(
                                payload
                            )
                            local waiter = pending[message_id]
                            local source_id = id_by_endpoint[source_endpoint]
                            if
                                redirect_valid
                                and waiter ~= nil
                                and source_id ~= nil
                                and transport.valid_not_leader(
                                    waiter.forwarded_to, source_id
                                )
                            then
                                if guard:allows_client_operation() then
                                    local redirect_is_verb = admin.decode_verb(
                                        waiter.json
                                    )
                                    if redirect_is_verb then
                                        -- An admin verb's redirect just
                                        -- advances the ordered rotation
                                        -- over the live member list.
                                        waiter.verb_cursor = admin.next_in_rotation(
                                            rotation_candidates(), waiter.verb_cursor
                                        )
                                        forward_to(
                                            waiter, waiter.verb_cursor, message_id
                                        )
                                    else
                                        local leader = node:leader_for_view(era, view)
                                        -- LEADER_UNKNOWN: the era/view maps
                                        -- to no known leader; the deadline
                                        -- loop retries.
                                        if leader ~= LEADER_UNKNOWN then
                                            forward_to(waiter, leader, message_id)
                                        end
                                    end
                                end
                            end
                        end
                    elseif valid and kind == transport.PEER_VRR then
                        local replica = id_by_endpoint[source_endpoint]
                        -- `{system, old}` keys reincarnation but carries
                        -- no transport coordinate. The source socket keeps
                        -- its descriptor transport row; opaque identities
                        -- are resolved only inside the native adapter.
                        if replica ~= nil then
                            if node:status().leader == replica then
                                leader_elapsed_ms = 0
                            end
                            local ok = pcall(
                                function()
                                    node:receive(replica, payload)
                                    flush(node:outputs() as {Output})
                                end
                            )
                            if not ok then
                                -- Untrusted/malformed peer datagrams are discarded.
                            end
                        end
                    end
                end
            end
            lunet.sleep(POLL_MS)
        end
    end

    local function heartbeat_loop()
        while true do
            -- The binding drives the core's single liveness input (Input::Tick);
            -- this loop supplies the heartbeat cadence.
            node:idle()
            flush(node:outputs() as {Output})
            -- The heartbeat option, taken the way the matcher names it: a
            -- leader with no Commit left in the last interval re-announces
            -- its LAST COMMIT — the frontier announcement and the proof of
            -- life in one datagram, byte-identical to the commit it
            -- repeats. No client transaction is opened and no proposal is
            -- minted, so an idle leader's beats advance no journal slot. A
            -- leader that has committed nothing at this ballot, or whose
            -- frontier belongs to a ballot it has left, beats with
            -- nothing.
            local status = node:status()
            if
                not commit_since_beat
                and status.state == "normal"
                and status.leader == own_id
            then
                local peers = 0
                local announced = 0
                for replica, commit in pairs(last_commit) do
                    if commit.era == status.era and commit.view == status.view then
                        send_vrr(replica, commit.bytes)
                        peers = peers + 1
                        announced = commit.slot
                    end
                end
                if peers > 0 then
                    log_event(
                        "heartbeat-commit",
                        {
                            '"node":' .. tostring(own_id),
                            '"era":' .. tostring(status.era),
                            '"view":' .. tostring(status.view),
                            '"leader":' .. tostring(status.leader),
                            '"state":"' .. status.state .. '"',
                            '"slot":' .. tostring(announced),
                            '"peers":' .. tostring(peers),
                        }
                    )
                end
            end
            commit_since_beat = false
            lunet.sleep(options.heartbeat_ms)
        end
    end

    local function election_loop()
        -- Election stagger spreads the genesis succession ranks so two
        -- simultaneous timers cannot collide; the descriptor's line order
        -- (the genesis succession sequence) gives every member a stable
        -- rank.
        local stagger = own_rank * 200
        while true do
            lunet.sleep(POLL_MS)
            local status = node:status()
            if status.state == "normal" and status.leader == own_id then
                leader_elapsed_ms = 0
            else
                leader_elapsed_ms = leader_elapsed_ms + POLL_MS
                if leader_elapsed_ms >= options.election_ms + stagger then
                    leader_elapsed_ms = 0
                    -- Leader-silence detection; also drives Input::Tick.
                    node:leader_timeout()
                    flush(node:outputs() as {Output})
                end
            end
        end
    end

    local function recovery_loop()
        while true do
            lunet.sleep(options.recovery_ms)
            -- Drive a fenced-boot attempt only while the replica is
            -- recovering: the drive ticks the core (the ms clock is the
            -- only tick source) and, on a reincarnated node, re-announces
            -- its `Reincarnation(old, new)` pair — the §8 re-announce,
            -- which is what keeps a rotated leadership armed. Calling it
            -- in "normal" or "view_change" would have no protocol effect.
            if node:status().state == "recovering" then
                node:recover()
                flush(node:outputs() as {Output})
            end
        end
    end

    local function wait_for_reply(client: any, json: string): boolean
        if not guard:allows_client_operation() then
            return false
        end
        local message_id = uuid_bytes(json)
        local waiter = pending[message_id]
        local submit_request = waiter == nil
        if waiter == nil then
            waiter = {
                client = client,
                json = json,
                result = "",
                done = false,
                forwarded_to = -1,
                verb_cursor = -1,
            }
            pending[message_id] = waiter
        end
        local attempts = 0
        while
            guard:allows_client_operation()
            and not waiter.done
            and attempts < CLIENT_DEADLINE_MS / options.heartbeat_ms
        do
            if submit_request then
                local ok = pcall(function() submit(waiter, message_id) end)
                if not ok then
                    -- A leader may be unavailable while an election/recovery progresses.
                end
            end
            local slept = 0
            while
                guard:allows_client_operation()
                and not waiter.done
                and slept < options.heartbeat_ms
            do
                lunet.sleep(POLL_MS)
                slept = slept + POLL_MS
            end
            attempts = attempts + 1
        end
        if pending[message_id] == waiter then
            pending[message_id] = nil
        end
        if guard:allows_client_operation() and waiter.done then
            local write_error = socket.write(client, waiter.result .. "\n")
            return write_error == nil
        end
        return false
    end

    -- The one-outstanding refusal, answered on the socket the refused
    -- command arrived on. The command never entered the replication log, so
    -- the connection survives it and the command already outstanding is
    -- untouched: the refusal costs the client nothing but the round trip.
    local function refuse_outstanding(
        client: any, message_id_text: string, refusal: string
    ): boolean
        local status = node:status()
        log_event(
            "client-request-refused",
            {
                '"node":' .. tostring(own_id),
                '"era":' .. tostring(status.era),
                '"view":' .. tostring(status.view),
                '"state":"' .. status.state .. '"',
                '"reason":"' .. refusal .. '"',
                '"message_id":"' .. message_id_text .. '"',
            }
        )
        return socket.write(
            client, transport.encode_outstanding_refusal(message_id_text) .. "\n"
        ) == nil
    end

    local function serve_client(client: any)
        local client_key = tostring(client)
        active_clients[client_key] = client
        local buffer = ""
        while true do
            local chunk = socket.read(client)
            if chunk == nil then
                active_clients[client_key] = nil
                close_client(client)
                return
            end
            local ok, messages, tail = pcall(
                function(): ({string}, string)
                    return transport.feed_ndjson(buffer, chunk, MAX_CLIENT_REQUEST)
                end
            )
            if not ok then
                active_clients[client_key] = nil
                close_client(client)
                return
            end
            buffer = tail as string
            -- The one-outstanding decision is taken at ARRIVAL, which is the
            -- only moment the law has teeth: this coroutine reads, then
            -- serves each command to its reply before looking at the next,
            -- so a batch of commands would otherwise drain silently one
            -- after another. A read carrying more than one command is a
            -- client that wrote a second before reading the first reply, and
            -- every command after the first arrived while the first was
            -- outstanding. The first command's uuid is the one outstanding,
            -- so a re-send of that same uuid inside the batch attaches to it
            -- rather than being a second outstanding request.
            local batched = messages as {string}
            local outstanding = #batched > 0
                and (transport.message_id_text(batched[1]) as string) or ""
            for index, json in ipairs(batched) do
                local arrived = index == 1 and "" or outstanding
                local message_id_text = transport.message_id_text(json)
                local admitted, refusal = transport.one_outstanding(
                    arrived, message_id_text
                )
                if not admitted then
                    local refused = refuse_outstanding(client, message_id_text, refusal)
                    if not refused then
                        active_clients[client_key] = nil
                        close_client(client)
                        return
                    end
                else
                    local sent = false
                    local waited, wait_marker = pcall(
                        function(): string
                            sent = wait_for_reply(client, json)
                            return "ok"
                        end
                    )
                    if not waited then
                        -- The client path's one silent close: an error
                        -- here closed the connection with no trace of
                        -- why. Name it, then close as before.
                        log_membership(
                            "advisory-lock client request failed: "
                                .. tostring(wait_marker)
                        )
                    end
                    if not waited or not sent then
                        active_clients[client_key] = nil
                        close_client(client)
                        return
                    end
                end
            end
        end
    end

    lunet.spawn(receive_loop)
    lunet.spawn(heartbeat_loop)
    lunet.spawn(election_loop)
    lunet.spawn(recovery_loop)
    lunet.spawn(discovery_loop)
    lunet.spawn(write_behind_loop)
    lunet.spawn(state_tick_loop)
    -- The supported v0.21.6 signal bridge (the runtime's own mechanics,
    -- not a private handler): arming a one-shot watcher overrides the
    -- default signal disposition, the first matching signal resumes that
    -- coroutine, and the process hands itself to the stop contract — the
    -- deliberate stop passes through the drain point above and exits
    -- with the recorded clean-stop code. TERM, INT, and QUIT are the
    -- catchable termination signals here: each carries its own one-shot
    -- waiter, whichever fires first logs the signal name and stops.
    -- Without this bridge lunet-run kills the process at the default
    -- disposition and no hook ever runs.
    for _, caught in ipairs({"TERM", "INT", "QUIT"}) do
        lunet.spawn(
            function()
                local signal_name, signal_error = signal.wait(caught)
                assert(
                    signal_error == nil,
                    "server: signal watch failed: " .. (signal_error or "unknown")
                )
                log_membership(
                    "advisory-lock "
                        .. options.node
                        .. " stop: "
                        .. signal_name
                        .. " received"
                )
                __lunet_exit_code = 0
                lunet.stop()
            end
        )
    end
    -- SIGHUP is a logged no-op: the re-arming loop waits again after
    -- each HUP so every one is logged and the process never dies on it.
    -- It will reload the runtime config — the passive witness list
    -- (never-voting, out-of-region, loaded at startup, outside the
    -- cluster config) and the cluster jsonl — but that wiring is a
    -- scheduled item; until it lands every HUP is the logged no-op.
    lunet.spawn(
        function()
            while true do
                local signal_name, signal_error = signal.wait("HUP")
                assert(
                    signal_error == nil,
                    "server: signal watch failed: " .. (signal_error or "unknown")
                )
                log_membership(
                    "advisory-lock "
                        .. options.node
                        .. " sighup: config reload not wired; noop ("
                        .. signal_name
                        .. ")"
                )
            end
        end
    )
    while true do
        if not guard:allows_client_operation() or not listener_open then
            lunet.sleep(1000)
        else
            local client = socket.accept(listener)
            if client ~= nil then
                lunet.spawn(function() serve_client(client) end)
            else
                -- A nil accept is the runtime's unwake of this parked
                -- coroutine at the deliberate-stop teardown (or a transient
                -- accept refusal). Re-accepting immediately without a yield
                -- re-parks the coroutine inside the teardown's handle walk
                -- and the shutdown never finishes; the back-off sleep is
                -- what lets the event loop unwind through the drain point.
                lunet.sleep(50)
            end
        end
    end
end

local argv: {string} = {}
for index = 1, #arg do
    table.insert(argv, arg[index])
end

local ok, options = pcall(function(): Options return parse_options(argv) end)
if not ok then
    io.stderr:write(tostring(options) .. "\n" .. usage() .. "\n")
    os.exit(2)
end

lunet.spawn(function() main(options as Options) end)
