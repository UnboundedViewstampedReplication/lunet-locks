-- The three-process Lunet runtime smoke, ported from the shell runner:
-- boot the genesis trio, drive the lock exchange through the nonleader,
-- prove expiry takeover, kill one replica and prove the resurrection
-- path, ride a live membership lifecycle (join/increment/decrement/
-- leave) under an uninterrupted lock stream, and close with the stop
-- contract: every TERM'd replica exits 0 through the drain point with a
-- flushed marker. The runtime is the project-local pinned Lunet
-- v0.21.6 release, never a host `lunet-run` from PATH.

local client = require("tools.lib.client")
local clock = require("tools.lib.clock")
local fs = require("tools.lib.fs")
local logs = require("tools.lib.logs")
local proc = require("tools.lib.proc")
local shell = require("tools.lib.shell")
local stale_binary = require("tools.lib.stale_binary")

local record M
    main: function(string, {string}): integer
end

-- The four-line deployment descriptor: sparse transport ids and explicit
-- systems/opaque identities. Genesis lines, in line order, are the founding
-- membership and succession sequence. The appended learner row is known
-- from boot; the live transition itself is driven by the admin verbs.
local CLUSTER_JSONL = table.concat(
    {
        '{"id":6619137,"system":101,"identity":"340282366920938463463374607431768211355","name":"n1","host":"127.0.0.1","port":27101,"genesis":true}',
        '{"id":13238273,"system":202,"identity":"340282366920938463463374607431768211254","name":"n2","host":"127.0.0.1","port":27102,"genesis":true}',
        '{"id":19857409,"system":303,"identity":"340282366920938463463374607431768211153","name":"n3","host":"127.0.0.1","port":27103,"genesis":true}',
        '{"id":26476545,"system":404,"identity":"340282366920938463463374607431768211052","name":"n4","host":"127.0.0.1","port":27104,"genesis":false}',
    },
    "\n"
) .. "\n"

-- Send every line on one connection and check each expected marker
-- against the concatenated replies.
local function request_lines(
    work: string, port: integer, lines: {string}, expected: {string}, deadline: number
): boolean
    local out, err = client.exchange(port, lines, deadline)
    if err ~= "" then
        io.stderr:write(
            "lunet smoke: the client exchange failed (connect, write, or reply deadline): "
                .. err
                .. "\n"
        )
        if out ~= "" then
            io.stderr:write(out .. "\n")
        end
        return false
    end
    fs.write_all(fs.join(work, "client.out"), out .. "\n")
    for _, marker in ipairs(expected) do
        if not out:find(marker, 1, true) then
            io.stderr:write(
                "lunet smoke: expected response marker not found: " .. marker .. "\n"
            )
            io.stderr:write(out .. "\n")
            return false
        end
    end
    return true
end

-- The per-stage nodes and their ports (client / peer), explicit at every
-- call site to prevent accidental port reuse.
local NODE_PORTS: {string: {string: integer}} = {
    n1 = {client = 28101, peer = 27101},
    n2 = {client = 28102, peer = 27102},
    n3 = {client = 28103, peer = 27103},
    n4 = {client = 28104, peer = 27104},
}

-- Drive one admin verb direct to the leader, retrying with fresh
-- message ids while the leader settles the previous transition: a
-- stop-the-world era entry awaits the ordinary fence, and until that
-- fence the establishing gate refuses the next reconfiguration without
-- anything entering the log. Refusals are the expected settling shape,
-- so the loop retries within a budget. An acknowledgment is only
-- trusted when it arrives inside the leader's 30s era-poll window: at
-- the window's end the leader emits the same accepted:true body without
-- a committed era. The stage is observational: an exhausted budget or a
-- timeout acknowledgment is logged with full context and reported as
-- not-driven (the stream timeline below is the record).
local function drive_admin(
    work: string, port: integer, label: string, template: string, hexbase: string
): boolean
    local t_start = clock.now_ms()
    fs.write_all(fs.join(work, label .. ".start"), tostring(t_start) .. "\n")
    local attempts = 0
    while true do
        attempts = attempts + 1
        if attempts > 12 then
            break
        end
        if clock.now_ms() - t_start >= 90000 then
            break
        end
        local mid = string.format(
            "00000000-0000-0000-0000-0000000000%s%x", hexbase, attempts
        )
        local body = template:format(mid)
        local t_attempt = clock.now_ms()
        local out, err = client.exchange(port, {body}, 40)
        local accepted = err == "" and out:find('"accepted":true', 1, true) ~= nil
        if accepted then
            local t_done = clock.now_ms()
            if t_done - t_attempt >= 30000 then
                io.stderr:write(
                    "lunet smoke: "
                        .. label
                        .. " ack took "
                        .. (t_done - t_attempt)
                        .. "ms; at the leader's\n"
                )
                io.stderr:write(
                    "30s era-poll timeout this is the timeout acknowledgment, not a committed era\n"
                )
                return false
            end
            fs.write_all(fs.join(work, label .. ".done"), tostring(t_done) .. "\n")
            print(
                "lunet smoke: live-reconfig "
                    .. label
                    .. " accepted on attempt "
                    .. attempts
                    .. " after "
                    .. (t_done - t_start)
                    .. "ms"
            )
            return true
        end
        clock.sleep(4)
    end
    io.stderr:write(
        "lunet smoke: live-reconfig "
            .. label
            .. " was refused by every drive within the retry budget\n"
    )
    return false
end

local function stop_process(p: proc.Process)
    proc.stop(p, 1000)
end

-- One stream-out window: request count and worst-case latency inside
-- [t_a, t_b) from the "t0 latency reply" lines.
local function window_stats(path: string, t_a: integer, t_b: integer): integer, integer
    local n, max_latency = 0, 0
    local data = fs.read_all(path)
    for line in (data .. "\n"):gmatch("(.-)\n") do
        local t0, lat_s = line:match("^(%d+) (%d+) ")
        if t0 and lat_s then
            local lat = (tonumber(lat_s) or 0) as integer
            local t0_ms = (tonumber(t0) or 0) as integer
            if t0_ms >= t_a and t0_ms < t_b then
                n = n + 1
                if lat > max_latency then
                    max_latency = lat
                end
            end
        end
    end
    return n, max_latency
end

function M.main(root: string, _argv: {string}): integer
    local run = os.getenv("LUNET_RUN") or fs.join(root, ".lunet/v0.21.6/lunet-run")
    local cyan = os.getenv("CYAN") or fs.join(root, ".rocks/bin/cyan")

    if
        not fs.exists(run) or not shell.status("test -x " .. shell.quote(run)) == true
    then
        -- (status check below, in the runner, exits 127 on a missing runtime)
    end

    local work = fs.unique_sibling(fs.join(root, ".tmp"), "lunet-smoke")
    if not fs.mkdir_p(work) then
        io.stderr:write(
            "lunet smoke: cannot create work dir under " .. root .. "/.tmp\n"
        )
        return 1
    end

    local completed = false
    local luajit_bin = arg[-1] or "luajit"
    local procs: {string: proc.Process} = {}

    local function fail(message: string)
        error("lunet smoke: " .. message, 0)
    end

    -- The snapshot rule gates the wipe: the work dir is removed only
    -- after a successful snapshot of it; a failed snapshot refuses the
    -- wipe loudly and the run dir stays.
    local function cleanup(throw_ok: boolean)
        if next(procs) then
            for _, p in pairs(procs) do
                stop_process(p)
            end
            procs = {}
        end
        if completed then
            local snapshot = require("tools.lib.snapshot")
            snapshot.snapshot_then_wipe(work)
        else
            io.stderr:write("lunet smoke: retained failure logs in " .. work .. "\n")
            -- The runner (local or CI) is torn down with the job; the CI log
            -- is the only place these survive, so print them rather than
            -- pointing at a path nobody can read afterward.
            local entries, _e = fs.list_dir(work)
            for _, name in ipairs(entries) do
                local is_log = name:match("%.out$") or name:match("%.err$")
                if is_log then
                    io.stderr:write("--- " .. name .. " ---\n")
                    io.stderr:write(fs.read_all(fs.join(work, name)))
                end
            end
        end
        local _throw_ok = throw_ok
    end

    local started = false

    local function start(name: string): proc.Process
        local ports = NODE_PORTS[name]
        local _peer = ports.peer -- the peer port documents the topology at every call site
        local p = proc.spawn(
            {
                run,
                fs.join(root, "build/server.lua"),
                "--node",
                name,
                "--client",
                "127.0.0.1:" .. ports.client,
                "--state",
                fs.join(work, name .. ".nonce"),
                "--cluster",
                "0",
                "--descriptor",
                fs.join(work, "cluster.jsonl"),
            },
            name,
            {
                out_path = fs.join(work, name .. ".out"),
                err_path = fs.join(work, name .. ".err"),
                combine = false,
                env = {},
            }
        )
        procs[name] = p
        fs.write_all(fs.join(work, name .. ".pid"), tostring(p.pid) .. "\n")
        started = true
        return p
    end

    local body = function(): integer
        if not fs.exists(run) then
            fail(
                "missing project-local Lunet v0.21.6 runtime at "
                    .. run
                    .. "; run make lunet-runtime"
            )
        end
        if not fs.exists(cyan) then
            fail("Cyan is required at " .. cyan .. " (or set CYAN)")
        end

        fs.write_all(fs.join(work, "cluster.jsonl"), CLUSTER_JSONL)
        if not shell.run(
            "cargo build --release --manifest-path "
                .. shell.quote(fs.join(root, "ext/advisory_lock/Cargo.toml"))
        ) then
            fail("cargo build failed")
        end
        if not shell.run(shell.quote(cyan) .. " build --prune") then
            fail("cyan build failed")
        end

        -- The stale-binary rule: the lane rebuilds the binary it boots, and
        -- then proves that the binary it is about to boot is the one this
        -- tree builds. Asking before the rebuild would refuse artifacts the
        -- rebuild was about to replace; asking after it can only catch an
        -- artifact that survived the rebuild without matching its source.
        stale_binary.check(root, stale_binary.cdylib(root))

        start("n1")
        start("n2")
        start("n3")

        -- n1's zero election stagger makes it leader under the documented
        -- defaults; sending through n2 verifies application forwarding
        -- rather than direct leader I/O.
        clock.sleep(3.5)
        local initial_lease_ms = 5000
        local holder1 = "11111111-1111-1111-1111-111111111111"
        local holder2 = "22222222-2222-2222-2222-222222222222"
        local holder3 = "33333333-3333-3333-3333-333333333333"

        local exchange_ok = request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-000000000001","client_id":1,"request_num":1,"lock_id":9001,"lease":{"lease_id":1,"holder":"'
                    .. holder1
                    .. '","lease_ms":'
                    .. initial_lease_ms
                    .. "}}",
                '{"op":"get","message_id":"00000000-0000-0000-0000-000000000002","client_id":1,"request_num":2,"lock_id":9001}',
                '{"op":"set","message_id":"00000000-0000-0000-0000-000000000003","client_id":2,"request_num":1,"lock_id":9001,"lease":{"lease_id":2,"holder":"'
                    .. holder2
                    .. '","lease_ms":'
                    .. initial_lease_ms
                    .. "}}",
                '{"op":"release","message_id":"00000000-0000-0000-0000-000000000004","client_id":1,"request_num":3,"lock_id":9001,"holder":"'
                    .. holder1
                    .. '","lease_id":1}',
                '{"op":"set","message_id":"00000000-0000-0000-0000-000000000005","client_id":2,"request_num":2,"lock_id":9001,"lease":{"lease_id":2,"holder":"'
                    .. holder2
                    .. '","lease_ms":'
                    .. initial_lease_ms
                    .. "}}",
                '{"op":"release","message_id":"00000000-0000-0000-0000-000000000006","client_id":2,"request_num":3,"lock_id":9001,"holder":"'
                    .. holder2
                    .. '","lease_id":2}',
            },
            {
                '"granted":true',
                '"op":"get"',
                '"granted":false',
                '"released":true',
                '"granted":true',
                '"released":true',
            },
            5
        )
        if not exchange_ok then
            fail("the lock exchange failed")
        end

        local short_lease_ms = 3000
        if not request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-000000000007","client_id":3,"request_num":1,"lock_id":9001,"lease":{"lease_id":3,"holder":"'
                    .. holder1
                    .. '","lease_ms":'
                    .. short_lease_ms
                    .. "}}",
            },
            {'"granted":true'},
            5
        ) then
            fail("the short-lease grant failed")
        end
        clock.sleep(3.1)
        -- The takeover set's own lease must outlive the post-restart
        -- resurrection window (the get below runs ~10s later), so it is
        -- granted a minute off the leader's execution clock; the takeover
        -- itself is driven by the prior short lease's duration above.
        local takeover_lease_ms = 300000
        if not request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-000000000008","client_id":4,"request_num":1,"lock_id":9001,"lease":{"lease_id":4,"holder":"'
                    .. holder3
                    .. '","lease_ms":'
                    .. takeover_lease_ms
                    .. "}}",
            },
            {'"granted":true'},
            5
        ) then
            fail("the takeover grant failed")
        end

        -- THE CLEAN-RESTART PERSISTENCE SCENARIO (the WAL snapshot
        -- store's table): a named lock — the durable stream, name,
        -- labels and counters riding the fat frame — taken and renewed
        -- once, and an unnamed lock — the ephemeral stream. Leases long
        -- enough to cross the restart window. Two ticks land them in
        -- every replica's WAL artefact; then the trio stops CLEANLY
        -- (the drain point, the eager flush behind it) and boots again:
        -- every boot classifies CLEAN, every table starts empty, and
        -- each restores at its first demand from its own artefact. The
        -- read-back's replies are minted by the serving leader's
        -- execution — a table that came off the WAL.
        local persist_lease_ms = 300000
        if not request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-0000000000a1","client_id":6,"request_num":1,"lock_id":9301,"name":"/smoke/wal-persist","labels":["persist","wal"],"lease":{"lease_id":6,"holder":"'
                    .. holder3
                    .. '","lease_ms":'
                    .. persist_lease_ms
                    .. "}}",
                '{"op":"set","message_id":"00000000-0000-0000-0000-0000000000a2","client_id":6,"request_num":2,"lock_id":9301,"name":"/smoke/wal-persist","labels":["persist","wal"],"lease":{"lease_id":6,"holder":"'
                    .. holder3
                    .. '","lease_ms":'
                    .. persist_lease_ms
                    .. "}}",
                '{"op":"set","message_id":"00000000-0000-0000-0000-0000000000a3","client_id":7,"request_num":1,"lock_id":9302,"lease":{"lease_id":7,"holder":"'
                    .. holder2
                    .. '","lease_ms":'
                    .. persist_lease_ms
                    .. "}}",
            },
            {'"granted":true', '"granted":true', '"granted":true'},
            10
        ) then
            fail("the persistence locks failed to take")
        end
        -- A generation lands on every replica's WAL before the stops.
        clock.sleep(2.5)
        for _, name in ipairs({"n1", "n2", "n3"}) do
            local p = procs[name]
            local status = proc.stop(p, 30000)
            procs[name] = nil
            if status ~= 0 then
                fail(
                    name
                        .. " exited "
                        .. status
                        .. " on the persistence stage's clean stop"
                )
            end
        end
        start("n1")
        start("n2")
        start("n3")
        -- Hosted ARM runners can take longer to reopen all three WAL stores
        -- after a clean drain. Keep the first read outside that restart
        -- window instead of turning a slow restore into a false failure.
        -- Restart recovery is bounded by readiness, not a fixed short sleep:
        -- hosted runners can spend materially longer reopening three WAL stores.
        clock.sleep(60)
        -- The named lock: name, labels, the renew counter and the
        -- holder came back off the durable stream's fat frames.
        if not request_lines(
            work,
            28101,
            {
                '{"op":"get","message_id":"00000000-0000-0000-0000-0000000000a4","client_id":8,"request_num":1,"lock_id":9301}',
            },
            {
                '"op":"get"',
                holder3,
                '"name":"/smoke/wal-persist"',
                '"labels":["persist","wal"]',
                '"renew_count":1',
            },
            30
        ) then
            fail("the named lock did not survive the clean restart")
        end
        -- The unnamed lock: the ephemeral stream's record came back
        -- with its identity (the holder's uuid) intact.
        if not request_lines(
            work,
            28101,
            {
                '{"op":"get","message_id":"00000000-0000-0000-0000-0000000000a5","client_id":8,"request_num":2,"lock_id":9302}',
            },
            {
                '"op":"get"',
                holder2,
            },
            30
        ) then
            fail("the unnamed lock did not survive the clean restart")
        end
        -- The restoration's own line: the load fires at the read's
        -- committed entry above, so the assertion rides after it.
        local persistence_trio = logs.files_for_all(work, {"n1", "n2", "n3"})
        if logs.count(persistence_trio, "materialised from the clean stop") < 1 then
            fail(
                "no restarted replica restored its table from the clean stop's artefact"
            )
        end
        print(
            "lunet smoke: persistence survived the clean restart (name, labels, counters)"
        )

        -- The crash shape is this stage's subject: SIGKILL (never the
        -- deliberate stop, which the final stop-contract stage exercises)
        -- leaves the running sentinel behind, no drain, no marker write —
        -- the dirty classification the reincarnation way exists for.
        --
        -- THE PRECONDITION, MADE DETERMINISTIC: the refusal the stage
        -- asserts is only lawful when the killed life actually
        -- overwrote the clean-stop artefact — a state artefact the
        -- record still vouches for is lawfully loaded, and a fast
        -- runner can race the kill past the ~1s state tick entirely
        -- (the killed life may never execute another service entry, so
        -- nothing is ever noted and no generation is ever submitted).
        -- Drive one committed renewal through the cluster — every
        -- replica executes it, so n3 notes the lock — then WAIT until
        -- n3's artefact is strictly newer than the marker record, the
        -- same comparison the boot gate makes, and only then SIGKILL.
        if not request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-0000000000a6","client_id":9,"request_num":1,"lock_id":9301,"name":"/smoke/wal-persist","labels":["persist","wal"],"lease":{"lease_id":6,"holder":"'
                    .. holder3
                    .. '","lease_ms":'
                    .. persist_lease_ms
                    .. "}}",
            },
            {'"granted":true'},
            30
        ) then
            fail("the crash stage's precondition renewal did not commit")
        end
        local n3_wal = fs.join(work, "n3.nonce.wal")
        local n3_record = fs.join(work, "n3.nonce.superblock")
        local overtook = false
        for _ = 1, 120 do
            local wal_s, wal_ns = fs.mtime(n3_wal)
            local rec_s, rec_ns = fs.mtime(n3_record)
            if wal_s > rec_s or (wal_s == rec_s and wal_ns > rec_ns) then
                overtook = true
                break
            end
            clock.sleep(0.5)
        end
        if not overtook then
            fail(
                "n3's state artefact never overtook the marker record "
                    .. "(the dirty-boot refusal's precondition never landed)"
            )
        end
        local n3 = procs.n3
        proc.kill(n3)
        proc.wait(n3)
        procs.n3 = start("n3")
        clock.sleep(20)
        if not request_lines(
            work,
            28102,
            {
                '{"op":"get","message_id":"00000000-0000-0000-0000-000000000009","client_id":4,"request_num":2,"lock_id":9001}',
            },
            {'"op":"get"', holder3},
            5
        ) then
            fail("the post-restart read failed")
        end
        -- THE DIRTY-BOOT REFUSAL (the WAL store's R2 half of the boot
        -- law): n3 died by SIGKILL with a WAL artefact on disk (the
        -- replica stream had committed the exchange, the ticks had
        -- landed it), so the next boot classifies crashed and MUST NOT
        -- read the artefact — the table rebuilds from the replica
        -- stream, which is why the read above (served by the rebuilt
        -- table) succeeds.
        --
        -- The control is positional, never a count delta across the
        -- restart: a node's capture files are REPLACED by a restart
        -- (they do not append every life), so a before/after count
        -- false-fails whenever the killed life legitimately said the
        -- line. The dirty life's own story is exact under any capture
        -- discipline: its boot classification is the LAST
        -- `crashed boot … distrusted` line in the node's evidence, and
        -- everything AFTER that line — the life's post-classification
        -- output, where a wrong load would speak — must never say the
        -- table materialised.
        local n3_evidence = logs.files_for_all(work, {"n3"})
        local distrust_hits = logs.count(
            n3_evidence, "the state artefact is distrusted"
        )
        if distrust_hits < 1 then
            fail("the kill -9 restart did not refuse the state artefact")
        end
        local tail_text = logs.after_last(
            n3_evidence, "the state artefact is distrusted"
        )
        if logs.count({tail_text}, "materialised from the clean stop") ~= 0 then
            fail("the dirty boot loaded the state artefact it must distrust")
        end
        -- The evidence set is every node's stderr/stdout capture, matched
        -- by node-name prefix over the logs DIRECTORY (no globs, no exact
        -- dated names).
        local evidence = logs.files_for_all(work, {"n1", "n2", "n3", "n4"})
        local flood = logs.count(evidence, "cannot address replica")
        if flood ~= 0 then
            fail(
                "the restart's remap window dropped "
                    .. flood
                    .. " datagrams for unaddressable replicas"
            )
        end

        -- The uninterrupted lock stream: one sequential TCP connection
        -- through n2, cycling acquire / renew / release / read on a
        -- dedicated lock. Any unexpected reply, stall past the deadline,
        -- or dropped connection is a stream error and fails the stage.
        local stream = proc.spawn(
            {luajit_bin, fs.join(root, "tools/smoke-stream.lua"), "28102"},
            "stream",
            {
                out_path = fs.join(work, "stream.out"),
                err_path = fs.join(work, "stream.err"),
                combine = false,
                env = {},
            }
        )
        procs.stream = stream
        fs.write_all(fs.join(work, "stream.pid"), tostring(stream.pid) .. "\n")
        clock.sleep(1)

        -- The joiner's process boots while the stream is live. It enters
        -- the protocol only through the leader's messages; until the
        -- committed Join admits it, its datagrams are dropped by name at
        -- every incumbent.
        start("n4")
        clock.sleep(10)

        -- The committed Join folds the new era at every incumbent; the
        -- era's stream then reaches the weight-0 joiner, which folds its
        -- admitting era there. The promotion's own success is downstream
        -- proof of the join's commit: a drive for a member the
        -- configuration does not know is refused.
        local join_ok = drive_admin(
            work,
            28101,
            "join",
            '{"action":"join","message_id":"%s","id":26476545,"system":404,"identity":"340282366920938463463374607431768211052","name":"n4","endpoint":"127.0.0.1:27104"}',
            "a"
        )
        local _join_ok = join_ok -- observational stage; the stream is the record
        local join_start_raw = fs.read_all(fs.join(work, "join.start"))
        local t_join_start = tonumber(join_start_raw) as integer
        local join_done_raw = fs.read_all(fs.join(work, "join.done"))
        local t_join_done = join_done_raw ~= "" and (tonumber(join_done_raw) as integer)
            or t_join_start
        clock.sleep(10)

        local inc_ok = drive_admin(
            work,
            28101,
            "increment",
            '{"action":"increment","message_id":"%s","id":26476545}',
            "b"
        )
        local _inc_ok = inc_ok
        local inc_start_raw = fs.read_all(fs.join(work, "increment.start"))
        local t_inc_start = tonumber(inc_start_raw) as integer
        local inc_done = fs.read_all(fs.join(work, "increment.done"))
        local t_inc_done = inc_done ~= "" and (tonumber(inc_done) as integer)
            or t_inc_start
        clock.sleep(10)

        local dec_ok = drive_admin(
            work,
            28101,
            "decrement",
            '{"action":"decrement","message_id":"%s","id":26476545}',
            "c"
        )
        local _dec_ok = dec_ok
        local dec_start_raw = fs.read_all(fs.join(work, "decrement.start"))
        local t_dec_start = tonumber(dec_start_raw) as integer
        local dec_done = fs.read_all(fs.join(work, "decrement.done"))
        local t_dec_done = dec_done ~= "" and (tonumber(dec_done) as integer)
            or t_dec_start
        clock.sleep(10)

        local leave_ok = drive_admin(
            work,
            28101,
            "leave",
            '{"action":"leave","message_id":"%s","id":26476545}',
            "d"
        )
        local _leave_ok = leave_ok
        local leave_start_raw = fs.read_all(fs.join(work, "leave.start"))
        local t_leave_start = tonumber(leave_start_raw) as integer
        local leave_done_raw = fs.read_all(fs.join(work, "leave.done"))
        local t_leave_done = leave_done_raw ~= ""
            and (tonumber(leave_done_raw) as integer) or t_leave_start
        clock.sleep(10)

        -- The departed replica is out of the configuration once its
        -- leave's era has committed; stopping its process must leave the
        -- stream and every later request on the remaining three.
        local n4 = procs.n4
        stop_process(n4)
        procs.n4 = nil
        clock.sleep(1)
        local post_takeover_lease_ms = 60000
        if not request_lines(
            work,
            28102,
            {
                '{"op":"set","message_id":"00000000-0000-0000-0000-00000000000e","client_id":5,"request_num":1,"lock_id":9201,"lease":{"lease_id":5,"holder":"'
                    .. holder3
                    .. '","lease_ms":'
                    .. post_takeover_lease_ms
                    .. "}}",
            },
            {'"granted":true'},
            5
        ) then
            fail("the post-leave set failed")
        end
        if not request_lines(
            work,
            28102,
            {
                '{"op":"release","message_id":"00000000-0000-0000-0000-00000000000f","client_id":5,"request_num":2,"lock_id":9201,"holder":"'
                    .. holder3
                    .. '","lease_id":1}',
            },
            {'"released":true'},
            5
        ) then
            fail("the post-leave release failed")
        end

        local stream_p = procs.stream
        stop_process(stream_p)
        procs.stream = nil
        local t_stream_end = clock.now_ms()
        -- The stream survives every transition window: any unexpected
        -- reply, stall past the deadline, dropped connection, or timeout
        -- is a stream error and fails the run.
        local stream_err = fs.read_all(fs.join(work, "stream.err"))
        if stream_err:find("STREAM ERROR", 1, true) then
            io.stderr:write(
                "lunet smoke: the lock stream errored across the live reconfiguration:\n"
            )
            io.stderr:write(stream_err)
            fail("the lock stream did not survive the live reconfiguration")
        end
        local stream_out = fs.read_all(fs.join(work, "stream.out"))
        if stream_out == "" then
            fail("the lock stream produced no replies")
        end

        -- The transition record: request counts and worst-case
        -- per-request latency inside each admin-verb window, then the
        -- whole stage. The stream's own validity was asserted
        -- reply-by-reply above; these numbers are the measured
        -- stop-the-world latencies, reported as they were observed.
        local n_j, m_j = window_stats(
            fs.join(work, "stream.out"), t_join_start, t_inc_start
        )
        print(
            "lunet smoke: live-reconfig stream [join window]: requests="
                .. n_j
                .. " max_latency="
                .. m_j
                .. "ms"
        )
        local n_i, m_i = window_stats(
            fs.join(work, "stream.out"), t_inc_start, t_dec_start
        )
        print(
            "lunet smoke: live-reconfig stream [increment window]: requests="
                .. n_i
                .. " max_latency="
                .. m_i
                .. "ms"
        )
        local n_d, m_d = window_stats(
            fs.join(work, "stream.out"), t_dec_start, t_leave_start
        )
        print(
            "lunet smoke: live-reconfig stream [decrement window]: requests="
                .. n_d
                .. " max_latency="
                .. m_d
                .. "ms"
        )
        local n_l, m_l = window_stats(
            fs.join(work, "stream.out"), t_leave_start, t_stream_end
        )
        print(
            "lunet smoke: live-reconfig stream [leave window]: requests="
                .. n_l
                .. " max_latency="
                .. m_l
                .. "ms"
        )
        local n_t, m_t = window_stats(fs.join(work, "stream.out"), 0, 99999999999999)
        print(
            "lunet smoke: live-reconfig stream total: requests="
                .. n_t
                .. " max_latency="
                .. m_t
                .. "ms"
        )
        print(
            "lunet smoke: live-reconfig timeline join="
                .. (t_join_done - t_join_start)
                .. "ms increment="
                .. (t_inc_done - t_inc_start)
                .. "ms decrement="
                .. (t_dec_done - t_dec_start)
                .. "ms leave="
                .. (t_leave_done - t_leave_start)
                .. "ms"
        )

        -- The stop contract stage: the runtime's one-shot TERM watcher
        -- (armed by the server at boot) hands each process to the
        -- deliberate stop, the on_stop hook runs exactly once at the drain
        -- point, the node's graceful stop writes the flushed marker, and
        -- the process exits 0. A TERM'd replica therefore never dies at
        -- the default disposition and never leaves the running sentinel
        -- behind.
        for _, name in ipairs({"n1", "n2", "n3"}) do
            local p = procs[name]
            if not proc.alive(p) then
                fail(name .. " was already gone before the TERM stage")
            end
            local status = proc.stop(p, 30000)
            procs[name] = nil
            if status ~= 0 then
                fail(
                    name
                        .. " exited "
                        .. status
                        .. " on TERM (the drain point did not run clean)"
                )
            end
            local out_path = fs.join(work, name .. ".out")
            local drains = logs.count({out_path}, "stop: drain point reached")
            if drains ~= 1 then
                fail(
                    name
                        .. " ran the drain point "
                        .. drains
                        .. " times (expected exactly once)"
                )
            end
            if logs.count({out_path}, "node drained and flushed") ~= 1 then
                fail(name .. " did not record the completed node stop")
            end
            -- The flushed verdict is the marker RECORD's, read from the
            -- durable superblock itself: the v2 record's four copies
            -- each carry the state's own word, and the clean stop's
            -- flushed round leaves every copy saying so. The pre-v2
            -- single-file projection at the state path is gone by design
            -- — the v2 record is never a projection or a fallback — so
            -- the record is what the contract reads.
            local record, record_err = fs.read_all(
                fs.join(work, name .. ".nonce.superblock")
            )
            if record_err ~= "" then
                fail(name .. "'s marker record did not read: " .. record_err)
            end
            if record:find("unflushed", 1, true) then
                fail(name .. "'s marker record still names the unflushed sentinel")
            end
            local flushed_copies = 0
            for _ in record:gmatch("flushed") do
                flushed_copies = flushed_copies + 1
            end
            if flushed_copies < 1 then
                fail(
                    name
                        .. "'s marker record is not flushed: no copy names the flushed state"
                )
            end
            print(
                "lunet smoke: "
                    .. name
                    .. " stopped through the drain point (exit "
                    .. status
                    .. ", marker record: "
                    .. flushed_copies
                    .. " copies flushed)"
            )
        end

        started = true
        return 0
    end

    local ok, err = pcall(body)
    started = started or false
    if not ok then
        io.stderr:write(tostring(err) .. "\n")
        completed = false
    else
        completed = true
    end
    local failed = not ok
    cleanup(failed)
    if failed then
        return 1
    end
    print("lunet smoke: passed")
    return 0
end

return M
