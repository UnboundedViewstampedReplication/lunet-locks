local advisory_lock = require("advisory_lock")
local cluster_config = require("cluster_config")
local tested = require("tested")

-- A unique scratch marker path under the repo's .tmp: each test's node
-- boots on its own marker and its own WAL artefact.
local function scratch_state(name: string): string
    local path = ".tmp/teal-ffi/"
        .. name
        .. "-"
        .. tostring(os.time())
        .. "-"
        .. tostring(math.random(1000000))
        .. ".nonce"
    os.execute("mkdir -p .tmp/teal-ffi")
    return path
end

-- Three transport rows with distinct systems and opaque 128-bit identities.
local function members(): {cluster_config.ClusterNode}
    local nodes: {cluster_config.ClusterNode} = {}
    -- The systems at full width too, the coordinate pair's flip values:
    -- u128::MAX, the high bit, and one — distinct full-width seats.
    local identities = {
        "340282366920938463463374607431768211455",
        "170141183460469231731687303715884105728",
        "1",
    }
    local systems = {
        "340282366920938463463374607431768211455",
        "170141183460469231731687303715884105729",
        "1",
    }
    for index = 1, 3 do
        table.insert(
            nodes,
            {
                id = index,
                system = systems[index],
                identity = identities[index],
                name = ({"a", "b", "c"})[index] as string,
                host = "127.0.0.1",
                port = 27200 + index,
                genesis = true,
            }
        )
    end
    return nodes
end

tested.test(
    "the read-only console reports the build's own identity",
    function()
        local properties = advisory_lock.version_properties()
        local keys: {string} = {}
        for _, key in ipairs({"version", "sha", "dirty", "feature_shape"}) do
            local value = properties[key]
            assert(
                type(value) == "string" and value ~= "", "the console carries " .. key
            )
            table.insert(keys, key)
        end
        local feature = properties.feature_shape:match("^[^+]*") or "?"
        local is_boolean = properties.dirty == "true" or properties.dirty == "false"
        -- The dirty stamp is a fact about the tree at build time, so its
        -- value is the build's and not the console's: the console's
        -- contract is that it arrives as one of the two booleans, and a
        -- clean-tree build is a correct build.
        local dirty = is_boolean and "a-boolean" or properties.dirty
        local boolean = tostring(is_boolean)
        tested.assert(
            {
                given = "the build's own identity facts, as the console reports them",
                should = "the four keys, the feature shape named production first, dirty a boolean",
                expected = "4:production:a-boolean:true",
                actual = tostring(#keys)
                    .. ":"
                    .. feature
                    .. ":"
                    .. dirty
                    .. ":"
                    .. boolean,
            }
        )
    end
)

-- The state seam's FFI surface, against the real cdylib: the WAL store
-- mounts at the node's construction, a tick with nothing changed is a
-- no-op success, the per-stream counters read all zeros through
-- `state_status`, and the stop completes clean with the
-- submit-before-flush seat in place.
tested.test(
    "the state tick and the per-stream counters ride the FFI",
    function()
        local node = advisory_lock.new(
            members(), "a", "0", scratch_state("tick"), "", 0
        )
        local ok, outcome = node:state_tick()
        tested.assert(
            {
                given = "a fresh node's state tick with nothing changed",
                should = "submit nothing and report success",
                expected = "true:",
                actual = tostring(ok) .. ":" .. (outcome or "?"),
            }
        )
        local counters, status_ok, status_error = node:state_status()
        tested.assert(
            {
                given = "a fresh WAL mount's per-stream status read",
                should = "answer with the counters, never raise",
                expected = "true:",
                actual = tostring(status_ok) .. ":" .. (status_error or "?"),
            }
        )
        tested.assert(
            {
                given = "a fresh WAL mount's per-stream counters",
                should = "read zero across both streams, nothing outstanding",
                expected = "0:0:0:0:0:0:0:0",
                actual = table.concat(
                    {
                        tostring(counters.ephemeral.completed_generations),
                        tostring(counters.ephemeral.completed_records),
                        tostring(counters.ephemeral.refusals),
                        tostring(counters.ephemeral.in_flight),
                        tostring(counters.durable.completed_generations),
                        tostring(counters.durable.completed_records),
                        tostring(counters.durable.refusals),
                        tostring(counters.durable.in_flight),
                    },
                    ":"
                ),
            }
        )
        tested.assert(
            {
                given = "a node stopped through the drain point",
                should = "stop clean with the tick-before-flush seat in place",
                expected = "true",
                actual = tostring(node:stop()),
            }
        )
    end
)

-- The cluster word derivation's validation, pinned through the public
-- constructor: the cluster text must be a non-negative decimal u128.
-- Every refusal raises before any native call is made; the accepted
-- edges construct real nodes through the same gate.
tested.test(
    "the cluster text is validated as a non-negative decimal u128",
    function()
        local nonnumeric = pcall(
            function()
                advisory_lock.new(
                    members(), "a", "zero", scratch_state("cluster"), "", 0
                )
            end
        )
        local over_u128 = pcall(
            function()
                advisory_lock.new(
                    members(),
                    "a",
                    "340282366920938463463374607431768211456",
                    scratch_state("cluster"),
                    "",
                    0
                )
            end
        )
        local negative = pcall(
            function()
                advisory_lock.new(members(), "a", "-1", scratch_state("cluster"), "", 0)
            end
        )
        local accepted = select(
            1,
            pcall(
                function()
                    local node = advisory_lock.new(
                        members(),
                        "a",
                        "340282366920938463463374607431768211455",
                        scratch_state("cluster-max"),
                        "",
                        0
                    )
                    node:stop()
                end
            )
        )
        local zero_padded = select(
            1,
            pcall(
                function()
                    local node = advisory_lock.new(
                        members(), "a", "007", scratch_state("cluster-padded"), "", 0
                    )
                    node:stop()
                end
            )
        )
        tested.assert(
            {
                given = "a non-numeric, an over-u128, and a negative cluster; then the u128 max and a zero-padded value",
                should = "refuse the first three at the gate; construct and stop clean on the accepted edges",
                expected = "false:false:false:true:true",
                actual = tostring(nonnumeric)
                    .. ":"
                    .. tostring(over_u128)
                    .. ":"
                    .. tostring(negative)
                    .. ":"
                    .. tostring(accepted)
                    .. ":"
                    .. tostring(zero_padded),
            }
        )
    end
)

-- The AOF-backed constructor's Teal wrapper, pinned: the same grammar as
-- the blocking creator with the AOF directory and flush cadence in the
-- state seat; the node mounts, ticks, and stops clean through the FFI.
tested.test(
    "the AOF-backed constructor mounts and stops through the FFI",
    function()
        local state = scratch_state("aof-wrapper")
        local aof_dir = ".tmp/teal-ffi/aof-"
            .. tostring(os.time())
            .. "-"
            .. tostring(math.random(1000000))
        os.execute("mkdir -p " .. aof_dir)
        local node = advisory_lock.new_aof(members(), "a", "0", state, aof_dir, 0)
        local ok, outcome = node:state_tick()
        tested.assert(
            {
                given = "a fresh AOF-mounted node's state tick",
                should = "report success like the blocking mount",
                expected = "true:",
                actual = tostring(ok) .. ":" .. (outcome or "?"),
            }
        )
        tested.assert(
            {
                given = "an AOF-mounted node stopped through the drain point",
                should = "stop clean",
                expected = "true",
                actual = tostring(node:stop()),
            }
        )
    end
)

-- The cluster text must BE the cluster coordinate: the words the native
-- ABI receives compose back to the exact decimal the operator wrote.
-- Distinct cluster numbers are distinct coordinates — the marker gate
-- refuses a resume under any other number, exactly as it refuses a
-- wrong system.
tested.test(
    "distinct cluster numbers are distinct marker coordinates",
    function()
        local big = "340000000000000000000000000000000000000"
        local other = "339000000000000000000000000000000000000"
        local state = scratch_state("cluster-coordinates")

        local function boot(cluster_text: string): boolean
            local ok = select(
                1,
                pcall(
                    function()
                        local node = advisory_lock.new(
                            members(), "a", cluster_text, state, "", 0
                        )
                        node:stop()
                    end
                )
            )
            return ok
        end

        -- Life one under the 39-digit number: constructs and stops.
        tested.assert(
            {
                given = "a cluster number at the top of the u128 range",
                should = "construct and stop clean",
                expected = "true",
                actual = tostring(boot(big)),
            }
        )
        -- The same number resumes its own marker.
        tested.assert(
            {
                given = "a reopen under the SAME number",
                should = "resume clean: the coordinate matches",
                expected = "true",
                actual = tostring(boot(big)),
            }
        )
        -- A DIFFERENT number must refuse the marker: the coordinates
        -- differ, so the boot-read gate answers HOST MISMATCH.
        tested.assert(
            {
                given = "a reopen under the DIFFERENT number " .. other,
                should = "refuse: distinct numbers are distinct coordinates",
                expected = "false",
                actual = tostring(boot(other)),
            }
        )
        tested.assert(
            {
                given = "a reopen under cluster 0",
                should = "refuse: zero is a third, distinct coordinate",
                expected = "false",
                actual = tostring(boot("0")),
            }
        )
    end
)

-- The system resolution's drive against the real cdylib: a non-join verb
-- carries no system on the wire; the membership model resolves it; and the
-- resolved system is what crosses the adapter's reconfigure gate. The
-- wire's empty system is the regression signature: a drive without the
-- resolution raises at the gate before the core is ever reached, while a
-- drive with the model-resolved system clears the gate (whatever the
-- fresh node's own state answers, it is never the system gate).
tested.test(
    "a non-join verb's system resolves from the membership model, not the wire",
    function()
        local admin = require("admin")
        local snapshot = require("snapshot")
        local verb_valid, verb = admin.decode_verb(
            '{"action":"increment","message_id":"00000000-0000-0000-0000-000000000009","id":2}'
        )
        tested.assert(
            {
                given = "a non-join verb's strict decode",
                should = "carry no system on the wire: the join is the only verb that names it",
                expected = "true:",
                actual = tostring(verb_valid) .. ":" .. verb.system,
            }
        )
        local model = snapshot.descriptor_model(members())
        local system = snapshot.member_system(model.members, 2)
        tested.assert(
            {
                given = "the membership model's own row for the verb's target",
                should = "resolve the system the snapshots disseminate, a valid identity",
                expected = members()[2].system .. ":true",
                actual = system
                    .. ":"
                    .. tostring(cluster_config.identity_valid(system)),
            }
        )
        local node = advisory_lock.new(
            members(), "a", "0", scratch_state("system-resolution"), "", 0
        )
        local gate_hit, gate_text = pcall(
            function(): any
                local driven, proposed = node:reconfigure("increment", 2, "", "")
                return tostring(driven) .. ":" .. tostring(proposed)
            end
        )
        local crossed, crossed_text = pcall(
            function(): any
                local driven, proposed = node:reconfigure("increment", 2, system, "")
                return tostring(driven) .. ":" .. tostring(proposed)
            end
        )
        node:stop()
        -- The empty system's drive raises at the gate before the core is
        -- ever reached; the model-resolved system's drive clears the gate,
        -- so whatever its fresh node answers, the answer is never a raise
        -- naming the system gate.
        tested.assert(
            {
                given = "a drive with the wire's empty system",
                should = "raise at the reconfigure gate: identity_valid refuses it before the core",
                expected = "false:true",
                actual = tostring(gate_hit)
                    .. ":"
                    .. tostring(
                        tostring(gate_text):match("reconfigure system") ~= nil
                    ),
            }
        )
        tested.assert(
            {
                given = "a drive with the model-resolved system",
                should = "clear the reconfigure gate: the fresh node's answer is an outcome, never the gate's raise",
                expected = "true",
                actual = tostring(
                    crossed
                        and tostring(crossed_text):match("reconfigure system") == nil
                ),
            }
        )
    end
)

return tested
