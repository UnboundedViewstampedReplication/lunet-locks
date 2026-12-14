local cluster_config = require("cluster_config")
local tested = require("tested")

local function fails(f: function(): boolean): boolean
    local ok = pcall(f)
    return not ok
end

local MAX_IDENTITY = "340282366920938463463374607431768211455"

local function line(
    id: integer,
    name: string,
    port: integer,
    genesis: boolean,
    system: string,
    identity: string
): string
    return '{"id":'
        .. tostring(id)
        .. ',"system":"'
        .. system
        .. '","identity":'
        .. string.format("%q", identity)
        .. ',"name":'
        .. string.format("%q", name)
        .. ',"host":"127.0.0.1","port":'
        .. tostring(port)
        .. ',"genesis":'
        .. tostring(genesis)
        .. "}"
end

tested.test(
    "cluster_config parses explicit transport/system/identity rows and round-trips JSONL",
    function()
        local text = [[
# comment lines and blank lines are ignored

]]
            .. line(65537, "n1", 7001, true, "1", MAX_IDENTITY)
            .. "\n"
            .. line(
                458753,
                "n2",
                7002,
                true,
                "170141183460469231731687303715884105728",
                "340282366920938463463374607431768211454"
            )
        local nodes = cluster_config.parse_jsonl(text)
        local roundtrip = cluster_config.parse_jsonl(cluster_config.encode_jsonl(nodes))
        tested.assert(
            {
                given = "sparse transport ids and explicit 128-bit decimal identities",
                should = "parse every field and round-trip losslessly",
                expected = "65537:1:"
                    .. MAX_IDENTITY
                    .. ":n1:7001:true|458753:170141183460469231731687303715884105728:340282366920938463463374607431768211454:n2:7002:true",
                actual = tostring(roundtrip[1].id)
                    .. ":"
                    .. tostring(roundtrip[1].system)
                    .. ":"
                    .. roundtrip[1].identity
                    .. ":"
                    .. roundtrip[1].name
                    .. ":"
                    .. tostring(roundtrip[1].port)
                    .. ":"
                    .. tostring(roundtrip[1].genesis)
                    .. "|"
                    .. tostring(roundtrip[2].id)
                    .. ":"
                    .. tostring(roundtrip[2].system)
                    .. ":"
                    .. roundtrip[2].identity
                    .. ":"
                    .. roundtrip[2].name
                    .. ":"
                    .. tostring(roundtrip[2].port)
                    .. ":"
                    .. tostring(roundtrip[2].genesis),
            }
        )
    end
)

tested.test(
    "cluster_config preserves line order: the genesis lines are the explicit succession",
    function()
        local nodes = cluster_config.parse_jsonl(
            '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                .. '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                .. '{"id":13107201,"system":"3","identity":"170141183460469231731687303715884105728","name":"n3","host":"127.0.0.1","port":7003,"genesis":true}\n'
        )
        tested.assert(
            {
                given = "a descriptor whose line order differs from id and name order",
                should = "keep line order verbatim: the core folds it as the genesis member order (primary(v) = order[v mod N])",
                expected = "19660801|6553601|13107201",
                actual = tostring(nodes[1].id)
                    .. "|"
                    .. tostring(nodes[2].id)
                    .. "|"
                    .. tostring(nodes[3].id),
            }
        )
    end
)

tested.test(
    "cluster_config rejects duplicate ids, duplicate names, and malformed entries",
    function()
        local duplicate_id = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                        .. '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                )
                return true
            end
        )
        local duplicate_name = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                        .. '{"id":131073,"system":"2","identity":"170141183460469231731687303715884105728","name":"n1","host":"127.0.0.1","port":7002,"genesis":true}\n'
                )
                return true
            end
        )
        local bad_host = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"localhost","port":7001,"genesis":true}\n'
                )
                return true
            end
        )
        local empty = fails(
            function(): boolean cluster_config.parse_jsonl(""); return true end
        )
        tested.assert(
            {
                given = "descriptors with duplicate ids, duplicate names, non-literal hosts, or no nodes",
                should = "reject each",
                expected = true,
                actual = duplicate_id and duplicate_name and bad_host and empty,
            }
        )
    end
)

tested.test(
    "cluster_config validates transport, system and opaque identity independently",
    function()
        local invalid: {boolean} = {}
        local cases: {string} = {
            line(0, "n1", 7001, true, "1", "1"),
            line(1, "n1", 7001, true, "0", "1"),
            line(1, "n1", 7001, true, "01", "1"),
            line(1, "n1", 7001, true, "340282366920938463463374607431768211456", "1"),
            line(1, "n1", 7001, true, "1.5", "1"),
            line(1, "n1", 7001, true, "not-a-number", "1"),
            line(1, "n1", 7001, true, "1", "0"),
            line(1, "n1", 7001, true, "1", "01"),
            line(1, "n1", 7001, true, "1", "340282366920938463463374607431768211456"),
            line(1, "n1", 7001, true, "1", "1.5"),
            line(1, "n1", 7001, true, "1", "not-a-number"),
        }
        for _, text in ipairs(cases) do
            invalid[#invalid + 1] = fails(
                function(): boolean cluster_config.parse_jsonl(text); return true end
            )
        end
        local duplicate_identity = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    line(1, "n1", 7001, true, "1", MAX_IDENTITY)
                        .. "\n"
                        .. line(2, "n2", 7002, true, "2", MAX_IDENTITY)
                )
                return true
            end
        )
        local max_transport = cluster_config.parse_jsonl(
            line(4294967295, "n1", 7001, true, "65535", MAX_IDENTITY)
        )
        local min_identity = cluster_config.parse_jsonl(
            line(1, "n1", 7001, true, "1", "1")
        )
        tested.assert(
            {
                given = "invalid transport/system/u128 fields and a duplicate identity",
                should = "reject each and admit the valid edges",
                expected = "true:true:true:true:true:true:true:true:true:4294967295:1",
                actual = table.concat(
                    {
                        tostring(invalid[1]),
                        tostring(invalid[2]),
                        tostring(invalid[3]),
                        tostring(invalid[4]),
                        tostring(invalid[5]),
                        tostring(invalid[6]),
                        tostring(invalid[7]),
                        tostring(invalid[8]),
                        tostring(duplicate_identity),
                        tostring(max_transport[1].id),
                        min_identity[1].identity,
                    },
                    ":"
                ),
            }
        )
    end
)

tested.test(
    "cluster_config requires an explicit genesis flag on every line",
    function()
        local missing = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001}\n'
                )
                return true
            end
        )
        local bad_value = fails(
            function(): boolean
                cluster_config.parse_jsonl(
                    '{"id":65537,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":"yes"}\n'
                )
                return true
            end
        )
        tested.assert(
            {
                given = "a line without the genesis field, and a line with a non-boolean genesis",
                should = "reject each: the founding membership is part of the deployment identity",
                expected = "true:true",
                actual = tostring(missing) .. ":" .. tostring(bad_value),
            }
        )
    end
)

tested.test(
    "genesis_members returns the founding membership in line order and requires a quorum of them",
    function()
        local nodes = cluster_config.parse_jsonl(
            '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                .. '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                .. '{"id":13107201,"system":"3","identity":"170141183460469231731687303715884105728","name":"n3","host":"127.0.0.1","port":7003,"genesis":true}\n'
                .. '{"id":26214401,"system":"4","identity":"340282366920938463463374607431768211452","name":"n4","host":"127.0.0.1","port":7004,"genesis":false}\n'
        )
        local genesis = cluster_config.genesis_members(nodes)
        tested.assert(
            {
                given = "a descriptor with three genesis members and one appended joiner",
                should = "select the genesis lines in order and refuse a deployment without three of them",
                expected = "19660801|6553601|13107201:true",
                actual = tostring(genesis[1].id)
                    .. "|"
                    .. tostring(genesis[2].id)
                    .. "|"
                    .. tostring(genesis[3].id)
                    .. ":"
                    .. tostring(
                        fails(
                            function(): boolean
                                cluster_config.genesis_members(
                                    cluster_config.parse_jsonl(
                                        '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                                            .. '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":false}\n'
                                    )
                                )
                                return true
                            end
                        )
                    ),
            }
        )
    end
)

tested.test(
    "the descriptor superset relation holds for appended joining members and fails otherwise",
    function()
        local incumbents = cluster_config.parse_jsonl(
            '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                .. '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                .. '{"id":13107201,"system":"3","identity":"170141183460469231731687303715884105728","name":"n3","host":"127.0.0.1","port":7003,"genesis":true}\n'
        )
        local grown = cluster_config.parse_jsonl(
            '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                .. '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                .. '{"id":13107201,"system":"3","identity":"170141183460469231731687303715884105728","name":"n3","host":"127.0.0.1","port":7003,"genesis":true}\n'
                .. '{"id":26214401,"system":"4","identity":"340282366920938463463374607431768211452","name":"n4","host":"127.0.0.1","port":7004,"genesis":false}\n'
        )
        local reordered = cluster_config.parse_jsonl(
            '{"id":6553601,"system":"2","identity":"340282366920938463463374607431768211454","name":"n2","host":"127.0.0.1","port":7002,"genesis":true}\n'
                .. '{"id":19660801,"system":"1","identity":"340282366920938463463374607431768211455","name":"n1","host":"127.0.0.1","port":7001,"genesis":true}\n'
                .. '{"id":13107201,"system":"3","identity":"170141183460469231731687303715884105728","name":"n3","host":"127.0.0.1","port":7003,"genesis":true}\n'
                .. '{"id":26214401,"system":"4","identity":"340282366920938463463374607431768211452","name":"n4","host":"127.0.0.1","port":7004,"genesis":false}\n'
        )
        tested.assert(
            {
                given = "a descriptor grown by an appended joiner, and one whose shared lines moved",
                should = "accept the appended superset and reject the reordered one: shared lines never move or change",
                expected = "true:false",
                actual = tostring(cluster_config.superset_of(grown, incumbents))
                    .. ":"
                    .. tostring(cluster_config.superset_of(reordered, incumbents)),
            }
        )
    end
)

tested.test(
    "the voting floor refuses a descriptor that would run with fewer than three voting members",
    function()
        -- Transport ids, systems and identities are independent fields.
        local function descriptor(genesis_rows: integer, learner_rows: integer): string
            local lines: {string} = {}
            for index = 1, genesis_rows + learner_rows do
                local genesis = index <= genesis_rows
                table.insert(
                    lines,
                    line(
                        65536 * index + 1,
                        "n" .. tostring(index),
                        7000 + index,
                        genesis,
                        tostring(index),
                        tostring(index)
                    )
                )
            end
            return table.concat(lines, "\n")
        end
        -- `accepts` is the floor holding; its negation is the refusal.
        local function accepts(genesis_rows: integer, learner_rows: integer): boolean
            return not fails(
                function(): boolean
                    cluster_config.genesis_members(
                        cluster_config.parse_jsonl(
                            descriptor(genesis_rows, learner_rows)
                        )
                    )
                    return true
                end
            )
        end
        tested.assert(
            {
                given = "descriptors of three, two, one and zero genesis rows, the last padded with a learner",
                should = "accept three voting members and refuse every configuration that would run with fewer",
                expected = "true:false:false:false",
                actual = tostring(accepts(3, 0))
                    .. ":"
                    .. tostring(accepts(2, 0))
                    .. ":"
                    .. tostring(accepts(1, 0))
                    .. ":"
                    .. tostring(accepts(0, 1)),
            }
        )
        tested.assert(
            {
                given = "a descriptor of two genesis rows padded out with weight-0 learners",
                should = "count learners for nothing: two voters plus learners is still two voters",
                expected = "false",
                actual = tostring(accepts(2, 2)),
            }
        )
    end
)

return tested
