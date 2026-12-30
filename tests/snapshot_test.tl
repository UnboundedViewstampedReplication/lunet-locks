local tested = require("tested")

tested.test(
    "the leader's admission floor refuses a sub-three change before the drive",
    function()
        local snapshot = require("snapshot")
        local Member = snapshot.SnapshotMember
        local function voter(id: integer, weight: integer): Member
            return {
                id = id,
                system = tostring(id),
                identity = tostring(id),
                weight = weight,
                endpoint = "127.0.0.1:" .. tostring(7000 + id),
            }
        end
        local three: {Member} = {voter(1, 1), voter(2, 1), voter(3, 1)}
        local four: {Member} = {voter(1, 1), voter(2, 1), voter(3, 1), voter(4, 1)}
        local with_learner: {Member} = {
            voter(1, 1),
            voter(2, 1),
            voter(3, 1),
            voter(9, 0),
        }
        tested.assert(
            {
                given = "three voters, a leave and a decrement of one of them",
                should = "refuse both at admission: the host drives no floor-crossing verb",
                expected = "true:true",
                actual = tostring(snapshot.crosses_the_floor(three, "leave", 2))
                    .. ":"
                    .. tostring(snapshot.crosses_the_floor(three, "decrement", 2)),
            }
        )
        tested.assert(
            {
                given = "four voters, the same two departures",
                should = "admit both: four minus one stands above the floor",
                expected = "false:false",
                actual = tostring(snapshot.crosses_the_floor(four, "leave", 4))
                    .. ":"
                    .. tostring(snapshot.crosses_the_floor(four, "decrement", 4)),
            }
        )
        tested.assert(
            {
                given = "three voters and one weight-0 learner, a leave of the learner",
                should = "admit: a learner is not a voter, the floor counts voters only",
                expected = "false",
                actual = tostring(
                    snapshot.crosses_the_floor(with_learner, "leave", 9)
                ),
            }
        )
        tested.assert(
            {
                given = "three voters, a join and an increment",
                should = "admit both: the floor bounds departures only, never additions",
                expected = "false:false",
                actual = tostring(snapshot.crosses_the_floor(three, "join", 5))
                    .. ":"
                    .. tostring(snapshot.crosses_the_floor(three, "increment", 2)),
            }
        )
        tested.assert(
            {
                given = "the admission decision taken over the pre-change model",
                should = "touch nothing: the decision consults, the model keeps its voters",
                expected = "3",
                actual = tostring(snapshot.voting_members(three)),
            }
        )
    end
)

tested.test(
    "the voting floor refuses a demotion or a departure that would leave fewer than three voters",
    function()
        local snapshot = require("snapshot")
        local Member = snapshot.SnapshotMember
        local Model = snapshot.Snapshot
        local function voter(id: integer, weight: integer): Member
            return {
                id = id,
                system = tostring(id),
                identity = tostring(id),
                weight = weight,
                endpoint = "127.0.0.1:" .. tostring(7000 + id),
            }
        end
        local three: {Member} = {voter(1, 1), voter(2, 1), voter(3, 1)}
        local four: {Member} = {voter(1, 1), voter(2, 1), voter(3, 1), voter(4, 1)}
        local with_learner: {Member} = {
            voter(1, 1),
            voter(2, 1),
            voter(3, 1),
            voter(9, 0),
        }
        local function outcome(members: {Member}, action: string, id: integer): string
            local changed, updated = snapshot.apply_change(
                members, action, id, "", "", ""
            )
            local model: Model = {era = 1, slot = 0, members = updated}
            return tostring(changed)
                .. "/"
                .. tostring(snapshot.voting_members(model.members))
        end
        tested.assert(
            {
                given = "three voters, a decrement and a leave of one of them",
                should = "refuse both and touch nothing: neither may cross the floor",
                expected = "false/3:false/3",
                actual = outcome(three, "decrement", 2)
                    .. ":"
                    .. outcome(three, "leave", 2),
            }
        )
        tested.assert(
            {
                given = "four voters, the same two departures",
                should = "accept both and contract to three, which stands above the floor",
                expected = "true/3:true/3",
                actual = outcome(four, "decrement", 4)
                    .. ":"
                    .. outcome(four, "leave", 4),
            }
        )
        tested.assert(
            {
                given = "three voters and one weight-0 learner, a leave of the learner",
                should = "accept and still count three: a learner is not a voter",
                expected = "true/3",
                actual = outcome(with_learner, "leave", 9),
            }
        )
        tested.assert(
            {
                given = "the voting counts against the declared minimum",
                should = "count positive weights only",
                expected = "3:3:3",
                actual = tostring(snapshot.voting_members(three))
                    .. ":"
                    .. tostring(snapshot.voting_members(with_learner))
                    .. ":"
                    .. tostring(snapshot.VOTING_MINIMUM),
            }
        )
    end
)

tested.test(
    "snapshot and sidecar codecs preserve system and a full-width identity",
    function()
        local snapshot = require("snapshot")
        local identity = "340282366920938463463374607431768211455"
        -- Both members' systems at full width too: the wire's system seat
        -- is the widened sixteen bytes, so the round trip forces every
        -- byte of the coordinate pair, not only the identity's.
        local system_max = "340282366920938463463374607431768211455"
        local system_high = "170141183460469231731687303715884105728"
        local members: {snapshot.SnapshotMember} = {
            {
                id = 1,
                system = system_max,
                identity = identity,
                weight = 1,
                endpoint = "127.0.0.1:7001",
            },
            {
                id = 4294967295,
                system = system_high,
                identity = "170141183460469231731687303715884105728",
                weight = 0,
                endpoint = "127.0.0.1:7002",
            },
        }
        local snap: snapshot.Snapshot = {era = 2, slot = 0, members = members}
        local valid, decoded = snapshot.decode_response(snapshot.encode_response(snap))
        local sidecar_valid, sidecar = snapshot.decode_sidecar(
            snapshot.encode_sidecar(snap)
        )
        tested.assert(
            {
                given = "two members with full-width opaque identities",
                should = "round-trip identity and system in both wire and sidecar",
                expected = "true:true:2:0:"
                    .. system_max
                    .. ":"
                    .. identity
                    .. ":4294967295:"
                    .. system_high
                    .. ":170141183460469231731687303715884105728:true:true",
                actual = tostring(valid)
                    .. ":"
                    .. tostring(sidecar_valid)
                    .. ":"
                    .. tostring(decoded.era)
                    .. ":"
                    .. tostring(decoded.slot)
                    .. ":"
                    .. tostring(decoded.members[1].system)
                    .. ":"
                    .. decoded.members[1].identity
                    .. ":"
                    .. tostring(decoded.members[2].id)
                    .. ":"
                    .. tostring(decoded.members[2].system)
                    .. ":"
                    .. decoded.members[2].identity
                    .. ":"
                    .. tostring(sidecar.members[1].identity == identity)
                    .. ":"
                    .. tostring(sidecar.members[2].system == system_high),
            }
        )
        local joined, updated = snapshot.apply_change(
            {members[1]}, "join", 2, system_high, identity, "127.0.0.1:7002"
        )
        tested.assert(
            {
                given = "a join carrying an explicit system and identity",
                should = "record both on the new weight-zero member",
                expected = "true:" .. system_high .. ":" .. identity,
                actual = tostring(joined)
                    .. ":"
                    .. tostring(updated[2].system)
                    .. ":"
                    .. updated[2].identity,
            }
        )
    end
)

tested.test(
    "the model resolves a member's system for the verbs that carry none on the wire",
    function()
        local cluster_config = require("cluster_config")
        local snapshot = require("snapshot")
        local Member = snapshot.SnapshotMember
        local function member(id: integer, weight: integer): Member
            return {
                id = id,
                system = tostring(100 * id),
                identity = tostring(id),
                weight = weight,
                endpoint = "127.0.0.1:" .. tostring(7000 + id),
            }
        end
        local model: {Member} = {member(2, 1), member(3, 1), member(9, 0)}
        tested.assert(
            {
                given = "a voting member's id and a learner's id in the model",
                should = "resolve both systems verbatim, the facts the snapshots disseminate",
                expected = "200:900",
                actual = snapshot.member_system(model, 2)
                    .. ":"
                    .. snapshot.member_system(model, 9),
            }
        )
        tested.assert(
            {
                given = "an id the model does not know, and an empty model",
                should = "resolve the empty system the adapter's gate refuses",
                expected = ":",
                actual = snapshot.member_system(model, 5)
                    .. ":"
                    .. snapshot.member_system({}, 1),
            }
        )
        tested.assert(
            {
                given = "the model-resolved system of a real target",
                should = "be a valid identity: the resolved system crosses the reconfigure gate",
                expected = "true:true",
                actual = tostring(snapshot.member_system(model, 3) == "300")
                    .. ":"
                    .. tostring(
                        cluster_config.identity_valid(snapshot.member_system(model, 3))
                    ),
            }
        )
    end
)

return tested
