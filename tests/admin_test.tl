local tested = require("tested")

tested.test(
    "the refused acknowledgment answers a floor-crossing verb with the voting-floor reason",
    function()
        local admin = require("admin")
        tested.assert(
            {
                given = "a leave the leader refused at admission",
                should = "answer with the exact refused shape: the host's own refusal, nothing entered the log",
                expected = '{"action":"leave","id":13238273,"accepted":false,"reason":"voting-floor"}',
                actual = admin.encode_refused_ack("leave", 13238273),
            }
        )
        tested.assert(
            {
                given = "a decrement the leader refused at admission",
                should = "answer with the same shape",
                expected = '{"action":"decrement","id":13238273,"accepted":false,"reason":"voting-floor"}',
                actual = admin.encode_refused_ack("decrement", 13238273),
            }
        )
        tested.assert(
            {
                given = "an unknown action",
                should = "raise: the encoder is strict, the same law as the deadline acknowledgment",
                expected = "false",
                actual = tostring(
                    pcall(function() admin.encode_refused_ack("destroy", 1) end)
                ),
            }
        )
    end
)

tested.test(
    "the accepted acknowledgment answers an admitted verb",
    function()
        local admin = require("admin")
        tested.assert(
            {
                given = "a join the leader admitted",
                should = "answer with the exact accepted shape",
                expected = '{"action":"join","id":13238273,"accepted":true}',
                actual = admin.encode_ack("join", 13238273),
            }
        )
        tested.assert(
            {
                given = "a decrement the leader admitted",
                should = "answer with the same shape",
                expected = '{"action":"decrement","id":1,"accepted":true}',
                actual = admin.encode_ack("decrement", 1),
            }
        )
        tested.assert(
            {
                given = "an unknown action",
                should = "raise: the encoder is strict, the same law as its siblings",
                expected = "false",
                actual = tostring(
                    pcall(function() admin.encode_ack("destroy", 1) end)
                ),
            }
        )
    end
)

tested.test(
    "the deadline acknowledgment answers a verb whose commit never landed",
    function()
        local admin = require("admin")
        tested.assert(
            {
                given = "a leave whose establishing commit missed the deadline",
                should = "answer refused with the deadline reason",
                expected = '{"action":"leave","id":13238273,"accepted":false,"reason":"deadline"}',
                actual = admin.encode_deadline_ack("leave", 13238273),
            }
        )
        tested.assert(
            {
                given = "an unknown action",
                should = "raise: the deadline encoder is strict too",
                expected = "false",
                actual = tostring(
                    pcall(function() admin.encode_deadline_ack("destroy", 1) end)
                ),
            }
        )
    end
)

tested.test(
    "the ADMIN join broadcast round-trips system and the full 128-bit identity",
    function()
        local admin = require("admin")
        local identity = "340282366920938463463374607431768211455"
        -- The system edge is the u128 band's top, not the old u16's: the
        -- broadcast wire's system seat is the widened sixteen bytes.
        local system_max = "340282366920938463463374607431768211455"
        local payload = admin.encode_join(
            4294967295, system_max, identity, "n4", "127.0.0.1:27104"
        )
        local valid, change = admin.decode_change(payload)
        local verb_valid, verb = admin.decode_verb(
            '{"action":"join","message_id":"00000000-0000-0000-0000-000000000001",'
                .. '"id":4294967295,"system":"'
                .. system_max
                .. '","identity":"'
                .. identity
                .. '","name":"n4","endpoint":"127.0.0.1:27104"}'
        )
        tested.assert(
            {
                given = "a join at the u32/u128 edges",
                should = "preserve transport, system, identity, name and endpoint",
                expected = "true:true:4294967295:"
                    .. system_max
                    .. ":"
                    .. identity
                    .. ":n4:127.0.0.1:27104:true",
                actual = tostring(valid)
                    .. ":"
                    .. tostring(verb_valid)
                    .. ":"
                    .. tostring(change.id)
                    .. ":"
                    .. tostring(change.system)
                    .. ":"
                    .. change.identity
                    .. ":"
                    .. change.name
                    .. ":"
                    .. change.endpoint
                    .. ":"
                    .. tostring(
                        verb.system == change.system
                            and verb.identity == change.identity
                    ),
            }
        )
        local zero_refused = pcall(
            function() admin.encode_join(4, "7", "0", "n4", "127.0.0.1:27104") end
        )
        local malformed_payload = string.char(4, string.byte("J"))
            .. string.rep("\0", 22)
            .. "\0\1n4\0\10"
            .. "127.0.0.1:27104"
        local zero_valid, zero_change = admin.decode_change(malformed_payload)
        tested.assert(
            {
                given = "a zero opaque identity",
                should = "refuse the broadcast instead of encoding an invalid identity",
                expected = "true",
                actual = tostring(
                    zero_refused == false
                        and zero_valid == false
                        and zero_change.identity == ""
                ),
            }
        )
    end
)

return tested
