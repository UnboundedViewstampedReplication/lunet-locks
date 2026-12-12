local tested = require("tested")
local transport = require("transport")

-- The redirect (not-leader) packet's word codec, pinned: a fixed-size
-- application packet whose era and view ride as two big-endian u32
-- words. The u32_bytes/parse_u32 pair is one of three copies of the same
-- codec across the Teal modules; this pin holds the transport copy's
-- round trip at the edges, and the refusal shapes around it.

local function frame(message_id: string, era: integer, view: integer): string
    return transport.encode_not_leader(message_id, era, view)
end

tested.test(
    "the not-leader redirect round-trips era and view at the u32 edges",
    function()
        local id = string.rep("7", 16)
        for _, era in ipairs({0, 1, 4294967295}) do
            for _, view in ipairs({0, 1, 4294967295}) do
                local valid, mid, decoded_era, decoded_view = transport.decode_not_leader(
                    frame(id, era, view)
                )
                tested.assert(
                    {
                        given = "a redirect with era "
                            .. tostring(era)
                            .. " and view "
                            .. tostring(view),
                        should = "round-trip the message id and both u32 words",
                        expected = tostring(true)
                            .. ":"
                            .. id
                            .. ":"
                            .. tostring(era)
                            .. ":"
                            .. tostring(view),
                        actual = tostring(valid)
                            .. ":"
                            .. mid
                            .. ":"
                            .. tostring(decoded_era)
                            .. ":"
                            .. tostring(decoded_view),
                    }
                )
            end
        end
    end
)

tested.test(
    "the redirect encoder is strict and the decoder refuses every wrong shape",
    function()
        local id = string.rep("7", 16)
        local bad_id = pcall(function() transport.encode_not_leader("short", 1, 1) end)
        local bad_era = pcall(
            function() transport.encode_not_leader(id, 4294967296, 1) end
        )
        local bad_view = pcall(function() transport.encode_not_leader(id, 1, -1) end)
        local valid_kind = select(1, transport.decode_not_leader(frame(id, 1, 1)))
        local wrong_kind = transport.decode_not_leader(
            "\1" .. id .. string.rep("\0", 8)
        )
        local truncated = transport.decode_not_leader(frame(id, 1, 1):sub(1, 20))
        tested.assert(
            {
                given = "a short id, an over-range era, a negative view, a wrong kind byte, a truncated packet",
                should = "refuse each one; the well-formed packet alone parses",
                expected = "false:false:false:true:false:false",
                actual = tostring(bad_id)
                    .. ":"
                    .. tostring(bad_era)
                    .. ":"
                    .. tostring(bad_view)
                    .. ":"
                    .. tostring(valid_kind)
                    .. ":"
                    .. tostring(wrong_kind)
                    .. ":"
                    .. tostring(truncated),
            }
        )
    end
)

-- The Reincarnate announcement frame the server side reads: the same
-- parse_u32 words through a real decoder, pinned at both frame lengths
-- with every refusal. The lease-sequencer host's remap trigger rides
-- this shape on the other side of the tree. The old identity is the
-- standard sixteen big-endian bytes; the reader answers its decimal
-- text.
local function announcement(with_old: boolean): string
    -- The core's 20-byte big-endian (tag, era, view, slot) header: tag 13
    -- as a big-endian u32, then the body discriminant, system u16,
    -- present flag, and the optional old identity (big-endian bytes).
    local header = string.rep("\0", 3) .. string.char(13) .. string.rep("\0", 16)
    local body = string.char(13, 0, 3, with_old and 1 or 0)
    local old = string.rep("\0", 15) .. string.char(42)
    local tail = string.rep("\0", 32)
    if with_old then
        return header .. body .. old .. tail
    end
    return header .. body .. tail
end

tested.test(
    "the reincarnation announcement reads its system and optional old identity",
    function()
        local valid_none, system_none, old_none = transport.reincarnation(
            announcement(false)
        )
        local valid_old, system_old, old_text = transport.reincarnation(
            announcement(true)
        )
        tested.assert(
            {
                given = "a 56-byte and a 72-byte announcement",
                should = "read the system word; the old identity only when present",
                expected = "true:3::true:3:42",
                actual = tostring(valid_none)
                    .. ":"
                    .. tostring(system_none)
                    .. ":"
                    .. old_none
                    .. ":"
                    .. tostring(valid_old)
                    .. ":"
                    .. tostring(system_old)
                    .. ":"
                    .. old_text,
            }
        )
        local wrong_tag = string.char(12, 0, 0, 0) .. announcement(false):sub(5)
        local wrong_discriminant = announcement(false):sub(1, 20)
            .. string.char(12)
            .. announcement(false):sub(22)
        local wrong_length = announcement(false):sub(1, 55)
        local zero_old = announcement(true):sub(1, 23)
            .. string.char(0)
            .. announcement(true):sub(25)
        local refused_tag = transport.reincarnation(wrong_tag)
        local refused_discriminant = transport.reincarnation(wrong_discriminant)
        local refused_length = transport.reincarnation(wrong_length)
        local refused_zero_old = transport.reincarnation(zero_old)
        tested.assert(
            {
                given = "a wrong tag, a wrong body discriminant, a short frame, a zero old identity",
                should = "refuse each one: the reader never guesses",
                expected = "false:false:false:false",
                actual = tostring(refused_tag)
                    .. ":"
                    .. tostring(refused_discriminant)
                    .. ":"
                    .. tostring(refused_length)
                    .. ":"
                    .. tostring(refused_zero_old),
            }
        )
    end
)

return tested
