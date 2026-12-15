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
-- text. The system seat is full width: sixteen big-endian bytes that
-- decode to the u128 maximum, so a reader that narrows the seat to any
-- slice of it answers a different number and the pin below fails.
local function announcement(with_old: boolean): string
    -- The core's 20-byte big-endian (tag, era, view, slot) header: tag 13
    -- as a big-endian u32, then the body discriminant byte, the system's
    -- sixteen big-endian bytes (the full u128), the one-byte present flag
    -- (0 = no old identity, 1 = present), the optional sixteen-byte old
    -- identity, and the new identity plus the committed/prepared slots.
    local header = string.rep("\0", 3) .. string.char(13) .. string.rep("\0", 16)
    local discriminant = string.char(13)
    local system = string.rep("\xff", 16)
    local flag = string.char(with_old and 1 or 0)
    local old = string.rep("\0", 15) .. string.char(42)
    local tail = string.rep("\0", 32)
    if with_old then
        return header .. discriminant .. system .. flag .. old .. tail
    end
    return header .. discriminant .. system .. flag .. tail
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
                given = "a 70-byte and an 86-byte announcement",
                should = "read the full-width system word; the old identity only when present",
                expected = "true:340282366920938463463374607431768211455::"
                    .. "true:340282366920938463463374607431768211455:42",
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
        -- One byte short of the no-old length: the pin is exact, so a
        -- reader that accepts any other length fails here.
        local wrong_length = announcement(false):sub(1, 69)
        -- The retired pre-widening shape — a 56-byte frame with a two-byte
        -- system seat — is not this wire; the reader must refuse it.
        local retired_shape = string.rep("\0", 3)
            .. string.char(13)
            .. string.rep("\0", 16)
            .. string.char(13, 0, 3, 0)
            .. string.rep("\0", 32)
        -- A present flag with an all-zero old identity: the zero identity
        -- is the unassigned sentinel, never a lawful old member.
        local zero_old = announcement(false):sub(1, 37)
            .. string.char(1)
            .. string.rep("\0", 16)
            .. string.rep("\0", 32)
        local refused_tag = transport.reincarnation(wrong_tag)
        local refused_discriminant = transport.reincarnation(wrong_discriminant)
        local refused_length = transport.reincarnation(wrong_length)
        local refused_retired = transport.reincarnation(retired_shape)
        local refused_zero_old = transport.reincarnation(zero_old)
        tested.assert(
            {
                given = "a wrong tag, a wrong body discriminant, a short frame, a retired 56-byte shape, a zero old identity",
                should = "refuse each one: the reader never guesses",
                expected = "false:false:false:false:false",
                actual = tostring(refused_tag)
                    .. ":"
                    .. tostring(refused_discriminant)
                    .. ":"
                    .. tostring(refused_length)
                    .. ":"
                    .. tostring(refused_retired)
                    .. ":"
                    .. tostring(refused_zero_old),
            }
        )
    end
)

return tested
