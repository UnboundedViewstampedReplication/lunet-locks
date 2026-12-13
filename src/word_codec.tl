-- CI proof: trivial comment-only change to exercise the full matrix on a main push.
-- The u32/u16 big-endian word codecs the wire packets ride: one statement
-- of the four conversions, shared by the admin verb wire, the membership
-- snapshot wire, and the transport packets. The words are big-endian; a
-- short byte string reads its missing bytes as zero, never guessing past
-- what the packet carries.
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

local function u16_bytes(value: integer): string
    return string.char(math.floor(value / 256) % 256, value % 256)
end

local function parse_u16(bytes: string): integer
    return ((bytes:byte(1) or 0) * 256 + (bytes:byte(2) or 0)) as integer
end

return {
    u32_bytes = u32_bytes,
    parse_u32 = parse_u32,
    u16_bytes = u16_bytes,
    parse_u16 = parse_u16,
}
