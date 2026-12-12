local tested = require("tested")

-- The command-line parser is exercised through the built server entrypoint.
-- Cluster is a mandatory numeric u128; descriptor is a separate required
-- path. Cluster zero must pass numeric parsing and reach the next missing
-- requirement. The runner is the pinned project-local Lunet runtime named
-- by LUNET_RUN (exported by the Makefile's test lanes), never a host
-- `lunet-run` on PATH.
local RUNNER = os.getenv("LUNET_RUN") or "lunet-run"

local function server_output(args: {string}): string
    local quoted: {string} = {}
    for _, argument in ipairs(args) do
        table.insert(quoted, "'" .. argument:gsub("'", "'\\''") .. "'")
    end
    local command = "'"
        .. RUNNER:gsub("'", "'\\''")
        .. "' build/server.lua "
        .. table.concat(quoted, " ")
        .. " 2>&1"
    local handle = assert(io.popen(command))
    local text = handle:read("a") or ""
    handle:close()
    return text
end

local BASE = {"--node", "a", "--client", "127.0.0.1:1", "--state", ".tmp/unused"}

local function with_cluster(cluster: string): {string}
    local args: {string} = {}
    for _, value in ipairs(BASE) do
        table.insert(args, value)
    end
    table.insert(args, "--cluster")
    table.insert(args, cluster)
    return args
end

tested.test(
    "the command line rejects a missing cluster number and accepts cluster zero",
    function()
        local missing = server_output(BASE)
        tested.assert(
            {
                given = "a command line with no --cluster",
                should = "refuse the missing cluster option",
                expected = "true",
                actual = tostring(
                    missing:find("required options missing", 1, true) ~= nil
                ),
            }
        )
        local zero = server_output(with_cluster("0"))
        tested.assert(
            {
                given = "the numeric cluster number zero",
                should = "parse the option and reach the next missing requirement",
                expected = "true",
                actual = tostring(
                    zero:find("required options missing", 1, true) ~= nil
                ),
            }
        )
        local nonnumeric = server_output(with_cluster("zero"))
        tested.assert(
            {
                given = "a non-numeric cluster number",
                should = "refuse the value as a number",
                expected = "true",
                actual = tostring(
                    nonnumeric:find(
                        "--cluster must be a non-negative decimal u128", 1, true
                    ) ~= nil
                ),
            }
        )
        local old_descriptor_flag = server_output(
            {"--node", "a", "--cluster", "docker/cluster.jsonl"}
        )
        tested.assert(
            {
                given = "the old descriptor path in --cluster",
                should = "reject it: descriptor paths belong to --descriptor",
                expected = "true",
                actual = tostring(
                    old_descriptor_flag:find(
                        "--cluster must be a non-negative decimal u128", 1, true
                    ) ~= nil
                ),
            }
        )
        local missing_descriptor = server_output(with_cluster("0"))
        tested.assert(
            {
                given = "cluster zero without --descriptor",
                should = "refuse the missing descriptor path",
                expected = "true",
                actual = tostring(
                    missing_descriptor:find("required options missing", 1, true) ~= nil
                ),
            }
        )
        -- The u128 range edge and the zero-stripping path, pinned: the
        -- gate is the cluster validation's own range check, and a padded
        -- decimal is accepted by stripping its leading zeros.
        local over_u128 = server_output(
            with_cluster("340282366920938463463374607431768211456")
        )
        tested.assert(
            {
                given = "a cluster number one above the u128 ceiling",
                should = "refuse the value as over-range",
                expected = "true",
                actual = tostring(
                    over_u128:find(
                        "--cluster must be a non-negative decimal u128", 1, true
                    ) ~= nil
                ),
            }
        )
        local at_max = server_output(
            with_cluster("340282366920938463463374607431768211455")
        )
        tested.assert(
            {
                given = "the u128 ceiling itself",
                should = "parse and reach the next missing requirement",
                expected = "true",
                actual = tostring(
                    at_max:find("required options missing", 1, true) ~= nil
                ),
            }
        )
        local zero_padded = server_output(with_cluster("007"))
        tested.assert(
            {
                given = "a zero-padded cluster number",
                should = "strip the padding and reach the next missing requirement",
                expected = "true",
                actual = tostring(
                    zero_padded:find("required options missing", 1, true) ~= nil
                ),
            }
        )
    end
)

return tested
