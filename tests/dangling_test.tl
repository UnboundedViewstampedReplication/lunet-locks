local tested = require("tested")
local dangling = require("tools.lib.dangling")

tested.test(
    "dangling process matching fails closed without an absolute checkout root",
    function()
        dangling.configure(".")
        tested.assert(
            {
                given = "a relative checkout root",
                should = "disable matching rather than match arbitrary processes",
                expected = "",
                actual = dangling.REPO,
            }
        )
        tested.assert(
            {
                given = "matching is disabled",
                should = "return no process candidates without enumeration",
                expected = 0,
                actual = #dangling.find(),
            }
        )
    end
)

tested.test(
    "dangling candidate selection excludes self, parent-chain, and nonmatching processes",
    function()
        local candidates = dangling.select(
            {
                {
                    pid = "10",
                    ppid = "1",
                    stat = "",
                    command = "/repo/self",
                    identity = "self",
                },
                {
                    pid = "20",
                    ppid = "1",
                    stat = "",
                    command = "/repo/parent",
                    identity = "parent",
                },
                {
                    pid = "30",
                    ppid = "20",
                    stat = "",
                    command = "/repo/worker",
                    identity = "worker",
                },
                {
                    pid = "40",
                    ppid = "20",
                    stat = "",
                    command = "/other/tool",
                    identity = "other",
                },
            },
            "/repo",
            "10",
            {["10"] = true, ["20"] = true}
        )
        tested.assert(
            {
                given = "a repo-matching process list and invoking chain",
                should = "retain only the repo-owned orphan worker",
                expected = "30",
                actual = candidates[1] and candidates[1].pid or "",
            }
        )
        tested.assert(
            {
                given = "the selected candidate list",
                should = "contain no self, parent, or unrelated process",
                expected = 1,
                actual = #candidates,
            }
        )
    end
)

tested.test(
    "dangling SIGKILL escalation refuses a reused PID with a different identity",
    function()
        local expected = {
            pid = "30",
            ppid = "20",
            stat = "",
            command = "/repo/worker",
            identity = "started-at-a",
        }
        local replacement = {
            pid = "30",
            ppid = "20",
            stat = "",
            command = "/repo/worker",
            identity = "started-at-b",
        }
        local same_process = {
            pid = "30",
            ppid = "20",
            stat = "",
            command = "/repo/worker",
            identity = "started-at-a",
        }
        tested.assert(
            {
                given = "the candidate PID now belongs to another process",
                should = "refuse final force-kill escalation on identity mismatch",
                expected = false,
                actual = dangling.can_force(expected, replacement),
            }
        )
        tested.assert(
            {
                given = "the candidate PID and creation identity still match",
                should = "allow provider revalidation to continue",
                expected = true,
                actual = dangling.can_force(expected, same_process),
            }
        )
    end
)

return tested
