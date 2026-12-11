#!/usr/bin/env -S luajit
-- tools/dangling.lua — find processes running from this repo (list-only
-- by default; --kill terminates them). The outer-commit discipline runs
-- this before every commit: dangling orphans from cancelled agent
-- attempts are terminated deliberately — clear orphans only, never the
-- operator's own long-running jobs (when in doubt, list and report
-- instead of killing).

local tool_dir = arg[0]:match("^(.*)[/\\\\][^/\\\\]*$") or "."
local root = dofile(tool_dir .. "/bootstrap.lua")

local dangling = require("tools.lib.dangling")
dangling.configure(root)

os.exit(dangling.main(arg))
