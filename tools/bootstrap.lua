-- tools/bootstrap.lua — the shared prelude for every Teal tooling entry.
-- Resolves the project-local .rocks tree (and the LuaRocks 5.1 paths for
-- C rocks like luasocket) without a pre-sourced LUA_PATH, activates the
-- Teal loader, and makes the repo's typed libraries requirable from any
-- cwd. Everything resolves from arg[0], never the cwd, so every entry
-- works under `env -u LUA_PATH -u LUA_CPATH` from any directory.

local entry_dir = arg[0]:match("^(.*)[/\\\\][^/\\\\]*$") or "."
-- A relative entry (make recipes run `tools/smoke.lua` from the repo
-- root) needs an absolute cwd before the root-walk starts. PowerShell does
-- not export PWD or CD, so ask the Windows API instead of guessing ".".
local function current_directory()
    if package.config:sub(1, 1) == "\\" then
        local ffi = require("ffi")
        ffi.cdef(
            [[
            unsigned long GetCurrentDirectoryW(unsigned long, unsigned short *);
            int WideCharToMultiByte(unsigned int, unsigned long,
                const unsigned short *, int, char *, int, const char *, int *);
        ]]
        )
        local kernel = ffi.load("kernel32")
        local needed = kernel.GetCurrentDirectoryW(0, nil)
        if needed == 0 then
            error("cannot resolve current directory on Windows")
        end
        local wide = ffi.new("unsigned short[?]", needed)
        local written = kernel.GetCurrentDirectoryW(needed, wide)
        if written == 0 or written >= needed then
            error("cannot resolve current directory on Windows")
        end
        local bytes = kernel.WideCharToMultiByte(65001, 0, wide, written, nil, 0, nil, nil)
        if bytes <= 0 then
            error("cannot encode current directory on Windows")
        end
        local utf8 = ffi.new("char[?]", bytes)
        local encoded = kernel.WideCharToMultiByte(
            65001, 0, wide, written, utf8, bytes, nil, nil
        )
        if encoded ~= bytes then
            error("cannot encode current directory on Windows")
        end
        return ffi.string(utf8, bytes)
    end
    local cwd = os.getenv("PWD")
    if cwd then
        return cwd
    end
    error("cannot resolve current directory from the tooling environment")
end

if entry_dir:sub(1, 1) ~= "/" and not entry_dir:match("^%a:[/\\\\]") then
    entry_dir = current_directory() .. "/" .. entry_dir
end

local function exists(path)
    local f = io.open(path, "rb")
    if f then
        f:close()
        return true
    end
    return false
end

local root = entry_dir
while not exists(root .. "/Makefile") do
    local parent = root:match("^(.*)[/\\\\][^/\\\\]*$")
    if not parent or parent == root then
        error("cannot locate repository Makefile from tooling entry path: " .. entry_dir)
    end
    root = parent
end

if not pcall(require, "tl") then
    local function lr(which)
        local pipe = io.popen(
            "luarocks --lua-version=5.1 path --lr-" .. which .. " 2>/dev/null"
        )
        local out = pipe and pipe:read("*l") or nil
        if pipe then
            pipe:close()
        end
        return out
    end
    package.path = root .. "/.rocks/share/lua/5.1/?.lua;" .. package.path
    -- The project tree owns its C rocks too (luasocket): without the
    -- cpath entry they resolve only when a system tree happens to carry
    -- them (Debian's luarocks does, brew's does not).
    package.cpath = root .. "/.rocks/lib/lua/5.1/?.so;" .. package.cpath
    local p, c = lr("path"), lr("cpath")
    if p and #p > 0 then
        package.path = p .. ";" .. package.path
    end
    if c and #c > 0 then
        package.cpath = c .. ";" .. package.cpath
    end
end

local ok, tl = pcall(require, "tl")
if not ok then
    io.stderr:write(
        "ERROR: Teal (tl) not installed for the LuaJIT 5.1 ABI. Run: make init\n"
    )
    os.exit(1)
end
tl.loader()

package.path = root
    .. "/?.lua;"
    .. root
    .. "/?.tl;"
    .. root
    .. "/tools/?.tl;"
    .. root
    .. "/tools/lib/?.tl;"
    .. package.path

return root
