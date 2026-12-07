-- Resolve the native library without coupling the FFI module to a checkout
-- layout.  Keeping this pure makes the platform and package contract
-- directly testable without loading a DLL in the test process.
local M = {}

local function exists(path: string): boolean
    local file = io.open(path, "rb")
    if file == nil then
        return false
    end
    file:close()
    return true
end

function M.resolve(source: string, override: any, os_name: string): string
    if override ~= nil and override ~= "" then
        return override as string
    end
    local normalized_source = source:gsub("\\\\", "/")
    local dir = normalized_source:match("^@(.+)/[^/]+$") or "."
    local suffix = os_name == "Windows" and "dll"
        or (os_name == "OSX" and "dylib" or "so")
    local prefix = os_name == "Windows" and "" or "lib"
    local name = prefix .. "lunet_advisory_lock." .. suffix
    local package_path = dir .. "/../lib/" .. name
    if exists(package_path) then
        return package_path
    end
    return dir .. "/../ext/advisory_lock/target/release/" .. name
end

return M
