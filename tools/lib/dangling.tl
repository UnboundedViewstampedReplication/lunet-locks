-- List processes whose command line identifies this checkout. Platform
-- enumeration and termination live behind the Provider contract so the
-- candidate and safety policy stays identical on every host.

local record FFI
    os: string
    cdef: function(string)
    new: function(string, ...: any): any
    sizeof: function(any): integer
    cast: function(string, any): any
    string: function(any, integer): string
    load: function(string): any
    C: any
end

local ffi = require("ffi") as FFI
local shell = require("tools.lib.shell")

local record Entry
    pid: string
    ppid: string
    stat: string
    command: string
    identity: string
end

local record Provider
    list: function(): {Entry}
    pid: function(): string
    ppid: function(): string
    kill: function(Entry): boolean
    matches: function(string, string): boolean
end

local record M
    find: function(): {Entry}
    Entry: Entry
    main: function({string}): integer
    configure: function(string)
    select: function({Entry}, string, string, {string: boolean}): {Entry}
    same_identity: function(Entry, Entry): boolean
    can_force: function(Entry, Entry): boolean
    REPO: string
end

M.REPO = ""

function M.configure(root: string)
    local normalized = root:gsub("\\", "/"):gsub("/$", "")
    local absolute = normalized:sub(1, 1) == "/"
        or (ffi.os == "Windows" and normalized:match("^%a:/") ~= nil)
    if normalized == "" or normalized == "." or not absolute then
        M.REPO = ""
    else
        M.REPO = normalized
    end
end

function M.same_identity(expected: Entry, actual: Entry): boolean
    return expected.pid == actual.pid
        and expected.identity ~= ""
        and expected.identity == actual.identity
end

function M.can_force(expected: Entry, actual: Entry): boolean
    return M.same_identity(expected, actual)
end

local function unix_provider(): Provider
    ffi.cdef(
        [[
        typedef int pid_t;
        pid_t getpid(void);
        pid_t getppid(void);
        int kill(pid_t pid, int sig);
        int usleep(unsigned int usec);
    ]]
    )
    local record UnixC
        getpid: function(): integer
        getppid: function(): integer
        kill: function(integer, integer): integer
        usleep: function(integer): integer
    end
    local c = ffi.C as UnixC
    local p: Provider
    p = {
        list = function(): {Entry}
            local entries: {Entry} = {}
            local out = shell.capture("ps -axo pid=,ppid=,lstart=,stat=,command=")
            for line in out:gmatch("([^\\n]+)") do
                local pid, ppid, weekday, month, day, time, year, stat, command = line:match(
                    "^%s*(%d+)%s+(%d+)%s+(%S+)%s+(%S+)%s+(%d+)%s+(%S+)%s+(%d+)%s+(%S+)%s+(.+)$"
                )
                if
                    pid
                    and ppid
                    and weekday
                    and month
                    and day
                    and time
                    and year
                    and stat
                    and command
                then
                    entries[#entries + 1] = {
                        pid = pid,
                        ppid = ppid,
                        stat = stat,
                        command = command,
                        identity = ppid
                            .. ":"
                            .. year
                            .. ":"
                            .. month
                            .. ":"
                            .. day
                            .. ":"
                            .. time
                            .. ":"
                            .. command,
                    }
                end
            end
            return entries
        end,
        pid = function(): string return tostring(c.getpid()) end,
        ppid = function(): string return tostring(c.getppid()) end,
        kill = function(target: Entry): boolean
            local id = tonumber(target.pid) as integer
            local function current_identity_matches(): boolean
                for _, current in ipairs(p.list()) do
                    if M.same_identity(target, current) then
                        return true
                    end
                end
                return false
            end
            if not current_identity_matches() then
                return false
            end
            if c.kill(id, 15) ~= 0 then
                return false
            end
            for _ = 1, 20 do
                if c.kill(id, 0) ~= 0 then
                    return true
                end
                c.usleep(50000)
            end
            if not current_identity_matches() then
                return false
            end
            return c.kill(id, 9) == 0
        end,
        matches = function(command: string, root: string): boolean
            return command:find(root, 1, true) ~= nil
        end,
    }
    return p
end

local function windows_provider(): Provider
    ffi.cdef(
        [[
        typedef unsigned long DWORD;
        typedef unsigned short WCHAR;
        typedef int BOOL;
        typedef void *HANDLE;
        typedef struct {
            DWORD dwSize;
            DWORD cntUsage;
            DWORD th32ProcessID;
            void *th32DefaultHeapID;
            DWORD th32ModuleID;
            DWORD cntThreads;
            DWORD th32ParentProcessID;
            long pcPriClassBase;
            DWORD dwFlags;
            WCHAR szExeFile[260];
        } PROCESSENTRY32W;
        typedef struct {
            long ExitStatus;
            void *PebBaseAddress;
            void *AffinityMask;
            long BasePriority;
            void *UniqueProcessId;
            void *InheritedFromUniqueProcessId;
        } PROCESS_BASIC_INFORMATION;
        typedef struct {
            unsigned short Length;
            unsigned short MaximumLength;
            WCHAR *Buffer;
        } UNICODE_STRING;
        HANDLE CreateToolhelp32Snapshot(DWORD, DWORD);
        BOOL Process32FirstW(HANDLE, PROCESSENTRY32W *);
        BOOL Process32NextW(HANDLE, PROCESSENTRY32W *);
        BOOL CloseHandle(HANDLE);
        DWORD GetCurrentProcessId(void);
        HANDLE OpenProcess(DWORD, BOOL, DWORD);
        BOOL ReadProcessMemory(HANDLE, const void *, void *, size_t, size_t *);
        BOOL TerminateProcess(HANDLE, unsigned int);
        typedef struct { DWORD low; DWORD high; } FILETIME;
        BOOL GetProcessTimes(HANDLE, FILETIME *, FILETIME *, FILETIME *, FILETIME *);
        unsigned long NtQueryInformationProcess(
            HANDLE, unsigned long, void *, unsigned long, unsigned long *);
        int WideCharToMultiByte(unsigned int, DWORD, const WCHAR *, int,
            char *, int, const char *, BOOL *);
    ]]
    )
    local record ProcessEntry32W
        dwSize: integer
        cntUsage: integer
        th32ProcessID: integer
        th32DefaultHeapID: any
        th32ModuleID: integer
        cntThreads: integer
        th32ParentProcessID: integer
        pcPriClassBase: integer
        dwFlags: integer
        szExeFile: {integer}
    end
    local record ProcessBasicInformation
        ExitStatus: integer
        PebBaseAddress: any
        AffinityMask: any
        BasePriority: integer
        UniqueProcessId: any
        InheritedFromUniqueProcessId: any
    end
    local record UnicodeString
        Length: integer
        MaximumLength: integer
        Buffer: any
    end
    local record FileTime
        low: integer
        high: integer
    end
    local record WindowsC
        CreateToolhelp32Snapshot: function(integer, integer): any
        Process32FirstW: function(any, any): integer
        Process32NextW: function(any, any): integer
        CloseHandle: function(any): integer
        GetCurrentProcessId: function(): integer
        OpenProcess: function(integer, integer, integer): any
        ReadProcessMemory: function(any, any, any, integer, any): integer
        TerminateProcess: function(any, integer): integer
        GetProcessTimes: function(any, any, any, any, any): integer
        WideCharToMultiByte: function(
            integer, integer, any, integer, any, integer, any, any
        ): integer
    end
    local record Ntdll
        NtQueryInformationProcess: function(any, integer, any, integer, any): integer
    end
    local c = ffi.C as WindowsC
    local nt = ffi.load("ntdll") as Ntdll
    local SNAP_PROCESS = 0x00000002
    local QUERY_VM_READ = 0x0410
    local function wide_to_utf8(wide: any, count: integer): string
        local needed = c.WideCharToMultiByte(65001, 0, wide, count, nil, 0, nil, nil)
        if needed <= 0 then
            return ""
        end
        local result = ffi.new("char[?]", needed + 1)
        c.WideCharToMultiByte(65001, 0, wide, count, result, needed, nil, nil)
        return ffi.string(result, needed)
    end
    local function command_line(pid: integer): string
        local handle = c.OpenProcess(QUERY_VM_READ, 0, pid)
        if handle == nil then
            return ""
        end
        local basic = ffi.new("PROCESS_BASIC_INFORMATION") as ProcessBasicInformation
        local returned = ffi.new("unsigned long[1]") as {integer}
        local status = nt.NtQueryInformationProcess(
            handle, 0, basic, ffi.sizeof(basic), returned
        ) == 0
        local ok = status and returned[0] == ffi.sizeof(basic)
        local ptr_size = ffi.sizeof("void *")
        local read = ffi.new("size_t[1]") as {integer}
        local params = ffi.new("void *[1]") as {any}
        local params_offset = ptr_size == 8 and 0x20 or 0x10
        if ok then
            local peb_address = ffi.cast("uintptr_t", basic.PebBaseAddress) as integer
            ok = c.ReadProcessMemory(
                handle,
                ffi.cast("void *", peb_address + params_offset),
                params,
                ptr_size,
                read
            ) ~= 0 and read[0] == ptr_size
        end
        local unicode_offset = ptr_size == 8 and 0x70 or 0x40
        local remote = ffi.new("UNICODE_STRING") as UnicodeString
        if ok then
            local params_address = ffi.cast("uintptr_t", params[0]) as integer
            ok = c.ReadProcessMemory(
                handle,
                ffi.cast("void *", params_address + unicode_offset),
                remote,
                ffi.sizeof(remote),
                read
            ) ~= 0 and read[0] == ffi.sizeof(remote)
        end
        local buffer = ffi.new("WCHAR[32768]")
        if ok and remote.Length > 0 and remote.Length <= 65534 then
            ok = c.ReadProcessMemory(
                handle, remote.Buffer, buffer, remote.Length, read
            ) ~= 0 and read[0] == remote.Length
        else
            ok = false
        end
        c.CloseHandle(handle)
        if not ok then
            return ""
        end
        return wide_to_utf8(buffer, math.floor(remote.Length / 2))
    end
    local function identity(pid: integer): string
        local handle = c.OpenProcess(0x00001000, 0, pid)
        if handle == nil then
            return ""
        end
        local created = ffi.new("FILETIME[1]") as {FileTime}
        local exited = ffi.new("FILETIME[1]") as {FileTime}
        local kernel = ffi.new("FILETIME[1]") as {FileTime}
        local user = ffi.new("FILETIME[1]") as {FileTime}
        local ok = c.GetProcessTimes(handle, created, exited, kernel, user) ~= 0
        c.CloseHandle(handle)
        if not ok then
            return ""
        end
        return tostring(created[0].high) .. ":" .. tostring(created[0].low)
    end
    local p: Provider
    p = {
        list = function(): {Entry}
            local entries: {Entry} = {}
            local snapshot = c.CreateToolhelp32Snapshot(SNAP_PROCESS, 0)
            if snapshot == nil or snapshot == ffi.cast("void *", -1) then
                return entries
            end
            local item = ffi.new("PROCESSENTRY32W[1]") as {ProcessEntry32W}
            item[0].dwSize = ffi.sizeof(item)
            local ok = c.Process32FirstW(snapshot, item) ~= 0
            while ok do
                entries[#entries + 1] = {
                    pid = tostring(item[0].th32ProcessID),
                    ppid = tostring(item[0].th32ParentProcessID),
                    stat = "",
                    command = command_line(item[0].th32ProcessID),
                    identity = identity(item[0].th32ProcessID),
                }
                ok = c.Process32NextW(snapshot, item) ~= 0
            end
            c.CloseHandle(snapshot)
            return entries
        end,
        pid = function(): string return tostring(c.GetCurrentProcessId()) end,
        ppid = function(): string
            local self = tonumber(c.GetCurrentProcessId()) as integer
            for _, entry in ipairs(p.list()) do
                if entry.pid == tostring(self) then
                    return entry.ppid
                end
            end
            return "0"
        end,
        kill = function(target: Entry): boolean
            local handle = c.OpenProcess(0x00001001, 0, tonumber(target.pid) as integer)
            if handle == nil then
                return false
            end
            local created = ffi.new("FILETIME[1]") as {FileTime}
            local exited = ffi.new("FILETIME[1]") as {FileTime}
            local kernel = ffi.new("FILETIME[1]") as {FileTime}
            local user = ffi.new("FILETIME[1]") as {FileTime}
            local identity_read = c.GetProcessTimes(
                handle, created, exited, kernel, user
            ) ~= 0
            local actual: Entry = {
                pid = target.pid,
                ppid = target.ppid,
                stat = target.stat,
                command = target.command,
                identity = tostring(created[0].high)
                    .. ":"
                    .. tostring(created[0].low),
            }
            local same = identity_read and M.can_force(target, actual)
            local ok = same and c.TerminateProcess(handle, 1) ~= 0
            c.CloseHandle(handle)
            return ok
        end,
        matches = function(command: string, root: string): boolean
            local normalized_command = command:gsub("\\", "/"):lower()
            local normalized_root = root:gsub("\\", "/"):lower()
            return normalized_command:find(normalized_root, 1, true) ~= nil
        end,
    }
    return p
end

local provider: Provider
if ffi.os == "Windows" then
    provider = windows_provider()
else
    provider = unix_provider()
end

function M.select(
    entries: {Entry}, root: string, self_pid: string, invoking: {string: boolean}
): {Entry}
    local out: {Entry} = {}
    local absolute = root:sub(1, 1) == "/"
        or (ffi.os == "Windows" and root:match("^%a:[/\\\\]") ~= nil)
    if root == "" or root == "." or not absolute then
        return out
    end
    for _, entry in ipairs(entries) do
        if
            entry.pid ~= self_pid
            and not invoking[entry.pid]
            and provider.matches(entry.command, root)
        then
            out[#out + 1] = entry
        end
    end
    return out
end

function M.find(): {Entry}
    return M.select(provider.list(), M.REPO, provider.pid(), {})
end

function M.main(argv: {string}): integer
    local kill_mode = argv[1] == "--kill"
    local self_pid = provider.pid()
    local invoking: {string: boolean} = {[self_pid] = true}
    local parent = provider.ppid()
    while parent ~= "0" and not invoking[parent] do
        invoking[parent] = true
        local next_parent = "0"
        for _, entry in ipairs(provider.list()) do
            if entry.pid == parent then
                next_parent = entry.ppid
                break
            end
        end
        parent = next_parent
    end
    local candidates = M.select(provider.list(), M.REPO, self_pid, invoking)
    for _, entry in ipairs(candidates) do
        if kill_mode then
            if provider.kill(entry) then
                print("killed " .. entry.pid)
            end
        else
            print(
                entry.pid
                    .. " "
                    .. entry.ppid
                    .. " "
                    .. entry.stat
                    .. " "
                    .. entry.command
            )
        end
    end
    return 0
end

return M
