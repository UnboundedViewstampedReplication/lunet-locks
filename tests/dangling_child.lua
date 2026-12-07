-- Long-lived child used only by the Windows dangling-process regression.
local ffi = require("ffi")
ffi.cdef("void Sleep(unsigned long milliseconds);")
while true do
    ffi.C.Sleep(1000)
end
