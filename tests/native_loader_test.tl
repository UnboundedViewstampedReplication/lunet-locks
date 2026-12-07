local native_loader = require("native_loader")
local tested = require("tested")

tested.test(
    "an explicit native library override wins on every platform",
    function()
        tested.assert(
            {
                given = "an operator supplied native library path",
                should = "use it without rewriting separators or suffixes",
                expected = "C:\\Program Files\\lunet\\lock.dll",
                actual = native_loader.resolve(
                    "@C:\\checkout\\build\\advisory_lock.lua",
                    "C:\\Program Files\\lunet\\lock.dll",
                    "Windows"
                ),
            }
        )
    end
)

tested.test(
    "the default resolver handles Windows source separators",
    function()
        tested.assert(
            {
                given = "a Windows source path whose package library is absent",
                should = "produce the checkout DLL path with normalized separators",
                expected = "@C:/checkout/build/../ext/advisory_lock/target/release/lunet_advisory_lock.dll",
                actual = native_loader.resolve(
                    "@C:\\checkout\\build\\advisory_lock.lua",
                    nil,
                    "Windows"
                ),
            }
        )
    end
)

tested.test(
    "the default resolver selects the Unix cdylib shape",
    function()
        tested.assert(
            {
                given = "a source path without an operator override",
                should = "select the platform's prefixed shared library",
                expected = "@/checkout/build/../ext/advisory_lock/target/release/liblunet_advisory_lock.so",
                actual = native_loader.resolve(
                    "@/checkout/build/advisory_lock.lua",
                    "",
                    "Linux"
                ),
            }
        )
    end
)
