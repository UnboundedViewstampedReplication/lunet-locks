# Official Lunet runtime pin.  This is the single source consumed by Make and
# the Windows packager; keep the archive names and checksums together so a
# release cannot silently mix runtime versions.
LUNET_VERSION := v0.21.6
LUNET_LINUX_AMD64_ARCHIVE := lunet-linux-amd64.tar.gz
LUNET_LINUX_AMD64_SHA256 := 371a21c881f1c671e40dc3fe8af55af4b273bbb1a986acebf193afe910fbdfcd
LUNET_LINUX_ARM64_ARCHIVE := lunet-linux-arm64.tar.gz
LUNET_LINUX_ARM64_SHA256 := 805f8847a1206224953fc9b7befddbd893f128d246c42eafa440624874a5deb3
LUNET_MACOS_ARCHIVE := lunet-macos.tar.gz
LUNET_MACOS_SHA256 := cabc84f6455b92ee4d52504e85b7d67f23aad8566c1a8952deada6e1822699aa
LUNET_WINDOWS_AMD64_ARCHIVE := lunet-windows-amd64.zip
LUNET_WINDOWS_AMD64_SHA256 := fd6feaf292c610c7a426c1626af0cb5bb756a6ea79fab94146fd48075439073e

# PAXE is a gitlink in the release source tree.  This commit is the upstream
# v0.4.0 tag and is checked before packaging so a dirty or retargeted submodule
# cannot be smuggled into a release archive.
PAXE_CORE_V040_COMMIT := 727c5416a6e61ce3aac3c17aef79c0d256820684
