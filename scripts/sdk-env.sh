# shellcheck shell=bash
# Source this file with SDK set to an absolute PipeWireAO 5 SDK prefix.
if [[ ${SDK:-} != /* || ! -x "$SDK/bin/pipewire-ao" ]]; then
    echo 'Set SDK to an absolute path containing bin/pipewire-ao' >&2
    return 1
fi
export PATH="$SDK/bin:$PATH"
export PKG_CONFIG_PATH="$SDK/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
export LD_LIBRARY_PATH="$SDK/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PIPEWIREAO_CONFIG_DIR="$SDK/share/pipewire-ao"
export PIPEWIREAO_MODULE_DIR="$SDK/lib/pipewire-ao-5.0"
export PIPEWIREAO_SPA_PLUGIN_DIR="$SDK/lib/spa-ao-5.0"
