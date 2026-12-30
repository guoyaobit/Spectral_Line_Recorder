#!/usr/bin/env bash
# Copyright (c) guoyaobit <guoyaobit@gmail.com>. All rights reserved. See LICENSE.
# For use only by the copyright holder and explicitly authorized users.
# AI scraping and use are prohibited, including by authorized users.

set -euo pipefail

case "${1:-}" in
    --help|-h) echo "Usage: bash deploy_local.sh [--skip-deps]"; exit 0 ;;
    --skip-deps|'') ;;
    *) echo "Usage: bash deploy_local.sh [--skip-deps]" >&2; exit 2 ;;
esac
if (( $# > 1 )); then echo "Too many arguments" >&2; exit 2; fi

config="$PWD/config.yaml"
if [[ ! -f $config || ! -r $config || ! -s $config ]]; then
    echo "Missing, unreadable or empty configuration: $config" >&2
    exit 1
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
root=/opt/Spectral_Line_Recorder
unit=spectral-line-recorder.service
binary=7mm_recorder
admin=()
if (( EUID != 0 )); then admin=(sudo); fi

if [[ ${1:-} != --skip-deps ]]; then
    "${admin[@]}" apt-get update
    "${admin[@]}" apt-get install -y build-essential meson ninja-build pkg-config \
        libcfitsio-dev libspdlog-dev libfmt-dev libyaml-cpp-dev libzmq3-dev
fi

stage=$(mktemp -d /var/tmp/spectral-line-recorder.XXXXXXXX)
trap 'rm -rf -- "$stage"' EXIT
meson setup "$stage" "$PWD" --buildtype=release
ninja -C "$stage"
meson test -C "$stage" --print-errorlogs
test -x "$stage/$binary"
test -r vegas_SDFITS_template.txt
test -r "systemd/$unit"

state=$(systemctl show --property=LoadState --value "$unit")
case "$state" in
    loaded|not-found) ;;
    *) echo "Cannot deploy $unit with LoadState=$state" >&2; exit 1 ;;
esac

"${admin[@]}" install -d -m 0755 "$root" "$root/build"
if [[ $state == loaded ]]; then
    "${admin[@]}" systemctl stop "$unit"
fi
echo "Using $config"
if ! "${admin[@]}" cmp -s "$config" "$root/config.yaml"; then
    "${admin[@]}" install -T --backup=numbered -m 0640 "$config" "$root/config.yaml"
fi
"${admin[@]}" install -m 0755 "$stage/$binary" "$root/build/$binary"
"${admin[@]}" install -m 0640 vegas_SDFITS_template.txt "$root/vegas_SDFITS_template.txt"
"${admin[@]}" install -m 0644 "systemd/$unit" "/etc/systemd/system/$unit"
"${admin[@]}" systemctl daemon-reload
echo "Check $root/config.yaml and data mounts before starting."
echo "sudo systemctl start $unit"
