#!/usr/bin/env bash
# Translates raft/'s pure decisions to Lean (Charon, then Aeneas) into Turbofan/Types.lean and
# Turbofan/Funs.lean, then checks the proofs of them (Turbofan/Proofs.lean) against it. Run it after
# changing one, and commit what it writes: CI doesn't. Needs rustup and elan;
# fetches Aeneas's release, pinned by checksum, into target/aeneas/ the first time.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# A release of the rev lakefile.toml pins: change them together.
version=nightly-2026.12.15-b89ab1e
case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) platform=macos-aarch64 sha256=6dca5f08278f72cf49bf8fe6802ae0399e9acc5c85e0bc25c5c1b5f348f896c6 ;;
    Linux-x86_64) platform=linux-x86_64 sha256=a1362b9955f1cd5540984419cb855776828a4ff938abc87139e9030473c2bbc2 ;;
    Linux-aarch64) platform=linux-aarch64 sha256=a326434eb3eae1569f3a213f6d2fc1280d50d020741f149b610f5bf471ddc1c3 ;;
    *) echo "no Aeneas release for $(uname -sm)" >&2; exit 1 ;;
esac
cd "$here/.."
aeneas=$here/../../../target/aeneas/$version
if [[ ! -d $aeneas ]]; then
    rm -rf "$aeneas.part"
    mkdir -p "$aeneas.part"
    tar=$aeneas.part/aeneas.tar.gz
    curl -sSfL -o "$tar" "https://github.com/AeneasVerif/aeneas/releases/download/$version/aeneas-$platform.tar.gz"
    if [[ $(shasum -a 256 "$tar" | cut -d' ' -f1) != "$sha256" ]]; then
        echo "aeneas-$platform $version: checksum mismatch" >&2
        rm -rf "$aeneas.part"
        exit 1
    fi
    tar xzf "$tar" -C "$aeneas.part" --exclude '*backends/*'
    rm "$tar"
    mv "$aeneas.part" "$aeneas"
fi
# The nightly Charon is built against.
toolchain=$(sed -n 's/^channel = "\(.*\)"/\1/p' "$aeneas/rust-toolchain")
rustup toolchain install "$toolchain" --profile minimal -c rustc-dev -c llvm-tools -c rust-src --no-self-update
llbc=$(mktemp -d)/turbofan.llbc
"$aeneas/charon" cargo --preset=aeneas \
    --start-from 'turbofan::raft::quorum_highest' \
    --start-from 'turbofan::raft::election::won' \
    --start-from 'turbofan::raft::replication::counted' \
    --start-from 'turbofan::raft::election::ballot' \
    --start-from 'turbofan::raft::reads::renewed' \
    --start-from 'turbofan::raft::replication::take' \
    --dest-file "$llbc"
"$aeneas/aeneas" -backend lean "$llbc" -dest "$here" -subdir Turbofan -split-files
# Without the line numbers, which any change above a function moves.
for file in Types Funs; do
    sed '/Source: /s/, lines [0-9:-]*//' "$here/Turbofan/$file.lean" >"$llbc.lean"
    cat "$llbc.lean" >"$here/Turbofan/$file.lean"
done
cd "$here"
lake exe cache get # Mathlib, built
lake build
