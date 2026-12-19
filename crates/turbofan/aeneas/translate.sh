#!/bin/sh
# Translates raft/'s pure decisions to Lean (Charon, then Aeneas) into Turbofan/Types.lean and
# Turbofan/Funs.lean, then checks the proofs of them (Turbofan/Proofs.lean) against it.
# AENEAS: an Aeneas checkout, built (`make setup-charon && make`), at the rev lakefile.toml pins.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
aeneas=${AENEAS:-$HOME/dev/aeneas}
llbc=$(mktemp -d)/turbofan.llbc
cd "$here/.."
"$aeneas/charon/bin/charon" cargo --preset=aeneas \
    --start-from 'turbofan::raft::quorum_highest' \
    --start-from 'turbofan::raft::election::won' \
    --start-from 'turbofan::raft::replication::counted' \
    --start-from 'turbofan::raft::election::ballot' \
    --start-from 'turbofan::raft::reads::renewed' \
    --start-from 'turbofan::raft::replication::take' \
    --dest-file "$llbc"
"$aeneas/bin/aeneas" -backend lean "$llbc" -dest "$here" -subdir Turbofan -split-files
cd "$here"
lake build
