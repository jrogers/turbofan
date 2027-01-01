#!/usr/bin/env bash
# Builds the website into target/site: the landing page (site/index.html), the simulator
# (site/simulator.html, and crates/simulator as WebAssembly) and, under guide/, a book of turbofan's
# guide and architecture overview made with mdBook, with each page's markdown and llms.txt for
# language models. Needs mdbook and mdbook-mermaid, at the versions .github/workflows/site.yml
# installs.
#   scripts/site.sh            # build; links to files outside the book go to main on GitHub
#   scripts/site.sh v0.1.1     # the same, linking to that tag (as the release workflow does)
#   scripts/site.sh --serve    # build, then serve the book on localhost with live reload
set -euo pipefail
cd "$(dirname "$0")/.."

serve=false
ref=main
for arg in "$@"; do
    case $arg in
        --serve) serve=true ;;
        -*) echo "unknown argument: $arg" >&2; exit 2 ;;
        *) ref=$arg ;;
    esac
done

out=target/site
book=target/site-book
rm -rf "$out" "$book"
python3 site/build.py "$book" "$out" "$ref"
target=${CARGO_TARGET_DIR:-target}
cargo build -p turbofan-simulator --lib --release --locked --target wasm32-unknown-unknown
cp "$target/wasm32-unknown-unknown/release/turbofan_simulator.wasm" "$out/simulator.wasm"
mdbook-mermaid install "$book" >/dev/null 2>&1
if $serve; then
    mdbook serve "$book" --dest-dir "$PWD/$out/guide" --open
else
    mdbook build "$book" --dest-dir "$PWD/$out/guide"
    python3 site/build.py --finish "$book" "$out" "$ref"
    # The simulator's page loads its WebAssembly, which a browser won't from a file.
    echo "built $out (python3 -m http.server -d $out, then open http://localhost:8000)"
fi
