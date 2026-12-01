#!/usr/bin/env bash
# Build release archives into dist/:
#   linux  - static x86_64-unknown-linux-musl binary, built in Docker (any host)
#   native - this machine's own target with the local toolchain (e.g. macOS)
#   scripts/build-release.sh [linux|native]...   (default: linux)
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
mkdir -p dist
package() { # TARGET BINARY
  local name="binflux-${version}-$1" stage
  stage=$(mktemp -d)
  mkdir "$stage/$name"
  cp "$2" "$stage/$name/binflux"
  cp README.md LICENSE binflux.example.yaml "$stage/$name/"
  tar -C "$stage" -czf "dist/$name.tar.gz" "$name"
  rm -rf "$stage"
  (cd dist && { sha256sum "$name.tar.gz" 2>/dev/null || shasum -a 256 "$name.tar.gz"; } >"$name.tar.gz.sha256")
  echo "dist/$name.tar.gz"
}
for kind in "${@:-linux}"; do
  case "$kind" in
    linux)
      target=x86_64-unknown-linux-musl
      docker run --rm -v "$PWD":/src -w /src \
        -v binflux-cargo-registry:/usr/local/cargo/registry -v binflux-release-target:/target \
        -e CARGO_TARGET_DIR=/target rust:1.100-bookworm sh -c "
          set -e
          apt-get update -qq && apt-get install -qq -y musl-tools >/dev/null
          rustup target add $target >/dev/null 2>&1
          cargo build --release --locked --target $target --bin binflux
          cp /target/$target/release/binflux /src/dist/.binflux-$target
          chown $(id -u):$(id -g) /src/dist/.binflux-$target"
      package "$target" "dist/.binflux-$target"
      rm -f "dist/.binflux-$target"
      ;;
    native)
      cargo build --release --locked --bin binflux
      package "$(rustc -vV | sed -n 's/^host: //p')" target/release/binflux
      ;;
    *) echo "unknown build kind $kind (linux|native)" >&2; exit 2 ;;
  esac
done
