# syntax=docker/dockerfile:1

# The release build of ferrometer. `release/publish.sh` builds the `dist`
# target, the default, into the files of a release. The stages that build run
# on the build machine and cross-compile for the target platform, so no
# platform is emulated.
#
#     docker buildx build --platform linux/amd64,linux/arm64 --target dist \
#       --build-arg FERROMETER_VERSION=1.240 \
#       --output type=local,dest=dist,platform-split=false .

ARG FERROMETER_VERSION=

# Debian bookworm's glibc is the oldest that the binary needs. protoc runs on
# the build machine, and libsystemd is linked from the target's own Debian
# package, installed beside the build machine's.
FROM --platform=$BUILDPLATFORM rust:1.100-bookworm AS build
ARG TARGETARCH BUILDARCH FERROMETER_VERSION
RUN <<EOF
set -eu
case $TARGETARCH in
  amd64 ) arch=x86_64 ;;
  arm64 ) arch=aarch64 ;;
  * ) printf 'no build for %s\n' "$TARGETARCH" >&2; exit 1 ;;
esac
printf '%s-unknown-linux-gnu\n' "$arch" >/target
if [ "$TARGETARCH" != "$BUILDARCH" ]; then
  dpkg --add-architecture "$TARGETARCH"
fi
apt-get update
apt-get install --yes --no-install-recommends protobuf-compiler pkg-config "libsystemd-dev:$TARGETARCH"
if [ "$TARGETARCH" != "$BUILDARCH" ]; then
  apt-get install --yes --no-install-recommends \
    "gcc-$( printf '%s\n' "$arch" | tr _ - )-linux-gnu" "libc6-dev-$TARGETARCH-cross"
  rustup target add "$arch-unknown-linux-gnu"
fi
rm -rf /var/lib/apt/lists/*
EOF
WORKDIR /src
COPY .cargo .cargo
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto proto
COPY src src
COPY tests tests
COPY examples examples
COPY doc doc
# The platforms build at the same time, and cargo's lock on its registry is
# outside of what BuildKit mounts, so each has a registry cache of its own.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=ferrometer-cargo-registry-$TARGETARCH \
    --mount=type=cache,target=/src/target,id=ferrometer-target-$TARGETARCH <<EOF
set -eu
target=$( cat /target )
arch=${target%%-*}
linker=$arch-linux-gnu-gcc
export "CARGO_TARGET_$( printf '%s\n' "$target" | tr a-z- A-Z_ )_LINKER=$linker"
export "CC_$( printf '%s\n' "$target" | tr - _ )=$linker"
export "PKG_CONFIG_ALLOW_CROSS_$( printf '%s\n' "$target" | tr - _ )=1"
export "PKG_CONFIG_LIBDIR_$( printf '%s\n' "$target" | tr - _ )=/usr/lib/$arch-linux-gnu/pkgconfig:/usr/share/pkgconfig"
cargo build --release --locked --target "$target"
mkdir /out
cp "target/$target/release/ferrometer" /out/ferrometer
# After the copy: cargo builds the binary again for the tests, with the
# features that only the dev-dependencies ask for, in the same place.
if [ "$TARGETARCH" = "$BUILDARCH" ]; then
  cargo test --release --locked --target "$target"
fi
EOF
# What the packages depend on: the libraries the binary loads, and the newest
# versions of glibc's and libsystemd's symbols that it uses.
RUN <<EOF
set -eu
needed=$( readelf --dynamic --wide /out/ferrometer | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p' | sort )
for library in $needed; do
  case $library in
    libc.so.6 | libm.so.6 | libgcc_s.so.1 | libsystemd.so.0 | ld-linux-* ) ;;
    * ) printf "the binary loads %s, which the packages don't depend on\n" "$library" >&2; exit 1 ;;
  esac
done
readelf --version-info --wide /out/ferrometer | grep -o 'GLIBC_[0-9][0-9.]*' \
  | sed 's/GLIBC_//' | sort -u -V | tail -n 1 >/out/glibc
readelf --version-info --wide /out/ferrometer | grep -o 'LIBSYSTEMD_[0-9]*' \
  | sed 's/LIBSYSTEMD_//' | sort -u -n | tail -n 1 >/out/libsystemd
[ -s /out/libsystemd ] || { printf 'the binary uses no symbol of libsystemd\n' >&2; exit 1; }
EOF

FROM --platform=$BUILDPLATFORM goreleaser/nfpm:v2.49.2 AS packages
ARG TARGETARCH FERROMETER_VERSION SOURCE_DATE_EPOCH
WORKDIR /src
COPY --from=build /out out
COPY examples examples
COPY release release
COPY LICENSE README.md ./
COPY proto/opentelemetry/LICENSE proto/opentelemetry/LICENSE
RUN <<EOF
set -eu
: "${FERROMETER_VERSION:?the build needs FERROMETER_VERSION}"
case $TARGETARCH in
  amd64 ) arch=x86_64 ;;
  arm64 ) arch=aarch64 ;;
esac
export ARCH=$TARGETARCH GLIBC=$( cat out/glibc ) LIBSYSTEMD=$( cat out/libsystemd )
mkdir /dist
nfpm package --config release/nfpm.yaml --packager deb --target /dist/
nfpm package --config release/nfpm.yaml --packager archlinux --target /dist/
name=ferrometer-$FERROMETER_VERSION-$arch-linux
mkdir "/tmp/$name"
cp out/ferrometer examples/ferrometer.service examples/config.toml LICENSE README.md "/tmp/$name/"
cp proto/opentelemetry/LICENSE "/tmp/$name/LICENSE-opentelemetry-proto"
tar -C /tmp -czf "/dist/$name.tar.gz" "$name"
EOF

FROM scratch AS dist
COPY --from=packages /dist/ /
