# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
#
# compara in a container: one binary on a distroless base, running as a
# non-root user, with nothing else in the image to patch.
#
#   docker run --rm -v "$PWD:/data" ghcr.io/andrey-usa/compara \
#     compare a.csv b.csv -k id --json -
#
#   docker run --rm -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION \
#     ghcr.io/andrey-usa/compara \
#     compare s3://bucket/july.parquet s3://bucket/august.parquet -k id
#
# The base is gcr.io/distroless/cc: the C library and certificate store the
# binary needs (the same glibc build as the release tarballs) and no shell, no
# package manager. It runs as `nonroot` (65532), works on a read-only root
# filesystem, and writes temporary files -- standard input, decompressed and
# downloaded inputs, the spilling engine's runs -- to /tmp, which under a
# read-only root wants a writable volume (an emptyDir) or TMPDIR pointed at one.
#
# Two ways to fill it:
#   docker build .                         compiles here (the default target)
#   docker build --target release \
#     --build-context dist=<dir> .         takes prebuilt binaries from
#                                          <dir>/<arch>/compara, as the release
#                                          workflow does, so the image holds the
#                                          binary the tarballs hold.
#
# Every image the build pulls, the syntax frontend above included, is named by
# its tag and the digest of that tag's multi-arch index, so a build takes the
# image that was reviewed rather than whatever the tag points to that day.
# Dependabot (its docker ecosystem) moves the FROM digests in pull requests;
# it does not read the syntax line, which moves by hand. The tag is written
# out, not built from an ARG, because Dependabot skips a FROM it cannot
# resolve and a digest would override the ARG anyway. The compiler is the
# oldest supported Rust, rust-version in Cargo.toml. tests/pins.rs fails on
# an image without a digest.

FROM --platform=$BUILDPLATFORM rust:1.90-bookworm@sha256:3914072ca0c3b8aad871db9169a651ccfce30cf58303e5d6f2db16d1d8a7e58f AS build
ARG TARGETARCH
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# Cross-compiling for the other architecture needs its linker; a native build
# needs nothing.
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-gnu ;; \
      arm64) target=aarch64-unknown-linux-gnu ;; \
      *) echo "unsupported architecture $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    if [ "$(uname -m)" != "$(echo $target | cut -d- -f1)" ]; then \
      apt-get update && apt-get install -y --no-install-recommends \
        "gcc-$(echo $target | cut -d- -f1 | sed 's/_/-/')-linux-gnu" "libc6-dev-${TARGETARCH}-cross"; \
      rustup target add "$target"; \
      export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
             CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
             CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
             CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc; \
    fi; \
    cargo build --release --locked --bin compara --target "$target"; \
    cp "target/$target/release/compara" /compara

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS base
LABEL org.opencontainers.image.title="compara" \
      org.opencontainers.image.description="Compare two tables (CSV, NDJSON, Parquet; local, s3://, gs://, az://, https://) on a composite key" \
      org.opencontainers.image.source="https://github.com/andrey-usa/compara" \
      org.opencontainers.image.licenses="MIT"
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/compara"]
CMD ["--help"]

# Prebuilt: the release workflow's binaries, one per architecture.
FROM base AS release
ARG TARGETARCH
COPY --from=dist --chmod=0755 ${TARGETARCH}/compara /usr/local/bin/compara

# The default: compiled above.
FROM base AS source
COPY --from=build --chmod=0755 /compara /usr/local/bin/compara
