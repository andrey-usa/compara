//! The images the Dockerfile builds from are named by tag and digest, so a
//! build takes the image that was reviewed, not whatever the tag points to
//! that day, and Dependabot (which reads `name:tag@sha256:…`) can move them in
//! pull requests. These tests read the repository's files; they fail on an
//! image named by tag alone, by digest alone, or through a build argument.

use std::path::Path;

fn read(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// `name:tag@sha256:<64 hex>`, with no build argument in it.
fn pinned(image: &str) -> bool {
    let Some((name, digest)) = image.split_once("@sha256:") else {
        return false;
    };
    let tag = name.rsplit('/').next().unwrap_or(name);
    !image.contains('$')
        && tag.split_once(':').is_some_and(|(_, t)| !t.is_empty())
        && digest.len() == 64
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Each image a Dockerfile pulls: the `# syntax=` frontend, then the image
/// of each FROM that is not an earlier stage or `scratch`.
fn images(dockerfile: &str) -> Vec<String> {
    let mut out = Vec::new();
    // Parser directives come first, before any comment or instruction.
    for line in dockerfile.lines() {
        let Some(directive) = line.strip_prefix('#') else {
            break;
        };
        let Some((key, value)) = directive.split_once('=') else {
            break;
        };
        if key.trim().eq_ignore_ascii_case("syntax") {
            out.push(value.trim().to_string());
        }
    }
    // Instructions, with `\` continuations joined.
    let mut stages: Vec<String> = Vec::new();
    let mut instruction = String::new();
    for line in dockerfile.lines() {
        if instruction.is_empty() && line.trim_start().starts_with('#') {
            continue;
        }
        if let Some(head) = line.strip_suffix('\\') {
            instruction.push_str(head);
            instruction.push(' ');
            continue;
        }
        instruction.push_str(line);
        let words: Vec<&str> = instruction.split_whitespace().collect();
        if words
            .first()
            .is_some_and(|w| w.eq_ignore_ascii_case("FROM"))
        {
            let mut rest = words[1..].iter().filter(|w| !w.starts_with("--"));
            let image = rest.next().copied().unwrap_or_default();
            let earlier = stages.iter().any(|s| s.eq_ignore_ascii_case(image));
            if !earlier && !image.eq_ignore_ascii_case("scratch") {
                out.push(image.to_string());
            }
            if rest.next().is_some_and(|w| w.eq_ignore_ascii_case("AS"))
                && let Some(name) = rest.next()
            {
                stages.push(name.to_string());
            }
        }
        instruction.clear();
    }
    out
}

#[test]
fn every_image_the_dockerfile_pulls_is_pinned_by_digest() {
    let dockerfile = read("Dockerfile");
    let images = images(&dockerfile);
    assert!(
        images.len() >= 3,
        "the syntax frontend, the build image and the base: {images:?}"
    );
    let unpinned: Vec<&String> = images.iter().filter(|i| !pinned(i)).collect();
    assert!(
        unpinned.is_empty(),
        "Dockerfile: {unpinned:?} not pinned; write each image as name:tag@sha256:<digest of \
         the tag's multi-arch index>, the tag written out (not from an ARG), e.g. the digest \
         `docker buildx imagetools inspect name:tag` prints as Digest"
    );
}

#[test]
fn the_build_image_is_the_oldest_supported_rust() {
    let manifest = read("Cargo.toml");
    let msrv = manifest
        .lines()
        .find_map(|l| l.strip_prefix("rust-version = "))
        .expect("Cargo.toml has rust-version")
        .trim_matches('"');
    let rust = images(&read("Dockerfile"))
        .into_iter()
        .find(|i| i.starts_with("rust:"))
        .expect("the Dockerfile builds on a rust image");
    let tag = &rust["rust:".len()..rust.find('@').unwrap_or(rust.len())];
    assert!(
        tag.split('-').next() == Some(msrv),
        "Dockerfile builds on {rust}, Cargo.toml's rust-version is {msrv}: move the rust \
         image's tag (and its digest) with rust-version, which Dependabot leaves alone"
    );
}

#[test]
fn dependabot_moves_the_dockerfile_images() {
    let config = read(".github/dependabot.yml");
    assert!(
        config
            .lines()
            .any(|l| l.trim().trim_start_matches("- ") == "package-ecosystem: docker"),
        ".github/dependabot.yml has no `package-ecosystem: docker` entry for the Dockerfile"
    );
}

#[test]
fn the_check_sees_each_way_an_image_goes_unpinned() {
    let dockerfile = "# syntax=docker/dockerfile:1.7\n\
        ARG RUST_VERSION=1.90\n\
        FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS build\n\
        FROM gcr.io/distroless/cc-debian12:nonroot AS base\n\
        FROM base AS release\n\
        FROM \\\n  alpine@sha256:0000000000000000000000000000000000000000000000000000000000000000\n\
        FROM scratch\n\
        FROM ghcr.io/o/i:1@sha256:00000000000000000000000000000000000000000000000000000000000000ab\n";
    let found = images(dockerfile);
    assert_eq!(
        found,
        [
            "docker/dockerfile:1.7",
            "rust:${RUST_VERSION}-bookworm",
            "gcr.io/distroless/cc-debian12:nonroot",
            "alpine@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "ghcr.io/o/i:1@sha256:00000000000000000000000000000000000000000000000000000000000000ab",
        ]
    );
    let pins: Vec<bool> = found.iter().map(|i| pinned(i)).collect();
    // A digest with no tag is refused too: Dependabot can only move it to
    // the digest of `latest`.
    assert_eq!(pins, [false, false, false, false, true]);
    assert!(!pinned("localhost:5000/i@sha256:00"));
    assert!(!pinned(
        "rust:${V}@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    ));
}
