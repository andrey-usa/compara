//! The images the Dockerfile builds from, and those the workflows run, are
//! named by tag and digest, so a build takes the image that was reviewed, not
//! whatever the tag points to that day, and Dependabot (which reads
//! `name:tag@sha256:…` in a Dockerfile) can move them in pull requests. These
//! tests read the repository's files; they fail on an image named by tag
//! alone, by digest alone, or through a build argument or an expression.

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

/// The step (a `- ` list item and the lines indented under it) that holds
/// line `at`.
fn step(lines: &[&str], at: usize) -> Vec<String> {
    let indent = |l: &str| l.len() - l.trim_start().len();
    let start = (0..=at)
        .rev()
        .find(|&i| {
            lines[i].trim_start().starts_with("- ")
                && (i == at || indent(lines[i]) < indent(lines[at]))
        })
        .unwrap_or(at);
    let depth = indent(lines[start]);
    let mut out = vec![lines[start].trim_start()[2..].to_string()];
    for l in &lines[start + 1..] {
        if !l.trim().is_empty() && indent(l) <= depth {
            break;
        }
        if !l.trim().starts_with('#') {
            out.push(l.trim().to_string());
        }
    }
    out
}

/// Each image a workflow names: a `uses: docker://` step, an `image:` key
/// (a container, a service, an action input), an `image=` driver option; and
/// the default of an action that pulls one by floating tag unless told which,
/// as `<action>: default image`.
fn workflow_images(workflow: &str) -> Vec<String> {
    let lines: Vec<&str> = workflow.lines().collect();
    let value = |v: &str| v.trim().trim_matches(['"', '\'']).to_string();
    let mut out = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let line = line.trim().trim_start_matches("- ");
        if line.starts_with('#') {
            continue;
        }
        let line = line.split(" #").next().unwrap_or(line);
        if let Some(image) = line.strip_prefix("uses: docker://") {
            out.push(value(image));
        } else if let Some(image) = line.strip_prefix("image:")
            // An empty value is a mapping key, such as a job named `image`.
            && !image.trim().is_empty()
        {
            out.push(value(image));
        }
        for (at, key) in line.match_indices("image=") {
            let image = &line[at + key.len()..];
            out.push(value(image.split([' ', ',']).next().unwrap_or(image)));
        }
        // Actions that pull an image by floating tag unless an input names it.
        for (action, input) in [
            ("docker/setup-qemu-action@", "image:"),
            ("docker/setup-buildx-action@", "image="),
        ] {
            if line
                .strip_prefix("uses: ")
                .is_some_and(|u| u.starts_with(action))
                && !step(&lines, i).iter().any(|l| l.contains(input))
            {
                out.push(format!("{}: default image", action.trim_end_matches('@')));
            }
        }
    }
    out
}

#[test]
fn every_image_a_workflow_runs_is_pinned_by_digest() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(".github");
    let mut files: Vec<_> = std::fs::read_dir(root.join("workflows"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    for action in std::fs::read_dir(root.join("actions")).unwrap() {
        files.push(action.unwrap().path().join("action.yml"));
    }
    let mut unpinned = Vec::new();
    let mut seen = 0;
    for file in files.iter().filter(|f| f.is_file()) {
        let text = std::fs::read_to_string(file).unwrap();
        for image in workflow_images(&text) {
            seen += 1;
            if !pinned(&image) {
                unpinned.push(format!(
                    "{}: {image}",
                    file.strip_prefix(&root).unwrap().display()
                ));
            }
        }
    }
    assert!(seen >= 2, "release.yml's binfmt and BuildKit images");
    assert!(
        unpinned.is_empty(),
        "{unpinned:#?} not pinned; name each image as name:tag@sha256:<digest of the tag's \
         multi-arch index> (setup-qemu-action: `image:`; setup-buildx-action: \
         `driver-opts: image=`), e.g. the digest `docker buildx imagetools inspect name:tag` \
         prints as Digest. Dependabot does not move these: move them by hand"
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
    let workflow = "    steps:\n\
        \x20     - uses: docker/setup-qemu-action@9901 # v4.4.0\n\
        \x20     - uses: docker/setup-buildx-action@f87e # v4.4.1\n\
        \x20     - name: pinned\n\
        \x20       uses: docker/setup-buildx-action@f87e\n\
        \x20       with:\n\
        \x20         driver-opts: |\n\
        \x20           network=host\n\
        \x20           image=moby/buildkit:v1@sha256:00000000000000000000000000000000000000000000000000000000000000ab\n\
        \x20     - uses: docker/setup-qemu-action@9901\n\
        \x20       with: {platforms: arm64}\n\
        \x20       # image: commented-out:2\n\
        \x20     # image: commented-out:1\n\
        \x20 image:\n\
        \x20     - uses: docker://alpine:3\n\
        \x20   container:\n\
        \x20     image: \"node:24\"\n";
    assert_eq!(
        workflow_images(workflow),
        [
            "docker/setup-qemu-action: default image",
            "docker/setup-buildx-action: default image",
            "moby/buildkit:v1@sha256:00000000000000000000000000000000000000000000000000000000000000ab",
            "docker/setup-qemu-action: default image",
            "alpine:3",
            "node:24",
        ]
    );

    assert!(!pinned(
        "rust:${V}@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    ));
}
