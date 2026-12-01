#!/usr/bin/env bash
# Publishes the npm packages `package.py npm` wrote: the platform packages
# first, since the main package depends on them, then the main package. A
# version npm already has is skipped, so a re-run fills in what is missing.
#
#   npm-publish.sh [--dry-run] <dir> <main package directory>
#   npm-publish.sh pkg/npm compara
#
# --dry-run does everything but the upload (`npm publish --dry-run`):
# npm.yml runs it when the packaging changes. Publishing signs in through
# npm trusted publishing (this job's OIDC token), with provenance.
set -euo pipefail

dry=""
if [ "${1:-}" = --dry-run ]; then dry=--dry-run; shift; fi
root=${1:?usage: npm-publish.sh [--dry-run] <dir> <main package directory>}
main=${2:?usage: npm-publish.sh [--dry-run] <dir> <main package directory>}
root=${root%/}
[ -f "$root/$main/package.json" ] || { echo "::error title=npm::no $root/$main/package.json: run package.py npm first" >&2; exit 1; }

# An artifact download drops file modes: the binaries must be executable in
# the tarballs npm publishes.
find "$root" -path '*/bin/*' -type f -exec chmod 755 {} +
# And checked: a package whose binary is not executable is not published.
for dir in "$root"/*/; do
  (cd "$dir" && npm pack --dry-run --json 2>/dev/null) | node -e '
    const p = JSON.parse(require("fs").readFileSync(0))[0];
    for (const f of p.files)
      if (f.path.startsWith("bin/") && !f.path.endsWith(".js") && !(f.mode & 0o111)) {
        console.error(`::error title=npm::${p.name}: ${f.path} is not executable in the package`);
        process.exit(1);
      }'
done

for dir in $(ls -d "$root"/*/ | grep -v "/$main/\$") "$root/$main/"; do
  meta=$(node -e 'const p = require(require("path").resolve(process.argv[1], "package.json")); console.log(p.name, p.version)' "$dir")
  name=${meta% *} version=${meta#* }
  if npm view "$name@$version" version >/dev/null 2>&1; then
    echo "::notice title=npm::$name $version is already published"
  elif [ -n "$dry" ]; then
    (cd "$dir" && npm publish --dry-run --access public)
  else
    (cd "$dir" && npm publish --provenance --access public)
  fi
done
