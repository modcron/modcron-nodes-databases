#!/usr/bin/env bash
# Builds one plugin of this repository and publishes it as a GitHub release, with its plugin jar
# and its .sha256 attached, tagged <plugin id>/v<version> (such as <plugin id>/v1.2.0): each plugin of
# the family has its own version and its own releases.
#
#   ./release.sh <folder> --version 0.2.0     set 0.2.0 in <folder>/pom.xml in a commit of its own
#                                             ("Telegram 0.2.0"), build and release exactly that
#                                             commit as tag <plugin id>/v0.2.0, push it to main (and
#                                             next, when next was the same), then set the next
#                                             snapshot (0.2.1-SNAPSHOT) in a second commit and push it
#   ./release.sh <folder>                     release the plugin in <folder> (such as telegram) at
#                                             the version already in its pom.xml
#   ./release.sh <folder> --notes-file FILE   use FILE as the release notes (default: GitHub writes
#                                             them from the commits since the last release)
#   ./release.sh <folder> --dry-run           build and check everything, then say what would be
#                                             released
#
# The plugin id, version, repository and the rest of the plugin descriptor are read from the built
# jar's manifest, which the build writes from the module's pom.xml, so the tagged commit's pom.xml
# always says the version released. --version sets it; without it, a snapshot version is refused.
# A failed or dry run takes the version commit back: main is left as it was.
# A version with a pre-release part (1.0.0-rc.1) becomes a GitHub pre-release.
#
# Needs Java 26 or newer, Maven, git, unzip and the GitHub CLI (gh), signed in with the right to
# create releases in this repository; and the Node API and the plugin kit in the local Maven
# repository (mvn install of the Node API and of modcron-plugin-kit). Runs from a clean checkout of
# main that is pushed.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

MODULE="${1:-}"
case "$MODULE" in
  -h|--help) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  ""|-*) echo "Name the plugin's folder first, such as: ./release.sh telegram (try --help)" >&2; exit 2 ;;
esac
shift
[ -f "$MODULE/pom.xml" ] || { echo "No plugin folder '$MODULE' (with a pom.xml) here." >&2; exit 2; }
DRY_RUN=false
NOTES_FILE=""
SET_VERSION=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=true ;;
    --version) shift; SET_VERSION="${1:-}"; [ -n "$SET_VERSION" ] || { echo "--version needs a version, such as 0.2.0" >&2; exit 2; } ;;
    --notes-file) shift; NOTES_FILE="${1:-}"; [ -f "$NOTES_FILE" ] || { echo "No notes file: $NOTES_FILE" >&2; exit 2; } ;;
    -h|--help) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1 (try --help)" >&2; exit 2 ;;
  esac
  shift
done

say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[31mrelease.sh: %s\033[0m\n' "$*" >&2; exit 1; }

for tool in java mvn git gh unzip sha256sum stat; do
  command -v "$tool" >/dev/null 2>&1 || fail "'$tool' is not installed or not on the PATH."
done

# ---- the checkout
[ -z "$(git status --porcelain)" ] || fail "The checkout has changes; commit or stash them first."
BRANCH="$(git rev-parse --abbrev-ref HEAD)"
[ "$BRANCH" = "main" ] || fail "Release from main, not $BRANCH."
git fetch -q origin main
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] \
  || fail "main is not the same as origin/main; pull or push first."
git fetch -q origin next
git merge-base --is-ancestor origin/main origin/next \
  || fail "next does not contain everything that is on main. Bring main's commits into next first (a merge of main into next, read by someone else), then release."
START="$(git rev-parse HEAD)"
git fetch -q origin next 2>/dev/null || true
NEXT_WAS_SAME=false
[ "$(git rev-parse -q --verify origin/next || true)" = "$START" ] && NEXT_WAS_SAME=true

# ---- the version, set in a commit of its own so the tag's pom.xml says it. The module's own
# <version> is the first one after </parent> (the one inside <parent> is the parent pom's).
POM="$MODULE/pom.xml"
pom_version() { awk '/<\/parent>/ { p = 1; next } p && /^  <version>/ { gsub(/.*<version>|<\/version>.*/, ""); print; exit }' "$POM"; }
set_pom_version() { sed -i "/<\/parent>/,/^  <version>/ s:^  <version>[^<]*</version>:  <version>$1</version>:" "$POM"; }
TITLE="$(tr '[:lower:]' '[:upper:]' <<< "${MODULE:0:1}")${MODULE:1}"
if [ -n "$SET_VERSION" ]; then
  case "$SET_VERSION" in *SNAPSHOT*) fail "--version $SET_VERSION is a snapshot; give the version to release." ;; esac
  [[ "$SET_VERSION" =~ ^[0-9]+(\.[0-9]+){0,3}(-[0-9A-Za-z.-]+)?$ ]] \
    || fail "Version '$SET_VERSION' is not a version servers understand (such as 1.2.0 or 1.2.0-rc.1)."
  if [ "$(pom_version)" != "$SET_VERSION" ]; then
    set_pom_version "$SET_VERSION"
    [ "$(pom_version)" = "$SET_VERSION" ] || { git checkout -q -- "$POM"; fail "Could not set the version in $POM."; }
    git commit -q -m "$TITLE $SET_VERSION" -- "$POM"
  fi
fi
# A failed or dry run takes the version commit back, so main stays as it was.
undo_version() { [ "$(git rev-parse HEAD)" = "$START" ] || git reset -q --hard "$START"; }
trap 'undo_version' EXIT
COMMIT="$(git rev-parse HEAD)"

# ---- the Node API this plugin compiles against must be fetchable: today only a machine that has
# built the Node API (mvn install) has it, so say so plainly instead of Maven's "artifact not found".
NODE_API_WANTED="$(sed -n 's:.*<modcron.node-api.version>\(.*\)</modcron.node-api.version>.*:\1:p' pom.xml | head -1)"
# older poms named it <modcron.version>
[ -n "$NODE_API_WANTED" ] || NODE_API_WANTED="$(sed -n 's:.*<modcron.version>\(.*\)</modcron.version>.*:\1:p' pom.xml | head -1)"
[ -n "$NODE_API_WANTED" ] || fail "pom.xml has no <modcron.node-api.version> property naming the Node API version."
if ! mvn -B -q dependency:get -Dtransitive=false ${NODE_API_REPO:+-DremoteRepositories="$NODE_API_REPO"} \
    -Dartifact="com.modcron:modcron-node-api:$NODE_API_WANTED" >/dev/null 2>&1; then
  fail "The Node API $NODE_API_WANTED (com.modcron:modcron-node-api) cannot be resolved. Install it from the
Releases page of https://github.com/modcron/modcron-node-api (its README says how), or set NODE_API_REPO to a
Maven repository that has it, or set <modcron.node-api.version> in pom.xml to a Node API version you have installed."
fi

# ---- build (with the tests), this plugin alone
say "Building $MODULE"
mvn -B -q -pl "$MODULE" -am clean verify || fail "The build failed."

# The plugin jar: the one jar in <folder>/target/ that is not sources, javadoc, tests or shade's original.
mapfile -t JARS < <(ls "$MODULE"/target/*.jar 2>/dev/null \
  | grep -v -e '/original-' -e '-sources\.jar$' -e '-javadoc\.jar$' -e '-tests\.jar$' || true)
[ "${#JARS[@]}" -eq 1 ] || fail "Expected exactly one plugin jar in $MODULE/target/, found: ${JARS[*]:-none}"
JAR="${JARS[0]}"

# ---- the descriptor, as the server will read it
# (manifest lines longer than 72 bytes continue on the next line after one space)
manifest() {
  unzip -p "$JAR" META-INF/MANIFEST.MF | tr -d '\r' | awk -v k="$1" '
    /^$/ { exit }   # the main attributes end at the first blank line
    /^ / { if (cur == k) val = val substr($0, 2); next }
    { cur = substr($0, 1, index($0, ":") - 1); if (cur == k) val = substr($0, length(k) + 3) }
    END { print val }'
}
ID="$(manifest Modcron-Plugin-Id)"
NAME="$(manifest Modcron-Plugin-Name)"
VERSION="$(manifest Modcron-Plugin-Version)"
# The Node API version the jar was built for, as the Node API's annotation processor recorded it.
NODE_API="$(unzip -p "$JAR" META-INF/modcron/node-api-version 2>/dev/null | tr -d '\r\n ')"
REPOSITORY="$(manifest Modcron-Plugin-Repository)"
[ -n "$ID" ] && [ -n "$VERSION" ] && [ -n "$NODE_API" ] \
  || fail "$JAR has no complete plugin descriptor (Modcron-Plugin-Id and -Version in its manifest, META-INF/modcron/node-api-version)."
[ "$ID" = "$(sed -n 's:^  <artifactId>\(.*\)</artifactId>.*:\1:p' "$MODULE/pom.xml" | head -1)" ] \
  || fail "The jar's plugin id $ID is not the artifact id in $MODULE/pom.xml."
# The kit is shaded in and relocated: no class of it may stay under its own package.
if unzip -l "$JAR" | grep -q ' com/modcron/kit/'; then
  fail "$JAR holds the plugin kit unrelocated (com/modcron/kit/): check the shade plugin's relocation."
fi
[ -n "$REPOSITORY" ] || fail "$JAR names no Modcron-Plugin-Repository; servers refuse a release without it."
case "$VERSION" in *SNAPSHOT*) fail "Version $VERSION is a snapshot; give the version to release with --version." ;; esac
[[ "$VERSION" =~ ^[0-9]+(\.[0-9]+){0,3}(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$ ]] \
  || fail "Version '$VERSION' is not a version servers understand (such as 1.2.0 or 1.2.0-rc.1)."

ORIGIN="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
[ "${ORIGIN,,}" = "${REPOSITORY,,}" ] \
  || fail "The jar names repository $REPOSITORY, but this checkout is $ORIGIN; servers would refuse it."

TAG="$ID/v$VERSION"
if git ls-remote --exit-code --tags origin "refs/tags/$TAG" >/dev/null 2>&1; then
  fail "Tag $TAG exists already: raise the version in pom.xml."
fi
if gh release view "$TAG" --repo "$REPOSITORY" >/dev/null 2>&1; then
  fail "GitHub release $TAG exists already."
fi

PRERELEASE=()
[[ "$VERSION" == *-* ]] && PRERELEASE=(--prerelease)
NOTES=(--generate-notes)
[ -n "$NOTES_FILE" ] && NOTES=(--notes-file "$NOTES_FILE")
SHA="$(sha256sum "$JAR" | cut -d' ' -f1)"
# The checksum travels with the jar, as <jar>.sha256 ("<hex>  <file name>", as sha256sum writes it).
(cd "$(dirname "$JAR")" && sha256sum "$(basename "$JAR")" > "$(basename "$JAR").sha256")

cat <<EOF

  Plugin:      $NAME ($ID)
  Version:     $VERSION${PRERELEASE:+ (pre-release)}
  Node API:    $NODE_API
  Repository:  $REPOSITORY
  Tag:         $TAG at $COMMIT
  Jar:         $JAR ($(stat -c %s "$JAR") bytes, SHA-256 $SHA)
EOF

if $DRY_RUN; then
  undo_version
  echo
  echo "Dry run: nothing was released, and main is as it was."
  exit 0
fi

if [ "$COMMIT" != "$START" ]; then
  say "Pushing the version commit to main"
  git push -q origin HEAD:main \
    || fail "Could not push the version commit to main; nothing was released, and main is as it was."
  if $NEXT_WAS_SAME; then
    git push -q origin HEAD:next || echo "Could not move next to the version commit: push it yourself."
  fi
fi
trap - EXIT

say "Creating GitHub release $TAG"
gh release create "$TAG" "$JAR" "$JAR.sha256" \
  --repo "$REPOSITORY" \
  --target "$COMMIT" \
  --title "$NAME $VERSION" \
  "${NOTES[@]}" \
  ${PRERELEASE[@]+"${PRERELEASE[@]}"}

# ---- the next snapshot, so a build from main is never taken for the release
if [ -n "$SET_VERSION" ] && [[ "$SET_VERSION" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  NEXT="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((BASH_REMATCH[3] + 1))-SNAPSHOT"
  set_pom_version "$NEXT"
  git commit -q -m "$TITLE $NEXT" -- "$POM"
  git push -q origin HEAD:main || echo "Could not push the $NEXT commit to main: push it yourself."
  if $NEXT_WAS_SAME; then
    git push -q origin HEAD:next || echo "Could not move next to the $NEXT commit: push it yourself."
  fi
fi

echo
echo "Released $TAG. Servers that have $ID from $REPOSITORY see the update at their next check."
echo "Now put the commit that sets the next SNAPSHOT version on next (not on main): next must always contain what main has."
