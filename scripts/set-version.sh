#!/usr/bin/env bash
#
# Set one version on every packable project and pack the NuGet packages.
#
# A packable project is a .csproj that has a <PackageId> and does not set
# <IsPackable>false</IsPackable>. Today these are Kommander and Kommander.Simulation. The script
# finds them on each run, so a new package is not forgotten. It reports the projects that it skips.
# It does not look in hidden folders (such as .claude/worktrees), bin or obj.
#
# Kommander.Simulation refers to Kommander with a ProjectReference. Its package depends on the
# Kommander version that the pack reads from Kommander.csproj. So both projects get the same
# version, and the script checks that each package depends on that version of the other.
#
# Usage:
#   scripts/set-version.sh 1.16.7                  # write <Version> in each project, then pack
#   scripts/set-version.sh 1.16.7 --no-pack        # write the versions only
#   scripts/set-version.sh 1.16.7 --dry-run        # show the changes, write nothing
#   scripts/set-version.sh 1.16.7 -o /tmp/nupkg    # pack into a different folder
#   scripts/set-version.sh 1.16.7 -c Debug         # pack a configuration other than Release
#
# The packages go to <repo>/nupkg by default (the folder is in .gitignore). The script does not
# push them.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

VERSION=""
CONFIGURATION="Release"
OUTPUT="$REPO_ROOT/nupkg"
PACK=1
DRY_RUN=0

usage() {
  # Print the header comment: the lines from line 2 to the first line that is not a comment.
  awk 'NR == 1 { next } !/^#/ { exit } { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
  exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)          usage 0 ;;
    --no-pack)          PACK=0; shift ;;
    --dry-run)          DRY_RUN=1; shift ;;
    -c|--configuration) CONFIGURATION="${2:?error: $1 needs a value}"; shift 2 ;;
    -o|--output)        OUTPUT="${2:?error: $1 needs a value}"; shift 2 ;;
    -*)                 echo "error: unknown option: $1" >&2; usage 1 ;;
    *)
      if [[ -n "$VERSION" ]]; then
        echo "error: unexpected argument: $1" >&2
        usage 1
      fi
      VERSION="$1"; shift ;;
  esac
done

if [[ -z "$VERSION" ]]; then
  echo "error: no version given" >&2
  usage 1
fi

# Accept a NuGet version: 1.2.3, 1.2.3.4, 1.2.3-beta.1, 1.2.3+build.5. Refuse anything else before
# the script writes it into a project file.
if [[ ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(\.[0-9]+)?(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$ ]]; then
  echo "error: '$VERSION' is not a valid NuGet version (for example 1.16.7 or 1.16.7-rc.1)" >&2
  exit 1
fi

# Read the first <Name>value</Name> of a project file.
read_property() {
  grep -oE "<$2>[^<]+</$2>" "$1" | head -n1 | sed -E "s#</?$2>##g" || true
}

PACKABLE=()
SKIPPED=()
while IFS= read -r project; do
  if grep -qE '<IsPackable>[[:space:]]*false[[:space:]]*</IsPackable>' "$project"; then
    SKIPPED+=("$project (IsPackable=false)")
    continue
  fi
  if ! grep -qE '<PackageId>' "$project"; then
    SKIPPED+=("$project (no PackageId)")
    continue
  fi
  PACKABLE+=("$project")
done < <(find "$REPO_ROOT" -mindepth 1 \( -name '.*' -o -name bin -o -name obj \) -prune \
           -o -name '*.csproj' -print | sort)

if [[ ${#PACKABLE[@]} -eq 0 ]]; then
  echo "error: no packable projects found under $REPO_ROOT" >&2
  exit 1
fi

echo "Version:       $VERSION"
echo "Configuration: $CONFIGURATION"
echo "Output:        $OUTPUT"
echo "Pack:          $PACK"
echo

PACKAGE_IDS=()
for project in "${PACKABLE[@]}"; do
  rel="${project#"$REPO_ROOT"/}"
  package_id="$(read_property "$project" PackageId)"
  current="$(read_property "$project" Version)"
  PACKAGE_IDS+=("$package_id")

  printf '  %-22s %-48s %s -> %s\n' "$package_id" "$rel" "${current:-<none>}" "$VERSION"

  [[ "$DRY_RUN" -eq 1 ]] && continue

  if [[ -n "$current" ]]; then
    # Replace the first <Version> only, so a version on another element does not change.
    VERSION="$VERSION" perl -0777 -pi -e 's{<Version>[^<]*</Version>}{"<Version>$ENV{VERSION}</Version>"}se' "$project"
  else
    # No <Version> yet: add one after <PackageId>, in the same PropertyGroup.
    VERSION="$VERSION" perl -0777 -pi -e 's{(^([ \t]*)<PackageId>[^<]*</PackageId>[ \t]*\n)}{"$1$2<Version>$ENV{VERSION}</Version>\n"}sme' "$project"
  fi

  written="$(read_property "$project" Version)"
  if [[ "$written" != "$VERSION" ]]; then
    echo "error: could not write <Version> into $rel (found '${written:-<none>}')" >&2
    exit 1
  fi
done

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo
  echo "Dry run: nothing written."
fi

if [[ ${#SKIPPED[@]} -gt 0 ]]; then
  echo
  echo "Skipped (not packable):"
  for entry in "${SKIPPED[@]}"; do
    echo "  ${entry#"$REPO_ROOT"/}"
  done
fi

if [[ "$PACK" -ne 1 || "$DRY_RUN" -eq 1 ]]; then
  echo
  echo "Pack skipped."
  exit 0
fi

mkdir -p "$OUTPUT"

echo
echo "Packing ${#PACKABLE[@]} project(s)..."

PACKED=()
for project in "${PACKABLE[@]}"; do
  package_id="$(read_property "$project" PackageId)"
  expected="$OUTPUT/$package_id.$VERSION.nupkg"

  # Remove an old package of the same version, so that it cannot pass as the new one.
  rm -f "$expected" "$OUTPUT/$package_id.$VERSION.snupkg"

  echo
  echo "==> $package_id"
  dotnet pack "$project" -c "$CONFIGURATION" -o "$OUTPUT"

  if [[ ! -f "$expected" ]]; then
    echo "error: the pack did not make $expected" >&2
    exit 1
  fi
  PACKED+=("$expected")
done

# Each package that depends on another package of this set must depend on this version. Every
# dependency of a ProjectReference takes the version of the referenced project, so a mismatch
# means that a project kept an old <Version>.
for package in "${PACKED[@]}"; do
  nuspec="$(unzip -p "$package" '*.nuspec')"
  for other in "${PACKAGE_IDS[@]}"; do
    while IFS= read -r line; do
      [[ -z "$line" ]] && continue
      if [[ "$line" != *"version=\"$VERSION\""* ]]; then
        echo "error: $(basename "$package") depends on $other with a version other than $VERSION:" >&2
        echo "  $line" >&2
        exit 1
      fi
    done < <(grep -oE "<dependency id=\"$other\"[^>]*>" <<<"$nuspec" || true)
  done
done

echo
echo "Packed ${#PACKED[@]} package(s) into $OUTPUT:"
for package in "${PACKED[@]}"; do
  printf '  %-40s %s\n' "$(basename "$package")" "$(du -h "$package" | cut -f1)"
done
