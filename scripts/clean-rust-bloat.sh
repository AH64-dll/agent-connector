#!/usr/bin/env bash
#
# clean-rust-bloat.sh - remove Rust build bloat from a Cargo workspace.
#
# POSIX-compatible shell syntax (no arrays, no [[ ]], no GNU-only find
# options): it also runs under dash/sh even though the shebang uses bash.
#
# Usage:
#   ./scripts/clean-rust-bloat.sh [--dry-run] [--include-cargo-cache]
#
#   --dry-run              Report what would be deleted and the estimated
#                          space, without deleting anything.
#   --include-cargo-cache  Also delete *.crate archives in
#                          ${CARGO_HOME:-$HOME/.cargo}/registry/cache.
#                          registry/src is NEVER deleted.
#
# Only built-in tools are used: find, rm, rmdir, du, awk, wc, dirname, pwd.

set -u

dry_run=0
include_cache=0

usage() {
    printf 'Usage: %s [--dry-run] [--include-cargo-cache]\n' "$0"
}

for arg in "$@"; do
    case "$arg" in
        --dry-run)              dry_run=1 ;;
        --include-cargo-cache)  include_cache=1 ;;
        -h|--help)              usage; exit 0 ;;
        *)
            printf 'Unknown option: %s\n' "$arg" >&2
            usage >&2
            exit 2
            ;;
    esac
done

# Resolve paths relative to this script, not to the caller's directory.
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd) || exit 1
root_dir=$(CDPATH= cd -- "$script_dir/.." && pwd) || exit 1
target_dir="$root_dir/target"
cargo_home=${CARGO_HOME:-$HOME/.cargo}
cache_dir="$cargo_home/registry/cache"

# Defense in depth: refuse to operate on anything but <cargo home>/registry/cache.
# registry/src is never referenced by any removal below.
case "$cache_dir" in
    */registry/cache) ;;
    *)
        printf 'Refusing to clean unexpected cache path: %s\n' "$cache_dir" >&2
        exit 1
        ;;
esac

# --- Helpers ---------------------------------------------------------------

# Print the approximate size of a directory in bytes. du -sk is portable;
# missing directories report 0.
dir_size_bytes() {
    if [ -d "$1" ]; then
        du -sk "$1" 2>/dev/null | awk 'NR == 1 { print $1 * 1024 }'
    else
        printf '0\n'
    fi
}

# Format bytes as B / KB / MB / GB (awk is POSIX).
human_size() {
    awk -v bytes="$1" 'BEGIN {
        if      (bytes >= 1073741824) printf "%.2f GB", bytes / 1073741824;
        else if (bytes >= 1048576)    printf "%.2f MB", bytes / 1048576;
        else if (bytes >= 1024)       printf "%.2f KB", bytes / 1024;
        else                          printf "%s B", bytes;
    }'
}

# Warn, but do not fail, if a connector binary is still running (optional tool).
warn_if_running() {
    if command -v pgrep >/dev/null 2>&1; then
        running=$(pgrep -f 'agent-connector(-hub)?' 2>/dev/null || true)
        if [ -n "$running" ]; then
            printf 'warning: connector process(es) running (PIDs: %s); outputs may be locked.\n' \
                "$running" >&2
        fi
    fi
}

# Remove a directory without ever following symlinks and without aborting on
# locked files. Files/links are deleted first, then directories deepest-first.
remove_dir_safely() {
    dir=$1
    [ -d "$dir" ] || return 0
    find "$dir" \( -type f -o -type l \) -exec rm -f {} \; 2>/dev/null || true
    find "$dir" -depth -type d -exec rmdir {} \; 2>/dev/null || true
    rmdir "$dir" 2>/dev/null || true
}

# --- Report sizes before cleanup ------------------------------------------

before_target=$(dir_size_bytes "$target_dir")
before_cache=$(dir_size_bytes "$cache_dir")

printf '=== Rust build-bloat cleanup ===\n'
printf 'Workspace : %s\n' "$root_dir"
printf 'Cargo cache: %s\n' "$cache_dir"
printf 'Size before cleanup:\n'
printf '  target/                 : %s (%s bytes)\n' \
    "$(human_size "$before_target")" "$before_target"
printf '  registry/cache (*.crate): %s (%s bytes)\n' \
    "$(human_size "$before_cache")" "$before_cache"
printf '  registry/src            : never deleted\n'
printf '\n'

warn_if_running

# --- Dry run ---------------------------------------------------------------
if [ "$dry_run" -eq 1 ]; then
    printf 'DRY RUN - no files will be deleted.\n'
    estimate=$before_target
    printf '  would clean: %s (%s)\n' "$target_dir" "$(human_size "$before_target")"
    if [ "$include_cache" -eq 1 ]; then
        for crate in "$cache_dir"/*.crate; do
            [ -f "$crate" ] || continue
            size=$(wc -c < "$crate" | tr -d '[:space:]')
            estimate=$((estimate + size))
            printf '  would remove: %s (%s)\n' "$crate" "$(human_size "$size")"
        done
    fi
    printf 'Estimated space recoverable: %s (%s bytes)\n' \
        "$(human_size "$estimate")" "$estimate"
    exit 0
fi

# --- Clean the target directory -------------------------------------------
if [ -d "$target_dir" ]; then
    if command -v cargo >/dev/null 2>&1; then
        printf 'Running cargo clean in %s\n' "$root_dir"
        if (cd "$root_dir" && cargo clean); then
            :
        else
            printf 'warning: cargo clean failed; falling back to safe removal.\n' >&2
        fi
    else
        printf 'cargo was not found in PATH; using safe removal.\n'
    fi

    # Clean up leftovers (locked files, failed cargo clean, or no cargo at all).
    if [ -d "$target_dir" ]; then
        remaining=$(dir_size_bytes "$target_dir")
        if [ "$remaining" -gt 0 ]; then
            printf 'Removing remaining build files in %s\n' "$target_dir"
            remove_dir_safely "$target_dir"
        fi
    fi
fi

# --- Clean crate archives (never registry/src) -----------------------------
if [ "$include_cache" -eq 1 ]; then
    removed=0
    for crate in "$cache_dir"/*.crate; do
        [ -f "$crate" ] || continue
        if rm -f "$crate" 2>/dev/null; then
            removed=$((removed + 1))
        else
            printf 'warning: could not remove %s\n' "$crate" >&2
        fi
    done
    printf 'Cargo cache archives removed: %s\n' "$removed"
fi

# --- Report sizes after cleanup and the exact-ish space freed --------------
after_target=$(dir_size_bytes "$target_dir")
after_cache=$(dir_size_bytes "$cache_dir")
freed=$((before_target - after_target))
if [ "$include_cache" -eq 1 ]; then
    freed=$((freed + before_cache - after_cache))
fi
if [ "$freed" -lt 0 ]; then
    freed=0
fi

printf '\n=== Summary ===\n'
printf '  target/ after           : %s (%s bytes)\n' \
    "$(human_size "$after_target")" "$after_target"
printf '  registry/cache after    : %s (%s bytes)\n' \
    "$(human_size "$after_cache")" "$after_cache"
printf '  registry/src            : untouched\n'
printf '  TOTAL SPACE FREED       : %s (%s bytes)\n' \
    "$(human_size "$freed")" "$freed"
