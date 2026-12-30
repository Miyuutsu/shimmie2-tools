#!/usr/bin/env python3
# PYTHON_ARGCOMPLETE_OK
"""Master CLI Tool for Shimmie2 Batch Importing and Database Management."""

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
GREEN = "\033[1;32m"
YELLOW = "\033[1;33m"
BLUE = "\033[1;34m"
MAGENTA = "\033[35m"
CYAN = "\033[1;36m"

USE_COLOR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")


def _c(text: str, color: str) -> str:
    """Wraps text in an ANSI color sequence when connected to a TTY."""
    return f"{color}{text}{RESET}" if USE_COLOR else text


class ColorHelpFormatter(argparse.RawTextHelpFormatter):
    """Wide-aligned help formatter with post-layout ANSI syntax highlighting."""

    def __init__(self, prog: str) -> None:
        super().__init__(prog, max_help_position=52, width=130)

    def format_help(self) -> str:
        raw = super().format_help()
        if not USE_COLOR:
            return raw

        # 1. Banner & section headers
        raw = raw.replace(
            "=== Shimmie2 Master Toolsuite ===",
            _c("=== Shimmie2 Master Toolsuite ===", CYAN),
        )
        raw = re.sub(
            r"^(usage:|options:|Available Commands:)",
            lambda m: _c(m.group(1), YELLOW),
            raw,
            flags=re.MULTILINE,
        )

        # 2. Subcommand list entries (4-space indent under Available Commands)
        raw = re.sub(
            r"^(\s{4})([a-z0-9-]+)(\s{2,})",
            lambda m: f"{m.group(1)}{_c(m.group(2), GREEN)}{m.group(3)}",
            raw,
            flags=re.MULTILINE,
        )

        # 3. Option flags (-h, --spath, etc.) and their metavars/choices
        def _color_flag_line(match: re.Match[str]) -> str:
            indent, flags_part, gap = match.groups()
            colored_flags = re.sub(
                r"(?:^|(?<=[\s,]))(--?[a-zA-Z0-9_-]+)",
                lambda fm: _c(fm.group(1), CYAN),
                flags_part,
            )
            colored_flags = re.sub(
                r"(\{[a-z0-9_,-]+\}|\b[A-Z][A-Z0-9_]*\b(?:\s\[[A-Z0-9_.\s]+\])?)",
                lambda mm: _c(mm.group(1), MAGENTA),
                colored_flags,
            )
            return f"{indent}{colored_flags}{gap}"

        raw = re.sub(
            r"^(\s{2})(-[^\n]+?)(\s{2,}|\n)",
            _color_flag_line,
            raw,
            flags=re.MULTILINE,
        )

        # 4. Highlight (Default: ...) and (Defaults to ...) notes
        return re.sub(
            r"(\(Defaults?[^)]+\))",
            lambda m: _c(m.group(1), YELLOW),
            raw,
        )


def _add_xattr_args(parser: argparse.ArgumentParser) -> None:
    """Adds rmlint-style --xattr / --xattr-read filesystem hash caching flags."""
    parser.add_argument(
        "--xattr",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Read and write cached MD5/SHA-256 hashes in filesystem xattrs (user.shimmie.*)",
    )
    parser.add_argument(
        "--xattr-read",
        action="store_true",
        help="Read cached hashes from filesystem xattrs without writing any xattrs",
    )


def _add_audit_ratings_parser(subparsers) -> None:
    """Adds the audit-ratings command."""
    parser = subparsers.add_parser(
        "audit-ratings",
        help="Audit Shimmie2 thumbnails with in-process AI tagger to inject tagai:* shadow tags",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie root")
    parser.add_argument("--thumbs", help="Path to thumbnails (Defaults to spath/data/thumbs)")
    parser.add_argument(
        "--model",
        choices=["vit", "vit-large", "swinv2", "convnext", "eva02"],
        default="eva02",
        help="SmilingWolf model to use (Default: eva02)",
    )
    parser.add_argument(
        "--batch", type=int, default=20, help="Batch size for AI inference (Default: 20)"
    )
    parser.add_argument(
        "--gen-threshold",
        type=float,
        default=0.35,
        help="General tag confidence threshold (Default: 0.35)",
    )
    parser.add_argument(
        "--char-threshold",
        type=float,
        default=0.75,
        help="Character tag confidence threshold (Default: 0.75)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for parallel thumbnail decoding",
    )


def _add_auto_tag_parser(subparsers) -> None:
    """Adds the auto-tag command."""
    parser = subparsers.add_parser(
        "auto-tag",
        help="Auto-generate missing sidecars using in-process AI",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--path", help="Path to target directory (scans both images and videos)")
    parser.add_argument("--images", help="Path to target images directory")
    parser.add_argument("--videos", help="Path to target videos/GIFs directory")
    parser.add_argument("--spath", help="Path to Shimmie root (for Postgres DB checking)")
    parser.add_argument(
        "--dir-as-artist",
        action="store_true",
        help="Use parent directory name as an artist:<name> tag",
    )
    parser.add_argument(
        "--model",
        choices=["vit", "vit-large", "swinv2", "convnext", "eva02"],
        default="eva02",
        help="SmilingWolf model to use (Default: eva02)",
    )
    parser.add_argument(
        "--batch", type=int, default=10, help="Batch size for AI inference (Default: 10)"
    )
    parser.add_argument(
        "--gen-threshold", type=float, default=0.35, help="General tag threshold (Default: 0.35)"
    )
    parser.add_argument(
        "--char-threshold", type=float, default=0.75, help="Character tag threshold (Default: 0.75)"
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for hashing, DB lookup, and media decoding",
    )
    _add_xattr_args(parser)


def _add_cleanup_paid_parser(subparsers) -> None:
    """Adds the cleanup-paid command."""
    parser = subparsers.add_parser(
        "cleanup-paid",
        help="Safely move MD5-verified paid originals to a review directory (dry-run, apply, undo, prune-db)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "action",
        choices=["dry-run", "apply", "undo", "prune-db"],
        help="Action to perform (dry-run, apply, undo, or prune-db to trim staging_state.db)",
    )
    parser.add_argument("--spath", help="Path to Shimmie2 root (required for dry-run and apply)")
    parser.add_argument(
        "--review-dir",
        help="Override review destination (Defaults to <source_root>-reviewed on the source drive)",
    )
    parser.add_argument(
        "--include-fluff",
        action="store_true",
        help="Also move originals whose staged symlink was routed to <staging>-fluff",
    )
    parser.add_argument(
        "--staging-dir",
        required=True,
        help="Path to the staging directory created by prep-paid",
    )


def _add_csv_parser(subparsers):
    """Adds the make-csv command."""
    parser = subparsers.add_parser(
        "make-csv",
        help="Create a CSV for Shimmie2 import (or import directly with --direct-import)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--path", help="Path to media directory (scans both images and videos)")
    parser.add_argument("--images", dest="image_path", help="Path to images directory")
    parser.add_argument("--videos", dest="video_path", help="Path to videos directory")
    parser.add_argument("--batch", type=int, default=20, help="Batch size (Default: 20)")
    parser.add_argument(
        "--create-map", dest="create_map_csv", help="Mine tags and write to a .db or .csv map"
    )
    parser.add_argument(
        "--prefix", default="import", help="Dir name inside Shimmie (Default: import)"
    )
    parser.add_argument(
        "--pretag",
        "--pretags",
        dest="pretags",
        type=str,
        default="",
        help="Comma-separated tags to prepend to all posts",
    )
    parser.add_argument(
        "--qmax", type=int, default=250, help="Max questionable rating (Default: 250)"
    )
    parser.add_argument("--smax", type=int, default=50, help="Max safe rating (Default: 50)")
    parser.add_argument(
        "--skip-existing",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Skip existing Shimmie MD5s instead of merging tags",
    )
    parser.add_argument(
        "--direct-import",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Import directly into Shimmie2 Postgres & data/ without CSVs",
    )
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for --direct-import (Defaults to config user)",
    )
    parser.add_argument("--spath", help="Path to Shimmie root")
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count",
    )
    parser.add_argument(
        "--thumbnail",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Generate thumbnails",
    )
    parser.add_argument(
        "--update-cache",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Update posts_cache.db",
    )
    parser.add_argument(
        "--use-map",
        dest="use_map_csv",
        help="Override tagmap path (Defaults to database/tagmap.db)",
    )
    parser.add_argument(
        "--blacklist", default="blacklist.txt", help="Blacklist file (Default: blacklist.txt)"
    )
    parser.add_argument(
        "--chunk-size", type=int, default=500, help="Split CSV into chunks (Default: 500 lines)"
    )
    parser.add_argument(
        "--staging-meta",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Auto-inject artist/source/pretags from staging_state.db when importing a prep-paid batch (Default: True)",
    )
    parser.add_argument(
        "--sync-pools",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="After --direct-import, auto-sync matching timeline_index.db pool bucket(s) for this batch",
    )
    _add_xattr_args(parser)
    return parser


def _add_import_csv_parser(subparsers) -> None:
    """Adds the import-csv command."""
    parser = subparsers.add_parser(
        "import-csv",
        help="Natively import Shimmie2 CSV file(s) and merge tags onto existing MD5s",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--csv",
        required=True,
        help="Path to an import.csv file or directory containing import*.csv files",
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for post ownership/history (Defaults to config user)",
    )
    parser.add_argument(
        "--skip-existing",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Skip existing MD5s completely instead of merging tags",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for file copying and thumbnailing",
    )
    _add_xattr_args(parser)


def _add_csv2sqlite_parser(subparsers) -> None:
    """Adds the csv2sqlite command."""
    parser = subparsers.add_parser(
        "csv2sqlite",
        help="Convert CSV to SQLite",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--csv", required=True, help="Path to input CSV")
    parser.add_argument("--db", required=True, help="Path to output SQLite Database")
    parser.add_argument("--drop_table", action="store_true", help="Drop table if exists")
    parser.add_argument(
        "--table", default="data", help='Table name (Default: data, or "tagmap" for tagmap.db)'
    )


def _add_curate_db_parser(subparsers) -> None:
    """Adds the curate-db command."""
    parser = subparsers.add_parser(
        "curate-db",
        help="Retroactively apply curation rules to existing images in Shimmie2",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to your Shimmie2 web root")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for tag/source history entries (Defaults to config user)",
    )
    parser.add_argument(
        "--use-map",
        dest="use_map_csv",
        help="Override tagmap path (Defaults to database/tagmap.db)",
    )
    parser.add_argument("--target-tag", help="Only curate images containing this specific tag")
    parser.add_argument(
        "--rewrites-only",
        action="store_true",
        help="Fast mode: only scan posts carrying tags that rewrite or drop (skips additive character->series / series->series implications)",
    )
    parser.add_argument(
        "--log",
        help="Output dry-run log path (Defaults to curate_db_dry_run.log)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview tag/source/rating rewrites and write log without modifying PostgreSQL",
    )


def _add_fix_map_parser(subparsers) -> None:
    """Adds the fix-map command."""
    parser = subparsers.add_parser(
        "fix-map",
        help="Audit and repair tagmap.db or a CSV map, and optionally revert poisoned DB tags",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--csv",
        "--map",
        dest="csv",
        help="Path to input .db or .csv map (Defaults to database/tagmap.db)",
    )
    parser.add_argument(
        "-o",
        "--out",
        help="Output .db or .csv path (Defaults to overwriting input after .bak backup)",
    )
    parser.add_argument(
        "--spath",
        help="Optional path to Shimmie2 root to cross-check live DB tags and revert poisoned tags",
    )
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for --revert tag_histories entries (Defaults to config user)",
    )
    parser.add_argument(
        "--strip-drops",
        action="store_true",
        help="Remove all _DROP_ rules from tagmap.db (relying on source_resolver.py for junk prefixes)",
    )
    parser.add_argument(
        "--revert",
        nargs="+",
        metavar="TAG",
        help="Revert one or more poisoned tags in Postgres using tag_histories (e.g., --revert artist:mizumizuni=eyes)",
    )


def _add_generate_map_parser(subparsers) -> None:
    """Adds the generate-db-map command."""
    parser = subparsers.add_parser(
        "generate-db-map",
        help="Generate tag mappings by diffing a target batch tag against pure DB vocabulary",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie root")
    parser.add_argument(
        "--target-tag",
        required=True,
        help="The tag identifying the target batch (e.g., booru:bad_import)",
    )
    parser.add_argument(
        "--reference-tag", required=True, help="The pure reference tag (e.g., booru:gelbooru)"
    )
    parser.add_argument(
        "--use-map",
        dest="use_map_csv",
        help="Override existing tagmap path (Defaults to database/tagmap.db)",
    )
    parser.add_argument(
        "-o",
        "--out",
        default="botched_map.csv",
        help="Output .csv or .db path (Default: botched_map.csv)",
    )


def _add_prep_paid_parser(subparsers) -> None:
    """Adds the prep-paid command."""
    parser = subparsers.add_parser(
        "prep-paid",
        help="Stage paid media read-only, resolve thumbnail fallbacks, index timeline, and emit safe cleanup script",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--path", help="Source directory containing paid artist/post folders")
    parser.add_argument("--out", required=True, help="Clean staging output directory")
    parser.add_argument(
        "--platform",
        default="",
        help="Fallback platform for flat folders without path/JSON markers (e.g., fanbox, fantia, patreon, twitter, pixiv)",
    )
    parser.add_argument("--artist", help="Override artist tag name for this run")
    parser.add_argument(
        "--pretag",
        "--pretags",
        dest="pretags",
        default=None,
        help='Comma-separated pretags/bucket to attach (Default when staging: paid_reward; e.g., "twitter", "pixiv", or "" for none)',
    )
    parser.add_argument(
        "--thumb-tag",
        default="thumbnail_only",
        help="Tag added to promoted thumbnail-only fallbacks (Default: thumbnail_only)",
    )
    parser.add_argument(
        "--link-mode",
        choices=["symlink", "hardlink", "copy"],
        default="symlink",
        help="How to stage files into --out without altering originals (Default: symlink)",
    )
    parser.add_argument(
        "--write-sidecars",
        action="store_true",
        help="Write .txt sidecars immediately (use only if skipping triage/auto-tag)",
    )
    parser.add_argument(
        "--stamp-sidecars",
        action="store_true",
        help="After triage/auto-tag, append indexed artist/source/pretags (plus any explicit --pretags) to surviving staged sidecars",
    )
    parser.add_argument(
        "--promote-archive-thumbs",
        action="store_true",
        help="Allow promoting thumbnails even when .zip/.rar/.7z archives exist in the post folder",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Scan and report anomalies without staging files or writing DB",
    )
    parser.add_argument(
        "--start-files",
        type=int,
        default=1,
        help="1-based file offset to start staging from (e.g., 100001 to redo a 3rd 50k run) (Default: 1)",
    )
    parser.add_argument(
        "--max-files",
        type=int,
        default=0,
        help="Stop cleanly after staging N files, checkpointing partial artists safely (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--start-artists",
        type=int,
        default=1,
        help="1-based artist folder offset to start from (e.g., 11 to redo a 3rd 5-artist run) (Default: 1)",
    )
    parser.add_argument(
        "--max-artists",
        type=int,
        default=0,
        help="Stop after processing N artist folders (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--rescan",
        action="store_true",
        help="Re-scan previously completed artist folders (still skips unchanged files via size/mtime cache)",
    )
    _add_xattr_args(parser)


def _add_purge_parser(subparsers) -> None:
    """Adds the purge command."""
    parser = subparsers.add_parser(
        "purge",
        help="Permanently delete images based on blacklisted tags",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to your Shimmie2 web root")
    parser.add_argument(
        "--blacklist",
        default="blacklist.txt",
        help="Path to your blacklist file (Default: blacklist.txt)",
    )
    parser.add_argument(
        "--tag",
        default="",
        help='Comma-separated inline purge rule(s) instead of blacklist rules (e.g., "triage:downscale")',
    )
    parser.add_argument(
        "--ignore-whitelist",
        action="store_true",
        help="Ignore #//whitelist: preservation tags for this purge run",
    )
    parser.add_argument(
        "--no-cleanup",
        action="store_true",
        help="Skip auto-pruning newly empty pools and deleted cache rows after purge",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Generate a report without deleting anything"
    )


def _add_repair_db_parser(subparsers) -> None:
    """Adds the repair-db command."""
    parser = subparsers.add_parser(
        "repair-db",
        help="Retroactively repair fabricated Pixiv sources, false sparse ratings, drifted counts, and SQLite state",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--spath",
        help="Path to Shimmie2 root (required for pixiv-sources, sparse-ratings, and counts)",
    )
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for source_histories audit entries (Defaults to config user)",
    )
    parser.add_argument(
        "--steps",
        default="",
        help='Comma-separated steps to run (Default: all = "pixiv-sources,sparse-ratings,counts,lint-tags,prune-caches,staging-state,posts-cache")',
    )
    parser.add_argument(
        "--lint-trust-earliest",
        action="store_true",
        help="One-time opt-in for lint-tags: resolve censor conflicts using the earliest unambiguous tag_histories entry",
    )
    parser.add_argument(
        "--smax",
        type=int,
        default=50,
        help="Max safe rating threshold for sparse-ratings repair (Default: 50)",
    )
    parser.add_argument(
        "--no-vacuum",
        action="store_true",
        help="Skip SQLite VACUUM on posts_cache.db after deleting empty stubs",
    )
    parser.add_argument(
        "--log",
        help="Output log path (Defaults to repair_db.log or repair_db_dry_run.log)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Audit and write repair log without modifying PostgreSQL or SQLite databases",
    )


def _add_sync_pools_parser(subparsers) -> None:
    """Adds the sync-pools command."""
    parser = subparsers.add_parser(
        "sync-pools",
        help="Create/update chronological per-artist Shimmie2 Pools from timeline_index.db",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--user", default=None, help="Shimmie2 pool owner username (Defaults to config user)"
    )
    parser.add_argument("--artist", help="Only sync the pool for a single artist")
    parser.add_argument(
        "--tag",
        "--bucket",
        dest="tag",
        default="paid_reward",
        help='Timeline tag/bucket to sync into pools (e.g., paid_reward, twitter, pixiv, or "all") (Default: paid_reward)',
    )
    parser.add_argument(
        "--title-template",
        default=None,
        help='Pool title format string using {artist}, {tag}, {tag_title} (Defaults to "{artist} - Paid Rewards" for paid_reward, else "{artist} - {tag_title}")',
    )
    parser.add_argument(
        "--public", action="store_true", help="Mark newly created pools as publicly editable"
    )
    parser.add_argument(
        "--desc", action="store_true", help="Order newest-first instead of oldest-first"
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Strictly mirror pool contents to the current query/timeline instead of keeping older valid artist posts",
    )
    parser.add_argument(
        "--prune-empty",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Delete 0-post pools and report existing pools whose artist prefix no longer matches an active artist:* tag",
    )
    parser.add_argument(
        "--from-db",
        action="store_true",
        help="Build/update per-artist pools directly from PostgreSQL using --tag (no timeline_index.db required)",
    )
    parser.add_argument(
        "--min-posts",
        type=int,
        default=1,
        help="Minimum post count per artist required for --from-db pools (Default: 1)",
    )
    parser.add_argument(
        "--from-sources",
        action="store_true",
        help="Build/update multi-page post pools directly from PostgreSQL images.source",
    )
    parser.add_argument(
        "--platform",
        default="pixiv",
        help='Platform filter for --from-sources (e.g., "pixiv", "twitter", "fanbox,fantia", or "all") (Default: pixiv)',
    )
    parser.add_argument(
        "--min-pages",
        type=int,
        default=2,
        help="Minimum page count required for --from-sources multi-page pools (Default: 2)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview pools and counts without writing to Postgres",
    )


def _add_tag_dump_parser(subparsers) -> None:
    """Adds the tag-dump command."""
    parser = subparsers.add_parser(
        "tag-dump",
        help="Dump low-frequency DB tags to a CSV or tagmap.db",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to your Shimmie2 web root")
    parser.add_argument(
        "--min",
        type=int,
        default=5000,
        help="Dump tags used this many times or fewer (Default: 5000)",
    )
    parser.add_argument(
        "--dv",
        type=float,
        default=0.20,
        help="Ratio of --min at or below which tags are auto-assigned _DROP_ (Default: 0.20)",
    )
    parser.add_argument(
        "--exclude-prefix",
        default="",
        help="Comma-separated prefixes to exclude from the start of a tag (e.g., 'artist:, character:, series:')",
    )
    parser.add_argument(
        "--exclude",
        default="",
        help="Comma-separated substrings to exclude if matched anywhere in a tag",
    )
    parser.add_argument(
        "-o",
        "--out",
        default="tag_dump.csv",
        help="Output .csv or .db path (Default: tag_dump.csv)",
    )


def _add_triage_parser(subparsers) -> None:
    """Adds the unified triage command with configurable profiles."""
    parser = subparsers.add_parser(
        "triage",
        help="Classify media with configurable profiles (strict 3-way or loose multi-bucket) and diagnostic sidecars",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--path", required=True, help="Path to target media directory (e.g., /path/to/twitter)"
    )
    parser.add_argument(
        "--profile",
        default="strict",
        help='Triage rule profile: built-in "strict" or "loose", or a custom [triage.profiles.<name>] in shimmie_tools.toml (Default: strict)',
    )
    parser.add_argument(
        "--fluffy",
        action="store_true",
        help="Shorthand alias for --profile loose",
    )
    parser.add_argument(
        "--fluff-dir", help="Override output fluff directory (Defaults to <path>-fluff)"
    )
    parser.add_argument(
        "--comic-dir", help="Override output comic directory (Defaults to <path>-comic)"
    )
    parser.add_argument(
        "--truefluff-dir",
        help="Override deterministic hard-fluff root for two-tier profiles (Defaults to <path>-truefluff)",
    )
    parser.add_argument(
        "--bucket-rejects",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override profile setting to route rejects into <dir>/<bucket>/<subpath> folders",
    )
    parser.add_argument(
        "--spath", help="Path to Shimmie root (optional, for Postgres MD5 whitelist checking)"
    )
    parser.add_argument(
        "--dir-as-artist",
        action="store_true",
        help="Prepend parent directory name as an artist:<name> tag in generated sidecars",
    )
    parser.add_argument(
        "--reso-fluff",
        default="",
        help='Comma-separated WxH resolutions to flag as fluff in Stage 2 (e.g., "640x360,900x506,640x826")',
    )
    parser.add_argument(
        "--reso-protect",
        default="",
        help='Comma-separated exact WxH resolutions (no variance) protected from Stage 2 resolution/geometry fluff rules (e.g., "800x600,640x480")',
    )
    parser.add_argument(
        "--thumb-fluff",
        nargs="?",
        const="800",
        default="",
        metavar="PX",
        help='Flag images whose longest side matches these px caps (Default when bare: 800; e.g., "600,800")',
    )
    parser.add_argument(
        "--min-long-side",
        type=int,
        default=0,
        help="Minimum longest side in pixels for images; flags smaller previews as fluff (Default: 0 = off)",
    )
    parser.add_argument(
        "--model",
        choices=["vit", "vit-large", "swinv2", "convnext", "eva02"],
        default="eva02",
        help="SmilingWolf model to use for tag generation (Default: eva02)",
    )
    parser.add_argument(
        "--batch", type=int, default=16, help="Batch size for GPU inference (Default: 16)"
    )
    parser.add_argument(
        "--min-size", type=int, default=250, help="Minimum shortest side in pixels (Default: 250)"
    )
    parser.add_argument(
        "--max-ratio",
        type=float,
        default=6.0,
        help="Maximum aspect ratio before flagging (Default: 6.0)",
    )
    parser.add_argument(
        "--gen-threshold",
        type=float,
        default=0.35,
        help="General tag confidence threshold (Default: 0.35)",
    )
    parser.add_argument(
        "--char-threshold",
        type=float,
        default=0.75,
        help="Character tag confidence threshold (Default: 0.75)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for Stage 1 & 2 pre-filtering",
    )
    parser.add_argument(
        "--no-stage3a-shortcircuit",
        action="store_true",
        help="Run EVA02 on every Stage 3 image instead of short-circuiting high-confidence SigLIP hits",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write triage_dry_run.log and summary without moving files or writing sidecars",
    )
    reset_group = parser.add_mutually_exclusive_group()
    reset_group.add_argument(
        "--reset",
        action="store_true",
        help="Restore files from -truefluff/-fluff/-comic while retaining triage (# Verdict:) sidecars, then exit",
    )
    reset_group.add_argument(
        "--retriage",
        action="store_true",
        help="Restore files and re-run triage rules using cached sidecar scores (GPU only for uncached files)",
    )
    reset_group.add_argument(
        "--full-reset",
        action="store_true",
        help="Restore files from -truefluff/-fluff/-comic and delete all triage (# Verdict:) sidecars, then exit",
    )
    reset_group.add_argument(
        "--full-retriage",
        action="store_true",
        help="Restore files, delete all triage (# Verdict:) sidecars, and re-run full GPU inference",
    )
    parser.add_argument(
        "--protect-thumbs",
        action="store_true",
        help="Protect thumbnail_only previews (from staging_state.db) instead of auto-fluffing them in Stage 2",
    )
    parser.add_argument(
        "--mine-reso-fluff",
        action="store_true",
        help="Read-only scan: find perceptually identical downscaled copies per artist and print size stats",
    )
    parser.add_argument(
        "--dedup-downscales",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Route verified downscaled duplicates (same artist, matching ratio & dHash, >=1.25x larger copy exists) to fluff/truefluff",
    )
    parser.add_argument(
        "--ignore-existing",
        action="store_true",
        help="Bypass Stage 1 MD5 checks (Postgres & posts_cache.db) and force Stage 2/3 triage + sidecars on all files",
    )
    _add_xattr_args(parser)


def _add_triage_db_parser(subparsers) -> None:
    """Adds the triage-db command."""
    parser = subparsers.add_parser(
        "triage-db",
        help="Non-destructively triage existing Shimmie2 posts via thumbnails and apply triage:* tags",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument("--thumbs", help="Path to thumbnails (Defaults to spath/data/thumbs)")
    parser.add_argument(
        "--target-tag",
        help="Only triage posts containing this tag (e.g., paid_reward)",
    )
    parser.add_argument(
        "--exclude-tag",
        default="",
        help='Comma-separated tags to skip (e.g., "booru:danbooru,booru:gelbooru")',
    )
    parser.add_argument(
        "--tag-prefix",
        default="triage",
        help="Tag namespace prefix to apply in Postgres (Default: triage -> triage:fluff, triage:comic)",
    )
    parser.add_argument(
        "--granular-tags",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Also attach stage-specific tags (e.g., triage:fluff_siglip, triage:fluff_crop)",
    )
    parser.add_argument(
        "--include-videos",
        action="store_true",
        help="Also triage video/GIF posts via their static thumbnails (skipped by default)",
    )
    parser.add_argument(
        "--reso-fluff",
        default="",
        help='Comma-separated WxH resolutions to flag as fluff (e.g., "1024x536,1200x630")',
    )
    parser.add_argument(
        "--reso-protect",
        default="",
        help="Comma-separated exact WxH resolutions protected from Stage 2 geometry/resolution fluff",
    )
    parser.add_argument(
        "--thumb-fluff",
        nargs="?",
        const="800",
        default="",
        metavar="PX",
        help="Flag images whose longest side matches these px caps (Default when bare: 800)",
    )
    parser.add_argument(
        "--min-long-side",
        type=int,
        default=0,
        help="Minimum longest side in pixels; flags smaller posts as fluff (Default: 0 = off)",
    )
    parser.add_argument(
        "--min-size", type=int, default=250, help="Minimum shortest side in pixels (Default: 250)"
    )
    parser.add_argument(
        "--max-ratio",
        type=float,
        default=0.0,
        help="Maximum aspect ratio before flagging (Default: 0.0 = disabled)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Use full staging triage rules (sketch, crop, soft fluff, Stage 3A short-circuit) instead of conservative DB-safe rules",
    )
    parser.add_argument(
        "--model",
        choices=["vit", "vit-large", "swinv2", "convnext", "eva02"],
        default="eva02",
        help="SmilingWolf model to use (Default: eva02)",
    )
    parser.add_argument(
        "--batch", type=int, default=20, help="Batch size for GPU inference (Default: 20)"
    )
    parser.add_argument(
        "--gen-threshold",
        type=float,
        default=0.35,
        help="General tag confidence threshold (Default: 0.35)",
    )
    parser.add_argument(
        "--char-threshold",
        type=float,
        default=0.75,
        help="Character tag confidence threshold (Default: 0.75)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for parallel thumbnail decoding",
    )
    parser.add_argument(
        "--start-id",
        type=int,
        default=1,
        help="Minimum Shimmie2 image ID to start scanning from (Default: 1)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Stop after evaluating N untriaged posts (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--log",
        help="Output report log path (Defaults to triage_db.log or triage_db_dry_run.log)",
    )
    parser.add_argument(
        "--retriage",
        action="store_true",
        help="Re-evaluate posts already recorded in database/triage_db_state.db",
    )
    parser.add_argument(
        "--unflag-tag",
        default="",
        help="Comma-separated tags to protect: strips <tag-prefix>:fluff* from matching posts and exits",
    )
    parser.add_argument(
        "--clear-tags",
        action="store_true",
        help="Remove all <tag-prefix>:* tags from Postgres and reset triaged_posts (preserves GPU cache), then exit",
    )
    parser.add_argument(
        "--clear-cache",
        action="store_true",
        help="Wipe cached GPU inference scores in triage_db_state.db (can be combined with --clear-tags)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log verdicts without writing tags to Postgres or triaged_posts (still caches GPU triage_scores for fast live/retriage runs)",
    )


def _add_dedup_db_parser(subparsers) -> None:
    """Adds the dedup-db command."""
    parser = subparsers.add_parser(
        "dedup-db",
        help="CPU-only board-wide perceptual downscale detector (tags triage:downscale)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument("--thumbs", help="Path to thumbnails (Defaults to spath/data/thumbs)")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for --merge-to-master history entries (Defaults to config user)",
    )
    parser.add_argument("--artist", help="Only match downscales within a single artist slug")
    parser.add_argument(
        "--global-scan",
        action="store_true",
        help="Match downscales globally across all indexed images (including artist:tagme)",
    )
    parser.add_argument("--target-tag", help="Only index images carrying this tag")
    parser.add_argument(
        "--exclude-tag",
        default="",
        help="Comma-separated tags to skip while indexing dHashes",
    )
    parser.add_argument(
        "--tag-prefix",
        default="triage",
        help="Tag namespace prefix in Postgres (Default: triage -> triage:downscale)",
    )
    parser.add_argument(
        "--max-hamming",
        type=int,
        default=1,
        help="Maximum 64-bit dHash Hamming distance for a match (Default: 1)",
    )
    parser.add_argument(
        "--min-area-ratio",
        type=float,
        default=1.25,
        help="Minimum pixel area ratio (large / small) to flag as downscale (Default: 1.25)",
    )
    parser.add_argument(
        "--include-same-res",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Also match exact same-resolution re-encodes (keeps PNG > lossless WebP > larger filesize)",
    )
    parser.add_argument(
        "--max-mae",
        type=float,
        default=1.5,
        help="Max global 0-255 RGB MAE for thumbnail verification (Default: 1.5)",
    )
    parser.add_argument(
        "--max-block-diff",
        type=float,
        default=2.0,
        help="Max worst 8x8 local RGB block MAE to reject censor bars/alts (Default: 2.0)",
    )
    parser.add_argument(
        "--same-res-max-block-diff",
        type=float,
        default=None,
        help="Optional stricter worst 8x8 block MAE specifically for [SAME_RES] pairs (Defaults to --max-block-diff)",
    )
    parser.add_argument(
        "--no-verify-rgb",
        action="store_true",
        help="Disable RGB pixel verification and trust raw dHash matches only",
    )
    parser.add_argument(
        "--max-ratio-diff",
        type=float,
        default=0.025,
        help="Maximum relative aspect-ratio difference allowed (Default: 0.025)",
    )
    parser.add_argument(
        "--merge-to-master",
        action="store_true",
        help="Copy unique tags, higher-priority source, rating, and pool entries from downscales to masters",
    )
    parser.add_argument(
        "--purge",
        action="store_true",
        help="After tagging/merging in live mode, chain into purge for <tag-prefix>:downscale (whitelist disabled, prompts YES)",
    )
    parser.add_argument(
        "--include-videos",
        action="store_true",
        help="Include video/GIF thumbnails when indexing dHashes (skipped by default)",
    )
    index_group = parser.add_mutually_exclusive_group()
    index_group.add_argument(
        "--index-only",
        action="store_true",
        help="Only populate database/dhash_index.db and exit without matching",
    )
    index_group.add_argument(
        "--skip-index",
        action="store_true",
        help="Skip Pass 1 hashing and run Pass 2 matching directly on existing dhash_index.db",
    )
    parser.add_argument(
        "--start-id", type=int, default=1, help="Minimum image ID to index from (Default: 1)"
    )
    parser.add_argument(
        "--limit", type=int, default=0, help="Stop indexing after N images (Default: 0 = unlimited)"
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for parallel thumbnail dHashing",
    )
    parser.add_argument("--log", help="Output log path (Defaults to dedup_db.log)")
    parser.add_argument(
        "--clear-tags",
        action="store_true",
        help="Remove <tag-prefix>:downscale from Postgres and reset downscale_pairs, then exit",
    )
    parser.add_argument(
        "--clear-cache",
        action="store_true",
        help="Wipe database/dhash_index.db (can be combined with --clear-tags)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write dedup_db_dry_run.log without tagging Postgres or merging metadata",
    )


def _add_mine_artists_parser(subparsers) -> None:
    """Adds the mine-artists command."""
    parser = subparsers.add_parser(
        "mine-artists",
        help="Mine canonical artist aliases into database/artists.db from Postgres and/or Danbooru dumps",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", help="Path to Shimmie2 root (for Postgres mining)")
    parser.add_argument(
        "--danbooru-artists",
        help="Path to Danbooru /artists.json or .jsonl dump to ingest unambiguous other_names",
    )
    parser.add_argument(
        "--all-danbooru",
        action="store_true",
        help="Import all unambiguous Danbooru aliases instead of only aliases present in Postgres",
    )
    parser.add_argument(
        "--min-posts",
        type=int,
        default=3,
        help="Minimum creator-URL posts required to accept an alias (Default: 3)",
    )
    parser.add_argument(
        "--min-overlap",
        type=int,
        default=3,
        help="Minimum dual-artist merged posts required for co-occurrence mining (Default: 3)",
    )
    parser.add_argument(
        "--skip-urls", action="store_true", help="Skip creator source-URL pivot mining"
    )
    parser.add_argument(
        "--skip-cooccurrence",
        action="store_true",
        help="Skip merged multi-artist co-occurrence mining",
    )
    parser.add_argument(
        "--skip-wiki", action="store_true", help="Skip local PostgreSQL wiki_pages parsing"
    )
    parser.add_argument(
        "--skip-punct",
        action="store_true",
        help="Skip underscore/hyphen artist punctuation-variant mining",
    )
    parser.add_argument(
        "--danbooru-api",
        action="store_true",
        help="Sync all active Danbooru artist tag aliases (/tag_aliases.json) via JSON API (cached in danbooru_wiki_cache.db)",
    )
    parser.add_argument(
        "--api-lookup-unresolved",
        action="store_true",
        help="Query Danbooru /artists.json (name & URL finder) for remaining unresolved Shimmie2 artists",
    )
    parser.add_argument(
        "--api-min-posts",
        type=int,
        default=5,
        help="Minimum Shimmie2 posts for --api-lookup-unresolved queries (Default: 5)",
    )
    parser.add_argument(
        "--api-limit",
        type=int,
        default=0,
        help="Maximum HTTP requests for --api-lookup-unresolved (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--api-delay",
        type=float,
        default=0.35,
        help="Seconds to pause between Danbooru API requests (Default: 0.35)",
    )
    parser.add_argument(
        "--refresh-api-aliases",
        action="store_true",
        help="Force a fresh re-sync of /tag_aliases.json into danbooru_wiki_cache.db",
    )
    parser.add_argument(
        "--danbooru-user", default=None, help="Optional Danbooru username (or DANBOORU_USER env)"
    )
    parser.add_argument(
        "--danbooru-key", default=None, help="Optional Danbooru API key (or DANBOORU_API_KEY env)"
    )
    parser.add_argument(
        "--junk-artists",
        default=None,
        help="Optional newline-delimited file of bot/staff/repost artist slugs to ignore across all passes",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow updating existing rows in database/artists.db",
    )
    parser.add_argument(
        "-o", "--out", help="Output review CSV path (Defaults to mined_artists.csv)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write mined_artists_dry_run.csv without modifying database/artists.db",
    )


def _add_update_tags_parser(subparsers) -> None:
    """Adds the update-tags command."""
    parser = subparsers.add_parser(
        "update-tags",
        help="Refresh Shimmie2 tags from posts_cache.db and/or audit/enrich using triage-db EVA02 cache",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for history entries (Defaults to config user)",
    )
    parser.add_argument(
        "--from-cache",
        action="store_true",
        help="Refresh tags, sources, and ratings from database/posts_cache.db (Default if neither mode set)",
    )
    parser.add_argument(
        "--from-triage-cache",
        action="store_true",
        help="Run CPU-only audit/enrichment using cached EVA02 scores in database/triage_db_state.db",
    )
    parser.add_argument(
        "--only-tagme",
        action="store_true",
        help="In --from-cache mode, only scan posts with tagme/artist:tagme/character:tagme/series:tagme",
    )
    parser.add_argument(
        "--overwrite-ratings",
        action="store_true",
        help="In --from-cache mode, also update existing non-'?' ratings from posts_cache.db",
    )
    parser.add_argument(
        "--flag-mistagged",
        action="store_true",
        help="In --from-triage-cache mode, tag clear EVA02 contradictions with triage:mistagged",
    )
    parser.add_argument(
        "--fill-characters",
        action="store_true",
        help="In --from-triage-cache mode, promote high-confidence EVA02 characters onto character:tagme posts",
    )
    parser.add_argument(
        "--fill-tagai",
        action="store_true",
        help="In --from-triage-cache mode, apply missing tagai:* shadow tags from cached EVA02 scores",
    )
    parser.add_argument(
        "--model",
        choices=["vit", "vit-large", "swinv2", "convnext", "eva02"],
        default="eva02",
        help="Cached triage-db model name to read (Default: eva02)",
    )
    parser.add_argument(
        "--gen-threshold",
        type=float,
        default=0.35,
        help="General tag threshold for --fill-tagai (Default: 0.35)",
    )
    parser.add_argument(
        "--char-threshold",
        type=float,
        default=0.85,
        help="Character threshold for --fill-characters / --fill-tagai (Default: 0.85)",
    )
    parser.add_argument(
        "--tag-prefix",
        default="triage",
        help="Tag prefix for --flag-mistagged (Default: triage -> triage:mistagged)",
    )
    parser.add_argument(
        "--use-map",
        dest="use_map_csv",
        help="Override tagmap path (Defaults to database/tagmap.db)",
    )
    parser.add_argument("--target-tag", help="Only process posts containing this tag")
    parser.add_argument("--exclude-tag", default="", help="Comma-separated tags to skip")
    parser.add_argument("--smax", type=int, default=50, help="Max safe rating (Default: 50)")
    parser.add_argument(
        "--qmax", type=int, default=250, help="Max questionable rating (Default: 250)"
    )
    parser.add_argument(
        "--start-id", type=int, default=1, help="Minimum image ID for --from-cache (Default: 1)"
    )
    parser.add_argument(
        "--limit", type=int, default=0, help="Stop after N posts (Default: 0 = unlimited)"
    )
    parser.add_argument("--log", help="Output log path (Defaults to update_tags.log)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write update_tags_dry_run.log without modifying Postgres",
    )


def _add_update_ratings_parser(subparsers) -> None:
    """Adds the update-ratings command."""
    parser = subparsers.add_parser(
        "update-ratings",
        help="Update image ratings in Shimmie",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie root")
    parser.add_argument(
        "-q", "--qmax", type=int, default=250, help="Max questionable rating (Default: 250)"
    )
    parser.add_argument("-s", "--smax", type=int, default=50, help="Max safe rating (Default: 50)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview how many post ratings would change without modifying PostgreSQL",
    )


def _add_add_rule_parser(subparsers) -> None:
    """Adds the add-rule command."""
    parser = subparsers.add_parser(
        "add-rule",
        help="Add a single artist alias (artists.db) or tag mapping (tagmap.db) and optionally apply it live",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "source_tag", help="Alias or old tag to rewrite (e.g., kanabun305 or old_tag)"
    )
    parser.add_argument(
        "target_tag",
        help='Canonical target tag(s) or "_DROP_" (e.g., kanabun or "series:foo series:bar")',
    )
    parser.add_argument(
        "--artist",
        action="store_true",
        help="Write to database/artists.db instead of database/tagmap.db (auto-set if both args start with artist:)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Immediately run targeted curate-db on matching posts in PostgreSQL",
    )
    parser.add_argument("--spath", help="Path to Shimmie2 root (required with --apply)")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for history entries when --apply is set",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass safety checks (e.g. mapping a known general tag)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview changes without modifying SQLite or PostgreSQL",
    )


def _add_maintain_parser(subparsers) -> None:
    """Adds the unified maintain orchestrator command."""
    parser = subparsers.add_parser(
        "maintain",
        help="Run ordered live-DB maintenance steps (dicts, curate, dedup, repair, pools) inheriting per-tool TOML defaults",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--user",
        default=None,
        help="Shimmie2 username for history/pool entries (Defaults to config user)",
    )
    parser.add_argument(
        "--steps",
        default="dicts,curate",
        help='Comma-separated steps or groups: artists, characters, booru, curate, dedup, repair, pools, dicts, all (Default: "dicts,curate")',
    )
    parser.add_argument(
        "--skip",
        default="",
        help="Comma-separated steps or groups to exclude from --steps (e.g., --steps all --skip booru)",
    )
    parser.add_argument(
        "--api-lookup-unresolved",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For artists step: query Danbooru /artists.json for unresolved slugs (Default: inherit [mine-artists])",
    )
    parser.add_argument(
        "--junk-artists",
        default=None,
        help="For artists step: override junk-artists ignore file (Default: inherit [mine-artists])",
    )
    parser.add_argument(
        "--include-series-implications",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For characters step: sync series->series parent implications (Default: True)",
    )
    parser.add_argument(
        "--hydrate-posts",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For booru step: also run Stage B post hydration (--only-tagme) into posts_cache.db",
    )
    parser.add_argument(
        "--rewrites-only",
        action="store_true",
        help="For curate step: fast alias/drop-only pass (skips additive character->series / series->series implications)",
    )
    parser.add_argument(
        "--include-same-res",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For dedup step: include same-resolution re-encodes (Default: True)",
    )
    parser.add_argument(
        "--global-scan",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For dedup step: match globally across all artists & artist:tagme (Default: inherit [dedup-db])",
    )
    parser.add_argument(
        "--skip-index",
        action="store_true",
        help="For dedup step: skip Pass 1 thumbnail dHashing and use cached dhash_index.db",
    )
    parser.add_argument(
        "--merge-to-master",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For dedup step: merge tags/source/rating/pools from duplicates onto masters (Default: True)",
    )
    parser.add_argument(
        "--purge",
        action="store_true",
        help="For dedup step: chain into interactive YES-confirmed purge of triage:downscale in live mode",
    )
    parser.add_argument(
        "--repair-steps",
        default="counts,prune-caches",
        help='For repair step: comma-separated repair-db steps (Default: "counts,prune-caches")',
    )
    parser.add_argument(
        "--pool-tags",
        "--pool-tag",
        dest="pool_tags",
        default=None,
        help='For pools step: comma-separated timeline bucket(s) to sync (e.g., "paid_reward,twitter,pixiv"; Default: inherit [sync-pools])',
    )
    parser.add_argument(
        "--replace-pools",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For pools step: pass --replace to sync-pools",
    )
    parser.add_argument(
        "--from-sources",
        action="store_true",
        help="For pools step: run sync-pools --from-sources (multi-page Pixiv/platform pools) instead of timeline buckets",
    )
    parser.add_argument(
        "--prune-empty",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="For pools step: delete 0-post pools (Default: True)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=None,
        help="Optional thread count override for parallel steps like dedup (Default: inherit [defaults] / tool config)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Propagate --dry-run to every selected maintenance step",
    )


def _add_status_parser(subparsers) -> None:
    """Adds the status command."""
    parser = subparsers.add_parser(
        "status",
        help="Print a fast read-only health dashboard for PostgreSQL, SQLite caches, and staging batches",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--spath",
        help="Path to Shimmie2 root (optional; omit to inspect local SQLite databases only)",
    )


def _add_regen_thumbs_parser(subparsers) -> None:
    """Adds the regen-thumbs command."""
    parser = subparsers.add_parser(
        "regen-thumbs",
        help="Rebuild unreadable, 0-byte, or missing Shimmie2 thumbnails from data/images",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument("--thumbs", help="Path to thumbnails (Defaults to spath/data/thumbs)")
    parser.add_argument(
        "--target-tag",
        default="",
        help="Rebuild thumbnails for posts carrying this tag (Default: triage:unreadable_thumb unless --scan-missing)",
    )
    parser.add_argument(
        "--scan-missing",
        action="store_true",
        help="Scan all live PostgreSQL posts for missing or 0-byte thumbnails on disk",
    )
    parser.add_argument(
        "--verify-decode",
        action="store_true",
        help="With --scan-missing, also test-open existing thumbnails to detect corrupt files",
    )
    parser.add_argument(
        "--keep-tag",
        action="store_true",
        help="Keep triage:unreadable_thumb on repaired posts instead of clearing it",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=max(1, (os.cpu_count() or 1) // 2),
        help="Thread count for parallel thumbnail regeneration",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Maximum thumbnails to process (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report broken/missing thumbnails without rewriting files or clearing tags",
    )


def _add_verify_disk_parser(subparsers) -> None:
    """Adds the verify-disk command."""
    parser = subparsers.add_parser(
        "verify-disk",
        help="Reconcile data/images and data/thumbs against PostgreSQL (missing, 0-byte, and orphan files)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--images", help="Override images directory (Defaults to spath/data/images)"
    )
    parser.add_argument(
        "--thumbs", help="Override thumbs directory (Defaults to spath/data/thumbs)"
    )
    parser.add_argument(
        "--skip-thumbs",
        action="store_true",
        help="Only verify data/images and skip data/thumbs",
    )
    parser.add_argument(
        "--delete-orphans",
        action="store_true",
        help="Prompt and permanently unlink verified 32-hex orphan files absent from PostgreSQL",
    )
    parser.add_argument(
        "--log",
        default=None,
        help="Output report path (Defaults to logs/verify_disk.log)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write report without deleting anything (overrides --delete-orphans)",
    )


def _parse_simple_toml(text: str) -> dict[str, dict[str, object]]:
    """Minimal Python 3.10 fallback parser for flat [section] key = value TOML config files."""
    data: dict[str, dict[str, object]] = {}
    section = "defaults"
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("[") and line.endswith("]"):
            section = line[1:-1].strip().strip("\"'")
            data.setdefault(section, {})
            continue
        if "=" not in line:
            continue
        key, val_raw = line.split("=", 1)
        key = key.strip().strip("\"'")
        val_raw = val_raw.strip()
        if not val_raw:
            continue
        if val_raw[0] in {"'", '"'}:
            quote = val_raw[0]
            end_q = val_raw.find(quote, 1)
            val: object = val_raw[1:end_q] if end_q != -1 else val_raw.strip(quote)
        else:
            val_clean = val_raw.split("#", 1)[0].strip()
            low = val_clean.lower()
            if low == "true":
                val = True
            elif low == "false":
                val = False
            else:
                try:
                    val = float(val_clean) if "." in val_clean else int(val_clean)
                except ValueError:
                    val = val_clean
        data.setdefault(section, {})[key] = val
    return data


def _resolve_config_path(argv: list[str]) -> tuple[Path | None, bool]:
    """Locates shimmie_tools.toml via --config, SHIMMIE_CONFIG, or repo root; returns (path, is_explicit)."""
    for idx, tok in enumerate(argv):
        if tok == "--config" and idx + 1 < len(argv):
            return Path(argv[idx + 1]).expanduser(), True
        if tok.startswith("--config="):
            return Path(tok.split("=", 1)[1]).expanduser(), True
    if env_cfg := os.environ.get("SHIMMIE_CONFIG", "").strip():
        return Path(env_cfg).expanduser(), True
    default_cfg = Path(__file__).resolve().parent / "shimmie_tools.toml"
    return (default_cfg if default_cfg.is_file() else None), False


def _load_toml_config(
    cfg_path: Path | None, *, explicit: bool = False
) -> dict[str, dict[str, object]]:
    """Loads shimmie_tools.toml using stdlib tomllib (3.11+) or the 3.10 fallback parser."""
    if cfg_path is None:
        return {}
    if not cfg_path.is_file():
        if explicit:
            print(f"[ERROR] Specified config file not found: {cfg_path}", file=sys.stderr)
            sys.exit(2)
        return {}
    raw_text = cfg_path.read_text(encoding="utf-8")
    try:
        import tomllib  # type: ignore[import-not-found]

        loaded = tomllib.loads(raw_text)
        return {str(k): v for k, v in loaded.items() if isinstance(v, dict)}
    except ImportError:
        return _parse_simple_toml(raw_text)


def _resolve_active_triage_profile_name(argv: list[str], default_profile: str = "strict") -> str:
    """Peeks --fluffy / --profile from argv to apply matching [triage.profiles.<name>] CLI defaults."""
    active = default_profile
    for idx, tok in enumerate(argv):
        if tok == "--fluffy":
            return "loose"
        if tok == "--profile" and idx + 1 < len(argv):
            active = argv[idx + 1]
        elif tok.startswith("--profile="):
            active = tok.split("=", 1)[1]
    return active.strip().lower() or "strict"


def _flatten_profile_cli_overrides(
    profile_name: str, profiles_table: dict[str, object]
) -> dict[str, object]:
    """Walks a TOML profile's extends chain and returns scalar CLI flag overrides."""
    normalized = {
        str(k).strip().lower(): v for k, v in profiles_table.items() if isinstance(v, dict)
    }
    chain: list[dict[str, object]] = []
    seen: set[str] = set()
    curr = profile_name.strip().lower()
    while curr and curr in normalized and curr not in seen:
        seen.add(curr)
        layer = normalized[curr]
        chain.append(layer)
        curr = str(layer.get("extends") or "").strip().lower()

    overrides: dict[str, object] = {}
    for layer in reversed(chain):
        for k, v in layer.items():
            norm_k = str(k).strip().replace("-", "_")
            if norm_k not in {"extends", "profiles"} and not isinstance(v, dict):
                overrides[norm_k] = v
    return overrides


def _apply_toml_defaults(
    subparsers,
    config_data: dict[str, dict[str, object]],
    argv: list[str] | None = None,
) -> None:
    """Applies [defaults], [<command>], and [triage.profiles.<name>] settings to argparse subparsers."""
    if not config_data:
        return
    global_defaults = config_data.get("defaults", {})
    for cmd_name, subparser in subparsers.choices.items():
        merged: dict[str, object] = {}
        for section in (
            global_defaults,
            config_data.get(cmd_name, {}),
            config_data.get(cmd_name.replace("-", "_"), {}),
        ):
            for k, v in section.items():
                norm_k = k.strip().replace("-", "_")
                if norm_k != "profiles":
                    merged[norm_k] = v

        if cmd_name == "triage":
            triage_sec = config_data.get("triage", {})
            raw_profiles = triage_sec.get("profiles")
            if isinstance(raw_profiles, dict):
                subparser.set_defaults(toml_profiles=raw_profiles)
                active_profile = _resolve_active_triage_profile_name(
                    argv or [], str(merged.get("profile") or "strict")
                )
                merged.update(_flatten_profile_cli_overrides(active_profile, raw_profiles))

        if not merged:
            continue
        for action in subparser._actions:
            if action.dest == "help" or action.dest not in merged:
                continue
            val = merged[action.dest]
            action.default = val
            if action.required and val not in (None, ""):
                action.required = False


def _add_mine_characters_parser(subparsers) -> None:
    """Adds the mine-characters command."""
    parser = subparsers.add_parser(
        "mine-characters",
        help="Sync Danbooru character/series aliases and character->series implications into characters.db & tagmap.db",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--spath",
        help="Path to Shimmie2 root (filters tagmap.db aliases to active DB tags unless --all-danbooru)",
    )
    parser.add_argument(
        "--all-danbooru",
        action="store_true",
        help="Import all active Danbooru character/series aliases into tagmap.db instead of only DB matches",
    )
    parser.add_argument(
        "--skip-aliases",
        action="store_true",
        help="Skip syncing character & series aliases into tagmap.db",
    )
    parser.add_argument(
        "--skip-implications",
        action="store_true",
        help="Skip syncing character->series implications into characters.db",
    )
    parser.add_argument(
        "--include-series-implications",
        action="store_true",
        help="Also import series->series parent implications into tagmap.db (e.g., series:child -> series:child series:parent)",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Force a fresh re-sync from Danbooru API into database/danbooru_wiki_cache.db",
    )
    parser.add_argument(
        "--api-delay",
        type=float,
        default=0.35,
        help="Seconds to pause between Danbooru API requests (Default: 0.35)",
    )
    parser.add_argument(
        "--danbooru-user", default=None, help="Optional Danbooru username (or DANBOORU_USER env)"
    )
    parser.add_argument(
        "--danbooru-key", default=None, help="Optional Danbooru API key (or DANBOORU_API_KEY env)"
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow updating existing rows in characters.db (unions series) and tagmap.db",
    )
    parser.add_argument(
        "-o", "--out", help="Output review CSV path (Defaults to mined_characters.csv)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write mined_characters_dry_run.csv without modifying characters.db or tagmap.db",
    )


def _add_sync_booru_parser(subparsers) -> None:
    """Adds the sync-booru command."""
    parser = subparsers.add_parser(
        "sync-booru",
        help="Validate unknown unprefixed tags (Stage A) and hydrate booru posts into posts_cache.db (Stage B)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument(
        "--validate-tags",
        action="store_true",
        help="Stage A: batch-validate unknown unprefixed DB tags against booru tag APIs (Default if no stage set)",
    )
    parser.add_argument(
        "--hydrate-posts",
        action="store_true",
        help="Stage B: fetch typed booru post metadata into posts_cache.db and harvest new artists/characters/series",
    )
    parser.add_argument(
        "--sources",
        default="danbooru,gelbooru,yandere,konachan",
        help='Comma-separated booru priority order (Default: "danbooru,gelbooru,yandere,konachan")',
    )
    parser.add_argument(
        "--include-sankaku",
        action="store_true",
        help="Opt-in to querying Sankaku capi-v2 after Danbooru/Gelbooru (slower rate limit)",
    )
    parser.add_argument(
        "--all-unprefixed",
        action="store_true",
        help="In Stage A, validate all unknown unprefixed DB tags (not just tags on booru-sourced posts)",
    )
    parser.add_argument(
        "--min-posts",
        type=int,
        default=1,
        help="Minimum DB post count for Stage A candidate tags (Default: 1)",
    )
    parser.add_argument(
        "--tag-limit",
        type=int,
        default=0,
        help="Max unknown tags to query in Stage A (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--post-limit",
        type=int,
        default=500,
        help="Max booru posts to hydrate per run in Stage B (Default: 500; 0 = unlimited)",
    )
    parser.add_argument(
        "--min-id",
        type=int,
        default=0,
        help="In Stage B, only hydrate posts with Shimmie2 image ID >= N (Default: 0 = all)",
    )
    parser.add_argument(
        "--only-tagme",
        action="store_true",
        help="In Stage B, prioritize booru posts carrying artist:tagme, series:tagme, tagme, or non-original character:tagme",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=100,
        help="Stage B checkpoint commit size in posts (Default: 100)",
    )
    parser.add_argument(
        "--api-delay",
        type=float,
        default=0.4,
        help="Seconds to pause between HTTP requests (Default: 0.4)",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Ignore cached tag categories and previous hydration misses in danbooru_wiki_cache.db",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow updating existing character series and tagmap.db rows",
    )
    parser.add_argument(
        "--danbooru-user", default=None, help="Optional Danbooru username (or DANBOORU_USER env)"
    )
    parser.add_argument(
        "--danbooru-key", default=None, help="Optional Danbooru API key (or DANBOORU_API_KEY env)"
    )
    parser.add_argument(
        "--gelbooru-user-id",
        default=None,
        help="Gelbooru user_id for JSON API (or GELBOORU_USER_ID env)",
    )
    parser.add_argument(
        "--gelbooru-api-key",
        default=None,
        help="Gelbooru api_key for JSON API (or GELBOORU_API_KEY env)",
    )
    parser.add_argument(
        "--sankaku-token",
        default=None,
        help="Optional Sankaku bearer token (or SANKAKU_TOKEN env)",
    )
    parser.add_argument(
        "-o", "--out", help="Output review CSV path (Defaults to logs/sync_booru[_dry_run].csv)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write review CSV without modifying artists.db, characters.db, tagmap.db, or posts_cache.db",
    )


def _add_export_posts_parser(subparsers) -> None:
    """Adds the export-posts command."""
    parser = subparsers.add_parser(
        "export-posts",
        help="Export filtered posts from data/images with curated .txt sidecars (symlink, hardlink, or copy)",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument("--spath", required=True, help="Path to Shimmie2 root")
    parser.add_argument("--out", required=True, help="Destination export directory")
    parser.add_argument(
        "--tags",
        default="",
        help='Comma-separated required tags (AND logic, e.g., "solo,highres")',
    )
    parser.add_argument(
        "--any-tags",
        default="",
        help="Comma-separated optional tags (OR logic; post must match at least one)",
    )
    parser.add_argument(
        "--exclude-tags",
        default="",
        help='Comma-separated tags to exclude (e.g., "comic,monochrome,triage:fluff")',
    )
    parser.add_argument(
        "--artists",
        default="",
        help="Comma-separated artist slugs to include (auto-prefixed artist: and canonicalized via artists.db)",
    )
    parser.add_argument(
        "--artists-file",
        help="Text file listing artist slugs (one per line; # comments ignored)",
    )
    parser.add_argument(
        "--ratings",
        default="",
        help='Comma-separated allowed ratings (e.g., "s,q" or "s,q,e"; Default: all)',
    )
    parser.add_argument("--min-width", type=int, default=0, help="Minimum image width in pixels")
    parser.add_argument("--min-height", type=int, default=0, help="Minimum image height in pixels")
    parser.add_argument(
        "--min-long-side", type=int, default=0, help="Minimum longest side in pixels"
    )
    parser.add_argument(
        "--min-pixels", type=int, default=0, help="Minimum total pixel area (width * height)"
    )
    parser.add_argument(
        "--include-videos",
        action="store_true",
        help="Include video/GIF posts (excluded by default)",
    )
    parser.add_argument(
        "--max-per-artist",
        type=int,
        default=0,
        help="Cap exported posts per artist (Default: 0 = unlimited; keeps highest resolution unless --shuffle)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Global maximum posts to export (Default: 0 = unlimited)",
    )
    parser.add_argument(
        "--shuffle",
        action="store_true",
        help="Randomize post order before applying --max-per-artist / --limit",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed used with --shuffle (Default: 42)",
    )
    parser.add_argument(
        "--link-mode",
        choices=["symlink", "hardlink", "copy"],
        default="symlink",
        help="How to place exported media in --out (Default: symlink)",
    )
    parser.add_argument(
        "--layout",
        choices=["flat", "by-artist"],
        default="flat",
        help="Output folder structure: flat or <out>/<artist>/ (Default: flat)",
    )
    parser.add_argument(
        "--no-sidecars",
        action="store_true",
        help="Skip writing .txt sidecar files",
    )
    parser.add_argument(
        "--raw-tags",
        action="store_true",
        help="Keep booru:/source:/triage:/tagai:/site: and tagme tags in exported .txt sidecars",
    )
    parser.add_argument(
        "--strip-namespaces",
        action="store_true",
        help="Strip artist:/character:/series:/meta:/language: prefixes in exported .txt sidecars",
    )
    parser.add_argument(
        "--replace-underscores",
        action="store_true",
        help="Replace underscores with spaces in exported .txt sidecars",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print match counts, artist breakdown, and size estimate without writing files",
    )


def _generate_completion_script(shell: str, subparsers) -> str:
    """Generates a native bash or zsh tab-completion script for shimmie_tool.py."""
    commands = sorted(subparsers.choices.keys())
    cmd_str = " ".join(commands)

    case_branches: list[str] = []
    for cmd_name, subparser in subparsers.choices.items():
        flags: list[str] = []
        for action in subparser._actions:
            flags.extend(action.option_strings)
        flag_str = " ".join(sorted(set(flags)))
        case_branches.append(f'\t\t{cmd_name}) opts="{flag_str}" ;;')

    cases_block = "\n".join(case_branches)

    if shell == "zsh":
        return (
            "#compdef shimmie_tool.py ./shimmie_tool.py\n"
            "_shimmie_tool() {\n"
            '\tlocal cur="${words[CURRENT]}"\n'
            '\tlocal prev="${words[CURRENT-1]}"\n'
            "\tif (( CURRENT == 2 )); then\n"
            f"\t\tcompadd -- {cmd_str} --help --help-all --config --log-dir --completion\n"
            "\t\treturn\n"
            "\tfi\n"
            '\tif [[ "$prev" == "--model" ]]; then\n'
            "\t\tcompadd -- vit vit-large swinv2 convnext eva02\n"
            "\t\treturn\n"
            "\tfi\n"
            '\tlocal opts=""\n'
            '\tcase "${words[2]}" in\n'
            f"{cases_block}\n"
            "\tesac\n"
            '\tif [[ "$cur" == -* ]]; then\n'
            "\t\tcompadd -- ${(z)opts}\n"
            "\telse\n"
            "\t\t_files\n"
            "\tfi\n"
            "}\n"
            "compdef _shimmie_tool shimmie_tool.py ./shimmie_tool.py\n"
        )

    return (
        "_shimmie_tool_complete() {\n"
        "\tlocal cur prev cmd opts\n"
        '\tcur="${COMP_WORDS[COMP_CWORD]}"\n'
        '\tprev="${COMP_WORDS[COMP_CWORD-1]}"\n'
        '\tcmd="${COMP_WORDS[1]}"\n'
        "\tif [[ ${COMP_CWORD} -eq 1 ]]; then\n"
        f'\t\tCOMPREPLY=( $(compgen -W "{cmd_str} --help --help-all --config --log-dir --completion" -- "${{cur}}") )\n'
        "\t\treturn 0\n"
        "\tfi\n"
        '\tif [[ "${prev}" == "--model" ]]; then\n'
        '\t\tCOMPREPLY=( $(compgen -W "vit vit-large swinv2 convnext eva02" -- "${cur}") )\n'
        "\t\treturn 0\n"
        "\tfi\n"
        '\tcase "${cmd}" in\n'
        f"{cases_block}\n"
        "\tesac\n"
        '\tif [[ "${cur}" == -* ]]; then\n'
        '\t\tCOMPREPLY=( $(compgen -W "${opts}" -- "${cur}") )\n'
        "\telse\n"
        '\t\tCOMPREPLY=( $(compgen -f -- "${cur}") )\n'
        "\tfi\n"
        "}\n"
        "complete -o default -F _shimmie_tool_complete shimmie_tool.py ./shimmie_tool.py\n"
    )


def setup_parser():
    """Constructs the master argument parser."""
    parser = argparse.ArgumentParser(
        description="=== Shimmie2 Master Toolsuite ===\nA collection of tools to manage data.",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--help-all", action="store_true", help="Show full help for all commands and exit"
    )
    parser.add_argument(
        "--config",
        help="Path to TOML defaults file (Defaults to ./shimmie_tools.toml if present)",
    )
    parser.add_argument(
        "--log-dir",
        help="Default output directory for command logs and review CSVs (Defaults to ./logs)",
    )
    parser.add_argument(
        "--completion",
        choices=["bash", "zsh"],
        help="Print shell tab-completion script for bash or zsh and exit",
    )

    subparsers = parser.add_subparsers(dest="command", title="Available Commands", metavar="")

    parser_csv = _add_csv_parser(subparsers)
    _add_add_rule_parser(subparsers)
    _add_audit_ratings_parser(subparsers)
    _add_auto_tag_parser(subparsers)
    _add_cleanup_paid_parser(subparsers)
    _add_csv2sqlite_parser(subparsers)
    _add_curate_db_parser(subparsers)
    _add_fix_map_parser(subparsers)
    _add_generate_map_parser(subparsers)
    _add_import_csv_parser(subparsers)
    _add_prep_paid_parser(subparsers)
    _add_purge_parser(subparsers)
    _add_regen_thumbs_parser(subparsers)
    _add_repair_db_parser(subparsers)
    _add_status_parser(subparsers)
    _add_verify_disk_parser(subparsers)
    _add_sync_pools_parser(subparsers)
    _add_tag_dump_parser(subparsers)
    _add_triage_parser(subparsers)
    _add_dedup_db_parser(subparsers)
    _add_maintain_parser(subparsers)
    _add_mine_artists_parser(subparsers)
    _add_triage_db_parser(subparsers)
    _add_export_posts_parser(subparsers)
    _add_mine_characters_parser(subparsers)
    _add_sync_booru_parser(subparsers)
    _add_update_tags_parser(subparsers)
    _add_update_ratings_parser(subparsers)

    cfg_path, cfg_explicit = _resolve_config_path(sys.argv[1:])
    config_data = _load_toml_config(cfg_path, explicit=cfg_explicit)
    _apply_toml_defaults(subparsers, config_data, sys.argv[1:])
    if "maintain" in subparsers.choices:
        sub_defaults = {}
        for cmd_name, sp in subparsers.choices.items():
            if cmd_name == "maintain":
                continue
            d = dict(sp._defaults)
            for action in sp._actions:
                if action.dest != "help":
                    d[action.dest] = action.default
            sub_defaults[cmd_name] = d
        subparsers.choices["maintain"].set_defaults(_subcommand_defaults=sub_defaults)
    if "sync-pools" in subparsers.choices and "make-csv" in subparsers.choices:
        sp = subparsers.choices["sync-pools"]
        sp_defaults = dict(sp._defaults)
        for action in sp._actions:
            if action.dest != "help":
                sp_defaults[action.dest] = action.default
        subparsers.choices["make-csv"].set_defaults(_sync_pools_defaults=sp_defaults)
    if cfg_log_dir := config_data.get("defaults", {}).get("log_dir"):
        parser.set_defaults(log_dir=str(cfg_log_dir))

    try:
        import argcomplete  # type: ignore[import-untyped]

        argcomplete.autocomplete(parser)
    except ImportError:
        pass

    return parser, parser_csv, subparsers


def _dispatch(args, parser_csv) -> None:
    """Lazily imports and runs the selected tool command."""
    if custom_log_dir := getattr(args, "log_dir", None):
        from functions.common import set_log_dir

        set_log_dir(custom_log_dir)

    xattr_rw = bool(getattr(args, "xattr", False))
    xattr_ro = bool(getattr(args, "xattr_read", False))
    if xattr_rw or xattr_ro:
        from functions.common import set_xattr_mode

        is_dry_run = bool(getattr(args, "dry_run", False))
        set_xattr_mode(read=True, write=(xattr_rw and not xattr_ro and not is_dry_run))

    if args.command == "make-csv":
        from tools import csv_builder

        if args.path:
            args.image_path = args.image_path or args.path
            args.video_path = args.video_path or args.path
        if not args.image_path and not args.video_path:
            parser_csv.error(
                "You must provide at least one input path: --path, --images, or --videos"
            )
        if (args.skip_existing or args.direct_import) and not args.spath:
            parser_csv.error("--spath is required when --skip-existing or --direct-import is set.")

        args.pretags = (
            [t.strip().lower() for t in args.pretags.split(",") if t.strip()]
            if args.pretags
            else []
        )
        csv_builder.run(args)
        return

    if args.command == "import-csv":
        from tools import importer

        importer.run_import_csv(args)
    elif args.command == "audit-ratings":
        from tools import ai_auditor

        ai_auditor.run_auditor(args)
    elif args.command == "auto-tag":
        from tools import auto_tagger

        if getattr(args, "path", None):
            args.images = args.images or args.path
            args.videos = args.videos or args.path
        auto_tagger.run_auto_tagger(args)
    elif args.command == "csv2sqlite":
        from tools import csv2sqlite

        csv2sqlite.csv_to_sqlite(args)
    elif args.command == "curate-db":
        from tools import curate_db

        curate_db.curate_existing_tags(args)
    elif args.command == "fix-map":
        from tools import fix_map

        fix_map.fix_curation_map(args)
    elif args.command == "generate-db-map":
        from tools import generate_db_map

        generate_db_map.generate_db_curation_map(args)
    elif args.command == "purge":
        from tools import purge

        purge.purge_images(args)
    elif args.command == "repair-db":
        from tools import repair_db

        repair_db.run_repair_db(args)
    elif args.command == "tag-dump":
        from tools import tag_dump

        tag_dump.tag_dump(args)
    elif args.command == "triage":
        from tools import triage

        if getattr(args, "fluffy", False):
            args.profile = "loose"
        triage.run_triage(args)
    elif args.command == "dedup-db":
        from tools import dedup_db

        dedup_db.run_dedup_db(args)
    elif args.command == "maintain":
        from tools import maintain

        maintain.run_maintain(args)
    elif args.command == "mine-artists":
        from tools import mine_artists

        mine_artists.run_mine_artists(args)
    elif args.command == "triage-db":
        from tools import triage_db

        triage_db.run_triage_db(args)
    elif args.command == "update-tags":
        from tools import update_tags

        update_tags.run_update_tags(args)
    elif args.command == "update-ratings":
        from tools import update_ratings

        update_ratings.update_ratings(args)
    elif args.command == "prep-paid":
        from tools import prep_paid

        prep_paid.run_prep_paid(args)
    elif args.command == "sync-pools":
        from tools import sync_pools

        sync_pools.run_sync_pools(args)
    elif args.command == "cleanup-paid":
        from tools import cleanup_paid

        cleanup_paid.run_cleanup_paid(args)
    elif args.command == "add-rule":
        from tools import add_rule

        add_rule.run_add_rule(args)
    elif args.command == "status":
        from tools import status

        status.run_status(args)
    elif args.command == "regen-thumbs":
        from tools import regen_thumbs

        regen_thumbs.run_regen_thumbs(args)
    elif args.command == "verify-disk":
        from tools import verify_disk

        verify_disk.run_verify_disk(args)
    elif args.command == "mine-characters":
        from tools import mine_characters

        mine_characters.run_mine_characters(args)
    elif args.command == "sync-booru":
        from tools import sync_booru

        sync_booru.run_sync_booru(args)
    elif args.command == "export-posts":
        from tools import export_posts

        export_posts.run_export_posts(args)


def _ensure_venv() -> None:
    """Ensures the local ./venv exists, activates it to install requirements, and re-execs inside it."""
    root_dir = Path(__file__).resolve().parent
    venv_dir = root_dir / "venv"
    venv_python = venv_dir / "bin" / "python"

    if Path(sys.prefix).resolve() == venv_dir.resolve():
        return

    if not venv_python.is_file():
        print(
            "[INFO] Virtual environment not found. Creating venv and installing requirements via uv...",
            file=sys.stderr,
        )
        subprocess.run(
            [
                "bash",
                "-c",
                "uv venv venv && source venv/bin/activate && uv pip install -r requirements.txt",
            ],
            cwd=root_dir,
            check=True,
        )

    os.environ["VIRTUAL_ENV"] = str(venv_dir)
    os.environ["PATH"] = f"{venv_dir / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
    os.execv(str(venv_python), [str(venv_python), *sys.argv])


def main() -> None:
    """Main CLI router."""
    parser, parser_csv, subparsers = setup_parser()

    if "--help-all" in sys.argv:
        parser.print_help()
        divider = _c("=" * 80, DIM)
        print(f"\n{divider}")
        for name, subparser in subparsers.choices.items():
            header = _c(f"● Command: {name}", f"{BOLD}{BLUE}")
            sub_div = _c("─" * 40, DIM)
            print(f"\n{header}\n{sub_div}")
            subparser.print_help()
        sys.exit(0)

    args = parser.parse_args()

    if args.completion:
        print(_generate_completion_script(args.completion, subparsers))
        sys.exit(0)

    if not args.command:
        parser.print_help()
        sys.exit(1)

    _ensure_venv()
    _dispatch(args, parser_csv)


if __name__ == "__main__":
    main()
