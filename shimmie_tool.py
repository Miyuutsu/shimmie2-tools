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
        action="store_true",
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
        action="store_true",
        help="Skip existing Shimmie MD5s instead of merging tags",
    )
    parser.add_argument(
        "--direct-import",
        action="store_true",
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
    parser.add_argument("--thumbnail", action="store_true", help="Generate thumbnails")
    parser.add_argument("--update-cache", action="store_true", help="Update posts_cache.db")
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
        action="store_true",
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
        "--use-map",
        dest="use_map_csv",
        help="Override tagmap path (Defaults to database/tagmap.db)",
    )
    parser.add_argument("--target-tag", help="Only curate images containing this specific tag")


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
        help='Comma-separated steps to run (Default: all = "pixiv-sources,sparse-ratings,counts,staging-state,posts-cache")',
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
    """Adds the triage command."""
    parser = subparsers.add_parser(
        "triage",
        help="Classify media into keep, <path>-comic, and <path>-fluff with diagnostic sidecars",
        formatter_class=ColorHelpFormatter,
    )
    parser.add_argument(
        "--path", required=True, help="Path to target media directory (e.g., /path/to/twitter)"
    )
    parser.add_argument(
        "--fluff-dir", help="Override output fluff directory (Defaults to <path>-fluff)"
    )
    parser.add_argument(
        "--comic-dir", help="Override output comic directory (Defaults to <path>-comic)"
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
        "--dry-run",
        action="store_true",
        help="Write triage_dry_run.log without moving files or writing sidecars",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Restore files from -fluff/-comic while retaining triage (# Verdict:) sidecars, then exit",
    )
    parser.add_argument(
        "--retriage",
        action="store_true",
        help="Restore files and re-run triage rules using cached sidecar scores (GPU only for uncached files)",
    )
    parser.add_argument(
        "--full-reset",
        action="store_true",
        help="Restore files from -fluff/-comic and delete all triage (# Verdict:) sidecars, then exit",
    )
    parser.add_argument(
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
        action="store_true",
        help="Route verified downscaled duplicates (same artist, matching ratio & dHash, >=1.25x larger copy exists) to -fluff",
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
        action="store_true",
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
        help="Log verdicts without writing tags to Postgres or updating triage_db_state.db",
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
        "--include-videos",
        action="store_true",
        help="Include video/GIF thumbnails when indexing dHashes (skipped by default)",
    )
    parser.add_argument(
        "--index-only",
        action="store_true",
        help="Only populate database/dhash_index.db and exit without matching",
    )
    parser.add_argument(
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
            f"\t\tcompadd -- {cmd_str} --help --help-all --completion\n"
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
        f'\t\tCOMPREPLY=( $(compgen -W "{cmd_str} --help --help-all --completion" -- "${{cur}}") )\n'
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
        "--completion",
        choices=["bash", "zsh"],
        help="Print shell tab-completion script for bash or zsh and exit",
    )

    subparsers = parser.add_subparsers(dest="command", title="Available Commands", metavar="")

    parser_csv = _add_csv_parser(subparsers)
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
    _add_repair_db_parser(subparsers)
    _add_sync_pools_parser(subparsers)
    _add_tag_dump_parser(subparsers)
    _add_triage_parser(subparsers)
    _add_dedup_db_parser(subparsers)
    _add_mine_artists_parser(subparsers)
    _add_triage_db_parser(subparsers)
    _add_update_tags_parser(subparsers)
    _add_update_ratings_parser(subparsers)

    try:
        import argcomplete  # type: ignore[import-untyped]

        argcomplete.autocomplete(parser)
    except ImportError:
        pass

    return parser, parser_csv, subparsers


def _dispatch(args, parser_csv) -> None:
    """Lazily imports and runs the selected tool command."""
    xattr_rw = bool(getattr(args, "xattr", False))
    xattr_ro = bool(getattr(args, "xattr_read", False))
    if xattr_rw or xattr_ro:
        from functions.common import set_xattr_mode

        is_dry_run = bool(getattr(args, "dry_run", False))
        set_xattr_mode(read=True, write=(xattr_rw and not is_dry_run))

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

        triage.run_triage(args)
    elif args.command == "dedup-db":
        from tools import dedup_db

        dedup_db.run_dedup_db(args)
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


def _ensure_venv() -> None:
    """Ensures the local ./venv exists, activates it to install requirements, and re-execs inside it."""
    root_dir = Path(__file__).resolve().parent
    venv_dir = root_dir / "venv"
    venv_python = venv_dir / "bin" / "python"

    if Path(sys.prefix).resolve() == venv_dir.resolve():
        return

    if not venv_python.is_file():
        print(
            "[INFO] Virtual environment not found. Creating venv and installing requirements via uv..."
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
    _ensure_venv()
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

    _dispatch(args, parser_csv)


if __name__ == "__main__":
    main()
