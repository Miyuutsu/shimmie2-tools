"""Fast read-only health dashboard for Shimmie2 PostgreSQL, local SQLite caches, and staging batches."""

import sqlite3
from pathlib import Path

import psycopg2

from functions.common import (
    ADB_PATH,
    CACHE_PATH,
    CDB_PATH,
    DB_DIR,
    QUARANTINE_DB_PATH,
    STAGING_STATE_DB_PATH,
    TAG_DB_PATH,
    TAGMAP_DB_PATH,
    TIMELINE_DB_PATH,
    VIDEO_EXTS,
)
from functions.db_cache import get_shimmie_db_credentials
from tools.dedup_db import DHASH_INDEX_PATH
from tools.mine_artists import DANBOORU_CACHE_DB_PATH
from tools.triage_db import TRIAGE_DB_STATE_PATH


def _sqlite_row_count(db_path: Path, table: str) -> int | None:
    if not db_path.is_file():
        return None
    try:
        with sqlite3.connect(db_path) as conn:
            row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            return int(row[0]) if row else 0
    except sqlite3.Error:
        return None


def _sqlite_id_set(db_path: Path, query: str) -> set[int] | None:
    if not db_path.is_file():
        return None
    try:
        with sqlite3.connect(db_path) as conn:
            return {int(r[0]) for r in conn.execute(query)}
    except sqlite3.Error:
        return None


def _format_booru_cache_summary(db_path: Path) -> str:
    """Formats a compact multi-table row summary for danbooru_wiki_cache.db."""
    table_labels = (
        ("tag_aliases", "art_alias"),
        ("char_series_aliases", "cs_alias"),
        ("char_series_implications", "cs_impl"),
        ("booru_tag_categories", "tag_cats"),
        ("booru_post_hydrations", "hydrated"),
    )
    parts: list[str] = []
    try:
        with sqlite3.connect(db_path) as conn:
            existing = {
                str(r[0])
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
            for tbl, lbl in table_labels:
                if tbl in existing:
                    cnt = int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                    parts.append(f"{lbl}={cnt:,}")
    except sqlite3.Error:
        return "n/a"
    return ", ".join(parts) if parts else "empty"


def _print_sqlite_summary() -> None:
    print("\n=== Local SQLite Databases (database/) ===")
    specs = (
        (ADB_PATH, "data"),
        (CDB_PATH, "data"),
        (TAGMAP_DB_PATH, "tagmap"),
        (TAG_DB_PATH, "dominant_tag_ratings"),
        (CACHE_PATH, "posts"),
        (TRIAGE_DB_STATE_PATH, "triaged_posts"),
        (DHASH_INDEX_PATH, "image_dhashes"),
        (TIMELINE_DB_PATH, "timeline_items"),
        (STAGING_STATE_DB_PATH, "staged_files"),
        (DANBOORU_CACHE_DB_PATH, "tag_aliases"),
        (QUARANTINE_DB_PATH, "ai_tags"),
    )
    total_bytes = 0
    for db_path, table in specs:
        if not db_path.is_file():
            continue
        size_b = db_path.stat().st_size
        total_bytes += size_b
        if db_path == DANBOORU_CACHE_DB_PATH:
            row_str = _format_booru_cache_summary(db_path)
        else:
            rows = _sqlite_row_count(db_path, table)
            row_str = f"{rows:>10,} rows ({table})" if rows is not None else "n/a"
        print(f"  - {db_path.name:<26} {size_b / 1_048_576:>8.2f} MB | {row_str}")

    if DB_DIR.is_dir():
        known = {p.resolve() for p, _ in specs}
        for extra in sorted(DB_DIR.glob("*.db")):
            if extra.resolve() not in known:
                size_b = extra.stat().st_size
                total_bytes += size_b
                print(f"  - {extra.name:<26} {size_b / 1_048_576:>8.2f} MB")
    print(f"  Total database/ footprint: {total_bytes / 1_048_576:,.2f} MB")

    if STAGING_STATE_DB_PATH.is_file():
        try:
            with sqlite3.connect(STAGING_STATE_DB_PATH) as conn:
                batches = conn.execute(
                    """
                    SELECT sb.staging_dir, sb.source_root, COUNT(sf.original_path)
                    FROM staging_batches sb
                    LEFT JOIN staged_files sf ON sf.staging_dir = sb.staging_dir
                    GROUP BY sb.staging_dir, sb.source_root
                    ORDER BY sb.staging_dir
                    """
                ).fetchall()
                completed_units = int(
                    conn.execute("SELECT COUNT(*) FROM completed_units").fetchone()[0]
                )
            print(f"\n=== Staging State ({completed_units:,} completed artist unit(s)) ===")
            if batches:
                for s_dir, src_root, cnt in batches:
                    print(f"  - {s_dir} ({cnt:,} staged) <- {src_root}")
            else:
                print("  No active unpruned staging batches.")
        except sqlite3.Error:
            pass


def _print_postgres_summary(spath: str) -> None:
    db_config = get_shimmie_db_credentials(spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {spath}")
        return

    excluded_exts = [ext.lstrip(".") for ext in VIDEO_EXTS]

    with psycopg2.connect(**db_config) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (WHERE LOWER(ext) = ANY(%s)),
                    COUNT(*) FILTER (WHERE source IS NULL OR BTRIM(source) = '')
                FROM images
                """,
                (excluded_exts,),
            )
            total_posts, video_posts, missing_sources = cur.fetchone()
            static_posts = int(total_posts) - int(video_posts)

            cur.execute(
                """
                SELECT COALESCE(NULLIF(BTRIM(rating), ''), '?'), COUNT(*)
                FROM images
                GROUP BY 1
                ORDER BY 2 DESC
                """
            )
            rating_rows = cur.fetchall()

            cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE count <= 0) FROM tags")
            total_tags, orphan_tags = cur.fetchone()

            cur.execute(
                """
                SELECT tag, count
                FROM tags
                WHERE tag LIKE 'triage:%%' AND count > 0
                ORDER BY count DESC, tag ASC
                """
            )
            triage_tags = cur.fetchall()

            pool_summary = None
            cur.execute("SELECT to_regclass('public.pools')")
            if (row := cur.fetchone()) and row[0] is not None:
                cur.execute(
                    "SELECT COUNT(*), COUNT(*) FILTER (WHERE COALESCE(posts, 0) <= 0) FROM pools"
                )
                pool_summary = cur.fetchone()

            print("=== Shimmie2 PostgreSQL Health ===")
            print(
                f"  Posts:   {total_posts:,} total "
                f"({static_posts:,} static, {video_posts:,} video/GIF) | "
                f"Missing source: {missing_sources:,}"
            )
            ratings_str = ", ".join(f"{r}={cnt:,}" for r, cnt in rating_rows)
            print(f"  Ratings: {ratings_str}")
            print(f"  Tags:    {total_tags:,} unique ({orphan_tags:,} 0-count orphan(s))")
            if pool_summary is not None:
                print(f"  Pools:   {pool_summary[0]:,} total ({pool_summary[1]:,} empty)")

            print("\n=== Active triage:* Queue ===")
            if triage_tags:
                for tag_name, cnt in triage_tags:
                    print(f"  - {tag_name:<30} {cnt:>10,}")
            else:
                print("  Clean (no active triage:* tags).")

            # Compare live IDs against triage_db_state.db and dhash_index.db
            triaged_ids = _sqlite_id_set(TRIAGE_DB_STATE_PATH, "SELECT image_id FROM triaged_posts")
            dhash_ids = _sqlite_id_set(DHASH_INDEX_PATH, "SELECT image_id FROM image_dhashes")
            if triaged_ids is not None or dhash_ids is not None:
                cur.execute("SELECT id, LOWER(COALESCE(ext, '')) FROM images")
                all_live_ids: set[int] = set()
                live_static_ids: set[int] = set()
                excl_set = set(excluded_exts)
                for iid, ext in cur.fetchall():
                    iid_int = int(iid)
                    all_live_ids.add(iid_int)
                    if ext not in excl_set:
                        live_static_ids.add(iid_int)

                print("\n=== Cache Coverage vs. Live Board ===")
                if triaged_ids is not None:
                    untriaged = len(live_static_ids - triaged_ids)
                    stale_t = len(triaged_ids - all_live_ids)
                    scores_cnt = _sqlite_row_count(TRIAGE_DB_STATE_PATH, "triage_scores") or 0
                    print(
                        f"  triage-db: {len(live_static_ids) - untriaged:,}/{len(live_static_ids):,} static covered | "
                        f"Untriaged: {untriaged:,} | Stale rows: {stale_t:,} | Cached GPU scores: {scores_cnt:,}"
                    )
                if dhash_ids is not None:
                    unhashed = len(live_static_ids - dhash_ids)
                    stale_d = len(dhash_ids - all_live_ids)
                    pairs_cnt = _sqlite_row_count(DHASH_INDEX_PATH, "downscale_pairs") or 0
                    print(
                        f"  dedup-db:  {len(live_static_ids) - unhashed:,}/{len(live_static_ids):,} static indexed | "
                        f"Unindexed: {unhashed:,} | Stale rows: {stale_d:,} | Active pairs: {pairs_cnt:,}"
                    )


def run_status(args) -> None:
    """Main CLI entry point for status."""
    if getattr(args, "spath", None):
        _print_postgres_summary(args.spath)
    else:
        print(
            "[INFO] No --spath provided (or configured in shimmie_tools.toml); showing local DBs only."
        )
    _print_sqlite_summary()
