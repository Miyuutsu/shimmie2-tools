"""Non-destructive board-wide triage against Shimmie2 PostgreSQL and data/thumbs with SQLite GPU caching."""

import os
import re
import sqlite3
import zlib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import orjson
import psycopg2
import psycopg2.extras
import tqdm
from PIL import Image

from functions.ai_tagger import (
    RAW_TAG_FLOOR,
    aggregate_frame_predictions,
    decode_media_for_tagger,
    prep_tagger_pad_uint8,
    resolve_torch_device,
)
from functions.common import DB_DIR, VIDEO_EXTS, resolve_log_path
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    load_rating_weights,
    recalculate_tag_counts,
    rollback_if_aborted,
)
from functions.tags_curation import load_tag_groups_metadata
from tools.triage import (
    ALL_SIGLIP_KEYS,
    DualTriageEngine,
    TriageVerdict,
    _check_stage3a_siglip_fluff,
    _classify_stage3b_verdict,
    _decode_and_prep_siglip,
    _parse_reso_list,
    _parse_thumb_fluff,
)

TRIAGE_DB_STATE_PATH = DB_DIR / "triage_db_state.db"
STAGE_SLUG_RE = re.compile(r"[^a-z0-9]+")


@dataclass(slots=True)
class CachedDbScores:
    """Cached SigLIP and optional EVA02 raw outputs stored in triage_db_state.db."""

    siglip: dict[str, float]
    has_eva: bool
    chars: dict[str, float]
    gens: dict[str, float]
    ratings: dict[str, float]


def _init_state_db(db_path: Path = TRIAGE_DB_STATE_PATH) -> sqlite3.Connection:
    """Initializes the local SQLite checkpoint and GPU inference cache database."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS triaged_posts (
            image_id INTEGER PRIMARY KEY,
            image_hash TEXT NOT NULL,
            category TEXT NOT NULL,
            stage TEXT NOT NULL,
            reason TEXT NOT NULL,
            checked_at TEXT NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_triaged_posts_cat ON triaged_posts(category)")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS triage_scores (
            image_hash TEXT NOT NULL,
            model_name TEXT NOT NULL,
            has_eva INTEGER NOT NULL DEFAULT 0,
            scores_blob BLOB NOT NULL,
            PRIMARY KEY (image_hash, model_name)
        )
    """)
    return conn


def _pack_scores_blob(
    siglip: dict[str, float],
    chars: dict[str, float],
    gens: dict[str, float],
    ratings: dict[str, float],
) -> bytes:
    """Serializes and zlib-compresses rounded SigLIP and EVA02 score dictionaries."""
    payload = {
        "s": {k: round(v, 4) for k, v in siglip.items()},
        "c": {k: round(v, 4) for k, v in chars.items()},
        "g": {k: round(v, 4) for k, v in gens.items()},
        "r": {k: round(v, 4) for k, v in ratings.items()},
    }
    return zlib.compress(orjson.dumps(payload), level=1)


def _unpack_scores_blob(blob: bytes, has_eva: bool) -> CachedDbScores | None:
    """Deserializes a compressed score blob, returning None if schema keys are incomplete."""
    try:
        data = orjson.loads(zlib.decompress(blob))
        siglip = {str(k): float(v) for k, v in (data.get("s") or {}).items()}
        if not ALL_SIGLIP_KEYS.issubset(siglip):
            return None
        chars = {str(k): float(v) for k, v in (data.get("c") or {}).items()}
        gens = {str(k): float(v) for k, v in (data.get("g") or {}).items()}
        ratings = {str(k): float(v) for k, v in (data.get("r") or {}).items()}
        return CachedDbScores(
            siglip=siglip,
            has_eva=bool(has_eva),
            chars=chars,
            gens=gens,
            ratings=ratings,
        )
    except Exception:
        return None


def _load_cached_scores(
    state_conn: sqlite3.Connection,
    hashes: list[str],
    model_name: str,
) -> dict[str, CachedDbScores]:
    """Loads cached GPU inference results for a batch of MD5 hashes."""
    if not hashes:
        return {}
    out: dict[str, CachedDbScores] = {}
    unique_hashes = list(dict.fromkeys(hashes))
    for i in range(0, len(unique_hashes), 900):
        chunk = unique_hashes[i : i + 900]
        placeholders = ",".join(["?"] * len(chunk))
        rows = state_conn.execute(
            f"""
            SELECT image_hash, has_eva, scores_blob
            FROM triage_scores
            WHERE model_name = ? AND image_hash IN ({placeholders})
            """,
            (model_name, *chunk),
        ).fetchall()
        for hsh, has_eva, blob in rows:
            if parsed := _unpack_scores_blob(blob, bool(has_eva)):
                out[hsh] = parsed
    return out


def _save_cached_scores(
    state_conn: sqlite3.Connection,
    score_rows: list[tuple[str, str, int, bytes]],
) -> None:
    """Upserts compressed GPU inference score blobs into triage_scores (runs in dry-run too)."""
    if not score_rows:
        return
    state_conn.executemany(
        """
        INSERT INTO triage_scores (image_hash, model_name, has_eva, scores_blob)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(image_hash, model_name) DO UPDATE SET
            has_eva = excluded.has_eva,
            scores_blob = excluded.scores_blob
        WHERE excluded.has_eva >= triage_scores.has_eva
        """,
        score_rows,
    )
    state_conn.commit()


def _resolve_thumb_path(thumbs_dir: Path, md5_hash: str) -> Path:
    """Resolves Shimmie2's two-level fanout thumbnail path."""
    return thumbs_dir / md5_hash[0:2] / md5_hash[2:4] / md5_hash


def _parse_tag_csv(raw_val: str | None) -> list[str]:
    if not raw_val:
        return []
    return [t.strip().lower() for t in raw_val.split(",") if t.strip()]


def _evaluate_db_stage2_geometry(
    thumb_path: Path,
    width: int,
    height: int,
    min_size: int,
    max_ratio: float,
    reso_fluff: set[tuple[int, int]],
    thumb_fluff: set[int],
    min_long_side: int,
    reso_protect: set[tuple[int, int]],
) -> tuple[TriageVerdict | None, float]:
    """Evaluates Stage 2 resolution & geometry directly from PostgreSQL dimensions (zero disk I/O)."""
    if width <= 0 or height <= 0:
        return None, 1.0

    w_over_h = width / height
    shortest = min(width, height)
    longest = max(width, height)
    ratio = longest / shortest

    if reso_protect and (width, height) in reso_protect:
        return None, w_over_h

    if any(abs(width - rw) <= 2 and abs(height - rh) <= 2 for rw, rh in reso_fluff):
        return (
            TriageVerdict(
                thumb_path,
                "FLUFF",
                "Stage 2 (Resolution)",
                f"matched_reso_fluff ({width}x{height})",
            ),
            w_over_h,
        )

    if thumb_fluff and longest in thumb_fluff:
        return (
            TriageVerdict(
                thumb_path,
                "FLUFF",
                "Stage 2 (Resolution)",
                f"matched_thumb_fluff ({width}x{height}, longest={longest}px)",
            ),
            w_over_h,
        )

    if min_long_side > 0 and longest < min_long_side:
        return (
            TriageVerdict(
                thumb_path,
                "FLUFF",
                "Stage 2 (Resolution)",
                f"small_longest_side ({width}x{height}, longest={longest}px < {min_long_side}px)",
            ),
            w_over_h,
        )

    if shortest < min_size:
        return (
            TriageVerdict(
                thumb_path,
                "FLUFF",
                "Stage 2 (Geometry)",
                f"small_dimensions ({width}x{height}, shortest={shortest}px < {min_size}px)",
            ),
            w_over_h,
        )

    if max_ratio > 0 and ratio > max_ratio:
        return (
            TriageVerdict(
                thumb_path,
                "FLUFF",
                "Stage 2 (Geometry)",
                f"extreme_aspect_ratio ({width}x{height}, ratio={ratio:.2f} > {max_ratio:.2f})",
            ),
            w_over_h,
        )

    return None, w_over_h


def _granular_tag_suffix(stage: str) -> str:
    """Converts a verdict stage label like 'Stage 3B (Schedule/Promo)' into 'schedule_promo'."""
    if "(" in stage and ")" in stage:
        inner = stage.split("(", 1)[1].rsplit(")", 1)[0].lower()
    else:
        inner = stage.lower()
    return STAGE_SLUG_RE.sub("_", inner).strip("_") or "other"


def _iter_db_image_chunks(
    pg_conn,
    *,
    start_id: int,
    chunk_size: int,
    include_videos: bool,
    target_tag_id: int | None,
    exclude_tag_ids: list[int],
) -> Iterator[list[tuple[int, str, int, int, str]]]:
    """Streams (id, hash, width, height, ext) via keyset pagination (safe across commits)."""
    excluded_exts = [ext.lstrip(".") for ext in VIDEO_EXTS]
    last_id = max(0, start_id - 1)

    with pg_conn.cursor() as cur:
        while True:
            where_parts = ["i.id > %s"]
            params: list[object] = [last_id]

            if not include_videos:
                where_parts.append("LOWER(i.ext) != ALL(%s)")
                params.append(excluded_exts)

            if exclude_tag_ids:
                where_parts.append(
                    """
                    NOT EXISTS (
                        SELECT 1 FROM image_tags it_ex
                        WHERE it_ex.image_id = i.id
                          AND it_ex.tag_id = ANY(%s)
                    )
                    """
                )
                params.append(exclude_tag_ids)

            join_sql = ""
            if target_tag_id is not None:
                join_sql = "JOIN image_tags it_t ON it_t.image_id = i.id AND it_t.tag_id = %s"
                params = [target_tag_id, *params]

            where_sql = " AND ".join(where_parts)
            params.append(chunk_size)

            cur.execute(
                f"""
                SELECT i.id, i.hash, COALESCE(i.width, 0), COALESCE(i.height, 0), COALESCE(i.ext, '')
                FROM images i
                {join_sql}
                WHERE {where_sql}
                ORDER BY i.id ASC
                LIMIT %s
                """,
                tuple(params),
            )
            rows = cur.fetchall()
            if not rows:
                break
            yield [
                (int(r[0]), str(r[1]).strip().lower(), int(r[2]), int(r[3]), str(r[4]).lower())
                for r in rows
                if r[1]
            ]
            last_id = int(rows[-1][0])


def _filter_already_checked(
    state_conn: sqlite3.Connection,
    rows: list[tuple[int, str, int, int, str]],
) -> list[tuple[int, str, int, int, str]]:
    """Filters out image IDs already recorded in triaged_posts using indexed PK chunks."""
    if not rows:
        return []
    checked: set[int] = set()
    ids = [r[0] for r in rows]
    for i in range(0, len(ids), 999):
        chunk = ids[i : i + 999]
        placeholders = ",".join(["?"] * len(chunk))
        checked.update(
            int(r[0])
            for r in state_conn.execute(
                f"SELECT image_id FROM triaged_posts WHERE image_id IN ({placeholders})",
                chunk,
            )
        )
    return [r for r in rows if r[0] not in checked]


def _clear_triage_tags(
    pg_conn, tag_prefix: str, *, clear_cache: bool = False, dry_run: bool = False
) -> None:
    """Removes <tag_prefix>:* tags from Postgres and resets triaged_posts (keeping GPU cache by default)."""
    like_pattern = f"{tag_prefix}:%"
    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, tag, count FROM tags WHERE tag LIKE %s", (like_pattern,))
        found = cur.fetchall()
        if not found:
            print(f"[✓] No '{like_pattern}' tags found in PostgreSQL.")
        else:
            tag_ids = [int(r[0]) for r in found]
            total_links = sum(int(r[2] or 0) for r in found)
            if dry_run:
                print(
                    f"[DRY RUN] Would remove {len(tag_ids):,} '{like_pattern}' tag(s) "
                    f"({total_links:,} links) from PostgreSQL."
                )
            else:
                print(
                    f"[*] Removing {len(tag_ids):,} '{like_pattern}' tag(s) ({total_links:,} links)..."
                )
                cur.execute("DELETE FROM image_tags WHERE tag_id = ANY(%s)", (tag_ids,))
                cur.execute("DELETE FROM tags WHERE id = ANY(%s)", (tag_ids,))
                pg_conn.commit()
                print("[✓] Removed triage tags from PostgreSQL.")

    if TRIAGE_DB_STATE_PATH.is_file():
        with sqlite3.connect(TRIAGE_DB_STATE_PATH) as conn:
            posts_cnt = int(conn.execute("SELECT COUNT(*) FROM triaged_posts").fetchone()[0])
            scores_cnt = int(conn.execute("SELECT COUNT(*) FROM triage_scores").fetchone()[0])
            if dry_run:
                cache_note = f" and {scores_cnt:,} GPU scores" if clear_cache else ""
                print(
                    f"[DRY RUN] Would clear {posts_cnt:,} triaged_posts{cache_note} "
                    f"in {TRIAGE_DB_STATE_PATH}."
                )
                return
            conn.execute("DELETE FROM triaged_posts")
            if clear_cache:
                conn.execute("DELETE FROM triage_scores")
            conn.commit()
            if clear_cache:
                conn.execute("VACUUM")
        if clear_cache:
            print(f"[✓] Cleared triaged_posts and GPU score cache in {TRIAGE_DB_STATE_PATH}")
        else:
            print(
                f"[✓] Reset triaged_posts in {TRIAGE_DB_STATE_PATH} "
                "(GPU score cache preserved; pass --clear-cache to wipe it too)."
            )


def _unflag_triage_tags(
    pg_conn,
    tag_prefix: str,
    safe_tags: list[str],
    *,
    dry_run: bool = False,
) -> None:
    """Strips <tag_prefix>:fluff* tags from any post carrying one of safe_tags."""
    fluff_pattern = f"{tag_prefix}:fluff%"
    with pg_conn.cursor() as cur:
        cur.execute("SELECT tag, id FROM tags WHERE tag = ANY(%s)", (safe_tags,))
        found_safe = dict(cur.fetchall())
        missing = [t for t in safe_tags if t not in found_safe]
        if missing:
            print(f"[!] Not found in PostgreSQL (ignored): {', '.join(missing)}")
        if not found_safe:
            print("[!] None of the specified --unflag-tag values exist in PostgreSQL.")
            return

        cur.execute("SELECT id FROM tags WHERE tag LIKE %s", (fluff_pattern,))
        fluff_tids = [int(r[0]) for r in cur.fetchall()]
        if not fluff_tids:
            print(f"[✓] No '{fluff_pattern}' tags found in PostgreSQL.")
            return

        safe_tids = list(found_safe.values())
        if dry_run:
            cur.execute(
                """
                SELECT COUNT(DISTINCT it.image_id), COUNT(*)
                FROM image_tags it
                WHERE it.tag_id = ANY(%s)
                  AND EXISTS (
                      SELECT 1
                      FROM image_tags it_s
                      WHERE it_s.image_id = it.image_id
                        AND it_s.tag_id = ANY(%s)
                  )
                """,
                (fluff_tids, safe_tids),
            )
            post_cnt, link_cnt = cur.fetchone()
            print(
                f"[DRY RUN] Would unflag {post_cnt:,} post(s) "
                f"({link_cnt:,} '{fluff_pattern}' tag links) matching: {', '.join(found_safe)}"
            )
            return

        cur.execute(
            """
            DELETE FROM image_tags it
            WHERE it.tag_id = ANY(%s)
              AND EXISTS (
                  SELECT 1
                  FROM image_tags it_s
                  WHERE it_s.image_id = it.image_id
                    AND it_s.tag_id = ANY(%s)
              )
            RETURNING it.image_id, it.tag_id
            """,
            (fluff_tids, safe_tids),
        )
        deleted = cur.fetchall()
        if not deleted:
            print(f"[✓] No '{fluff_pattern}' posts matched: {', '.join(found_safe)}")
            return

        unflagged_ids = sorted({int(r[0]) for r in deleted})
        touched_tids = {int(r[1]) for r in deleted}
        recalculate_tag_counts(cur, touched_tids, prune_orphans=True)
        pg_conn.commit()

    if TRIAGE_DB_STATE_PATH.is_file():
        now_iso = datetime.now(UTC).isoformat()
        reason = f"unflagged_by_tag ({','.join(sorted(found_safe))})"
        with sqlite3.connect(TRIAGE_DB_STATE_PATH) as conn:
            for i in range(0, len(unflagged_ids), 900):
                chunk = unflagged_ids[i : i + 900]
                placeholders = ",".join(["?"] * len(chunk))
                conn.execute(
                    f"""
                    UPDATE triaged_posts
                    SET category = 'KEEP', stage = 'Manual (Unflag)', reason = ?, checked_at = ?
                    WHERE image_id IN ({placeholders})
                    """,
                    (reason, now_iso, *chunk),
                )
            conn.commit()

    print(
        f"[✓] Unflagged {len(unflagged_ids):,} post(s) "
        f"({len(deleted):,} '{fluff_pattern}' tag links removed) matching: {', '.join(sorted(found_safe))}"
    )


def run_triage_db(args) -> None:
    """Main CLI entry point for triage-db."""
    print("=== Shimmie2 Board-Wide Non-Destructive Triage ===")
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    tag_prefix = (getattr(args, "tag_prefix", "triage") or "triage").strip().lower().rstrip(":")
    clear_tags = bool(getattr(args, "clear_tags", False))
    clear_cache = bool(getattr(args, "clear_cache", False))
    unflag_tags = _parse_tag_csv(getattr(args, "unflag_tag", ""))

    pg_conn = psycopg2.connect(**db_config)
    if unflag_tags:
        try:
            _unflag_triage_tags(
                pg_conn,
                tag_prefix,
                unflag_tags,
                dry_run=bool(getattr(args, "dry_run", False)),
            )
        finally:
            pg_conn.close()
        return

    dry_run = bool(getattr(args, "dry_run", False))
    if clear_tags or clear_cache:
        try:
            if clear_tags:
                _clear_triage_tags(pg_conn, tag_prefix, clear_cache=clear_cache, dry_run=dry_run)
            elif TRIAGE_DB_STATE_PATH.is_file():
                with sqlite3.connect(TRIAGE_DB_STATE_PATH) as conn:
                    scores_cnt = int(
                        conn.execute("SELECT COUNT(*) FROM triage_scores").fetchone()[0]
                    )
                    if dry_run:
                        print(
                            f"[DRY RUN] Would clear {scores_cnt:,} cached GPU score(s) "
                            f"in {TRIAGE_DB_STATE_PATH}."
                        )
                    else:
                        conn.execute("DELETE FROM triage_scores")
                        conn.commit()
                        conn.execute("VACUUM")
                        print(f"[✓] Cleared GPU score cache in {TRIAGE_DB_STATE_PATH}.")
        finally:
            pg_conn.close()
        return

    thumbs_dir = (
        Path(args.thumbs).resolve() if args.thumbs else Path(args.spath) / "data" / "thumbs"
    )
    if not thumbs_dir.is_dir():
        pg_conn.close()
        print(f"[ERROR] Thumbnails directory not found at {thumbs_dir}")
        return

    reso_fluff = _parse_reso_list(getattr(args, "reso_fluff", ""))
    reso_protect = _parse_reso_list(getattr(args, "reso_protect", ""))
    thumb_fluff = _parse_thumb_fluff(getattr(args, "thumb_fluff", ""))
    min_long_side = max(0, int(getattr(args, "min_long_side", 0) or 0))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    start_id = max(1, int(getattr(args, "start_id", 1) or 1))
    threads = getattr(args, "threads", max(1, (os.cpu_count() or 1) // 2))
    include_videos = bool(getattr(args, "include_videos", False))
    granular_tags = bool(getattr(args, "granular_tags", False))
    conservative = not bool(getattr(args, "strict", False))
    retriage = bool(getattr(args, "retriage", False))

    exclude_tag_names = _parse_tag_csv(getattr(args, "exclude_tag", ""))
    target_tag_name = (getattr(args, "target_tag", "") or "").strip() or None

    log_path = resolve_log_path(
        getattr(args, "log", None),
        "triage_db_dry_run.log" if dry_run else "triage_db.log",
    )

    state_conn = _init_state_db(TRIAGE_DB_STATE_PATH)
    affected_tag_ids: set[int] = set()
    total_checked = 0
    total_kept = 0
    total_comics = 0
    total_fluff = 0
    total_decode_errors = 0
    total_missing_thumbs = 0
    total_cache_hits = 0
    total_gpu_evals = 0
    engine: DualTriageEngine | None = None
    rating_weights = load_rating_weights()
    child_to_parents, _, _, sex_group_tags = load_tag_groups_metadata()
    group_info = (child_to_parents, sex_group_tags)

    def _get_engine() -> DualTriageEngine:
        nonlocal engine
        if engine is None:
            device, dtype = resolve_torch_device()
            engine = DualTriageEngine(args.model, device, dtype)
        return engine

    try:
        with pg_conn.cursor() as pg_cur:
            target_tag_id: int | None = None
            if target_tag_name:
                pg_cur.execute("SELECT id FROM tags WHERE tag = %s LIMIT 1", (target_tag_name,))
                row = pg_cur.fetchone()
                if not row:
                    print(f"[!] Target tag '{target_tag_name}' not found in PostgreSQL.")
                    return
                target_tag_id = int(row[0])

            exclude_tag_ids: list[int] = []
            if exclude_tag_names:
                pg_cur.execute("SELECT id FROM tags WHERE tag = ANY(%s)", (exclude_tag_names,))
                exclude_tag_ids = [int(r[0]) for r in pg_cur.fetchall()]

            pg_cur.execute("SELECT tag, id FROM tags WHERE tag LIKE %s", (f"{tag_prefix}:%",))
            tag_id_map: dict[str, int] = dict(pg_cur.fetchall())

            print(f"📁  Thumbnails:       {thumbs_dir}")
            print(f"🏷️  Tag Prefix:       {tag_prefix}:fluff / {tag_prefix}:comic")
            print(f"💾  Score Cache DB:   {TRIAGE_DB_STATE_PATH}")
            print(
                f"🛡️  Rule Profile:     {'Conservative (DB deletion-safe)' if conservative else 'Strict (staging rules)'}"
            )
            if target_tag_name:
                print(f"🎯  Target Tag:       {target_tag_name}")
            if exclude_tag_names:
                print(f"🚫  Excluded Tags:    {', '.join(exclude_tag_names)}")
            if retriage:
                print("⚡  Mode:             Retriage (re-evaluating cached GPU scores on CPU)")
            if limit:
                print(f"🔢  Limit:            {limit:,} posts")
            print(f"🧪  Dry Run:          {dry_run}\n")

            gpu_chunk_size = max(64, args.batch * 8)
            db_chunk_size = 5000

            with (
                log_path.open("a" if not dry_run else "w", encoding="utf-8") as log_f,
                ThreadPoolExecutor(max_workers=threads) as pool,
            ):
                if dry_run or log_path.stat().st_size == 0:
                    mode_lbl = "DRY RUN" if dry_run else "LIVE RUN"
                    log_f.write(f"=== SHIMMIE2 TRIAGE-DB REPORT ({mode_lbl}) ===\n")

                for chunk_idx, raw_rows in enumerate(
                    _iter_db_image_chunks(
                        pg_conn,
                        start_id=start_id,
                        chunk_size=db_chunk_size,
                        include_videos=include_videos,
                        target_tag_id=target_tag_id,
                        exclude_tag_ids=exclude_tag_ids,
                    ),
                    start=1,
                ):
                    rows = raw_rows if retriage else _filter_already_checked(state_conn, raw_rows)
                    if not rows:
                        continue

                    if limit and total_checked + len(rows) > limit:
                        rows = rows[: max(0, limit - total_checked)]
                    if not rows:
                        break

                    print(
                        f"\n--- DB Chunk {chunk_idx} "
                        f"(ids {rows[0][0]:,}..{rows[-1][0]:,}, {len(rows):,} post(s)) ---"
                    )

                    chunk_results: list[tuple[int, str, TriageVerdict]] = []
                    stage3_items: list[tuple[int, str, Path, float]] = []

                    # Stage 2: Zero-I/O geometry & resolution check from Postgres columns
                    for img_id, hsh, w, h, _ in rows:
                        thumb_path = _resolve_thumb_path(thumbs_dir, hsh)
                        v_s2, aspect_ratio = _evaluate_db_stage2_geometry(
                            thumb_path,
                            w,
                            h,
                            args.min_size,
                            args.max_ratio,
                            reso_fluff,
                            thumb_fluff,
                            min_long_side,
                            reso_protect,
                        )
                        if v_s2 is not None:
                            chunk_results.append((img_id, hsh, v_s2))
                        else:
                            stage3_items.append((img_id, hsh, thumb_path, aspect_ratio))

                    # Stage 3: Serve from SQLite score cache first, run GPU only on misses/upgrades
                    cached_map = _load_cached_scores(
                        state_conn, [item[1] for item in stage3_items], args.model
                    )
                    needs_full_gpu: list[tuple[int, str, Path, float]] = []
                    needs_eva_only: list[tuple[int, str, Path, float, dict[str, float]]] = []
                    chunk_cache_hits = 0

                    for img_id, hsh, thumb_path, ar in stage3_items:
                        cached = cached_map.get(hsh)
                        if cached is not None:
                            fluff_v, sorted_sig = _check_stage3a_siglip_fluff(
                                thumb_path, [cached.siglip]
                            )
                            if not conservative and fluff_v is not None:
                                chunk_results.append((img_id, hsh, fluff_v))
                                chunk_cache_hits += 1
                                continue
                            if cached.has_eva:
                                verdict = _classify_stage3b_verdict(
                                    thumb_path,
                                    sorted_sig,
                                    cached.chars,
                                    cached.gens,
                                    cached.ratings,
                                    [],
                                    args.gen_threshold,
                                    aspect_ratio=ar,
                                    conservative=conservative,
                                )
                                chunk_results.append((img_id, hsh, verdict))
                                chunk_cache_hits += 1
                                continue
                            if thumb_path.is_file():
                                needs_eva_only.append((img_id, hsh, thumb_path, ar, sorted_sig))
                            else:
                                total_missing_thumbs += 1
                            continue

                        if thumb_path.is_file():
                            needs_full_gpu.append((img_id, hsh, thumb_path, ar))
                        else:
                            total_missing_thumbs += 1

                    total_cache_hits += chunk_cache_hits
                    new_score_rows: list[tuple[str, str, int, bytes]] = []

                    # Stage 3 (EVA-only upgrade for posts that previously short-circuited in Stage 3A)
                    if needs_eva_only:
                        needs_eva_only.sort(key=lambda item: item[1])
                        active_engine = _get_engine()
                        chunk_starts = range(0, len(needs_eva_only), gpu_chunk_size)
                        next_eva_futs = [
                            (img_id, hsh, ar, sig, pool.submit(decode_media_for_tagger, p, 1))
                            for img_id, hsh, p, ar, sig in needs_eva_only[0:gpu_chunk_size]
                        ]
                        for c_idx in tqdm.tqdm(
                            range(len(chunk_starts)), desc="GPU EVA02 Upgrade", leave=False
                        ):
                            decoded_eva = [
                                (img_id, hsh, ar, sig, *fut.result())
                                for img_id, hsh, ar, sig, fut in next_eva_futs
                            ]
                            if c_idx + 1 < len(chunk_starts):
                                n_start = chunk_starts[c_idx + 1]
                                next_eva_futs = [
                                    (
                                        img_id,
                                        hsh,
                                        ar,
                                        sig,
                                        pool.submit(decode_media_for_tagger, p, 1),
                                    )
                                    for img_id, hsh, p, ar, sig in needs_eva_only[
                                        n_start : n_start + gpu_chunk_size
                                    ]
                                ]
                            else:
                                next_eva_futs = []

                            eva_flat: list[np.ndarray] = []
                            eva_slices: list[
                                tuple[int, str, Path, float, dict[str, float], int, int]
                            ] = []
                            for img_id, hsh, ar, sorted_sig, p, arrays in decoded_eva:
                                if not arrays:
                                    chunk_results.append(
                                        (
                                            img_id,
                                            hsh,
                                            TriageVerdict(
                                                p, "ERROR", "Stage 3 (Decode)", "unreadable_thumb"
                                            ),
                                        )
                                    )
                                    continue
                                e_start = len(eva_flat)
                                eva_flat.extend(arrays)
                                eva_slices.append(
                                    (img_id, hsh, p, ar, sorted_sig, e_start, len(eva_flat))
                                )

                            if not eva_flat:
                                continue

                            eva_probs = active_engine.infer_eva02(eva_flat, args.batch)
                            for img_id, hsh, p, ar, sorted_sig, e_start, e_end in eva_slices:
                                total_gpu_evals += 1
                                preds = aggregate_frame_predictions(
                                    eva_probs[e_start:e_end],
                                    active_engine.tagger,
                                    gen_threshold=args.gen_threshold,
                                    char_threshold=args.char_threshold,
                                    rating_weights=rating_weights,
                                    group_info=group_info,
                                    raw_floor=RAW_TAG_FLOOR,
                                )
                                new_score_rows.append(
                                    (
                                        hsh,
                                        args.model,
                                        1,
                                        _pack_scores_blob(
                                            sorted_sig,
                                            preds.char_scores,
                                            preds.gen_scores,
                                            preds.rating_scores,
                                        ),
                                    )
                                )
                                verdict = _classify_stage3b_verdict(
                                    p,
                                    sorted_sig,
                                    preds.char_scores,
                                    preds.gen_scores,
                                    preds.rating_scores,
                                    [],
                                    args.gen_threshold,
                                    aspect_ratio=ar,
                                    conservative=conservative,
                                )
                                chunk_results.append((img_id, hsh, verdict))

                    # Stage 3 (Full SigLIP -> EVA02 on uncached thumbnails, sorted sequentially by hash)
                    if needs_full_gpu:
                        needs_full_gpu.sort(key=lambda item: item[1])
                        active_engine = _get_engine()

                        chunk_starts = range(0, len(needs_full_gpu), gpu_chunk_size)
                        next_futs = [
                            (img_id, hsh, ar, pool.submit(_decode_and_prep_siglip, p))
                            for img_id, hsh, p, ar in needs_full_gpu[0:gpu_chunk_size]
                        ]

                        for c_idx in tqdm.tqdm(
                            range(len(chunk_starts)), desc="GPU Inference", leave=False
                        ):
                            decoded = [
                                (img_id, hsh, ar, *fut.result())
                                for img_id, hsh, ar, fut in next_futs
                            ]

                            if c_idx + 1 < len(chunk_starts):
                                n_start = chunk_starts[c_idx + 1]
                                next_futs = [
                                    (img_id, hsh, ar, pool.submit(_decode_and_prep_siglip, p))
                                    for img_id, hsh, p, ar in needs_full_gpu[
                                        n_start : n_start + gpu_chunk_size
                                    ]
                                ]
                            else:
                                next_futs = []

                            siglip_flat: list[np.ndarray] = []
                            valid_dec: list[
                                tuple[int, str, Path, float, list[Image.Image], int, int]
                            ] = []
                            for img_id, hsh, ar, p, pil_frames, sig_arrays in decoded:
                                if not sig_arrays:
                                    chunk_results.append(
                                        (
                                            img_id,
                                            hsh,
                                            TriageVerdict(
                                                p, "ERROR", "Stage 3 (Decode)", "unreadable_thumb"
                                            ),
                                        )
                                    )
                                    continue
                                s_start = len(siglip_flat)
                                siglip_flat.extend(sig_arrays)
                                valid_dec.append(
                                    (img_id, hsh, p, ar, pil_frames, s_start, len(siglip_flat))
                                )

                            if not siglip_flat:
                                continue

                            siglip_out = active_engine.infer_siglip(siglip_flat, args.batch)
                            eva_survivors: list[
                                tuple[int, str, Path, float, list[Image.Image], dict[str, float]]
                            ] = []

                            for img_id, hsh, p, ar, pil_frames, s_start, s_end in valid_dec:
                                fluff_v, sorted_sig = _check_stage3a_siglip_fluff(
                                    p, siglip_out[s_start:s_end]
                                )
                                if not conservative and fluff_v is not None:
                                    total_gpu_evals += 1
                                    new_score_rows.append(
                                        (
                                            hsh,
                                            args.model,
                                            0,
                                            _pack_scores_blob(sorted_sig, {}, {}, {}),
                                        )
                                    )
                                    chunk_results.append((img_id, hsh, fluff_v))
                                else:
                                    eva_survivors.append(
                                        (img_id, hsh, p, ar, pil_frames, sorted_sig)
                                    )

                            if not eva_survivors:
                                continue

                            eva_flat = []
                            eva_slices = []
                            for img_id, hsh, p, ar, pil_frames, sorted_sig in eva_survivors:
                                padded = prep_tagger_pad_uint8(pil_frames)
                                e_start = len(eva_flat)
                                eva_flat.extend(padded)
                                eva_slices.append(
                                    (img_id, hsh, p, ar, sorted_sig, e_start, len(eva_flat))
                                )

                            eva_probs = active_engine.infer_eva02(eva_flat, args.batch)
                            for img_id, hsh, p, ar, sorted_sig, e_start, e_end in eva_slices:
                                total_gpu_evals += 1
                                preds = aggregate_frame_predictions(
                                    eva_probs[e_start:e_end],
                                    active_engine.tagger,
                                    gen_threshold=args.gen_threshold,
                                    char_threshold=args.char_threshold,
                                    rating_weights=rating_weights,
                                    group_info=group_info,
                                    raw_floor=RAW_TAG_FLOOR,
                                )
                                new_score_rows.append(
                                    (
                                        hsh,
                                        args.model,
                                        1,
                                        _pack_scores_blob(
                                            sorted_sig,
                                            preds.char_scores,
                                            preds.gen_scores,
                                            preds.rating_scores,
                                        ),
                                    )
                                )
                                verdict = _classify_stage3b_verdict(
                                    p,
                                    sorted_sig,
                                    preds.char_scores,
                                    preds.gen_scores,
                                    preds.rating_scores,
                                    [],
                                    args.gen_threshold,
                                    aspect_ratio=ar,
                                    conservative=conservative,
                                )
                                chunk_results.append((img_id, hsh, verdict))

                    # Persist newly computed GPU scores even in --dry-run so live/retriage runs are instant
                    if new_score_rows:
                        _save_cached_scores(state_conn, new_score_rows)

                    # Commit chunk verdicts to Postgres & triaged_posts checkpoint
                    now_iso = datetime.now(UTC).isoformat()
                    pg_tag_pairs: set[tuple[int, str]] = set()
                    state_rows: list[tuple[int, str, str, str, str, str]] = []
                    chunk_fluff = 0
                    chunk_comic = 0

                    for img_id, hsh, verdict in chunk_results:
                        total_checked += 1
                        state_rows.append(
                            (img_id, hsh, verdict.category, verdict.stage, verdict.reason, now_iso)
                        )
                        if verdict.category == "KEEP":
                            total_kept += 1
                            continue

                        if verdict.category == "ERROR":
                            total_decode_errors += 1
                            pg_tag_pairs.add((img_id, f"{tag_prefix}:unreadable_thumb"))
                        else:
                            if verdict.category == "FLUFF":
                                total_fluff += 1
                                chunk_fluff += 1
                                base_tag = f"{tag_prefix}:fluff"
                            else:
                                total_comics += 1
                                chunk_comic += 1
                                base_tag = f"{tag_prefix}:comic"

                            pg_tag_pairs.add((img_id, base_tag))
                            if granular_tags:
                                slug = _granular_tag_suffix(verdict.stage)
                                if not base_tag.endswith(f":{slug}"):
                                    pg_tag_pairs.add((img_id, f"{base_tag}_{slug}"[:255]))

                        top_sig = ", ".join(
                            f"{k}={v:.2f}" for k, v in list(verdict.siglip_scores.items())[:3]
                        )
                        top_eva = ", ".join(
                            f"{k}={v:.2f}" for k, v in list(verdict.raw_gen_tags.items())[:6]
                        )
                        sig_part = f" | SigLIP: [{top_sig}]" if top_sig else ""
                        eva_part = f" | EVA02: [{top_eva}]" if top_eva else ""
                        log_f.write(
                            f"[{verdict.category}] ID: {img_id} | Hash: {hsh} | "
                            f"{verdict.stage} | {verdict.reason}{sig_part}{eva_part}\n"
                        )

                    log_f.flush()

                    if not dry_run:
                        if retriage and tag_id_map and chunk_results:
                            eval_ids = [img_id for img_id, _, _ in chunk_results]
                            owned_prefixes = (
                                f"{tag_prefix}:fluff",
                                f"{tag_prefix}:comic",
                                f"{tag_prefix}:unreadable_thumb",
                            )
                            existing_triage_tids = [
                                tid
                                for tname, tid in tag_id_map.items()
                                if tname.startswith(owned_prefixes)
                            ]
                            if existing_triage_tids:
                                pg_cur.execute(
                                    """
                                    DELETE FROM image_tags
                                    WHERE image_id = ANY(%s) AND tag_id = ANY(%s)
                                    RETURNING tag_id
                                    """,
                                    (eval_ids, existing_triage_tids),
                                )
                                affected_tag_ids.update(
                                    int(r[0]) for r in pg_cur.fetchall() if r[0] is not None
                                )

                        if pg_tag_pairs:
                            ensure_tags_in_db(
                                pg_cur, {t_name for _, t_name in pg_tag_pairs}, tag_id_map
                            )
                            pg_records = [
                                (img_id, tag_id_map[t_name]) for img_id, t_name in pg_tag_pairs
                            ]
                            affected_tag_ids.update(tid for _, tid in pg_records)
                            psycopg2.extras.execute_values(
                                pg_cur,
                                "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
                                pg_records,
                                page_size=10000,
                            )

                        if retriage or pg_tag_pairs:
                            pg_conn.commit()

                        if state_rows:
                            state_conn.executemany(
                                """
                                INSERT INTO triaged_posts (
                                    image_id, image_hash, category, stage, reason, checked_at
                                ) VALUES (?, ?, ?, ?, ?, ?)
                                ON CONFLICT(image_id) DO UPDATE SET
                                    category = excluded.category,
                                    stage = excluded.stage,
                                    reason = excluded.reason,
                                    checked_at = excluded.checked_at
                                """,
                                state_rows,
                            )
                            state_conn.commit()

                    print(
                        f"  -> Chunk done: {len(chunk_results):,} evaluated "
                        f"({chunk_cache_hits:,} cached, {len(new_score_rows):,} GPU) | "
                        f"Fluff: {chunk_fluff:,} | Comic: {chunk_comic:,}"
                    )

                    if limit and total_checked >= limit:
                        print(f"\n[INFO] Reached --limit {limit:,}.")
                        break
    finally:
        if affected_tag_ids and not dry_run:
            rollback_if_aborted(pg_conn)
            print(
                f"\nRecalculating tag usage counts for {len(affected_tag_ids):,} triage tag(s)..."
            )
            with pg_conn.cursor() as pg_cur:
                recalculate_tag_counts(pg_cur, affected_tag_ids, prune_orphans=True)
            pg_conn.commit()
        pg_conn.close()
        state_conn.close()

    mode_word = "DRY RUN" if dry_run else "TAGGED"
    print(
        f"\n[✓] triage-db complete ({mode_word}): {total_checked:,} checked "
        f"({total_cache_hits:,} cached, {total_gpu_evals:,} GPU) | "
        f"Kept: {total_kept:,} | Comics: {total_comics:,} | Fluff: {total_fluff:,} | "
        f"Unreadable thumbs: {total_decode_errors:,} | Missing thumbs: {total_missing_thumbs:,}"
    )
    print(f"[INFO] Report log: {log_path.resolve()}")
