"""Retroactive database repair utility for Shimmie2 PostgreSQL and local SQLite state DBs."""

import re
import sqlite3
from urllib.parse import urlparse

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import CACHE_PATH, STAGING_STATE_DB_PATH, TIMELINE_DB_PATH, resolve_log_path
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    load_char_and_artist_maps,
    load_rating_weights,
    recalculate_tag_counts,
)
from functions.source_resolver import (
    convert_cdn_url,
    get_source_score,
    is_recognized_prefix,
    looks_like_yyyymmdd,
)
from functions.tags_curation import is_real_content_tag
from tools.dedup_db import DHASH_INDEX_PATH
from tools.importer import _resolve_user_id
from tools.triage import TRUSTED_BOORU_TAGS
from tools.triage_db import TRIAGE_DB_STATE_PATH

ALL_REPAIR_STEPS = (
    "pixiv-sources",
    "sparse-ratings",
    "counts",
    "lint-tags",
    "prune-caches",
    "staging-state",
    "posts-cache",
)

LINT_CENSOR_TAGS = (
    "censored",
    "mosaic_censoring",
    "bar_censor",
    "blur_censor",
    "light_censor",
    "heart_censor",
    "novelty_censor",
)

OLD_BARE_PIXIV_RE = re.compile(r"(?:^|[/\\])(\d{5,12})_\d{1,3}(?:[_.\s-]|$)")
EXPLICIT_PIXIV_NAME_RE = re.compile(
    r"(?:(?:^|[/\\])\d{5,9}_p\d{1,3}(?:[_.\s-]|$)|pixiv)", re.IGNORECASE
)
PIXIV_ARTWORK_URL_RE = re.compile(r"^https?://(?:www\.)?pixiv\.net/(?:en/)?artworks/(\d+)/?$")

NON_PIXIV_PLATFORM_TAGS = {
    "paid_reward",
    "fanbox",
    "fantia",
    "patreon",
    "twitter",
    "skeb",
    "inkbunny",
    "furaffinity",
    "gumroad",
    "subscribestar",
    "boosty",
    "bluesky",
    "misskey",
    "baraag",
    "pawoo",
    "booth",
}
DIRECT_CREATOR_DOMAINS = (
    "fanbox.cc",
    "fantia.jp",
    "patreon.com",
    "pawchive.pw",
    "x.com",
    "twitter.com",
    "twimg.com",
    "skeb.jp",
    "furaffinity.net",
    "inkbunny.net",
    "misskey.io",
    "nijie.info",
    "baraag.net",
    "pawoo.net",
    "tumblr.com",
)


def _is_direct_creator_url(url: str) -> bool:
    low = url.strip().lower()
    if not low:
        return False
    try:
        host = (urlparse(low if "://" in low else f"https://{low}").hostname or "").rstrip(".")
    except ValueError:
        return False
    if not host:
        return False
    if host.startswith("kemono.") or ".kemono." in host:
        return True
    return any(host == dom or host.endswith(f".{dom}") for dom in DIRECT_CREATOR_DOMAINS)


def _load_non_pixiv_timeline_sources() -> dict[str, str]:
    """Loads {md5: source_url} from timeline_index.db for non-Pixiv URLs."""
    if not TIMELINE_DB_PATH.is_file():
        return {}
    mapping: dict[str, str] = {}
    with sqlite3.connect(TIMELINE_DB_PATH) as conn:
        for md5, src in conn.execute(
            "SELECT md5, source_url FROM timeline_items WHERE source_url != ''"
        ):
            if not md5 or not src:
                continue
            clean_src = convert_cdn_url(src.strip())
            if "pixiv.net" in clean_src.lower():
                continue
            key = md5.strip().lower()
            prev = mapping.get(key)
            if prev is None or get_source_score(clean_src) < get_source_score(prev):
                mapping[key] = clean_src
    return mapping


def _repair_pixiv_sources(
    pg_conn,
    user_id: int,
    dry_run: bool,
    log_f,
) -> tuple[int, int]:
    """Repairs fabricated Pixiv URLs in Postgres images.source, source:* tags, and posts_cache.db."""
    print("\n=== Step 1: Repairing Fabricated Pixiv Sources ===")
    timeline_sources = _load_non_pixiv_timeline_sources()
    print(f"[INFO] Loaded {len(timeline_sources):,} non-Pixiv source URLs from timeline_index.db.")

    replaced_count = 0
    cleared_count = 0
    affected_tag_ids: set[int] = set()
    cache_source_updates: list[tuple[str, str]] = []

    with pg_conn.cursor() as read_cur, pg_conn.cursor() as write_cur:
        read_cur.execute("SELECT to_regclass('public.source_histories')")
        has_src_hist = bool((row := read_cur.fetchone()) and row[0] is not None)

        tag_id_map: dict[str, int] = {}
        last_id = 0
        chunk_size = 5000

        with tqdm.tqdm(desc="Scanning Pixiv sources", unit="post") as pbar:
            while True:
                read_cur.execute(
                    """
                    SELECT id, hash, COALESCE(filename, ''), source
                    FROM images
                    WHERE id > %s
                      AND source LIKE 'https://www.pixiv.net/en/artworks/%%'
                    ORDER BY id ASC
                    LIMIT %s
                    """,
                    (last_id, chunk_size),
                )
                rows = read_cur.fetchall()
                if not rows:
                    break
                last_id = int(rows[-1][0])
                pbar.update(len(rows))

                suspects: list[tuple[int, str, str, str, bool, bool, str | None]] = []
                for img_id, raw_hash, filename, src in rows:
                    if EXPLICIT_PIXIV_NAME_RE.search(filename):
                        continue
                    url_m = PIXIV_ARTWORK_URL_RE.match(src.strip())
                    if not url_m:
                        continue
                    pixiv_id = url_m.group(1)
                    hsh = (raw_hash or "").strip().lower()

                    bare_m = OLD_BARE_PIXIV_RE.search(filename)
                    matches_bare = bool(bare_m and bare_m.group(1) == pixiv_id)
                    impossible_id = len(pixiv_id) > 9 or looks_like_yyyymmdd(pixiv_id)
                    tl_src = timeline_sources.get(hsh)

                    if matches_bare or impossible_id or tl_src:
                        suspects.append(
                            (
                                int(img_id),
                                hsh,
                                filename,
                                src.strip(),
                                matches_bare,
                                impossible_id,
                                tl_src,
                            )
                        )

                if not suspects:
                    continue

                suspect_ids = [s[0] for s in suspects]
                read_cur.execute(
                    """
                    SELECT it.image_id, t.id, t.tag
                    FROM image_tags it
                    JOIN tags t ON t.id = it.tag_id
                    WHERE it.image_id = ANY(%s)
                    """,
                    (suspect_ids,),
                )
                tags_by_img: dict[int, list[tuple[int, str]]] = {}
                for iid, tid, tag_name in read_cur.fetchall():
                    tags_by_img.setdefault(int(iid), []).append((int(tid), tag_name))

                hist_by_img: dict[int, list[str]] = {}
                if has_src_hist:
                    read_cur.execute(
                        """
                        SELECT image_id, source
                        FROM source_histories
                        WHERE image_id = ANY(%s)
                          AND source IS NOT NULL
                          AND BTRIM(source) != ''
                        ORDER BY id DESC
                        """,
                        (suspect_ids,),
                    )
                    for iid, h_src in read_cur.fetchall():
                        hist_by_img.setdefault(int(iid), []).append(h_src.strip())

                source_updates: list[tuple[int, str | None]] = []
                hist_inserts: list[tuple[int, int, str, str]] = []
                tags_to_remove: list[tuple[int, int]] = []
                tags_to_add: list[tuple[int, str]] = []

                for (
                    img_id,
                    hsh,
                    filename,
                    cur_src,
                    matches_bare,
                    impossible_id,
                    tl_src,
                ) in suspects:
                    img_tag_pairs = tags_by_img.get(img_id, [])
                    tag_names_lower = {t.lower() for _, t in img_tag_pairs}

                    has_trusted_booru = any(bt in tag_names_lower for bt in TRUSTED_BOORU_TAGS)
                    has_pixiv_tag = "pixiv" in tag_names_lower or "site:pixiv" in tag_names_lower
                    has_non_pixiv_platform = bool(tag_names_lower & NON_PIXIV_PLATFORM_TAGS)

                    if (has_trusted_booru or has_pixiv_tag) and not tl_src and not impossible_id:
                        continue

                    bogus_source_tag_id: int | None = None
                    replacements: set[str] = set()
                    if tl_src:
                        replacements.add(tl_src)

                    for tid, t_name in img_tag_pairs:
                        low = t_name.lower()
                        if low == f"source:{cur_src.lower()}":
                            bogus_source_tag_id = tid
                        elif low.startswith("source:") and len(t_name) > 7:
                            cand = convert_cdn_url(t_name.split(":", 1)[1].strip())
                            if (
                                cand
                                and cand.lower() != cur_src.lower()
                                and "pixiv.net" not in cand.lower()
                            ):
                                replacements.add(cand)

                    for h_src in hist_by_img.get(img_id, ()):
                        cand = convert_cdn_url(h_src)
                        if (
                            cand
                            and cand.lower() != cur_src.lower()
                            and "pixiv.net" not in cand.lower()
                        ):
                            replacements.add(cand)

                    best_rep = (
                        min(replacements, key=lambda u: (get_source_score(u), u))[:255]
                        if replacements
                        else None
                    )

                    if best_rep and (
                        tl_src
                        or impossible_id
                        or has_non_pixiv_platform
                        or _is_direct_creator_url(best_rep)
                    ):
                        replaced_count += 1
                        source_updates.append((img_id, best_rep))
                        hist_inserts.append((img_id, user_id, "127.0.0.1", best_rep))
                        if bogus_source_tag_id is not None:
                            tags_to_remove.append((img_id, bogus_source_tag_id))
                            affected_tag_ids.add(bogus_source_tag_id)
                        new_src_tag = f"source:{best_rep}"[:255]
                        if new_src_tag.lower() not in tag_names_lower:
                            tags_to_add.append((img_id, new_src_tag))
                        cache_source_updates.append((best_rep, hsh))
                        log_f.write(
                            f"[PIXIV_REPLACE] ID: {img_id} | file={filename} | {cur_src} -> {best_rep}\n"
                        )
                    elif impossible_id or (matches_bare and has_non_pixiv_platform):
                        cleared_count += 1
                        source_updates.append((img_id, None))
                        if bogus_source_tag_id is not None:
                            tags_to_remove.append((img_id, bogus_source_tag_id))
                            affected_tag_ids.add(bogus_source_tag_id)
                        cache_source_updates.append(("", hsh))
                        log_f.write(
                            f"[PIXIV_CLEAR] ID: {img_id} | file={filename} | cleared {cur_src}\n"
                        )

                if not dry_run and source_updates:
                    psycopg2.extras.execute_values(
                        write_cur,
                        """
                        UPDATE images AS i
                        SET source = v.new_source
                        FROM (VALUES %s) AS v(id, new_source)
                        WHERE i.id = v.id
                        """,
                        source_updates,
                        page_size=5000,
                    )
                    if has_src_hist and hist_inserts:
                        psycopg2.extras.execute_values(
                            write_cur,
                            "INSERT INTO source_histories (image_id, user_id, user_ip, source) VALUES %s",
                            hist_inserts,
                            page_size=5000,
                        )
                    if tags_to_remove:
                        write_cur.execute(
                            "CREATE TEMP TABLE tmp_rep_del (img_id INT, tag_id INT) ON COMMIT DROP"
                        )
                        psycopg2.extras.execute_values(
                            write_cur,
                            "INSERT INTO tmp_rep_del VALUES %s",
                            tags_to_remove,
                            page_size=10000,
                        )
                        write_cur.execute("""
                            DELETE FROM image_tags
                            USING tmp_rep_del
                            WHERE image_tags.image_id = tmp_rep_del.img_id
                              AND image_tags.tag_id = tmp_rep_del.tag_id
                        """)
                    if tags_to_add:
                        ensure_tags_in_db(write_cur, {t for _, t in tags_to_add}, tag_id_map)
                        add_pairs = [(iid, tag_id_map[t]) for iid, t in tags_to_add]
                        affected_tag_ids.update(tid for _, tid in add_pairs)
                        psycopg2.extras.execute_values(
                            write_cur,
                            "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
                            add_pairs,
                            page_size=10000,
                        )
                    pg_conn.commit()

        if not dry_run and affected_tag_ids:
            recalculate_tag_counts(write_cur, affected_tag_ids, prune_orphans=True)
            pg_conn.commit()

    if not dry_run and cache_source_updates and CACHE_PATH.is_file():
        with sqlite3.connect(CACHE_PATH) as cconn:
            cconn.executemany(
                "UPDATE posts SET source = ? WHERE md5 = ? AND source LIKE 'https://www.pixiv.net/en/artworks/%'",
                cache_source_updates,
            )
            cconn.commit()

    print(
        f"  -> Replaced {replaced_count:,} fabricated Pixiv URL(s), cleared {cleared_count:,} unrecoverable fake(s)."
    )
    return replaced_count, cleared_count


def _get_cache_safe_hashes(md5_list: list[str]) -> set[str]:
    """Returns MD5s explicitly rated safe in posts_cache.db with real general tags."""
    if not md5_list or not CACHE_PATH.is_file():
        return set()
    safe_set: set[str] = set()
    with sqlite3.connect(CACHE_PATH) as conn:
        for i in range(0, len(md5_list), 999):
            chunk = md5_list[i : i + 999]
            placeholders = ",".join(["?"] * len(chunk))
            for md5, rating, gen in conn.execute(
                f"SELECT md5, rating, general FROM posts WHERE md5 IN ({placeholders})",
                chunk,
            ):
                r_low = (rating or "").strip().lower()
                if r_low in {"s", "g", "safe", "general"} and gen and gen.strip() != "tagme":
                    safe_set.add(md5.strip().lower())
    return safe_set


def _repair_sparse_ratings(
    pg_conn,
    smax: int,
    dry_run: bool,
    log_f,
) -> int:
    """Reverts false 's' ratings back to '?' on sparse non-trusted-booru posts."""
    print(f"\n=== Step 2: Repairing Sparse False-'s' Ratings (smax={smax}) ===")
    rating_map = load_rating_weights(require_file=True)
    reverted_count = 0

    with pg_conn.cursor() as read_cur, pg_conn.cursor() as write_cur:
        read_cur.execute("SELECT id FROM tags WHERE tag = ANY(%s)", (list(TRUSTED_BOORU_TAGS),))
        trusted_booru_ids = [int(r[0]) for r in read_cur.fetchall()]

        last_id = 0
        chunk_size = 5000

        with tqdm.tqdm(desc="Auditing non-booru 's' posts", unit="post") as pbar:
            while True:
                if trusted_booru_ids:
                    read_cur.execute(
                        """
                        WITH batch AS (
                            SELECT i.id, i.hash
                            FROM images i
                            WHERE i.id > %s
                              AND i.rating = 's'
                              AND NOT EXISTS (
                                  SELECT 1 FROM image_tags it_b
                                  WHERE it_b.image_id = i.id
                                    AND it_b.tag_id = ANY(%s)
                              )
                            ORDER BY i.id ASC
                            LIMIT %s
                        )
                        SELECT b.id, b.hash, array_agg(t.tag)
                        FROM batch b
                        LEFT JOIN image_tags it ON it.image_id = b.id
                        LEFT JOIN tags t ON t.id = it.tag_id
                        GROUP BY b.id, b.hash
                        ORDER BY b.id ASC
                        """,
                        (last_id, trusted_booru_ids, chunk_size),
                    )
                else:
                    read_cur.execute(
                        """
                        WITH batch AS (
                            SELECT i.id, i.hash
                            FROM images i
                            WHERE i.id > %s
                              AND i.rating = 's'
                            ORDER BY i.id ASC
                            LIMIT %s
                        )
                        SELECT b.id, b.hash, array_agg(t.tag)
                        FROM batch b
                        LEFT JOIN image_tags it ON it.image_id = b.id
                        LEFT JOIN tags t ON t.id = it.tag_id
                        GROUP BY b.id, b.hash
                        ORDER BY b.id ASC
                        """,
                        (last_id, chunk_size),
                    )

                rows = read_cur.fetchall()
                if not rows:
                    break
                last_id = int(rows[-1][0])
                pbar.update(len(rows))

                candidates: list[tuple[int, str, int, int, bool]] = []
                for img_id, raw_hash, raw_tags in rows:
                    total_score = 0
                    real_tag_count = 0
                    has_tagme = False

                    for tag in raw_tags or ():
                        if not tag:
                            continue
                        low = tag.lower()
                        if low == "tagme":
                            has_tagme = True
                        if not is_real_content_tag(tag):
                            continue
                        real_tag_count += 1
                        if is_recognized_prefix(tag):
                            continue
                        w = rating_map.get(low)
                        if w is None:
                            continue
                        if w == 1 and total_score == 0:
                            total_score = 1
                        elif w > 1:
                            total_score += w

                    if total_score <= smax and (has_tagme or real_tag_count < 15):
                        candidates.append(
                            (
                                int(img_id),
                                (raw_hash or "").strip().lower(),
                                total_score,
                                real_tag_count,
                                has_tagme,
                            )
                        )

                if not candidates:
                    continue

                cache_safe = _get_cache_safe_hashes([c[1] for c in candidates])
                to_revert = [c for c in candidates if c[1] not in cache_safe]
                if not to_revert:
                    continue

                for img_id, hsh, score, cnt, has_tm in to_revert:
                    log_f.write(
                        f"[RATING_REVERT] ID: {img_id} | Hash: {hsh} | 's' -> '?' "
                        f"(score={score}, real_tags={cnt}, tagme={has_tm})\n"
                    )

                reverted_count += len(to_revert)
                if not dry_run:
                    write_cur.execute(
                        "UPDATE images SET rating = '?' WHERE id = ANY(%s) AND rating = 's'",
                        ([c[0] for c in to_revert],),
                    )
                    pg_conn.commit()

    print(f"  -> Reverted {reverted_count:,} sparse post(s) from 's' back to '?'.")
    return reverted_count


def _repair_counts(pg_conn, dry_run: bool, log_f) -> tuple[int, int, int]:
    """Reconciles drifted tags.count, prunes 0-count orphan tags, and syncs pools.posts."""
    print("\n=== Step 3: Reconciling Tag & Pool Counts ===")
    with pg_conn.cursor() as cur:
        cur.execute("""
            WITH actual AS (
                SELECT tag_id, COUNT(*)::INT AS cnt
                FROM image_tags
                GROUP BY tag_id
            ),
            diff AS (
                SELECT t.id, t.tag, t.count AS old_cnt, COALESCE(a.cnt, 0) AS new_cnt
                FROM tags t
                LEFT JOIN actual a ON a.tag_id = t.id
                WHERE t.count IS DISTINCT FROM COALESCE(a.cnt, 0)
            )
            SELECT COUNT(*), COUNT(*) FILTER (WHERE new_cnt <= 0)
            FROM diff
        """)
        tag_drifted, new_orphans = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM tags WHERE count <= 0")
        existing_orphans = int(cur.fetchone()[0])

        pool_drifted = 0
        cur.execute("SELECT to_regclass('public.pool_images')")
        has_pools = bool((row := cur.fetchone()) and row[0] is not None)
        if has_pools:
            cur.execute("""
                SELECT COUNT(*)
                FROM pools p
                WHERE p.posts IS DISTINCT FROM (
                    SELECT COUNT(*) FROM pool_images pi WHERE pi.pool_id = p.id
                )
            """)
            pool_drifted = int(cur.fetchone()[0])

        log_f.write(
            f"[COUNTS] drifted_tags={tag_drifted:,}, existing_orphans={existing_orphans:,}, "
            f"new_orphans={new_orphans:,}, drifted_pools={pool_drifted:,}\n"
        )

        if not dry_run:
            if tag_drifted:
                print(f"  -> Updating {tag_drifted:,} drifted tag count(s)...")
                cur.execute("""
                    WITH actual AS (
                        SELECT tag_id, COUNT(*)::INT AS cnt
                        FROM image_tags
                        GROUP BY tag_id
                    ),
                    diff AS (
                        SELECT t.id, COALESCE(a.cnt, 0) AS new_cnt
                        FROM tags t
                        LEFT JOIN actual a ON a.tag_id = t.id
                        WHERE t.count IS DISTINCT FROM COALESCE(a.cnt, 0)
                    )
                    UPDATE tags AS t
                    SET count = d.new_cnt
                    FROM diff d
                    WHERE t.id = d.id
                """)
            if existing_orphans or new_orphans:
                cur.execute("DELETE FROM tags WHERE count <= 0")
            if has_pools and pool_drifted:
                print(f"  -> Updating {pool_drifted:,} drifted pool count(s)...")
                cur.execute("""
                    UPDATE pools AS p
                    SET posts = sub.cnt, lastupdated = CURRENT_TIMESTAMP
                    FROM (
                        SELECT p2.id, COUNT(pi.image_id)::INT AS cnt
                        FROM pools p2
                        LEFT JOIN pool_images pi ON pi.pool_id = p2.id
                        GROUP BY p2.id
                    ) sub
                    WHERE p.id = sub.id
                      AND p.posts IS DISTINCT FROM sub.cnt
                """)
            pg_conn.commit()

    total_orphans = existing_orphans + new_orphans
    print(
        f"  -> Drifted tags: {tag_drifted:,} | Orphan tags to prune: {total_orphans:,} | "
        f"Drifted pools: {pool_drifted:,}"
    )
    return int(tag_drifted), int(total_orphans), int(pool_drifted)


def _repair_staging_state(dry_run: bool, log_f) -> int:
    """Recomputes under-counted completed_units.files_count from staged_files (never shrinks pruned rows)."""
    print("\n=== Step 6: Repairing staging_state.db Cumulative Counts ===")
    if not STAGING_STATE_DB_PATH.is_file():
        print(f"  -> Skipped ({STAGING_STATE_DB_PATH} not found).")
        return 0

    updated = 0
    with sqlite3.connect(STAGING_STATE_DB_PATH) as conn:
        rows = conn.execute("""
            SELECT cu.unit_path, cu.files_count, COUNT(DISTINCT sf.original_path) AS actual_cnt
            FROM completed_units cu
            JOIN staged_files sf
              ON sf.unit_path = cu.unit_path AND sf.staged_path != ''
            GROUP BY cu.unit_path, cu.files_count
            HAVING COUNT(DISTINCT sf.original_path) > cu.files_count
        """).fetchall()

        for unit_path, old_cnt, actual_cnt in rows:
            log_f.write(
                f"[STAGING_STATE] {unit_path} | files_count: {old_cnt:,} -> {actual_cnt:,}\n"
            )
        updated = len(rows)

        if not dry_run and rows:
            conn.executemany(
                "UPDATE completed_units SET files_count = ? WHERE unit_path = ?",
                [(int(actual_cnt), unit_path) for unit_path, _, actual_cnt in rows],
            )
            conn.commit()

    print(f"  -> Fixed {updated:,} under-counted completed_units row(s).")
    return updated


def _repair_posts_cache(dry_run: bool, no_vacuum: bool, log_f) -> int:
    """Removes empty stub rows from database/posts_cache.db."""
    print("\n=== Step 7: Cleaning Empty Stubs in posts_cache.db ===")
    if not CACHE_PATH.is_file():
        print(f"  -> Skipped ({CACHE_PATH} not found).")
        return 0

    where_sql = """
        WHERE COALESCE(TRIM(rating), '') IN ('', '?')
          AND COALESCE(TRIM(source), '') = ''
          AND COALESCE(TRIM(general), '') IN ('', 'tagme')
          AND COALESCE(TRIM(character), '') = ''
          AND COALESCE(TRIM(artist), '') = ''
          AND COALESCE(TRIM(series), '') = ''
    """
    size_before = CACHE_PATH.stat().st_size
    with sqlite3.connect(CACHE_PATH) as conn:
        stub_count = int(conn.execute(f"SELECT COUNT(*) FROM posts {where_sql}").fetchone()[0])
        log_f.write(f"[POSTS_CACHE] empty_stubs={stub_count:,}\n")

        if not dry_run and stub_count:
            conn.execute(f"DELETE FROM posts {where_sql}")
            conn.commit()
            if not no_vacuum:
                print("  -> Running VACUUM on posts_cache.db...")
                conn.execute("VACUUM")

    if not dry_run and stub_count:
        size_after = CACHE_PATH.stat().st_size
        print(
            f"  -> Deleted {stub_count:,} empty stub row(s) "
            f"({size_before / 1_048_576:.2f} MB -> {size_after / 1_048_576:.2f} MB)."
        )
    else:
        print(f"  -> Found {stub_count:,} empty stub row(s).")
    return stub_count


def _lint_tags(
    pg_conn,
    user_id: int,
    dry_run: bool,
    log_f,
    *,
    trust_earliest: bool = False,
) -> dict[str, int]:
    """Audits mutually exclusive tag contradictions and fixes unambiguous censor merges."""
    mode_note = " (trust-earliest enabled)" if trust_earliest else ""
    print(f"\n=== Step 4: Linting Contradictory Tags{mode_note} ===")
    counts = {
        "censor_autofix": 0,
        "censor_review": 0,
        "solo_conflict": 0,
        "color_conflict": 0,
        "rating_conflict": 0,
    }
    censor_list = list(LINT_CENSOR_TAGS)

    with pg_conn.cursor() as cur:
        # 1. Uncensored vs censored (excluding partially_censored)
        cur.execute("SELECT to_regclass('public.tag_histories')")
        has_hist = bool((r := cur.fetchone()) and r[0] is not None)

        if has_hist:
            censor_set = set(LINT_CENSOR_TAGS)
            strip_censored_ids: list[int] = []
            strip_uncensored_ids: list[int] = []

            if trust_earliest:
                cur.execute(
                    """
                    WITH conflicts AS (
                        SELECT DISTINCT it1.image_id
                        FROM image_tags it1
                        JOIN tags t1 ON t1.id = it1.tag_id AND t1.tag = 'uncensored'
                        JOIN image_tags it2 ON it2.image_id = it1.image_id
                        JOIN tags t2 ON t2.id = it2.tag_id AND t2.tag = ANY(%s)
                        WHERE NOT EXISTS (
                            SELECT 1
                            FROM image_tags it_p
                            JOIN tags t_p ON t_p.id = it_p.tag_id
                            WHERE it_p.image_id = it1.image_id
                              AND t_p.tag = 'partially_censored'
                        )
                    )
                    SELECT
                        c.image_id,
                        array_agg(LOWER(th.tags) ORDER BY th.id ASC)
                            FILTER (WHERE th.tags IS NOT NULL)
                    FROM conflicts c
                    LEFT JOIN tag_histories th ON th.image_id = c.image_id
                    GROUP BY c.image_id
                    """,
                    (censor_list,),
                )
                for img_id, hist_list in cur.fetchall():
                    iid = int(img_id)
                    action: str | None = None
                    for tag_str in hist_list or ():
                        tset = set(tag_str.split())
                        had_unc = "uncensored" in tset
                        had_cen = not tset.isdisjoint(censor_set)
                        if had_unc and had_cen:
                            # First censor state was already conflicted — do not guess
                            break
                        if had_unc:
                            action = "strip_censored"
                            break
                        if had_cen:
                            action = "strip_uncensored"
                            break

                    if action == "strip_censored":
                        strip_censored_ids.append(iid)
                        log_f.write(
                            f"[LINT_CENSOR_FIX] post={iid} action=strip_censored (earliest)\n"
                        )
                    elif action == "strip_uncensored":
                        strip_uncensored_ids.append(iid)
                        log_f.write(
                            f"[LINT_CENSOR_FIX] post={iid} action=strip_uncensored (earliest)\n"
                        )
                    else:
                        counts["censor_review"] += 1
                        log_f.write(f"[LINT_CENSOR_REVIEW] post={iid}\n")
            else:
                cur.execute(
                    """
                    WITH conflicts AS (
                        SELECT DISTINCT it1.image_id
                        FROM image_tags it1
                        JOIN tags t1 ON t1.id = it1.tag_id AND t1.tag = 'uncensored'
                        JOIN image_tags it2 ON it2.image_id = it1.image_id
                        JOIN tags t2 ON t2.id = it2.tag_id AND t2.tag = ANY(%s)
                        WHERE NOT EXISTS (
                            SELECT 1
                            FROM image_tags it_p
                            JOIN tags t_p ON t_p.id = it_p.tag_id
                            WHERE it_p.image_id = it1.image_id
                              AND t_p.tag = 'partially_censored'
                        )
                    )
                    SELECT
                        c.image_id,
                        latest.user_ip,
                        lower(prev.tags)
                    FROM conflicts c
                    LEFT JOIN LATERAL (
                        SELECT id, user_ip
                        FROM tag_histories
                        WHERE image_id = c.image_id
                        ORDER BY id DESC
                        LIMIT 1
                    ) latest ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT tags
                        FROM tag_histories
                        WHERE image_id = c.image_id AND id < latest.id
                        ORDER BY id DESC
                        LIMIT 1
                    ) prev ON latest.id IS NOT NULL
                    """,
                    (censor_list,),
                )
                for img_id, latest_ip, prev_tags in cur.fetchall():
                    iid = int(img_id)
                    if latest_ip == "127.0.0.1" and prev_tags:
                        prev_set = set(prev_tags.split())
                        had_unc = "uncensored" in prev_set
                        had_cen = not prev_set.isdisjoint(censor_set)
                        if had_unc and not had_cen:
                            strip_censored_ids.append(iid)
                            log_f.write(f"[LINT_CENSOR_FIX] post={iid} action=strip_censored\n")
                            continue
                        if had_cen and not had_unc:
                            strip_uncensored_ids.append(iid)
                            log_f.write(f"[LINT_CENSOR_FIX] post={iid} action=strip_uncensored\n")
                            continue
                    counts["censor_review"] += 1
                    log_f.write(f"[LINT_CENSOR_REVIEW] post={iid}\n")

            counts["censor_autofix"] = len(strip_censored_ids) + len(strip_uncensored_ids)
            if not dry_run and counts["censor_autofix"]:
                if strip_censored_ids:
                    cur.execute(
                        """
                        DELETE FROM image_tags it
                        USING tags t
                        WHERE it.tag_id = t.id
                          AND it.image_id = ANY(%s)
                          AND t.tag = ANY(%s)
                        """,
                        (strip_censored_ids, censor_list),
                    )
                if strip_uncensored_ids:
                    cur.execute(
                        """
                        DELETE FROM image_tags it
                        USING tags t
                        WHERE it.tag_id = t.id
                          AND it.image_id = ANY(%s)
                          AND t.tag = 'uncensored'
                        """,
                        (strip_uncensored_ids,),
                    )

                fixed_ids = strip_censored_ids + strip_uncensored_ids
                cur.execute(
                    """
                    SELECT it.image_id, string_agg(t.tag, ' ' ORDER BY t.tag)
                    FROM image_tags it
                    JOIN tags t ON t.id = it.tag_id
                    WHERE it.image_id = ANY(%s)
                    GROUP BY it.image_id
                    """,
                    (fixed_ids,),
                )
                hist_rows = [
                    (int(iid), user_id, "127.0.0.1", tag_str)
                    for iid, tag_str in cur.fetchall()
                    if tag_str
                ]
                if hist_rows:
                    psycopg2.extras.execute_values(
                        cur,
                        "INSERT INTO tag_histories (image_id, user_id, user_ip, tags) VALUES %s",
                        hist_rows,
                        page_size=5000,
                    )

                cur.execute(
                    "SELECT id FROM tags WHERE tag = ANY(%s)",
                    (["uncensored", *censor_list],),
                )
                recalculate_tag_counts(
                    cur, [int(r[0]) for r in cur.fetchall()], prune_orphans=False
                )
                pg_conn.commit()

        # 2. Solo / gender contradictions (audit-only)
        for tag_a, tag_b in (
            ("1girl", "solo_male"),
            ("1boy", "solo_female"),
            ("solo", "2girls"),
            ("solo", "2boys"),
        ):
            cur.execute(
                """
                SELECT it1.image_id
                FROM image_tags it1
                JOIN tags t1 ON t1.id = it1.tag_id AND t1.tag = %s
                JOIN image_tags it2 ON it2.image_id = it1.image_id
                JOIN tags t2 ON t2.id = it2.tag_id AND t2.tag = %s
                """,
                (tag_a, tag_b),
            )
            for (iid,) in cur.fetchall():
                counts["solo_conflict"] += 1
                log_f.write(f"[LINT_SOLO_CONFLICT] post={iid} pair={tag_a}+{tag_b}\n")

        # 3. Monochrome vs colored (audit-only)
        cur.execute(
            """
            SELECT DISTINCT it1.image_id
            FROM image_tags it1
            JOIN tags t1 ON t1.id = it1.tag_id AND t1.tag = 'monochrome'
            JOIN image_tags it2 ON it2.image_id = it1.image_id
            JOIN tags t2 ON t2.id = it2.tag_id AND t2.tag IN ('colored', 'full_color')
            """
        )
        for (iid,) in cur.fetchall():
            counts["color_conflict"] += 1
            log_f.write(f"[LINT_COLOR_CONFLICT] post={iid}\n")

        # 4. Explicit-weight tags on rating='s' posts (audit-only)
        rating_map = load_rating_weights(require_file=False)
        explicit_tags = [t for t, w in rating_map.items() if w > 250]
        if explicit_tags:
            cur.execute(
                """
                SELECT DISTINCT i.id, t.tag
                FROM images i
                JOIN image_tags it ON it.image_id = i.id
                JOIN tags t ON t.id = it.tag_id
                WHERE i.rating = 's'
                  AND t.tag = ANY(%s)
                ORDER BY i.id ASC
                """,
                (explicit_tags,),
            )
            seen_rating_ids: set[int] = set()
            for iid, tname in cur.fetchall():
                iid_int = int(iid)
                seen_rating_ids.add(iid_int)
                log_f.write(f"[LINT_RATING_CONFLICT] post={iid_int} rating=s tag={tname}\n")
            counts["rating_conflict"] = len(seen_rating_ids)

    fix_lbl = "auto-fixable" if dry_run else "fixed"
    print(
        f"  -> Censor conflicts: {counts['censor_autofix']:,} {fix_lbl}, "
        f"{counts['censor_review']:,} manual review | "
        f"Solo clashes: {counts['solo_conflict']:,} | "
        f"Monochrome/color: {counts['color_conflict']:,} | "
        f"Safe w/ explicit tag: {counts['rating_conflict']:,}"
    )
    return counts


def _prune_caches(pg_conn, dry_run: bool, no_vacuum: bool, log_f) -> None:
    """Prunes deleted post rows from SQLite caches and canonicalizes stale timeline_index.db artists."""
    print("\n=== Step 5: Pruning Stale SQLite Cache Rows & Normalizing Timeline Artists ===")
    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, hash FROM images")
        live_ids: set[int] = set()
        live_hashes: set[str] = set()
        for iid, hsh in cur.fetchall():
            live_ids.add(int(iid))
            if hsh:
                live_hashes.add(str(hsh).strip().lower())

    # 1. triage_db_state.db
    if TRIAGE_DB_STATE_PATH.is_file():
        size_before = TRIAGE_DB_STATE_PATH.stat().st_size
        with sqlite3.connect(TRIAGE_DB_STATE_PATH) as conn:
            dead_tp = [
                int(r[0])
                for r in conn.execute("SELECT image_id FROM triaged_posts")
                if int(r[0]) not in live_ids
            ]
            dead_sc = [
                str(r[0])
                for r in conn.execute("SELECT DISTINCT image_hash FROM triage_scores")
                if str(r[0]).lower() not in live_hashes
            ]
            log_f.write(
                f"[PRUNE_TRIAGE_DB] dead_triaged_posts={len(dead_tp):,}, "
                f"dead_triage_scores={len(dead_sc):,}\n"
            )
            if not dry_run and (dead_tp or dead_sc):
                for i in range(0, len(dead_tp), 900):
                    chunk = dead_tp[i : i + 900]
                    placeholders = ",".join(["?"] * len(chunk))
                    conn.execute(
                        f"DELETE FROM triaged_posts WHERE image_id IN ({placeholders})", chunk
                    )
                for i in range(0, len(dead_sc), 900):
                    chunk = dead_sc[i : i + 900]
                    placeholders = ",".join(["?"] * len(chunk))
                    conn.execute(
                        f"DELETE FROM triage_scores WHERE image_hash IN ({placeholders})", chunk
                    )
                conn.commit()
                if not no_vacuum:
                    conn.execute("VACUUM")
        size_after = TRIAGE_DB_STATE_PATH.stat().st_size
        print(
            f"  -> triage_db_state.db: {len(dead_tp):,} stale triaged_posts, "
            f"{len(dead_sc):,} stale triage_scores "
            f"({size_before / 1_048_576:.2f} MB -> {size_after / 1_048_576:.2f} MB)"
        )

    # 2. dhash_index.db
    if DHASH_INDEX_PATH.is_file():
        size_before = DHASH_INDEX_PATH.stat().st_size
        with sqlite3.connect(DHASH_INDEX_PATH) as conn:
            dead_dh = [
                int(r[0])
                for r in conn.execute("SELECT image_id FROM image_dhashes")
                if int(r[0]) not in live_ids
            ]
            dead_dp = [
                int(r[0])
                for r in conn.execute("SELECT small_id, master_id FROM downscale_pairs")
                if int(r[0]) not in live_ids or int(r[1]) not in live_ids
            ]
            log_f.write(
                f"[PRUNE_DHASH_DB] dead_image_dhashes={len(dead_dh):,}, "
                f"dead_downscale_pairs={len(dead_dp):,}\n"
            )
            if not dry_run and (dead_dh or dead_dp):
                for i in range(0, len(dead_dh), 900):
                    chunk = dead_dh[i : i + 900]
                    placeholders = ",".join(["?"] * len(chunk))
                    conn.execute(
                        f"DELETE FROM image_dhashes WHERE image_id IN ({placeholders})", chunk
                    )
                for i in range(0, len(dead_dp), 900):
                    chunk = dead_dp[i : i + 900]
                    placeholders = ",".join(["?"] * len(chunk))
                    conn.execute(
                        f"DELETE FROM downscale_pairs WHERE small_id IN ({placeholders})", chunk
                    )
                conn.commit()
                if not no_vacuum:
                    conn.execute("VACUUM")
        size_after = DHASH_INDEX_PATH.stat().st_size
        print(
            f"  -> dhash_index.db:     {len(dead_dh):,} stale image_dhashes, "
            f"{len(dead_dp):,} stale downscale_pairs "
            f"({size_before / 1_048_576:.2f} MB -> {size_after / 1_048_576:.2f} MB)"
        )

    # 3. timeline_index.db — canonicalize stale artist slugs via artists.db
    if TIMELINE_DB_PATH.is_file():
        _, raw_artist_map = load_char_and_artist_maps(require_files=False)
        artist_map = {
            k.strip().lower(): v.strip().lower() for k, v in raw_artist_map.items() if k and v
        }
        with sqlite3.connect(TIMELINE_DB_PATH) as conn:
            renames: list[tuple[str, str]] = []
            for (raw_a,) in conn.execute("SELECT DISTINCT artist FROM timeline_items"):
                if not raw_a:
                    continue
                canon = artist_map.get(raw_a.strip().lower())
                if canon and canon != raw_a:
                    renames.append((canon, raw_a))
            log_f.write(f"[TIMELINE_ARTIST_RENAMES] distinct_slugs={len(renames):,}\n")
            updated_rows = 0
            if not dry_run and renames:
                for canon, old_a in renames:
                    updated_rows += conn.execute(
                        "UPDATE timeline_items SET artist = ? WHERE artist = ?",
                        (canon, old_a),
                    ).rowcount
                conn.commit()
                if not no_vacuum:
                    conn.execute("VACUUM")
        print(
            f"  -> timeline_index.db:  {len(renames):,} stale artist slug(s) to canonicalize"
            + (f" ({updated_rows:,} rows updated)" if not dry_run and renames else "")
        )


def run_repair_db(args) -> None:
    """Main CLI entry point for repair-db."""
    dry_run = bool(getattr(args, "dry_run", False))
    no_vacuum = bool(getattr(args, "no_vacuum", False))
    smax = int(getattr(args, "smax", 50) or 50)

    raw_steps = (getattr(args, "steps", "") or "").strip()
    if raw_steps:
        selected = [s.strip().lower() for s in raw_steps.split(",") if s.strip()]
        invalid = [s for s in selected if s not in ALL_REPAIR_STEPS]
        if invalid:
            print(
                f"[ERROR] Unknown repair step(s): {', '.join(invalid)}. "
                f"Valid steps: {', '.join(ALL_REPAIR_STEPS)}"
            )
            return
    else:
        selected = list(ALL_REPAIR_STEPS)

    needs_pg = any(
        s in selected
        for s in ("pixiv-sources", "sparse-ratings", "counts", "lint-tags", "prune-caches")
    )
    pg_conn = None
    user_id = 0

    if needs_pg:
        if not getattr(args, "spath", None):
            print("[ERROR] --spath is required for PostgreSQL repair steps.")
            return
        db_config = get_shimmie_db_credentials(args.spath)
        if not db_config:
            print(f"[ERROR] Could not load DB credentials from {args.spath}")
            return
        pg_conn = psycopg2.connect(**db_config)
        if "pixiv-sources" in selected or "lint-tags" in selected:
            effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")
            with pg_conn.cursor() as cur:
                user_id = _resolve_user_id(cur, effective_user)

    log_path = resolve_log_path(
        getattr(args, "log", None),
        "repair_db_dry_run.log" if dry_run else "repair_db.log",
    )
    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"
    print(f"=== Shimmie2 Master Database Repair ({mode_lbl}) ===")
    print(f"Steps: {', '.join(selected)}")
    print(f"Log:   {log_path.resolve()}")

    try:
        with log_path.open("w", encoding="utf-8") as log_f:
            log_f.write(f"=== SHIMMIE2 REPAIR-DB LOG ({mode_lbl}) ===\n")
            log_f.write(f"Steps: {', '.join(selected)}\n\n")

            if "pixiv-sources" in selected and pg_conn is not None:
                _repair_pixiv_sources(pg_conn, user_id, dry_run, log_f)
            if "sparse-ratings" in selected and pg_conn is not None:
                _repair_sparse_ratings(pg_conn, smax, dry_run, log_f)
            if "counts" in selected and pg_conn is not None:
                _repair_counts(pg_conn, dry_run, log_f)
            if "lint-tags" in selected and pg_conn is not None:
                _lint_tags(
                    pg_conn,
                    user_id,
                    dry_run,
                    log_f,
                    trust_earliest=bool(getattr(args, "lint_trust_earliest", False)),
                )
            if "prune-caches" in selected and pg_conn is not None:
                _prune_caches(pg_conn, dry_run, no_vacuum, log_f)
            if "staging-state" in selected:
                _repair_staging_state(dry_run, log_f)
            if "posts-cache" in selected:
                _repair_posts_cache(dry_run, no_vacuum, log_f)
    finally:
        if pg_conn is not None:
            pg_conn.close()

    print(f"\n[✓] repair-db complete ({mode_lbl}). Detailed log: {log_path.resolve()}")
