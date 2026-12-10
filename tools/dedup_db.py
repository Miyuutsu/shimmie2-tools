"""Pure-CPU resumable perceptual downscale duplicate detector for Shimmie2 PostgreSQL."""

import os
import sqlite3
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path

import numpy as np
import psycopg2
import psycopg2.extras
import tqdm
from PIL import Image

from functions.common import DB_DIR, VIDEO_EXTS
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    recalculate_tag_counts,
)
from functions.source_resolver import get_source_score
from tools.importer import _clean_merged_tags, _resolve_user_id
from tools.triage_db import _parse_tag_csv

DHASH_INDEX_PATH = DB_DIR / "dhash_index.db"
Image.MAX_IMAGE_PIXELS = None


def _init_dhash_db(db_path: Path = DHASH_INDEX_PATH) -> sqlite3.Connection:
    """Initializes the local SQLite perceptual hash index and downscale pairs store."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS image_dhashes (
            image_id INTEGER PRIMARY KEY,
            image_hash TEXT NOT NULL,
            width INTEGER NOT NULL,
            height INTEGER NOT NULL,
            dhash_hex TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS downscale_pairs (
            small_id INTEGER PRIMARY KEY,
            master_id INTEGER NOT NULL,
            small_w INTEGER NOT NULL,
            small_h INTEGER NOT NULL,
            master_w INTEGER NOT NULL,
            master_h INTEGER NOT NULL,
            hamming INTEGER NOT NULL,
            artist TEXT NOT NULL,
            merged INTEGER NOT NULL DEFAULT 0
        )
    """)
    return conn


def _compute_thumb_dhash(
    task: tuple[int, str, int, int, Path],
) -> tuple[int, str, int, int, str | None]:
    """Worker function: computes 64-bit dHash hex string from a Shimmie2 WebP thumbnail."""
    img_id, img_hash, orig_w, orig_h, thumb_path = task
    try:
        with Image.open(thumb_path) as im:
            if im.mode in ("RGBA", "LA") or "transparency" in im.info:
                rgba = im.convert("RGBA")
                canvas = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
                canvas.alpha_composite(rgba)
                gray = canvas.convert("L")
            else:
                with suppress(Exception):
                    im.draft("L", (64, 64))
                gray = im.convert("L")
            small = gray.resize((9, 8), Image.Resampling.BILINEAR)
            arr = np.asarray(small, dtype=np.int16)
    except Exception:
        return img_id, img_hash, orig_w, orig_h, None

    diff = (arr[:, 1:] > arr[:, :-1]).ravel()
    dhash = 0
    for bit in diff:
        dhash = (dhash << 1) | int(bit)
    return img_id, img_hash, orig_w, orig_h, f"{dhash:016x}"


def _build_band_specs(max_hamming: int) -> list[tuple[int, int]]:
    """Builds (bit_shift, bit_mask) specs for (max_hamming + 1) disjoint 64-bit bands (100% recall)."""
    num_bands = max(1, max_hamming + 1)
    base_w, rem = divmod(64, num_bands)
    specs: list[tuple[int, int]] = []
    shift = 0
    for i in range(num_bands):
        width = base_w + (1 if i < rem else 0)
        specs.append((shift, (1 << width) - 1))
        shift += width
    return specs


def _index_db_dhashes(
    pg_conn,
    dhash_conn: sqlite3.Connection,
    thumbs_dir: Path,
    args,
) -> int:
    """Pass 1: Streams unindexed static images from Postgres and caches thumbnail dHashes in SQLite."""
    print("\n=== Pass 1: Indexing 64-bit Thumbnail dHashes ===")
    excluded_exts = [ext.lstrip(".") for ext in VIDEO_EXTS]
    include_videos = bool(getattr(args, "include_videos", False))
    threads = getattr(args, "threads", max(1, (os.cpu_count() or 1) // 2))
    start_id = max(1, int(getattr(args, "start_id", 1) or 1))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    target_tag = (getattr(args, "target_tag", "") or "").strip() or None
    exclude_tags = _parse_tag_csv(getattr(args, "exclude_tag", ""))

    with pg_conn.cursor() as cur:
        target_tag_id: int | None = None
        if target_tag:
            cur.execute("SELECT id FROM tags WHERE tag = %s LIMIT 1", (target_tag,))
            row = cur.fetchone()
            if not row:
                print(f"[!] Target tag '{target_tag}' not found in PostgreSQL.")
                return 0
            target_tag_id = int(row[0])

        exclude_tag_ids: list[int] = []
        if exclude_tags:
            cur.execute("SELECT id FROM tags WHERE tag = ANY(%s)", (exclude_tags,))
            exclude_tag_ids = [int(r[0]) for r in cur.fetchall()]

        last_id = start_id - 1
        chunk_size = 10000
        newly_indexed = 0
        missing_thumbs = 0
        scanned = 0

        with (
            ThreadPoolExecutor(max_workers=threads) as pool,
            tqdm.tqdm(desc="Indexing dHashes", unit="img") as pbar,
        ):
            while True:
                where_parts = ["i.id > %s", "i.width > 0", "i.height > 0"]
                params: list[object] = [last_id]
                join_sql = ""

                if target_tag_id is not None:
                    join_sql = "JOIN image_tags it_t ON it_t.image_id = i.id AND it_t.tag_id = %s"
                    params = [target_tag_id, *params]
                if not include_videos:
                    where_parts.append("LOWER(i.ext) != ALL(%s)")
                    params.append(excluded_exts)
                if exclude_tag_ids:
                    where_parts.append(
                        "NOT EXISTS (SELECT 1 FROM image_tags it_e WHERE it_e.image_id = i.id AND it_e.tag_id = ANY(%s))"
                    )
                    params.append(exclude_tag_ids)

                fetch_lim = min(chunk_size, limit - scanned) if limit else chunk_size
                if fetch_lim <= 0:
                    break
                params.append(fetch_lim)

                cur.execute(
                    f"""
                    SELECT i.id, i.hash, i.width, i.height
                    FROM images i
                    {join_sql}
                    WHERE {" AND ".join(where_parts)}
                    ORDER BY i.id ASC
                    LIMIT %s
                    """,
                    tuple(params),
                )
                rows = cur.fetchall()
                if not rows:
                    break

                last_id = int(rows[-1][0])
                scanned += len(rows)
                pbar.update(len(rows))

                # Filter out IDs already present in dhash_index.db
                ids = [int(r[0]) for r in rows]
                existing_ids: set[int] = set()
                for i in range(0, len(ids), 999):
                    sub = ids[i : i + 999]
                    placeholders = ",".join(["?"] * len(sub))
                    existing_ids.update(
                        int(r[0])
                        for r in dhash_conn.execute(
                            f"SELECT image_id FROM image_dhashes WHERE image_id IN ({placeholders})",
                            sub,
                        )
                    )

                tasks: list[tuple[int, str, int, int, Path]] = []
                for iid, raw_h, w, h in rows:
                    img_id = int(iid)
                    if img_id in existing_ids or not raw_h:
                        continue
                    hsh = str(raw_h).strip().lower()
                    t_path = thumbs_dir / hsh[0:2] / hsh[2:4] / hsh
                    if t_path.is_file():
                        tasks.append((img_id, hsh, int(w), int(h), t_path))
                    else:
                        missing_thumbs += 1

                if not tasks:
                    continue

                # Sort by MD5 hash so data/thumbs/p1/p2/hash reads are sequential on HDD
                tasks.sort(key=lambda t: t[1])
                to_insert = [
                    (iid, hsh, w, h, dhex)
                    for iid, hsh, w, h, dhex in pool.map(_compute_thumb_dhash, tasks)
                    if dhex is not None
                ]
                if to_insert:
                    dhash_conn.executemany(
                        """
                        INSERT OR REPLACE INTO image_dhashes (
                            image_id, image_hash, width, height, dhash_hex
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        to_insert,
                    )
                    dhash_conn.commit()
                    newly_indexed += len(to_insert)

    print(
        f"  -> Indexed {newly_indexed:,} new thumbnail(s) "
        f"(scanned {scanned:,}, missing thumbs: {missing_thumbs:,})."
    )
    return newly_indexed


def _match_bucket_downscales(
    entries: list[tuple[int, int, int, int, float]],
    artist_label: str,
    max_hamming: int,
    min_area_ratio: float,
    max_ratio_diff: float,
    band_specs: list[tuple[int, int]],
    found_pairs: dict[int, tuple[int, int, int, int, int, int, str]],
) -> None:
    """Matches downscaled duplicates within a single artist/global bucket using exact-recall banding."""
    # Filter out nearly solid/uniform images whose dHashes trivially collide
    valid = [e for e in entries if 4 <= e[3].bit_count() <= 60]
    n = len(valid)
    if n < 2:
        return

    def _record_pair(
        a: tuple[int, int, int, int, float],
        b: tuple[int, int, int, int, float],
        dist: int,
    ) -> None:
        id_a, w_a, h_a, _, _ = a
        id_b, w_b, h_b, _, _ = b
        area_a = w_a * h_a
        area_b = w_b * h_b
        if area_b >= area_a * min_area_ratio:
            small_id, sw, sh = id_a, w_a, h_a
            master_id, mw, mh = id_b, w_b, h_b
        elif area_a >= area_b * min_area_ratio:
            small_id, sw, sh = id_b, w_b, h_b
            master_id, mw, mh = id_a, w_a, h_a
        else:
            return

        prev = found_pairs.get(small_id)
        if prev is None or (mw * mh, -dist, -master_id) > (
            prev[3] * prev[4],
            -prev[5],
            -prev[0],
        ):
            found_pairs[small_id] = (master_id, sw, sh, mw, mh, dist, artist_label)

    if n <= 400:
        valid.sort(key=lambda x: x[4])
        for i in range(n):
            e_i = valid[i]
            d_i, r_i = e_i[3], e_i[4]
            for j in range(i + 1, n):
                e_j = valid[j]
                if (e_j[4] - r_i) / e_j[4] > max_ratio_diff:
                    break
                dist = (d_i ^ e_j[3]).bit_count()
                if dist <= max_hamming:
                    _record_pair(e_i, e_j, dist)
        return

    # Multi-index exact-recall banding for large artists or global scans
    buckets: list[dict[int, list[int]]] = [defaultdict(list) for _ in band_specs]
    for idx, entry in enumerate(valid):
        dhash = entry[3]
        for b_idx, (shift, mask) in enumerate(band_specs):
            buckets[b_idx][(dhash >> shift) & mask].append(idx)

    seen_pairs: set[tuple[int, int]] = set()
    for b_map in buckets:
        for idxs in b_map.values():
            m = len(idxs)
            if m < 2 or m > 5000:
                continue
            for p in range(m):
                i = idxs[p]
                e_i = valid[i]
                d_i, r_i = e_i[3], e_i[4]
                for q in range(p + 1, m):
                    j = idxs[q]
                    key = (i, j) if i < j else (j, i)
                    if key in seen_pairs:
                        continue
                    seen_pairs.add(key)
                    e_j = valid[j]
                    max_r = r_i if r_i >= e_j[4] else e_j[4]
                    if abs(r_i - e_j[4]) / max_r > max_ratio_diff:
                        continue
                    dist = (d_i ^ e_j[3]).bit_count()
                    if dist <= max_hamming:
                        _record_pair(e_i, e_j, dist)


def _find_downscales(
    pg_conn,
    dhash_conn: sqlite3.Connection,
    args,
) -> dict[int, tuple[int, int, int, int, int, int, str]]:
    """Pass 2: Detects downscaled copies per artist (or globally with --global-scan)."""
    max_hamming = max(0, int(getattr(args, "max_hamming", 3)))
    min_area_ratio = float(getattr(args, "min_area_ratio", 1.25))
    max_ratio_diff = float(getattr(args, "max_ratio_diff", 0.025))
    artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    global_scan = bool(getattr(args, "global_scan", False))
    band_specs = _build_band_specs(max_hamming)

    print(
        f"\n=== Pass 2: Matching Downscales "
        f"(max_hamming={max_hamming}, min_area={min_area_ratio:.2f}x, "
        f"scope={'GLOBAL' if global_scan else (f'artist:{artist_filter}' if artist_filter else 'per-artist')}) ==="
    )

    print("  -> Loading dHash index into memory...")
    dhash_map: dict[int, tuple[int, int, int, float]] = {}
    for iid, w, h, dhex in dhash_conn.execute(
        "SELECT image_id, width, height, dhash_hex FROM image_dhashes"
    ):
        if w > 0 and h > 0 and len(dhex) == 16:
            dhash_map[int(iid)] = (int(w), int(h), int(dhex, 16), w / h)

    if len(dhash_map) < 2:
        print("  -> Fewer than 2 indexed images available.")
        return {}

    found_pairs: dict[int, tuple[int, int, int, int, int, int, str]] = {}

    if global_scan:
        all_entries = [(iid, w, h, dh, ar) for iid, (w, h, dh, ar) in dhash_map.items()]
        _match_bucket_downscales(
            all_entries,
            "global",
            max_hamming,
            min_area_ratio,
            max_ratio_diff,
            band_specs,
            found_pairs,
        )
    else:
        with pg_conn.cursor() as cur:
            if artist_filter:
                cur.execute(
                    "SELECT id, tag FROM tags WHERE tag = %s AND count >= 2",
                    (f"artist:{artist_filter}",),
                )
            else:
                cur.execute(
                    """
                    SELECT id, tag
                    FROM tags
                    WHERE tag LIKE 'artist:%%'
                      AND tag != 'artist:tagme'
                      AND count >= 2
                    ORDER BY count DESC
                    """
                )
            artist_rows = cur.fetchall()
            print(f"  -> Comparing {len(artist_rows):,} artist bucket(s)...")

            for tid, tag_name in tqdm.tqdm(artist_rows, desc="Per-artist dedup", unit="artist"):
                cur.execute("SELECT image_id FROM image_tags WHERE tag_id = %s", (int(tid),))
                entries: list[tuple[int, int, int, int, float]] = []
                for (iid,) in cur.fetchall():
                    if info := dhash_map.get(int(iid)):
                        entries.append((int(iid), *info))
                if len(entries) >= 2:
                    slug = tag_name.split(":", 1)[1]
                    _match_bucket_downscales(
                        entries,
                        slug,
                        max_hamming,
                        min_area_ratio,
                        max_ratio_diff,
                        band_specs,
                        found_pairs,
                    )

    # Resolve transitive chains (small -> mid -> master becomes small -> master)
    resolved: dict[int, tuple[int, int, int, int, int, int, str]] = {}
    for small_id, (master_id, sw, sh, mw, mh, dist, artist) in found_pairs.items():
        seen = {small_id}
        curr_m, curr_mw, curr_mh = master_id, mw, mh
        while curr_m in found_pairs and curr_m not in seen:
            seen.add(curr_m)
            nxt_m, _, _, nxt_mw, nxt_mh, _, _ = found_pairs[curr_m]
            curr_m, curr_mw, curr_mh = nxt_m, nxt_mw, nxt_mh
        resolved[small_id] = (curr_m, sw, sh, curr_mw, curr_mh, dist, artist)

    print(f"  -> Identified {len(resolved):,} downscaled duplicate(s).")
    return resolved


def _merge_downscales_to_masters(
    pg_conn,
    dhash_conn: sqlite3.Connection,
    pairs: dict[int, tuple[int, int, int, int, int, int, str]],
    user_id: int,
    affected_tag_ids: set[int],
    tag_id_map: dict[str, int],
    log_f,
) -> int:
    """Copies unique tags, better source, concrete rating, and pool entries from downscales to masters."""
    if not pairs:
        return 0

    already_merged = {
        int(r[0])
        for r in dhash_conn.execute("SELECT small_id FROM downscale_pairs WHERE merged = 1")
    }
    pending = {sid: info for sid, info in pairs.items() if sid not in already_merged}
    if not pending:
        print("  -> All matched downscales have already been merged onto their masters.")
        return 0

    print(f"\n=== Pass 3: Merging Metadata from {len(pending):,} Downscale(s) to Masters ===")
    merged_count = 0

    with pg_conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.pool_images')")
        has_pools = bool((row := cur.fetchone()) and row[0] is not None)

        all_ids = list({*pending.keys(), *(info[0] for info in pending.values())})
        meta_map: dict[int, tuple[str | None, str | None, set[str]]] = {}
        for i in range(0, len(all_ids), 10000):
            chunk = all_ids[i : i + 10000]
            cur.execute(
                """
                SELECT i.id, i.source, i.rating, array_agg(t.tag)
                FROM images i
                LEFT JOIN image_tags it ON it.image_id = i.id
                LEFT JOIN tags t ON t.id = it.tag_id
                WHERE i.id = ANY(%s)
                GROUP BY i.id, i.source, i.rating
                """,
                (chunk,),
            )
            for iid, src, rating, t_arr in cur.fetchall():
                meta_map[int(iid)] = (src, rating, {t for t in (t_arr or ()) if t})

        # Group downscales by master so multiple downscales of the same master merge cleanly once
        by_master: dict[int, list[int]] = defaultdict(list)
        for small_id, (master_id, *_) in pending.items():
            by_master[master_id].append(small_id)

        tags_to_add: list[tuple[int, int]] = []
        tags_to_remove: list[tuple[int, int]] = []
        tag_histories: list[tuple[int, int, str, str]] = []
        source_updates: list[tuple[int, str]] = []
        source_histories: list[tuple[int, int, str, str]] = []
        rating_updates: list[tuple[int, str]] = []
        touched_pools: set[int] = set()

        for master_id, small_ids in tqdm.tqdm(by_master.items(), desc="Merging to masters"):
            if master_id not in meta_map:
                continue
            m_src, m_rating, m_tags = meta_map[master_id]
            incoming_tags: list[str] = []
            best_src = (m_src or "").strip()
            best_rating = (m_rating or "").strip().lower()

            for sid in small_ids:
                if sid not in meta_map:
                    continue
                s_src, s_rating, s_tags = meta_map[sid]
                incoming_tags.extend(
                    t for t in s_tags if not t.startswith("triage:") and t not in {"tagme"}
                )
                s_src_clean = (s_src or "").strip()[:255]
                if s_src_clean and (
                    not best_src or get_source_score(s_src_clean) < get_source_score(best_src)
                ):
                    best_src = s_src_clean
                s_r_clean = (s_rating or "").strip().lower()
                if best_rating in {"", "?"} and s_r_clean in {"s", "q", "e"}:
                    best_rating = s_r_clean

            merged_list = _clean_merged_tags(m_tags, incoming_tags)
            merged_set = set(merged_list)
            added = merged_set - m_tags
            removed = m_tags - merged_set

            if added or removed:
                ensure_tags_in_db(cur, added, tag_id_map)
                for t in added:
                    tid = tag_id_map[t[:255]]
                    tags_to_add.append((master_id, tid))
                    affected_tag_ids.add(tid)
                for t in removed:
                    if t in tag_id_map:
                        tid = tag_id_map[t]
                        tags_to_remove.append((master_id, tid))
                        affected_tag_ids.add(tid)
                tag_histories.append((master_id, user_id, "127.0.0.1", " ".join(merged_list)))

            if best_src and best_src != (m_src or "").strip():
                source_updates.append((master_id, best_src))
                source_histories.append((master_id, user_id, "127.0.0.1", best_src))

            if best_rating in {"s", "q", "e"} and best_rating != (m_rating or "").strip().lower():
                rating_updates.append((master_id, best_rating))

            if has_pools:
                cur.execute(
                    "SELECT pool_id, image_order FROM pool_images WHERE image_id = ANY(%s)",
                    (small_ids,),
                )
                small_pools = cur.fetchall()
                if small_pools:
                    cur.execute(
                        "SELECT pool_id FROM pool_images WHERE image_id = %s",
                        (master_id,),
                    )
                    master_pools = {int(r[0]) for r in cur.fetchall()}
                    for pid, img_order in small_pools:
                        pid_int = int(pid)
                        if pid_int not in master_pools:
                            cur.execute(
                                "INSERT INTO pool_images (pool_id, image_id, image_order) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                                (pid_int, master_id, int(img_order)),
                            )
                            master_pools.add(pid_int)
                            touched_pools.add(pid_int)

            merged_count += len(small_ids)
            log_f.write(
                f"[MERGE_MASTER] master={master_id} <- smalls={small_ids} | "
                f"+tags={len(added)} -tags={len(removed)}\n"
            )

        if tags_to_remove:
            cur.execute("CREATE TEMP TABLE tmp_dd_del (img_id INT, tag_id INT) ON COMMIT DROP")
            psycopg2.extras.execute_values(
                cur, "INSERT INTO tmp_dd_del VALUES %s", tags_to_remove, page_size=10000
            )
            cur.execute("""
                DELETE FROM image_tags
                USING tmp_dd_del
                WHERE image_tags.image_id = tmp_dd_del.img_id
                  AND image_tags.tag_id = tmp_dd_del.tag_id
            """)
        if tags_to_add:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
                tags_to_add,
                page_size=10000,
            )
        if tag_histories:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO tag_histories (image_id, user_id, user_ip, tags) VALUES %s",
                tag_histories,
                page_size=5000,
            )
        if source_updates:
            psycopg2.extras.execute_values(
                cur,
                """
                UPDATE images AS i
                SET source = v.new_source
                FROM (VALUES %s) AS v(id, new_source)
                WHERE i.id = v.id
                """,
                source_updates,
                page_size=5000,
            )
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO source_histories (image_id, user_id, user_ip, source) VALUES %s",
                source_histories,
                page_size=5000,
            )
        if rating_updates:
            psycopg2.extras.execute_values(
                cur,
                """
                UPDATE images AS i
                SET rating = v.new_rating
                FROM (VALUES %s) AS v(id, new_rating)
                WHERE i.id = v.id
                """,
                rating_updates,
                page_size=5000,
            )
        if has_pools and touched_pools:
            cur.execute(
                """
                UPDATE pools AS p
                SET posts = (SELECT COUNT(*) FROM pool_images pi WHERE pi.pool_id = p.id),
                    lastupdated = CURRENT_TIMESTAMP
                WHERE p.id = ANY(%s)
                """,
                (list(touched_pools),),
            )
        pg_conn.commit()

    dhash_conn.executemany(
        "UPDATE downscale_pairs SET merged = 1 WHERE small_id = ?",
        [(sid,) for sid in pending],
    )
    dhash_conn.commit()
    print(f"  -> Merged metadata from {merged_count:,} downscale(s) onto their masters.")
    return merged_count


def _clear_downscale_tags(pg_conn, tag_name: str, clear_cache: bool) -> None:
    """Removes triage:downscale from Postgres and resets downscale_pairs (preserving dHash cache unless --clear-cache)."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, count FROM tags WHERE tag = %s", (tag_name,))
        if row := cur.fetchone():
            tid, cnt = int(row[0]), int(row[1] or 0)
            cur.execute("DELETE FROM image_tags WHERE tag_id = %s", (tid,))
            cur.execute("DELETE FROM tags WHERE id = %s", (tid,))
            pg_conn.commit()
            print(f"[✓] Removed '{tag_name}' ({cnt:,} links) from PostgreSQL.")
        else:
            print(f"[✓] Tag '{tag_name}' not found in PostgreSQL.")

    if DHASH_INDEX_PATH.is_file():
        with sqlite3.connect(DHASH_INDEX_PATH) as conn:
            conn.execute("DELETE FROM downscale_pairs")
            if clear_cache:
                conn.execute("DELETE FROM image_dhashes")
            conn.commit()
            if clear_cache:
                conn.execute("VACUUM")
        if clear_cache:
            print(f"[✓] Cleared dHash index and pairs in {DHASH_INDEX_PATH}.")
        else:
            print(f"[✓] Reset downscale_pairs in {DHASH_INDEX_PATH} (dHash index preserved).")


def run_dedup_db(args) -> None:
    """Main CLI entry point for dedup-db."""
    print("=== Shimmie2 Board-Wide Downscale Deduplicator (CPU-Only) ===")
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    tag_prefix = (getattr(args, "tag_prefix", "triage") or "triage").strip().lower().rstrip(":")
    downscale_tag = f"{tag_prefix}:downscale"
    clear_tags = bool(getattr(args, "clear_tags", False))
    clear_cache = bool(getattr(args, "clear_cache", False))

    pg_conn = psycopg2.connect(**db_config)
    if clear_tags or clear_cache:
        try:
            if clear_tags:
                _clear_downscale_tags(pg_conn, downscale_tag, clear_cache=clear_cache)
            elif DHASH_INDEX_PATH.is_file():
                with sqlite3.connect(DHASH_INDEX_PATH) as conn:
                    conn.execute("DELETE FROM image_dhashes")
                    conn.execute("DELETE FROM downscale_pairs")
                    conn.commit()
                    conn.execute("VACUUM")
                print(f"[✓] Cleared {DHASH_INDEX_PATH}.")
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

    dry_run = bool(getattr(args, "dry_run", False))
    index_only = bool(getattr(args, "index_only", False))
    skip_index = bool(getattr(args, "skip_index", False))
    merge_to_master = bool(getattr(args, "merge_to_master", False))
    log_path = Path(
        getattr(args, "log", None) or ("dedup_db_dry_run.log" if dry_run else "dedup_db.log")
    )

    dhash_conn = _init_dhash_db(DHASH_INDEX_PATH)
    affected_tag_ids: set[int] = set()

    try:
        if not skip_index:
            _index_db_dhashes(pg_conn, dhash_conn, thumbs_dir, args)

        if index_only:
            print(f"\n[✓] Indexing complete (--index-only). Index: {DHASH_INDEX_PATH}")
            return

        pairs = _find_downscales(pg_conn, dhash_conn, args)
        mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"

        with log_path.open("w", encoding="utf-8") as log_f:
            log_f.write(f"=== SHIMMIE2 DEDUP-DB REPORT ({mode_lbl}) ===\n")
            log_f.write(f"Downscale Tag:  {downscale_tag}\n")
            log_f.write(f"Matched Pairs:  {len(pairs):,}\n\n")

            for small_id, (master_id, sw, sh, mw, mh, dist, artist) in sorted(
                pairs.items(), key=lambda kv: (kv[1][6], kv[1][0], kv[0])
            ):
                log_f.write(
                    f"[DOWNSCALE] small_id={small_id} ({sw}x{sh}) -> "
                    f"master_id={master_id} ({mw}x{mh}) | dhash={dist} | artist={artist}\n"
                )

            if not dry_run and pairs:
                dhash_conn.executemany(
                    """
                    INSERT INTO downscale_pairs (
                        small_id, master_id, small_w, small_h, master_w, master_h, hamming, artist
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(small_id) DO UPDATE SET
                        master_id = excluded.master_id,
                        small_w = excluded.small_w,
                        small_h = excluded.small_h,
                        master_w = excluded.master_w,
                        master_h = excluded.master_h,
                        hamming = excluded.hamming,
                        artist = excluded.artist
                    """,
                    [
                        (sid, mid, sw, sh, mw, mh, dist, artist)
                        for sid, (mid, sw, sh, mw, mh, dist, artist) in pairs.items()
                    ],
                )
                dhash_conn.commit()

                with pg_conn.cursor() as cur:
                    cur.execute("SELECT tag, id FROM tags")
                    tag_id_map = {t: int(tid) for t, tid in cur.fetchall()}
                    ensure_tags_in_db(cur, {downscale_tag}, tag_id_map)
                    dtid = tag_id_map[downscale_tag]
                    affected_tag_ids.add(dtid)

                    psycopg2.extras.execute_values(
                        cur,
                        "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
                        [(sid, dtid) for sid in pairs],
                        page_size=10000,
                    )
                    pg_conn.commit()
                    print(f"[✓] Tagged {len(pairs):,} post(s) with '{downscale_tag}'.")

                    if merge_to_master:
                        effective_user = getattr(args, "user", None) or str(
                            db_config.get("user") or ""
                        )
                        user_id = _resolve_user_id(cur, effective_user)
                        _merge_downscales_to_masters(
                            pg_conn,
                            dhash_conn,
                            pairs,
                            user_id,
                            affected_tag_ids,
                            tag_id_map,
                            log_f,
                        )
    finally:
        if affected_tag_ids and not dry_run:
            print(
                f"\nRecalculating tag usage counts for {len(affected_tag_ids):,} touched tag(s)..."
            )
            with pg_conn.cursor() as cur:
                recalculate_tag_counts(cur, affected_tag_ids, prune_orphans=True)
            pg_conn.commit()
        pg_conn.close()
        dhash_conn.close()

    print(f"\n[✓] dedup-db complete. Log: {log_path.resolve()}")
