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
from PIL import Image, ImageFilter

from functions.common import DB_DIR, VIDEO_EXTS, resolve_log_path
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    recalculate_tag_counts,
    rollback_if_aborted,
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
) -> tuple[int, str, int, int, str | None, bool]:
    """Worker function: computes 64-bit dHash hex string from a Shimmie2 WebP thumbnail."""
    img_id, img_hash, orig_w, orig_h, thumbs_dir = task
    thumb_path = thumbs_dir / img_hash[0:2] / img_hash[2:4] / img_hash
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
    except FileNotFoundError:
        return img_id, img_hash, orig_w, orig_h, None, True
    except Exception:
        return img_id, img_hash, orig_w, orig_h, None, False

    diff = (arr[:, 1:] > arr[:, :-1]).ravel()
    dhash = 0
    for bit in diff:
        dhash = (dhash << 1) | int(bit)
    return img_id, img_hash, orig_w, orig_h, f"{dhash:016x}", False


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

        existing_ids = {int(r[0]) for r in dhash_conn.execute("SELECT image_id FROM image_dhashes")}
        last_id = start_id - 1
        pg_chunk_size = 50000
        commit_batch_size = 10000
        newly_indexed = 0
        missing_thumbs = 0
        scanned = 0
        pending_tasks: list[tuple[int, str, int, int, Path]] = []

        with tqdm.tqdm(desc="Scanning Postgres", unit="img", leave=False) as scan_bar:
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

                fetch_lim = min(pg_chunk_size, limit - scanned) if limit else pg_chunk_size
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
                scan_bar.update(len(rows))

                for iid, raw_h, w, h in rows:
                    img_id = int(iid)
                    if img_id in existing_ids or not raw_h:
                        continue
                    hsh = str(raw_h).strip().lower()
                    if len(hsh) >= 4:
                        pending_tasks.append((img_id, hsh, int(w), int(h), thumbs_dir))

        if pending_tasks:
            # Global MD5 sort so data/thumbs/xx/yy/ directories are visited sequentially on HDD
            pending_tasks.sort(key=lambda t: t[1])
            with (
                ThreadPoolExecutor(max_workers=threads) as pool,
                tqdm.tqdm(total=len(pending_tasks), desc="Indexing dHashes", unit="img") as pbar,
            ):
                for idx in range(0, len(pending_tasks), commit_batch_size):
                    batch = pending_tasks[idx : idx + commit_batch_size]
                    to_insert: list[tuple[int, str, int, int, str]] = []
                    for iid, hsh, w, h, dhex, is_missing in pool.map(
                        _compute_thumb_dhash, batch, chunksize=64
                    ):
                        if is_missing:
                            missing_thumbs += 1
                        elif dhex is not None:
                            to_insert.append((iid, hsh, w, h, dhex))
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
                    pbar.update(len(batch))

    print(
        f"  -> Indexed {newly_indexed:,} new thumbnail(s) "
        f"(scanned {scanned:,}, missing thumbs: {missing_thumbs:,})."
    )
    return newly_indexed


def _load_image_quality_map(pg_conn) -> dict[int, tuple[int, int]]:
    """Loads {image_id: (format_tier, filesize)} from PostgreSQL for same-res master selection."""
    quality_map: dict[int, tuple[int, int]] = {}
    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT id, LOWER(COALESCE(ext, '')), COALESCE(lossless, FALSE), COALESCE(filesize, 0) FROM images"
        )
        for iid, ext, lossless, fsize in cur.fetchall():
            if ext == "png":
                tier = 3
            elif lossless:
                tier = 2
            else:
                tier = 1
            quality_map[int(iid)] = (tier, int(fsize or 0))
    return quality_map


def _match_bucket_downscales(
    entries: list[tuple[int, int, int, int, float]],
    artist_label: str,
    max_hamming: int,
    min_area_ratio: float,
    max_ratio_diff: float,
    band_specs: list[tuple[int, int]],
    found_pairs: dict[int, tuple[int, int, int, int, int, int, str]],
    *,
    include_same_res: bool = False,
    quality_map: dict[int, tuple[int, int]] | None = None,
) -> None:
    """Matches downscaled (and optionally same-res re-encoded) duplicates within one bucket."""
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
        elif include_same_res and w_a == w_b and h_a == h_b:
            q_a = quality_map.get(id_a, (1, 0)) if quality_map else (1, 0)
            q_b = quality_map.get(id_b, (1, 0)) if quality_map else (1, 0)
            if (*q_b, -id_b) > (*q_a, -id_a):
                small_id, sw, sh = id_a, w_a, h_a
                master_id, mw, mh = id_b, w_b, h_b
            else:
                small_id, sw, sh = id_b, w_b, h_b
                master_id, mw, mh = id_a, w_a, h_a
        else:
            return

        q_new = quality_map.get(master_id, (1, 0)) if quality_map else (1, 0)
        prev = found_pairs.get(small_id)
        if prev is None:
            found_pairs[small_id] = (master_id, sw, sh, mw, mh, dist, artist_label)
            return

        q_prev = quality_map.get(prev[0], (1, 0)) if quality_map else (1, 0)
        if (mw * mh, *q_new, -dist, -master_id) > (
            prev[3] * prev[4],
            *q_prev,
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
    """Pass 2: Detects downscaled (and optionally same-res) copies per artist or globally."""
    max_hamming = max(0, int(getattr(args, "max_hamming", 1)))
    min_area_ratio = float(getattr(args, "min_area_ratio", 1.25))
    max_ratio_diff = float(getattr(args, "max_ratio_diff", 0.025))
    include_same_res = bool(getattr(args, "include_same_res", False))
    artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    global_scan = bool(getattr(args, "global_scan", False))
    band_specs = _build_band_specs(max_hamming)

    same_res_lbl = ", same-res=ON" if include_same_res else ""
    print(
        f"\n=== Pass 2: Matching Downscales "
        f"(max_hamming={max_hamming}, min_area={min_area_ratio:.2f}x{same_res_lbl}, "
        f"scope={'GLOBAL' if global_scan else (f'artist:{artist_filter}' if artist_filter else 'per-artist')}) ==="
    )

    quality_map: dict[int, tuple[int, int]] | None = None
    if include_same_res:
        print("  -> Loading format/filesize metadata from PostgreSQL for same-res ranking...")
        quality_map = _load_image_quality_map(pg_conn)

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
        if quality_map is not None:
            live_ids = set(quality_map)
        else:
            with pg_conn.cursor() as cur:
                cur.execute("SELECT id FROM images")
                live_ids = {int(r[0]) for r in cur.fetchall()}
        all_entries = [
            (iid, w, h, dh, ar) for iid, (w, h, dh, ar) in dhash_map.items() if iid in live_ids
        ]
        _match_bucket_downscales(
            all_entries,
            "global",
            max_hamming,
            min_area_ratio,
            max_ratio_diff,
            band_specs,
            found_pairs,
            include_same_res=include_same_res,
            quality_map=quality_map,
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
                        include_same_res=include_same_res,
                        quality_map=quality_map,
                    )

    same_res_cnt = sum(
        1 for _, sw, sh, mw, mh, _, _ in found_pairs.values() if sw == mw and sh == mh
    )
    print(
        f"  -> Identified {len(found_pairs):,} candidate duplicate(s) "
        f"({len(found_pairs) - same_res_cnt:,} downscale, {same_res_cnt:,} same-res)."
    )
    return found_pairs


def _collapse_transitive_chains(
    dhash_conn: sqlite3.Connection,
    pairs: dict[int, tuple[int, int, int, int, int, int, str]],
) -> tuple[dict[int, tuple[int, int, int, int, int, int, str]], set[int]]:
    """Collapses verified small -> mid -> master chains, returning (resolved_pairs, chained_small_ids)."""
    if not pairs:
        return {}, set()

    hop_ids: set[int] = set()
    for small_id, (master_id, *_) in pairs.items():
        if master_id in pairs:
            hop_ids.add(small_id)
            curr = master_id
            seen = {small_id}
            while curr in pairs and curr not in seen:
                seen.add(curr)
                curr = pairs[curr][0]
            hop_ids.add(curr)

    dhash_lookup: dict[int, int] = {}
    if hop_ids:
        id_list = list(hop_ids)
        for i in range(0, len(id_list), 900):
            chunk = id_list[i : i + 900]
            ph = ",".join(["?"] * len(chunk))
            for iid, dhex in dhash_conn.execute(
                f"SELECT image_id, dhash_hex FROM image_dhashes WHERE image_id IN ({ph})",
                chunk,
            ):
                if dhex and len(dhex) == 16:
                    dhash_lookup[int(iid)] = int(dhex, 16)

    resolved: dict[int, tuple[int, int, int, int, int, int, str]] = {}
    chained_ids: set[int] = set()
    for small_id, (master_id, sw, sh, mw, mh, dist, artist) in pairs.items():
        seen = {small_id}
        curr_m, curr_mw, curr_mh = master_id, mw, mh
        while curr_m in pairs and curr_m not in seen:
            seen.add(curr_m)
            nxt_m, _, _, nxt_mw, nxt_mh, _, _ = pairs[curr_m]
            curr_m, curr_mw, curr_mh = nxt_m, nxt_mw, nxt_mh
        final_dist = dist
        if curr_m != master_id:
            chained_ids.add(small_id)
            if small_id in dhash_lookup and curr_m in dhash_lookup:
                final_dist = (dhash_lookup[small_id] ^ dhash_lookup[curr_m]).bit_count()
        resolved[small_id] = (curr_m, sw, sh, curr_mw, curr_mh, final_dist, artist)
    return resolved, chained_ids


CENSORED_TAGS = (
    "censored",
    "mosaic_censoring",
    "bar_censor",
    "novelty_censor",
    "convenient_censoring",
)


def _filter_censor_conflicts(
    pg_conn,
    pairs: dict[int, tuple[int, int, int, int, int, int, str]],
) -> tuple[dict[int, tuple[int, int, int, int, int, int, str]], int]:
    """Rejects pairs where a censored master would replace an uncensored or non-censored small post."""
    if not pairs:
        return {}, 0

    watch_tags = ("uncensored", *CENSORED_TAGS)
    all_ids = list({*pairs.keys(), *(info[0] for info in pairs.values())})
    uncensored_ids: set[int] = set()
    censored_ids: set[int] = set()
    mosaic_ids: set[int] = set()
    bar_ids: set[int] = set()

    with pg_conn.cursor() as cur:
        cur.execute("SELECT tag, id FROM tags WHERE tag = ANY(%s)", (list(watch_tags),))
        tag_map = {str(t): int(tid) for t, tid in cur.fetchall()}
        if not tag_map:
            return pairs, 0

        unc_tid = tag_map.get("uncensored")
        mosaic_tid = tag_map.get("mosaic_censoring")
        bar_tid = tag_map.get("bar_censor")
        cen_tids = {tag_map[t] for t in CENSORED_TAGS if t in tag_map}
        watch_tids = list(tag_map.values())

        for i in range(0, len(all_ids), 10000):
            chunk = all_ids[i : i + 10000]
            cur.execute(
                """
                SELECT image_id, tag_id
                FROM image_tags
                WHERE image_id = ANY(%s)
                  AND tag_id = ANY(%s)
                """,
                (chunk, watch_tids),
            )
            for iid, tid in cur.fetchall():
                iid_int, tid_int = int(iid), int(tid)
                if unc_tid is not None and tid_int == unc_tid:
                    uncensored_ids.add(iid_int)
                elif tid_int in cen_tids:
                    censored_ids.add(iid_int)
                    if mosaic_tid is not None and tid_int == mosaic_tid:
                        mosaic_ids.add(iid_int)
                    elif bar_tid is not None and tid_int == bar_tid:
                        bar_ids.add(iid_int)

    kept: dict[int, tuple[int, int, int, int, int, int, str]] = {}
    rejected = 0
    for sid, info in pairs.items():
        mid = info[0]
        small_unc = sid in uncensored_ids
        master_unc = mid in uncensored_ids
        small_cen = sid in censored_ids
        master_cen = mid in censored_ids
        censor_style_clash = (sid in mosaic_ids and mid in bar_ids and sid not in bar_ids) or (
            sid in bar_ids and mid in mosaic_ids and sid not in mosaic_ids
        )

        if (small_unc and not master_unc) or (master_cen and not small_cen) or censor_style_clash:
            rejected += 1
            continue
        kept[sid] = info

    if rejected:
        print(
            f"  -> Censor-conflict guard rejected {rejected:,} pair(s) "
            f"(protecting uncensored/non-censored small posts from censored masters)."
        )
    return kept, rejected


def _load_verify_rgb_thumb(thumb_path: Path) -> np.ndarray | None:
    """Loads a thumbnail as a lightly smoothed 128x128 interior RGB float32 array for pixel diffing."""
    try:
        with Image.open(thumb_path) as im:
            if im.mode in ("RGBA", "LA") or "transparency" in im.info:
                rgba = im.convert("RGBA")
                canvas = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
                canvas.alpha_composite(rgba)
                rgb = canvas.convert("RGB")
            else:
                rgb = im.convert("RGB")
            resized = rgb.resize((136, 136), Image.Resampling.BILINEAR)
            smoothed = resized.filter(ImageFilter.GaussianBlur(radius=0.8))
            cropped = smoothed.crop((4, 4, 132, 132))
            return np.asarray(cropped, dtype=np.float32)
    except Exception:
        return None


def _verify_downscale_pairs_rgb(
    dhash_conn: sqlite3.Connection,
    thumbs_dir: Path,
    pairs: dict[int, tuple[int, int, int, int, int, int, str]],
    *,
    threads: int,
    max_mae: float,
    max_block_diff: float,
    same_res_max_block_diff: float | None = None,
) -> tuple[
    dict[int, tuple[int, int, int, int, int, int, str]],
    dict[int, tuple[float, float]],
    int,
]:
    """Pass 2B: Verifies candidate dHash pairs with global RGB MAE and worst 8x8 local block MAE."""
    if not pairs:
        return {}, {}, 0

    sr_blk_note = (
        f", same_res_max_block_diff={same_res_max_block_diff:.2f}"
        if same_res_max_block_diff is not None and same_res_max_block_diff != max_block_diff
        else ""
    )
    print(
        f"\n=== Pass 2B: RGB Pixel Verification "
        f"(max_mae={max_mae:.2f}, max_block_diff={max_block_diff:.2f}{sr_blk_note}) ==="
    )

    all_ids = list({*pairs.keys(), *(info[0] for info in pairs.values())})
    hash_map: dict[int, str] = {}
    for i in range(0, len(all_ids), 900):
        chunk = all_ids[i : i + 900]
        placeholders = ",".join(["?"] * len(chunk))
        for iid, hsh in dhash_conn.execute(
            f"SELECT image_id, image_hash FROM image_dhashes WHERE image_id IN ({placeholders})",
            chunk,
        ):
            hash_map[int(iid)] = str(hsh).strip().lower()

    by_master: dict[int, list[int]] = defaultdict(list)
    for small_id, (master_id, *_) in pairs.items():
        by_master[master_id].append(small_id)

    # Sort masters by hash for better sequential HDD locality in data/thumbs/p1/p2/
    master_tasks = sorted(by_master.items(), key=lambda kv: hash_map.get(kv[0], ""))

    def _check_master_group(
        item: tuple[int, list[int]],
    ) -> list[tuple[int, bool, float, float]]:
        master_id, small_ids = item
        m_hash = hash_map.get(master_id)
        if not m_hash:
            return [(sid, False, 255.0, 255.0) for sid in small_ids]
        m_arr = _load_verify_rgb_thumb(thumbs_dir / m_hash[0:2] / m_hash[2:4] / m_hash)
        if m_arr is None:
            return [(sid, False, 255.0, 255.0) for sid in small_ids]

        results: list[tuple[int, bool, float, float]] = []
        for sid in small_ids:
            s_hash = hash_map.get(sid)
            if not s_hash:
                results.append((sid, False, 255.0, 255.0))
                continue
            s_arr = _load_verify_rgb_thumb(thumbs_dir / s_hash[0:2] / s_hash[2:4] / s_hash)
            if s_arr is None:
                results.append((sid, False, 255.0, 255.0))
                continue

            abs_diff = np.abs(s_arr - m_arr)
            global_mae = float(abs_diff.mean())
            worst_block = float(abs_diff.reshape(16, 8, 16, 8, 3).mean(axis=(1, 3, 4)).max())
            _, sw, sh, mw, mh, _, _ = pairs[sid]
            blk_limit = (
                same_res_max_block_diff
                if (same_res_max_block_diff is not None and sw == mw and sh == mh)
                else max_block_diff
            )
            passed = global_mae <= max_mae and worst_block <= blk_limit
            results.append((sid, passed, global_mae, worst_block))
        return results

    verified: dict[int, tuple[int, int, int, int, int, int, str]] = {}
    rgb_metrics: dict[int, tuple[float, float]] = {}
    rejected = 0

    with (
        ThreadPoolExecutor(max_workers=threads) as pool,
        tqdm.tqdm(total=len(pairs), desc="Verifying RGB pixels", unit="pair") as pbar,
    ):
        for group_res in pool.map(_check_master_group, master_tasks):
            for sid, passed, mae, blk in group_res:
                if passed:
                    verified[sid] = pairs[sid]
                    rgb_metrics[sid] = (mae, blk)
                else:
                    rejected += 1
            pbar.update(len(group_res))

    print(
        f"  -> Verified {len(verified):,} true downscale(s) "
        f"(rejected {rejected:,} tone-shift/variant false positive(s))."
    )
    return verified, rgb_metrics, rejected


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
            skip_merge_tags = {"tagme"}
            censor_merge_tags = {
                "censored",
                "mosaic_censoring",
                "bar_censor",
                "blur_censor",
                "light_censor",
                "heart_censor",
                "novelty_censor",
            }
            if "uncensored" in m_tags:
                skip_merge_tags |= censor_merge_tags
            elif m_tags & censor_merge_tags:
                skip_merge_tags.add("uncensored")

            incoming_tags: list[str] = []
            best_src = (m_src or "").strip()
            best_rating = (m_rating or "").strip().lower()

            for sid in small_ids:
                if sid not in meta_map:
                    continue
                s_src, s_rating, s_tags = meta_map[sid]
                incoming_tags.extend(
                    t for t in s_tags if not t.startswith("triage:") and t not in skip_merge_tags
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


def _clear_downscale_tags(
    pg_conn, tag_name: str, clear_cache: bool, *, dry_run: bool = False
) -> None:
    """Removes triage:downscale from Postgres and resets downscale_pairs (preserving dHash cache unless --clear-cache)."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, count FROM tags WHERE tag = %s", (tag_name,))
        if row := cur.fetchone():
            tid, cnt = int(row[0]), int(row[1] or 0)
            if dry_run:
                print(f"[DRY RUN] Would remove '{tag_name}' ({cnt:,} links) from PostgreSQL.")
            else:
                cur.execute("DELETE FROM image_tags WHERE tag_id = %s", (tid,))
                cur.execute("DELETE FROM tags WHERE id = %s", (tid,))
                pg_conn.commit()
                print(f"[✓] Removed '{tag_name}' ({cnt:,} links) from PostgreSQL.")
        else:
            print(f"[✓] Tag '{tag_name}' not found in PostgreSQL.")

    if DHASH_INDEX_PATH.is_file():
        with sqlite3.connect(DHASH_INDEX_PATH) as conn:
            pairs_cnt = int(conn.execute("SELECT COUNT(*) FROM downscale_pairs").fetchone()[0])
            dhash_cnt = int(conn.execute("SELECT COUNT(*) FROM image_dhashes").fetchone()[0])
            if dry_run:
                cache_note = f" and {dhash_cnt:,} dHashes" if clear_cache else ""
                print(
                    f"[DRY RUN] Would clear {pairs_cnt:,} downscale_pairs{cache_note} "
                    f"in {DHASH_INDEX_PATH}."
                )
                return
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
    dry_run = bool(getattr(args, "dry_run", False))

    pg_conn = psycopg2.connect(**db_config)
    if clear_tags or clear_cache:
        try:
            if clear_tags:
                _clear_downscale_tags(
                    pg_conn, downscale_tag, clear_cache=clear_cache, dry_run=dry_run
                )
            elif DHASH_INDEX_PATH.is_file():
                with sqlite3.connect(DHASH_INDEX_PATH) as conn:
                    pairs_cnt = int(
                        conn.execute("SELECT COUNT(*) FROM downscale_pairs").fetchone()[0]
                    )
                    dhash_cnt = int(
                        conn.execute("SELECT COUNT(*) FROM image_dhashes").fetchone()[0]
                    )
                    if dry_run:
                        print(
                            f"[DRY RUN] Would clear {dhash_cnt:,} dHashes and "
                            f"{pairs_cnt:,} downscale_pairs in {DHASH_INDEX_PATH}."
                        )
                    else:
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

    index_only = bool(getattr(args, "index_only", False))
    skip_index = bool(getattr(args, "skip_index", False))
    merge_to_master = bool(getattr(args, "merge_to_master", False))
    do_purge = bool(getattr(args, "purge", False))
    log_path = resolve_log_path(
        getattr(args, "log", None),
        "dedup_db_dry_run.log" if dry_run else "dedup_db.log",
    )

    dhash_conn = _init_dhash_db(DHASH_INDEX_PATH)
    affected_tag_ids: set[int] = set()
    tagged_pairs_count = 0

    try:
        if not skip_index:
            _index_db_dhashes(pg_conn, dhash_conn, thumbs_dir, args)

        if index_only:
            print(f"\n[✓] Indexing complete (--index-only). Index: {DHASH_INDEX_PATH}")
            return

        pairs = _find_downscales(pg_conn, dhash_conn, args)
        pairs, censor_rejected = _filter_censor_conflicts(pg_conn, pairs)
        verify_rgb = not bool(getattr(args, "no_verify_rgb", False))
        rgb_metrics: dict[int, tuple[float, float]] = {}
        rgb_rejected = 0
        if verify_rgb and pairs:
            threads = getattr(args, "threads", max(1, (os.cpu_count() or 1) // 2))
            max_mae = float(getattr(args, "max_mae", 1.5))
            max_block_diff = float(getattr(args, "max_block_diff", 2.0))
            raw_sr_blk = getattr(args, "same_res_max_block_diff", None)
            same_res_max_block_diff = float(raw_sr_blk) if raw_sr_blk is not None else None
            pairs, rgb_metrics, rgb_rejected = _verify_downscale_pairs_rgb(
                dhash_conn,
                thumbs_dir,
                pairs,
                threads=threads,
                max_mae=max_mae,
                max_block_diff=max_block_diff,
                same_res_max_block_diff=same_res_max_block_diff,
            )

        pairs, chained_ids = _collapse_transitive_chains(dhash_conn, pairs)
        mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"

        same_res_meta: dict[int, tuple[str, int]] = {}
        same_res_ids = {
            iid
            for sid, (mid, sw, sh, mw, mh, _, _) in pairs.items()
            if sw == mw and sh == mh
            for iid in (sid, mid)
        }
        if same_res_ids:
            with pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT id, LOWER(COALESCE(ext, '')), COALESCE(filesize, 0) FROM images WHERE id = ANY(%s)",
                    (list(same_res_ids),),
                )
                for iid, ext, fsize in cur.fetchall():
                    same_res_meta[int(iid)] = (str(ext), int(fsize or 0))

        with log_path.open("w", encoding="utf-8") as log_f:
            same_res_total = sum(
                1 for _, sw, sh, mw, mh, _, _ in pairs.values() if sw == mw and sh == mh
            )
            log_f.write(f"=== SHIMMIE2 DEDUP-DB REPORT ({mode_lbl}) ===\n")
            log_f.write(f"Downscale Tag:  {downscale_tag}\n")
            log_f.write(
                f"Matched Pairs:  {len(pairs):,} "
                f"(downscale={len(pairs) - same_res_total:,}, same_res={same_res_total:,})\n"
            )
            log_f.write(f"Censor Guard:   {censor_rejected:,} rejected\n")
            if verify_rgb:
                log_f.write(f"RGB Rejected:   {rgb_rejected:,}\n")
            log_f.write("\n")

            for small_id, (master_id, sw, sh, mw, mh, dist, artist) in sorted(
                pairs.items(), key=lambda kv: (kv[1][6], kv[1][0], kv[0])
            ):
                rgb_part = ""
                if small_id in rgb_metrics:
                    mae, blk = rgb_metrics[small_id]
                    chain_note = " (chained)" if small_id in chained_ids else ""
                    rgb_part = f" | mae={mae:.2f} | block={blk:.2f}{chain_note}"
                if sw == mw and sh == mh:
                    s_ext, s_sz = same_res_meta.get(small_id, ("?", 0))
                    m_ext, m_sz = same_res_meta.get(master_id, ("?", 0))
                    log_f.write(
                        f"[SAME_RES] small_id={small_id} ({sw}x{sh} {s_ext} {s_sz // 1024}KB) -> "
                        f"master_id={master_id} ({mw}x{mh} {m_ext} {m_sz // 1024}KB) | "
                        f"dhash={dist}{rgb_part} | artist={artist}\n"
                    )
                else:
                    log_f.write(
                        f"[DOWNSCALE] small_id={small_id} ({sw}x{sh}) -> "
                        f"master_id={master_id} ({mw}x{mh}) | dhash={dist}{rgb_part} | artist={artist}\n"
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
                        artist = excluded.artist,
                        merged = CASE
                            WHEN downscale_pairs.master_id != excluded.master_id THEN 0
                            ELSE downscale_pairs.merged
                        END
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
                    tagged_pairs_count = len(pairs)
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
            rollback_if_aborted(pg_conn)
            print(
                f"\nRecalculating tag usage counts for {len(affected_tag_ids):,} touched tag(s)..."
            )
            with pg_conn.cursor() as cur:
                recalculate_tag_counts(cur, affected_tag_ids, prune_orphans=True)
            pg_conn.commit()
        pg_conn.close()
        dhash_conn.close()

    print(f"\n[✓] dedup-db complete. Log: {log_path.resolve()}")

    if do_purge:
        if dry_run:
            print("[INFO] --purge skipped during --dry-run.")
        elif tagged_pairs_count > 0:
            from types import SimpleNamespace

            from tools import purge as purge_mod

            print(f"\n[*] Chaining into purge for '{downscale_tag}' (whitelist disabled)...")
            purge_mod.purge_images(
                SimpleNamespace(
                    spath=args.spath,
                    blacklist="blacklist.txt",
                    tag=downscale_tag,
                    ignore_whitelist=True,
                    dry_run=False,
                    no_cleanup=False,
                )
            )
        else:
            print("[INFO] --purge skipped (0 duplicates tagged).")
