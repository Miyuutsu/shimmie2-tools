"""Builds and chronologically orders per-artist Shimmie2 Pools from database/timeline_index.db."""

import sqlite3
from collections import defaultdict
from dataclasses import dataclass

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import TIMELINE_DB_PATH
from functions.db_cache import get_shimmie_db_credentials
from tools.importer import _resolve_user_id

_DATE_SOURCE_RANK = {
    "json": 6,
    "snowflake": 5,
    "anchor_exact": 4,
    "interpolated": 3,
    "anchor_clamped": 2,
    "extrapolated": 2,
    "anchor_nearest": 1,
    "post_id_only": 1,
    "json_added": 0,
    "mtime": 0,
    "unknown": 0,
}

_TAG_TITLE_OVERRIDES = {
    "paid_reward": "Paid Rewards",
    "twitter": "Twitter",
    "x": "Twitter",
    "pixiv": "Pixiv",
    "fanbox": "Fanbox",
    "fantia": "Fantia",
    "patreon": "Patreon",
    "all": "All Works",
}


def _format_tag_title(tag: str) -> str:
    """Formats a bucket/tag slug into a human-friendly pool subtitle."""
    clean = tag.split(":", 1)[-1].strip().lower()
    if clean in _TAG_TITLE_OVERRIDES:
        return _TAG_TITLE_OVERRIDES[clean]
    return clean.replace("_", " ").title() or "Archive"


@dataclass(slots=True)
class PoolEntry:
    """Single image entry with its chronological sort key."""

    image_id: int
    published_ts: float
    platform: str
    post_id_num: int
    page_index: int


def run_sync_pools(args) -> None:
    """Main CLI entry point for sync-pools."""
    if not TIMELINE_DB_PATH.is_file():
        print(f"[ERROR] Timeline DB not found: {TIMELINE_DB_PATH}. Run prep-paid first.")
        return

    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    tag_filter = (getattr(args, "tag", "paid_reward") or "paid_reward").strip().lower()
    tag_title = _format_tag_title(tag_filter)

    live_artist_md5s: list[str] = []
    if artist_filter:
        with psycopg2.connect(**db_config) as lookup_conn, lookup_conn.cursor() as lookup_cur:
            lookup_cur.execute(
                """
                SELECT i.hash
                FROM tags t
                JOIN image_tags it ON it.tag_id = t.id
                JOIN images i ON i.id = it.image_id
                WHERE t.tag = %s
                """,
                (f"artist:{artist_filter}",),
            )
            live_artist_md5s = [r[0].strip().lower() for r in lookup_cur.fetchall() if r[0]]

    with sqlite3.connect(TIMELINE_DB_PATH) as sconn:
        cols = {row[1] for row in sconn.execute("PRAGMA table_info(timeline_items)")}
        has_bucket = "bucket" in cols

        tag_clause = ""
        tag_params: list[str] = []
        if tag_filter != "all":
            if has_bucket:
                tag_clause = "(LOWER(bucket) = ? OR (',' || LOWER(extra_tags) || ',') LIKE ? OR LOWER(platform) = ?)"
                tag_params.extend((tag_filter, f"%,{tag_filter},%", tag_filter))
            else:
                tag_clause = "((',' || LOWER(extra_tags) || ',') LIKE ? OR LOWER(platform) = ?)"
                tag_params.extend((f"%,{tag_filter},%", tag_filter))

        rows = []
        if artist_filter:
            artist_where = f"LOWER(artist) = ?{' AND ' + tag_clause if tag_clause else ''}"
            rows.extend(
                sconn.execute(
                    f"""
                    SELECT md5, artist, platform, post_id_num, published_ts, page_index, date_source
                    FROM timeline_items
                    WHERE {artist_where}
                    """,
                    (artist_filter, *tag_params),
                ).fetchall()
            )
            for idx in range(0, len(live_artist_md5s), 900):
                chunk = live_artist_md5s[idx : idx + 900]
                placeholders = ",".join(["?"] * len(chunk))
                md5_where = f"md5 IN ({placeholders}){' AND ' + tag_clause if tag_clause else ''}"
                rows.extend(
                    sconn.execute(
                        f"""
                        SELECT md5, artist, platform, post_id_num, published_ts, page_index, date_source
                        FROM timeline_items
                        WHERE {md5_where}
                        """,
                        (*chunk, *tag_params),
                    ).fetchall()
                )
        else:
            where_sql = f"WHERE {tag_clause}" if tag_clause else ""
            rows = sconn.execute(
                f"""
                SELECT md5, artist, platform, post_id_num, published_ts, page_index, date_source
                FROM timeline_items
                {where_sql}
                """,
                tuple(tag_params),
            ).fetchall()

    if not rows:
        print(
            f"[!] No matching timeline entries found in timeline_index.db for tag='{tag_filter}'."
        )
        return

    by_md5: dict[str, tuple[str, str, int, float, int, int]] = {}
    for md5, artist, platform, post_id_num, pub_ts, page_idx, date_src in rows:
        key = md5.lower()
        rank = _DATE_SOURCE_RANK.get(str(date_src or ""), 0)
        prev = by_md5.get(key)
        if prev is None or rank > prev[5]:
            by_md5[key] = (artist, platform, int(post_id_num), float(pub_ts), int(page_idx), rank)
    md5_list = list(by_md5.keys())
    effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        user_id = _resolve_user_id(cur, effective_user)

        # Fetch matching imported images and their current live artist:* tags
        matched_ids: dict[str, int] = {}
        for i in tqdm.tqdm(
            range(0, len(md5_list), 10000),
            desc="Matching MD5s in Shimmie2",
            leave=False,
        ):
            chunk = md5_list[i : i + 10000]
            cur.execute("SELECT hash, id FROM images WHERE hash = ANY(%s)", (chunk,))
            for hsh, img_id in cur.fetchall():
                matched_ids[hsh.strip().lower()] = int(img_id)

        if not matched_ids:
            print("[!] None of the indexed MD5s exist in Shimmie2 yet.")
            return

        # 2. Fetch ONLY artist:* tags for matched image IDs
        artist_tags_by_img: dict[int, set[str]] = defaultdict(set)
        id_list = list(matched_ids.values())
        for i in tqdm.tqdm(
            range(0, len(id_list), 10000),
            desc="Loading artist tags",
            leave=False,
        ):
            chunk = id_list[i : i + 10000]
            cur.execute(
                """
                WITH artist_tags AS MATERIALIZED (
                    SELECT id, tag
                    FROM tags
                    WHERE tag LIKE 'artist:%%' AND tag != 'artist:tagme'
                )
                SELECT it.image_id, at.tag
                FROM image_tags it
                JOIN artist_tags at ON at.id = it.tag_id
                WHERE it.image_id = ANY(%s)
                """,
                (chunk,),
            )
            for img_id, tag in cur.fetchall():
                artist_tags_by_img[int(img_id)].add(tag.split(":", 1)[1])

        matched_images: dict[str, tuple[int, list[str]]] = {
            hsh: (img_id, sorted(artist_tags_by_img.get(img_id, ())))
            for hsh, img_id in matched_ids.items()
        }

        # Group into one pool per artist (preferring the live curated artist:* tag when unique)
        pools_by_artist: dict[str, list[PoolEntry]] = defaultdict(list)
        for hsh, (img_id, live_artists) in matched_images.items():
            idx_artist, platform, post_id_num, pub_ts, page_idx, _ = by_md5[hsh]
            canonical_artist = live_artists[0] if len(live_artists) == 1 else idx_artist
            if artist_filter and canonical_artist.lower() != artist_filter:
                continue
            pools_by_artist[canonical_artist].append(
                PoolEntry(
                    image_id=img_id,
                    published_ts=pub_ts,
                    platform=platform,
                    post_id_num=post_id_num,
                    page_index=page_idx,
                )
            )

        title_fmt = (
            args.title_template
            if getattr(args, "title_template", None)
            else (
                "{artist} - Paid Rewards"
                if tag_filter == "paid_reward"
                else "{artist} - {tag_title}"
            )
        )
        reverse_order = bool(getattr(args, "desc", False))
        is_public = bool(getattr(args, "public", False))

        print(
            f"[INFO] Tag '{tag_filter}': matched {len(matched_images):,}/{len(by_md5):,} indexed files "
            f"across {len(pools_by_artist):,} artist pool(s)."
        )

        for artist, entries in sorted(pools_by_artist.items()):
            if reverse_order:
                # Newest posts first; 1-hour buckets keep same-sitting drops in creation ID order
                # while preserving forward page order (p0, p1, p2...) inside each post
                entries.sort(
                    key=lambda e: (
                        -int(e.published_ts // 3600),
                        e.platform,
                        -e.post_id_num,
                        -e.published_ts,
                        e.page_index,
                        e.image_id,
                    )
                )
            else:
                entries.sort(
                    key=lambda e: (
                        int(e.published_ts // 3600),
                        e.platform,
                        e.post_id_num,
                        e.published_ts,
                        e.page_index,
                        e.image_id,
                    )
                )
            # Deduplicate by image_id preserving sort order
            ordered_ids = list(dict.fromkeys(e.image_id for e in entries))
            title = title_fmt.format(artist=artist, tag=tag_filter, tag_title=tag_title)[:255]

            if args.dry_run:
                print(f"  [DRY RUN] Pool '{title}': {len(ordered_ids):,} posts")
                continue

            cur.execute("SELECT id, posts FROM pools WHERE title = %s", (title,))
            existing_pool = cur.fetchone()

            if existing_pool is not None:
                pool_id, current_posts = int(existing_pool[0]), int(existing_pool[1])
                # Preserve any manually added images in the pool that aren't in timeline_index.db
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (pool_id,),
                )
                existing_ids = [int(r[0]) for r in cur.fetchall()]
                indexed_set = set(ordered_ids)
                manual_tail = [iid for iid in existing_ids if iid not in indexed_set]
                final_ids = ordered_ids + list(dict.fromkeys(manual_tail))

                if final_ids == existing_ids and current_posts == len(final_ids):
                    print(
                        f"  [=] Unchanged pool '{title}' (id={pool_id}): {len(final_ids):,} posts"
                    )
                    continue

                cur.execute("DELETE FROM pool_images WHERE pool_id = %s", (pool_id,))
            else:
                cur.execute(
                    """
                    INSERT INTO pools (user_id, public, title, description, posts)
                    VALUES (%s, %s, %s, %s, 0)
                    RETURNING id
                    """,
                    (
                        user_id,
                        is_public,
                        title,
                        f"Chronological {tag_title} archive for artist:{artist}",
                    ),
                )
                pool_id = int(cur.fetchone()[0])
                final_ids = ordered_ids

            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO pool_images (pool_id, image_id, image_order) VALUES %s",
                [(pool_id, iid, pos) for pos, iid in enumerate(final_ids, start=1)],
                page_size=5000,
            )
            cur.execute(
                """
                UPDATE pools
                SET posts = %s, lastupdated = CURRENT_TIMESTAMP
                WHERE id = %s
                """,
                (len(final_ids), pool_id),
            )
            print(f"  [✓] Synced pool '{title}' (id={pool_id}): {len(final_ids):,} posts")

        if not args.dry_run:
            conn.commit()
            print("\n[✓] Pool synchronization complete.")
