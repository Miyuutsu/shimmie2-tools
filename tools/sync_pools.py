"""Builds and chronologically orders per-artist Shimmie2 Pools from database/timeline_index.db."""

import re
import sqlite3
from collections import defaultdict
from dataclasses import dataclass

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import TIMELINE_DB_PATH
from functions.db_cache import get_shimmie_db_credentials, load_char_and_artist_maps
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


PIXIV_SRC_RE = re.compile(
    r"^https?://(?:www\.)?pixiv\.net/(?:en/)?artworks/(\d+)/?$", re.IGNORECASE
)
PIXIV_PAGE_RE = re.compile(r"_p(\d{1,4})(?:[_.\s-]|$)", re.IGNORECASE)


def _prune_empty_and_report_orphans(cur, *, dry_run: bool) -> None:
    """Deletes 0-post pools and reports remaining pools whose artist prefix has no active artist:* tag."""
    cur.execute(
        """
        SELECT p.id, p.title
        FROM pools p
        LEFT JOIN pool_images pi ON pi.pool_id = p.id
        GROUP BY p.id, p.title
        HAVING COUNT(pi.image_id) = 0
        ORDER BY p.title ASC
        """
    )
    empty_pools = cur.fetchall()
    if empty_pools:
        print(f"\n[*] Found {len(empty_pools):,} empty pool(s):")
        for pid, title in empty_pools:
            prefix = "[DRY RUN] Would delete" if dry_run else "[-] Deleting"
            print(f"  {prefix} empty pool '{title}' (id={pid})")
        if not dry_run:
            cur.execute("DELETE FROM pools WHERE id = ANY(%s)", ([int(r[0]) for r in empty_pools],))
    else:
        print("\n[✓] No empty pools found.")

    cur.execute(
        "SELECT LOWER(substring(tag FROM 8)) FROM tags WHERE tag LIKE 'artist:%%' AND count > 0"
    )
    active_artists = {str(r[0]) for r in cur.fetchall() if r[0]}

    empty_ids = {int(r[0]) for r in empty_pools}
    cur.execute("SELECT id, title, posts FROM pools ORDER BY title ASC")
    orphan_titles: list[tuple[int, str, int]] = []
    for pid, title, posts in cur.fetchall():
        if int(pid) in empty_ids or " - " not in str(title):
            continue
        artist_prefix = str(title).split(" - ", 1)[0].strip().lower()
        if (
            artist_prefix
            and artist_prefix not in active_artists
            and not artist_prefix.startswith("pixiv ")
        ):
            orphan_titles.append((int(pid), str(title), int(posts or 0)))

    if orphan_titles:
        print(
            f"\n[INFO] Pools whose artist prefix has no active artist:* tag ({len(orphan_titles):,}):"
        )
        for pid, title, posts in orphan_titles[:30]:
            print(f"  - '{title}' (id={pid}, {posts:,} posts)")
        if len(orphan_titles) > 30:
            print(f"  ... and {len(orphan_titles) - 30:,} more")


def _sync_pools_from_pixiv_sources(args, db_config: dict) -> None:
    """Creates/updates multi-page Pixiv artwork pools directly from PostgreSQL images.source."""
    min_pages = max(2, int(getattr(args, "min_pages", 2) or 2))
    artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    is_public = bool(getattr(args, "public", False))
    reverse_order = bool(getattr(args, "desc", False))
    effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        user_id = _resolve_user_id(cur, effective_user)

        print(f"[*] Scanning PostgreSQL for multi-page Pixiv artworks (>= {min_pages} pages)...")
        cur.execute(
            """
            WITH multi AS (
                SELECT source
                FROM images
                WHERE source LIKE 'https://www.pixiv.net/en/artworks/%%'
                GROUP BY source
                HAVING COUNT(*) >= %s
            )
            SELECT i.id, i.source, COALESCE(i.filename, '')
            FROM images i
            JOIN multi m ON m.source = i.source
            """,
            (min_pages,),
        )
        rows = cur.fetchall()
        if not rows:
            print("[✓] No multi-page Pixiv sets found.")
            if getattr(args, "prune_empty", False):
                _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)
                if not args.dry_run:
                    conn.commit()
            return

        by_artwork: dict[str, list[tuple[int, int, str]]] = defaultdict(list)
        all_ids: list[int] = []
        for iid, src, fname in rows:
            m = PIXIV_SRC_RE.match(str(src).strip())
            if not m:
                continue
            art_id = m.group(1)
            pm = PIXIV_PAGE_RE.search(str(fname))
            page_num = int(pm.group(1)) if pm else 999999
            by_artwork[art_id].append((int(iid), page_num, str(fname)))
            all_ids.append(int(iid))

        artist_by_img: dict[int, set[str]] = defaultdict(set)
        for i in range(0, len(all_ids), 10000):
            chunk = all_ids[i : i + 10000]
            cur.execute(
                """
                SELECT it.image_id, substring(t.tag FROM 8)
                FROM image_tags it
                JOIN tags t ON t.id = it.tag_id
                WHERE it.image_id = ANY(%s)
                  AND t.tag LIKE 'artist:%%'
                  AND t.tag NOT IN (
                      'artist:tagme', 'artist:banned_artist',
                      'artist:anonymous_artist', 'artist:unknown_artist'
                  )
                """,
                (chunk,),
            )
            for iid, slug in cur.fetchall():
                artist_by_img[int(iid)].add(str(slug))

        cur.execute("SELECT id, title, posts FROM pools")
        existing_pools = {str(t): (int(pid), int(cnt or 0)) for pid, t, cnt in cur.fetchall()}

        synced = 0
        unchanged = 0
        for art_id, items in sorted(by_artwork.items()):
            artists = sorted({a for iid, _, _ in items for a in artist_by_img.get(iid, ())})
            artist_lbl = artists[0] if len(artists) == 1 else ""
            if artist_filter and artist_lbl.lower() != artist_filter:
                continue

            items.sort(key=lambda x: (x[1], x[2], x[0]), reverse=reverse_order)
            ordered_ids = [iid for iid, _, _ in items]
            title = (f"{artist_lbl} - Pixiv {art_id}" if artist_lbl else f"Pixiv {art_id}")[:255]

            if args.dry_run:
                print(f"  [DRY RUN] Pool '{title}': {len(ordered_ids):,} pages")
                synced += 1
                continue

            if existing := existing_pools.get(title):
                pool_id, cur_posts = existing
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (pool_id,),
                )
                existing_ids = [int(r[0]) for r in cur.fetchall()]
                if existing_ids == ordered_ids and cur_posts == len(ordered_ids):
                    unchanged += 1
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
                        f"Multi-page Pixiv artwork https://www.pixiv.net/en/artworks/{art_id}",
                    ),
                )
                pool_id = int(cur.fetchone()[0])

            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO pool_images (pool_id, image_id, image_order) VALUES %s",
                [(pool_id, iid, pos) for pos, iid in enumerate(ordered_ids, start=1)],
                page_size=5000,
            )
            cur.execute(
                "UPDATE pools SET posts = %s, lastupdated = CURRENT_TIMESTAMP WHERE id = %s",
                (len(ordered_ids), pool_id),
            )
            synced += 1

        if getattr(args, "prune_empty", False):
            _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)

        if not args.dry_run:
            conn.commit()

        print(
            f"\n[✓] Pixiv source-pool sync complete: {synced:,} synced/previewed, "
            f"{unchanged:,} unchanged."
        )


def run_sync_pools(args) -> None:
    """Main CLI entry point for sync-pools."""
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    if getattr(args, "from_sources", False):
        _sync_pools_from_pixiv_sources(args, db_config)
        return

    if not TIMELINE_DB_PATH.is_file():
        print(f"[ERROR] Timeline DB not found: {TIMELINE_DB_PATH}. Run prep-paid first.")
        return

    _, raw_artist_map = load_char_and_artist_maps(require_files=False)
    artist_map = {
        k.strip().lower(): v.strip().lower() for k, v in raw_artist_map.items() if k and v
    }
    aliases_by_canon: dict[str, set[str]] = defaultdict(set)
    for alias_k, canon_v in artist_map.items():
        if alias_k != canon_v:
            aliases_by_canon[canon_v].add(alias_k)

    raw_artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    artist_filter = artist_map.get(raw_artist_filter, raw_artist_filter)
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
        if getattr(args, "prune_empty", False):
            with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
                _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)
                if not args.dry_run:
                    conn.commit()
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
            if getattr(args, "prune_empty", False):
                _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)
                if not args.dry_run:
                    conn.commit()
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
                    WHERE tag LIKE 'artist:%%'
                      AND tag NOT IN (
                          'artist:tagme',
                          'artist:banned_artist',
                          'artist:anonymous_artist',
                          'artist:unknown_artist',
                          'artist:various_artists'
                      )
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

        # Pass A: Learn timeline idx_artist -> live canonical artist from single-artist posts
        rename_votes: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        for hsh, (_, live_artists) in matched_images.items():
            idx_artist = by_md5[hsh][0]
            live_canon = sorted({artist_map.get(a.lower(), a) for a in live_artists})
            if len(live_canon) == 1:
                rename_votes[idx_artist.lower()][live_canon[0]] += 1

        inferred_idx_map: dict[str, str] = {}
        for idx_low, votes in rename_votes.items():
            top_artist, top_cnt = max(votes.items(), key=lambda kv: kv[1])
            if top_cnt * 2 >= sum(votes.values()):
                inferred_idx_map[idx_low] = top_artist

        # Pass B: Group into one pool per artist (canonicalizing via live artist:* tags and artists.db)
        pools_by_artist: dict[str, list[PoolEntry]] = defaultdict(list)
        for hsh, (img_id, live_artists) in matched_images.items():
            idx_artist, platform, post_id_num, pub_ts, page_idx, _ = by_md5[hsh]
            idx_low = idx_artist.lower()
            idx_canon = artist_map.get(idx_low, idx_artist)
            inferred = inferred_idx_map.get(idx_low)
            live_canon = sorted({artist_map.get(a.lower(), a) for a in live_artists})

            if len(live_canon) == 1:
                canonical_artist = live_canon[0]
            elif len(live_canon) > 1:
                if idx_canon in live_canon:
                    canonical_artist = idx_canon
                elif inferred and inferred in live_canon:
                    canonical_artist = inferred
                else:
                    canonical_artist = inferred or idx_canon
            else:
                canonical_artist = inferred or idx_canon

            if idx_low != canonical_artist.lower():
                aliases_by_canon[canonical_artist.lower()].add(idx_artist)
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

        cur.execute("SELECT id, title, posts FROM pools")
        existing_pools: dict[str, tuple[int, int]] = {
            str(t): (int(pid), int(cnt or 0)) for pid, t, cnt in cur.fetchall()
        }
        active_artists_lower = {a.lower() for a in pools_by_artist}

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

            obsolete_pools: list[tuple[int, str, int]] = []
            seen_obs_ids: set[int] = set()
            for alias_name in sorted(aliases_by_canon.get(artist.lower(), ())):
                if alias_name.lower() in active_artists_lower:
                    continue
                alias_title = title_fmt.format(
                    artist=alias_name, tag=tag_filter, tag_title=tag_title
                )[:255]
                if alias_title == title:
                    continue
                if obs := existing_pools.get(alias_title):
                    obs_id, obs_posts = obs
                    if obs_id not in seen_obs_ids:
                        seen_obs_ids.add(obs_id)
                        obsolete_pools.append((obs_id, alias_title, obs_posts))

            if args.dry_run:
                obs_note = (
                    f" (would merge & delete {len(obsolete_pools)} alias pool(s): "
                    f"{', '.join(t for _, t, _ in obsolete_pools)})"
                    if obsolete_pools
                    else ""
                )
                print(f"  [DRY RUN] Pool '{title}': {len(ordered_ids):,} posts{obs_note}")
                continue

            obsolete_extra_ids: list[int] = []
            for obs_id, _, _ in obsolete_pools:
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (obs_id,),
                )
                obsolete_extra_ids.extend(int(r[0]) for r in cur.fetchall())

            existing_pool = existing_pools.get(title)
            indexed_set = set(ordered_ids)
            needs_write = True

            if existing_pool is not None:
                pool_id, current_posts = existing_pool
                # Preserve any manually added images in the pool (or merged alias pools)
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (pool_id,),
                )
                existing_ids = [int(r[0]) for r in cur.fetchall()]
                manual_tail = [
                    iid for iid in (*existing_ids, *obsolete_extra_ids) if iid not in indexed_set
                ]
                final_ids = ordered_ids + list(dict.fromkeys(manual_tail))

                if final_ids == existing_ids and current_posts == len(final_ids):
                    needs_write = False
                    if not obsolete_pools:
                        print(
                            f"  [=] Unchanged pool '{title}' (id={pool_id}): {len(final_ids):,} posts"
                        )
                        continue
                else:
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
                manual_tail = [iid for iid in obsolete_extra_ids if iid not in indexed_set]
                final_ids = ordered_ids + list(dict.fromkeys(manual_tail))

            if needs_write:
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
                existing_pools[title] = (pool_id, len(final_ids))
                print(f"  [✓] Synced pool '{title}' (id={pool_id}): {len(final_ids):,} posts")

            for obs_id, obs_title, obs_posts in obsolete_pools:
                cur.execute("DELETE FROM pool_images WHERE pool_id = %s", (obs_id,))
                cur.execute("DELETE FROM pools WHERE id = %s", (obs_id,))
                existing_pools.pop(obs_title, None)
                print(
                    f"  [-] Merged & removed obsolete alias pool '{obs_title}' "
                    f"(id={obs_id}, {obs_posts:,} posts) -> '{title}'"
                )

        if getattr(args, "prune_empty", False):
            _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)

        if not args.dry_run:
            conn.commit()
            print("\n[✓] Pool synchronization complete.")
