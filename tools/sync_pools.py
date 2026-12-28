"""Builds and chronologically orders per-artist Shimmie2 Pools from database/timeline_index.db."""

import sqlite3
from collections import defaultdict
from dataclasses import dataclass

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import TIMELINE_DB_PATH
from functions.db_cache import get_shimmie_db_credentials, load_char_and_artist_maps
from functions.source_resolver import MULTI_IMAGE_PLATFORMS, parse_source_identity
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


_SOURCE_POOL_PREFIXES = tuple(
    f"{_format_tag_title(p).lower()} " for p in sorted(MULTI_IMAGE_PLATFORMS)
)


def _load_artist_tid_map(cur) -> dict[str, int]:
    """Loads {artist_slug_lower: tag_id} for all active artist:* tags in PostgreSQL."""
    cur.execute("SELECT id, substring(tag FROM 8) FROM tags WHERE tag LIKE 'artist:%%'")
    return {str(slug).strip().lower(): int(tid) for tid, slug in cur.fetchall() if slug}


def _filter_valid_tail(
    cur,
    artist_slug: str,
    tail_ids: list[int],
    artist_tid_by_slug: dict[str, int],
) -> list[int]:
    """Keeps only existing pool_images IDs that still carry artist:<artist_slug> in PostgreSQL."""
    if not tail_ids:
        return []
    artist_tid = artist_tid_by_slug.get(artist_slug.lower())
    if artist_tid is None:
        return []
    valid_ids: set[int] = set()
    for i in range(0, len(tail_ids), 10000):
        chunk = tail_ids[i : i + 10000]
        cur.execute(
            "SELECT image_id FROM image_tags WHERE tag_id = %s AND image_id = ANY(%s)",
            (artist_tid, chunk),
        )
        valid_ids.update(int(r[0]) for r in cur.fetchall())
    return [iid for iid in tail_ids if iid in valid_ids]


def _scrub_stale_template_pools(
    cur,
    existing_pools: dict[str, tuple[int, int, str]],
    active_artists_lower: set[str],
    artist_tid_by_slug: dict[str, int],
    *,
    title_fmt: str,
    primary_tag: str,
    tag_title: str,
    artist_filter: str,
    replace: bool,
    dry_run: bool,
) -> tuple[int, int, int]:
    """Scrubs stale posts from inactive pools matching title_fmt so --prune-empty can delete empty ones."""
    sentinel = "\x00ARTIST\x00"
    rendered = title_fmt.format(artist=sentinel, tag=primary_tag, tag_title=tag_title)
    if sentinel not in rendered:
        return 0, 0, 0
    tpl_prefix, tpl_suffix = rendered.split(sentinel, 1)
    if not tpl_prefix and not tpl_suffix:
        return 0, 0, 0

    pools_scrubbed = 0
    links_removed = 0
    pools_emptied = 0

    for title, (pool_id, cur_posts, desc) in sorted(existing_pools.items()):
        if tpl_prefix and not title.startswith(tpl_prefix):
            continue
        if tpl_suffix and not title.endswith(tpl_suffix):
            continue
        end_idx = len(title) - len(tpl_suffix) if tpl_suffix else len(title)
        pool_artist = title[len(tpl_prefix) : end_idx].strip()
        if not pool_artist:
            continue
        pool_artist_low = pool_artist.lower()
        if pool_artist_low in active_artists_lower:
            continue
        if artist_filter and pool_artist_low != artist_filter:
            continue
        if " " in pool_artist and f"for artist:{pool_artist_low}" not in desc.lower():
            continue

        cur.execute(
            "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
            (pool_id,),
        )
        existing_ids = [int(r[0]) for r in cur.fetchall()]
        if not existing_ids and cur_posts == 0:
            continue

        valid_ids = (
            []
            if replace
            else _filter_valid_tail(cur, pool_artist_low, existing_ids, artist_tid_by_slug)
        )
        removed = len(existing_ids) - len(valid_ids)
        if removed == 0 and cur_posts == len(valid_ids):
            continue

        pools_scrubbed += 1
        links_removed += removed
        if not valid_ids:
            pools_emptied += 1

        if dry_run:
            if pools_scrubbed <= 25:
                print(
                    f"  [DRY RUN SCRUB] '{title}': -{removed:,} stale post(s) "
                    f"({len(existing_ids):,} -> {len(valid_ids):,})"
                )
            continue

        cur.execute("DELETE FROM pool_images WHERE pool_id = %s", (pool_id,))
        if valid_ids:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO pool_images (pool_id, image_id, image_order) VALUES %s",
                [(pool_id, iid, pos) for pos, iid in enumerate(valid_ids, start=1)],
                page_size=5000,
            )
        cur.execute(
            "UPDATE pools SET posts = %s, lastupdated = CURRENT_TIMESTAMP WHERE id = %s",
            (len(valid_ids), pool_id),
        )

    if pools_scrubbed:
        prefix = "[DRY RUN] Would scrub" if dry_run else "[*] Scrubbed"
        print(
            f"\n{prefix} {pools_scrubbed:,} inactive matching pool(s): "
            f"-{links_removed:,} stale post link(s) ({pools_emptied:,} now empty)."
        )
    return pools_scrubbed, links_removed, pools_emptied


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
        title_str = str(title)
        left_first, right_rest = (p.strip().lower() for p in title_str.split(" - ", 1))
        left_rest, right_last = (p.strip().lower() for p in title_str.rsplit(" - ", 1))
        if (
            left_first in active_artists
            or right_rest in active_artists
            or left_rest in active_artists
            or right_last in active_artists
            or left_first.startswith(_SOURCE_POOL_PREFIXES)
        ):
            continue
        orphan_titles.append((int(pid), title_str, int(posts or 0)))

    if orphan_titles:
        print(
            f"\n[INFO] Pools whose artist prefix has no active artist:* tag ({len(orphan_titles):,}):"
        )
        for pid, title, posts in orphan_titles[:30]:
            print(f"  - '{title}' (id={pid}, {posts:,} posts)")
        if len(orphan_titles) > 30:
            print(f"  ... and {len(orphan_titles) - 30:,} more")


def _sync_pools_from_sources(args, db_config: dict) -> None:
    """Creates/updates multi-page post pools directly from PostgreSQL images.source across supported platforms."""
    min_pages = max(2, int(getattr(args, "min_pages", 2) or 2))
    artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    raw_plat = (getattr(args, "platform", "pixiv") or "pixiv").strip().lower()
    allowed_platforms = (
        MULTI_IMAGE_PLATFORMS
        if raw_plat == "all"
        else {("twitter" if p == "x" else p) for p in (x.strip() for x in raw_plat.split(",")) if p}
    )
    is_public = bool(getattr(args, "public", False))
    reverse_order = bool(getattr(args, "desc", False))
    effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        user_id = _resolve_user_id(cur, effective_user)

        plat_lbl = "all platforms" if raw_plat == "all" else ", ".join(sorted(allowed_platforms))
        print(f"[*] Scanning PostgreSQL for multi-page sets ({plat_lbl}, >= {min_pages} pages)...")

        if allowed_platforms == {"pixiv"}:
            cur.execute(
                """
                WITH multi AS (
                    SELECT source
                    FROM images
                    WHERE source LIKE '%%pixiv.net/%%artworks/%%'
                       OR source LIKE '%%pximg.net/%%'
                    GROUP BY source
                    HAVING COUNT(*) >= %s
                )
                SELECT i.id, i.source, COALESCE(i.filename, '')
                FROM images i
                JOIN multi m ON m.source = i.source
                """,
                (min_pages,),
            )
        else:
            cur.execute(
                """
                WITH multi AS (
                    SELECT source
                    FROM images
                    WHERE source IS NOT NULL AND BTRIM(source) != ''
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
        by_post: dict[tuple[str, str], list[tuple[int, int, str, str]]] = defaultdict(list)
        all_ids: list[int] = []
        for iid, src, fname in rows:
            ident = parse_source_identity(str(src), str(fname))
            if not ident.post_id or ident.platform not in allowed_platforms:
                continue
            page_num = ident.page_num if ident.page_num is not None else 999999
            by_post[(ident.platform, ident.post_id)].append(
                (int(iid), page_num, str(fname), ident.canonical_url)
            )
            all_ids.append(int(iid))

        by_post = {k: v for k, v in by_post.items() if len(v) >= min_pages}
        if not by_post:
            print(f"[✓] No multi-page sets found ({plat_lbl}).")
            if getattr(args, "prune_empty", False):
                _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)
                if not args.dry_run:
                    conn.commit()
            return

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
        for (plat, post_id), items in sorted(by_post.items()):
            artists = sorted({a for iid, _, _, _ in items for a in artist_by_img.get(iid, ())})
            artist_lbl = artists[0] if len(artists) == 1 else ""
            if artist_filter and artist_lbl.lower() != artist_filter:
                continue

            items.sort(key=lambda x: (x[1], x[2], x[0]), reverse=reverse_order)
            ordered_ids = [iid for iid, _, _, _ in items]
            plat_title = _format_tag_title(plat)
            title = (
                f"{artist_lbl} - {plat_title} {post_id}"
                if artist_lbl
                else f"{plat_title} {post_id}"
            )[:255]
            canon_url = next((u for _, _, _, u in items if u), "")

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
                        f"Multi-page {plat_title} post {canon_url}".strip(),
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
            f"\n[✓] Source-pool sync complete ({plat_lbl}): {synced:,} synced/previewed, "
            f"{unchanged:,} unchanged."
        )


def _sync_pools_from_db(args, db_config: dict) -> None:
    """Builds/updates per-artist pools directly from PostgreSQL using --tag (no timeline_index.db)."""
    raw_tag_arg = (getattr(args, "tag", "") or "").strip().lower()
    tag_list = [t.strip() for t in raw_tag_arg.split(",") if t.strip()]
    if not tag_list or "all" in tag_list:
        print(
            "[ERROR] --from-db requires one or more concrete tags via --tag "
            '(e.g., --tag "imported_on:20261226" or --tag "twitter,imported_on:20261226").'
        )
        return

    _, raw_artist_map = load_char_and_artist_maps(require_files=False)
    artist_map = {
        k.strip().lower(): v.strip().lower() for k, v in raw_artist_map.items() if k and v
    }
    raw_artist_filter = (getattr(args, "artist", "") or "").strip().lower()
    artist_filter = artist_map.get(raw_artist_filter, raw_artist_filter)
    min_posts = max(1, int(getattr(args, "min_posts", 1) or 1))
    is_public = bool(getattr(args, "public", False))
    reverse_order = bool(getattr(args, "desc", False))
    replace_pools = bool(getattr(args, "replace", False))
    effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")

    primary_tag = tag_list[0]
    tag_title = _format_tag_title(primary_tag)
    title_fmt = (
        args.title_template
        if getattr(args, "title_template", None)
        else (
            "{artist} - Paid Rewards" if primary_tag == "paid_reward" else "{artist} - {tag_title}"
        )
    )

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        user_id = _resolve_user_id(cur, effective_user)

        cur.execute("SELECT LOWER(tag), id FROM tags WHERE LOWER(tag) = ANY(%s)", (tag_list,))
        found_tags = {str(t): int(tid) for t, tid in cur.fetchall()}
        missing = [t for t in tag_list if t not in found_tags]
        if missing:
            print(f"[!] Tag(s) not found in PostgreSQL: {', '.join(missing)}")
            return

        req_tids = [found_tags[t] for t in tag_list]
        extra_clauses = [
            "EXISTS (SELECT 1 FROM image_tags it_x WHERE it_x.image_id = i.id AND it_x.tag_id = %s)"
            for _ in req_tids[1:]
        ]
        extra_sql = f" AND {' AND '.join(extra_clauses)}" if extra_clauses else ""

        print(f"[*] Querying PostgreSQL posts matching tag(s): {', '.join(tag_list)}...")
        cur.execute(
            f"""
            SELECT i.id, COALESCE(i.source, ''), COALESCE(i.filename, '')
            FROM image_tags it0
            JOIN images i ON i.id = it0.image_id
            WHERE it0.tag_id = %s{extra_sql}
            """,
            tuple(req_tids),
        )
        rows = [(int(r[0]), str(r[1]), str(r[2])) for r in cur.fetchall()]
        if not rows:
            print(f"[!] No posts matched tag(s): {', '.join(tag_list)}")
            if getattr(args, "prune_empty", False):
                _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)
                if not args.dry_run:
                    conn.commit()
            return

        artist_by_img: dict[int, set[str]] = defaultdict(set)
        all_ids = [r[0] for r in rows]
        for i in tqdm.tqdm(
            range(0, len(all_ids), 10000),
            desc="Loading artist tags",
            leave=False,
        ):
            chunk = all_ids[i : i + 10000]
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
                artist_by_img[int(img_id)].add(str(tag).split(":", 1)[1])

        pools_by_artist: dict[str, list[tuple[float, str, int, int, str, int]]] = defaultdict(list)
        no_artist_cnt = 0
        for img_id, src, fname in rows:
            live_artists = artist_by_img.get(img_id)
            if not live_artists:
                no_artist_cnt += 1
                continue
            ident = parse_source_identity(src, fname)
            sort_item = (
                ident.published_ts,
                ident.platform,
                ident.post_id_num,
                ident.page_num if ident.page_num is not None else 0,
                fname.lower(),
                img_id,
            )
            for canon in sorted({artist_map.get(a.lower(), a) for a in live_artists}):
                if artist_filter and canon.lower() != artist_filter:
                    continue
                pools_by_artist[canon].append(sort_item)

        if min_posts > 1:
            pools_by_artist = {
                a: items for a, items in pools_by_artist.items() if len(items) >= min_posts
            }

        print(
            f"[INFO] Matched {len(rows):,} post(s) across {len(pools_by_artist):,} artist pool(s) "
            f"(skipped {no_artist_cnt:,} post(s) without a real artist:* tag)."
        )

        artist_tid_by_slug = _load_artist_tid_map(cur)
        active_artists_lower = {a.lower() for a in pools_by_artist}
        cur.execute("SELECT id, title, posts, COALESCE(description, '') FROM pools")
        existing_pools: dict[str, tuple[int, int, str]] = {
            str(t): (int(pid), int(cnt or 0), str(desc)) for pid, t, cnt, desc in cur.fetchall()
        }

        if args.dry_run:
            ranked = sorted(pools_by_artist.items(), key=lambda kv: (-len(kv[1]), kv[0]))
            new_cnt = sum(
                1
                for a, _ in ranked
                if title_fmt.format(artist=a, tag=primary_tag, tag_title=tag_title)[:255]
                not in existing_pools
            )
            upd_cnt = len(ranked) - new_cnt
            print(
                f"\n[DRY RUN] Would create {new_cnt:,} new pool(s) and check/update {upd_cnt:,} existing pool(s)."
            )
            print("Top 25 pools by post count:")
            for artist, items in ranked[:25]:
                title = title_fmt.format(artist=artist, tag=primary_tag, tag_title=tag_title)[:255]
                tag_lbl = "UPDATE" if title in existing_pools else "NEW"
                print(f"  [{tag_lbl}] '{title}': {len(items):,} post(s)")
            _scrub_stale_template_pools(
                cur,
                existing_pools,
                active_artists_lower,
                artist_tid_by_slug,
                title_fmt=title_fmt,
                primary_tag=primary_tag,
                tag_title=tag_title,
                artist_filter=artist_filter,
                replace=replace_pools,
                dry_run=True,
            )
            if getattr(args, "prune_empty", False):
                _prune_empty_and_report_orphans(cur, dry_run=True)
            return

        created = 0
        updated = 0
        unchanged = 0
        for artist, items in tqdm.tqdm(
            sorted(pools_by_artist.items()), desc="Syncing DB pools", unit="pool"
        ):
            if reverse_order:
                items.sort(key=lambda e: (-e[0], e[1], -e[2], e[3], e[4], e[5]))
            else:
                items.sort(key=lambda e: (e[0], e[1], e[2], e[3], e[4], e[5]))

            ordered_ids = list(dict.fromkeys(e[5] for e in items))
            title = title_fmt.format(artist=artist, tag=primary_tag, tag_title=tag_title)[:255]

            if existing := existing_pools.get(title):
                pool_id, current_posts, _ = existing
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (pool_id,),
                )
                existing_ids = [int(r[0]) for r in cur.fetchall()]
                if replace_pools:
                    final_ids = ordered_ids
                else:
                    indexed_set = set(ordered_ids)
                    raw_tail = list(
                        dict.fromkeys(iid for iid in existing_ids if iid not in indexed_set)
                    )
                    manual_tail = _filter_valid_tail(cur, artist, raw_tail, artist_tid_by_slug)
                    final_ids = ordered_ids + manual_tail

                if final_ids == existing_ids and current_posts == len(final_ids):
                    unchanged += 1
                    continue
                cur.execute("DELETE FROM pool_images WHERE pool_id = %s", (pool_id,))
                updated += 1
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
                        f"DB-synced {tag_title} archive for artist:{artist} (tags: {', '.join(tag_list)})",
                    ),
                )
                pool_id = int(cur.fetchone()[0])
                final_ids = ordered_ids
                created += 1

            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO pool_images (pool_id, image_id, image_order) VALUES %s",
                [(pool_id, iid, pos) for pos, iid in enumerate(final_ids, start=1)],
                page_size=5000,
            )
            cur.execute(
                "UPDATE pools SET posts = %s, lastupdated = CURRENT_TIMESTAMP WHERE id = %s",
                (len(final_ids), pool_id),
            )
            existing_pools[title] = (pool_id, len(final_ids), "")

        _scrub_stale_template_pools(
            cur,
            existing_pools,
            active_artists_lower,
            artist_tid_by_slug,
            title_fmt=title_fmt,
            primary_tag=primary_tag,
            tag_title=tag_title,
            artist_filter=artist_filter,
            replace=replace_pools,
            dry_run=False,
        )

        if getattr(args, "prune_empty", False):
            _prune_empty_and_report_orphans(cur, dry_run=False)

        conn.commit()
        print(
            f"\n[✓] DB pool sync complete: {created:,} created, {updated:,} updated, "
            f"{unchanged:,} unchanged."
        )


def run_sync_pools(args) -> None:
    """Main CLI entry point for sync-pools."""
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    if getattr(args, "from_sources", False):
        _sync_pools_from_sources(args, db_config)
        return

    if getattr(args, "from_db", False):
        _sync_pools_from_db(args, db_config)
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
        replace_pools = bool(getattr(args, "replace", False))

        print(
            f"[INFO] Tag '{tag_filter}': matched {len(matched_images):,}/{len(by_md5):,} indexed files "
            f"across {len(pools_by_artist):,} artist pool(s)."
        )

        artist_tid_by_slug = _load_artist_tid_map(cur)
        cur.execute("SELECT id, title, posts, COALESCE(description, '') FROM pools")
        existing_pools: dict[str, tuple[int, int, str]] = {
            str(t): (int(pid), int(cnt or 0), str(desc)) for pid, t, cnt, desc in cur.fetchall()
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
                    obs_id, obs_posts, _ = obs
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
                pool_id, current_posts, _ = existing_pool
                cur.execute(
                    "SELECT image_id FROM pool_images WHERE pool_id = %s ORDER BY image_order ASC",
                    (pool_id,),
                )
                existing_ids = [int(r[0]) for r in cur.fetchall()]
                if replace_pools:
                    final_ids = ordered_ids
                else:
                    raw_tail = list(
                        dict.fromkeys(
                            iid
                            for iid in (*existing_ids, *obsolete_extra_ids)
                            if iid not in indexed_set
                        )
                    )
                    manual_tail = _filter_valid_tail(cur, artist, raw_tail, artist_tid_by_slug)
                    final_ids = ordered_ids + manual_tail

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
                if replace_pools:
                    final_ids = ordered_ids
                else:
                    raw_tail = list(
                        dict.fromkeys(iid for iid in obsolete_extra_ids if iid not in indexed_set)
                    )
                    manual_tail = _filter_valid_tail(cur, artist, raw_tail, artist_tid_by_slug)
                    final_ids = ordered_ids + manual_tail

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
                existing_pools[title] = (pool_id, len(final_ids), "")
                print(f"  [✓] Synced pool '{title}' (id={pool_id}): {len(final_ids):,} posts")

            for obs_id, obs_title, obs_posts in obsolete_pools:
                cur.execute("DELETE FROM pool_images WHERE pool_id = %s", (obs_id,))
                cur.execute("DELETE FROM pools WHERE id = %s", (obs_id,))
                existing_pools.pop(obs_title, None)
                print(
                    f"  [-] Merged & removed obsolete alias pool '{obs_title}' "
                    f"(id={obs_id}, {obs_posts:,} posts) -> '{title}'"
                )

        _scrub_stale_template_pools(
            cur,
            existing_pools,
            active_artists_lower,
            artist_tid_by_slug,
            title_fmt=title_fmt,
            primary_tag=tag_filter,
            tag_title=tag_title,
            artist_filter=artist_filter,
            replace=replace_pools,
            dry_run=args.dry_run,
        )

        if getattr(args, "prune_empty", False):
            _prune_empty_and_report_orphans(cur, dry_run=args.dry_run)

        if not args.dry_run:
            conn.commit()
            print("\n[✓] Pool synchronization complete.")
