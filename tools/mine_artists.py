"""Mines canonical artist alias mappings into database/artists.db from Postgres, wiki_pages, and Danbooru API."""

import base64
import csv
import html
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import orjson
import psycopg2
import requests
import tqdm

from functions.common import ADB_PATH, DB_DIR, resolve_log_path
from functions.db_cache import (
    get_shimmie_db_credentials,
    load_existing_artists_db,
    quote_ident,
)
from functions.tags_curation import load_tag_groups_metadata
from tools.triage import TRUSTED_BOORU_TAGS

DANBOORU_CACHE_DB_PATH = DB_DIR / "danbooru_wiki_cache.db"
DANBOORU_BASE_URL = "https://danbooru.donmai.us"
USER_AGENT = "shimmie2-tools/1.0 (local board metadata sync)"
_HTTP_SESSION = requests.Session()
_quote_ident = quote_ident

AUTHORITATIVE_BOORU_TAGS = (
    "booru:danbooru",
    "booru:gelbooru",
    "booru:e621",
    "booru:yandere",
    "booru:konachan",
    "booru:safebooru",
)

WHITESPACE_RE = re.compile(r"\s+")
ARTIST_PUNCT_RE = re.compile(r"[_-]")
HTML_BREAK_RE = re.compile(
    r"(?:<br\s*/?>|</p>|</li>|</div>|<h[1-6][^>]*>|</h[1-6]>)", re.IGNORECASE
)
HTML_TAG_RE = re.compile(r"<[^>]+>")
URL_EXTRACT_RE = re.compile(r"https?://[^\s<>\"'\]\)]+", re.IGNORECASE)
WIKI_NAME_LINE_RE = re.compile(
    r"^(?:the\s+)?(?:other\s+names?(?:\s*&\s*id)?|artist\s+name|japanese\s+name)\s*[:：]\s*(.+)$",
    re.IGNORECASE,
)
WIKI_PAREN_RE = re.compile(r"\(([^()]+)\)")
WIKI_SPLIT_RE = re.compile(r"\s*(?:,|/|;|、|\bor\b)\s*", re.IGNORECASE)
WIKI_ARTIST_HINT_RE = re.compile(
    r"(?:\bartist\b|\bdoujin\s+circle\b|\bmangaka\b|\billustrator\b|japanese\s+name\s*[:：]|other\s+names?\s*[:：])",
    re.IGNORECASE,
)

CREATOR_URL_PATTERNS = (
    (
        "pixiv_user",
        re.compile(r"pixiv\.net/(?:en/)?(?:users/|member\.php\?id=)(\d+)", re.IGNORECASE),
    ),
    ("fanbox_slug", re.compile(r"fanbox\.cc/@([^/?#]+)", re.IGNORECASE)),
    (
        "fanbox_sub",
        re.compile(r"https?://([a-z0-9_-]+)\.fanbox\.cc(?:/|$)", re.IGNORECASE),
    ),
    (
        "kemono_user",
        re.compile(
            r"(?:pawchive\.(?:pw|st)|kemono\.(?:cr|su|party))/([a-z0-9_-]+)/user/([^/?#]+)",
            re.IGNORECASE,
        ),
    ),
    ("fantia_club", re.compile(r"fantia\.jp/fanclubs/(\d+)", re.IGNORECASE)),
    ("skeb_user", re.compile(r"skeb\.jp/@([^/?#]+)", re.IGNORECASE)),
    ("fa_user", re.compile(r"furaffinity\.net/user/([^/?#]+)", re.IGNORECASE)),
    ("nijie_user", re.compile(r"nijie\.info/members\.php\?id=(\d+)", re.IGNORECASE)),
    (
        "da_user",
        re.compile(r"https?://([a-z0-9_-]+)\.deviantart\.com(?:/|$)", re.IGNORECASE),
    ),
    (
        "fediverse_user",
        re.compile(r"(misskey\.io|baraag\.net|pawoo\.net)/@([^/?#]+)", re.IGNORECASE),
    ),
    (
        "tumblr_user",
        re.compile(r"https?://([a-z0-9_-]+)\.tumblr\.com(?:/|$)", re.IGNORECASE),
    ),
    (
        "bsky_user",
        re.compile(r"bsky\.app/profile/([a-z0-9_.-]+)(?:/|$)", re.IGNORECASE),
    ),
    (
        "twitter_user",
        re.compile(r"(?:x\.com|twitter\.com)/([a-z0-9_]{2,30})(?:/status/\d+|/?$)", re.IGNORECASE),
    ),
)

HANDLE_CREATOR_PREFIXES = frozenset(
    {
        "twitter",
        "fanbox_slug",
        "skeb_user",
        "fa_user",
        "da_user",
        "fediverse_user",
        "tumblr_user",
        "bsky_user",
    }
)
SUSPECT_HANDLE_RE = re.compile(
    r"(?:^|_)(?:bot|staff|official|news|info|shop|store|event|fes|prj|project|magazine|kirara)(?:$|_|\d+)",
    re.IGNORECASE,
)
ALNUM_CLEAN_RE = re.compile(r"[^a-z0-9]+")
IGNORED_SUBDOMAINS = {
    "www",
    "downloads",
    "api",
    "help",
    "official",
    "sta",
    "fav",
    "comments",
    "assets",
    "media",
    "staff",
}
IGNORED_TWITTER_HANDLES = {
    "i",
    "web",
    "home",
    "search",
    "explore",
    "intent",
    "share",
    "hashtag",
    "status",
    "tos",
    "privacy",
}


def _extract_creator_key(url: str) -> str | None:
    """Extracts a stable platform+creator identity key from a source or profile URL."""
    if not url:
        return None
    clean = url.strip().rstrip(".,;:")
    for kind, pattern in CREATOR_URL_PATTERNS:
        match = pattern.search(clean)
        if not match:
            continue
        groups = [g.strip().lower() for g in match.groups() if g]
        if kind in {"fanbox_sub", "da_user", "tumblr_user"}:
            if groups[0] in IGNORED_SUBDOMAINS:
                continue
            prefix = "fanbox_slug" if kind == "fanbox_sub" else kind
            return f"{prefix}:{groups[0]}"
        if kind == "bsky_user":
            if groups[0].startswith("did:"):
                continue
            return f"bsky_user:{groups[0]}"
        if kind == "twitter_user":
            if groups[0] in IGNORED_TWITTER_HANDLES:
                continue
            return f"twitter:{groups[0]}"
        if kind == "kemono_user":
            return f"archive_{groups[0]}:{groups[1]}"
        return f"{kind}:{':'.join(groups)}"
    return None


def _extract_handle_from_creator_key(ckey: str) -> str | None:
    """Extracts a normalized non-numeric username slug from a handle-based creator key."""
    if not ckey or ":" not in ckey:
        return None
    kind, rest = ckey.split(":", 1)
    if kind not in HANDLE_CREATOR_PREFIXES:
        return None
    handle = (
        rest.rsplit(":", 1)[-1].strip().lower()
        if kind == "fediverse_user"
        else rest.strip().lower()
    )
    if kind == "bsky_user" and handle.endswith(".bsky.social"):
        handle = handle[: -len(".bsky.social")]
    if not handle or len(handle) < 2 or handle.isdigit():
        return None
    return handle


def _names_look_related(slug_a: str, slug_b: str) -> bool:
    """Conservative lexical check for handle/canonical pairs (strips _(qualifier) & punctuation)."""

    def _parts(slug: str) -> set[str]:
        low = slug.strip().lower()
        out = {ALNUM_CLEAN_RE.sub("", low)}
        if "_(" in low and low.endswith(")"):
            base, qual = low[:-1].rsplit("_(", 1)
            out.add(ALNUM_CLEAN_RE.sub("", base))
            out.add(ALNUM_CLEAN_RE.sub("", qual))
        return {p for p in out if len(p) >= 3}

    parts_a = _parts(slug_a)
    parts_b = _parts(slug_b)
    if parts_a & parts_b:
        return True
    for pa in parts_a:
        for pb in parts_b:
            shorter, longer = (pa, pb) if len(pa) <= len(pb) else (pb, pa)
            if len(shorter) >= 5 and shorter in longer:
                return True
    return False


def _load_junk_artists(file_path: str | None) -> set[str] | None:
    """Loads ignored bot/repost/staff artist slugs from a newline-delimited file."""
    if not file_path:
        return set()
    path = Path(file_path).expanduser()
    if not path.is_file():
        print(f"[ERROR] Junk artists file not found: {path}")
        return None
    junk: set[str] = set()
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.split("#", 1)[0].strip().lower()
        if not line:
            continue
        if line.startswith("artist:"):
            line = line[7:].strip()
        slug = WHITESPACE_RE.sub("_", line).strip("_")
        if slug:
            junk.add(slug)
    print(f"[INFO] Loaded {len(junk):,} ignored junk artist(s) from {path}.")
    return junk


def http_get_json(
    url: str,
    params: dict[str, str | int] | None = None,
    *,
    headers: dict[str, str] | None = None,
    delay: float = 0.4,
    timeout: int = 25,
    retries: int = 3,
    raise_on_error: bool = False,
) -> Any:
    """Issues a polite GET request using a shared TLS keep-alive session."""
    if delay > 0:
        time.sleep(delay)
    req_headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if headers:
        req_headers.update(headers)

    for attempt in range(retries):
        try:
            resp = _HTTP_SESSION.get(url, params=params, headers=req_headers, timeout=timeout)
            if resp.status_code == 404:
                return None
            if resp.status_code in {429, 500, 502, 503, 504} and attempt < retries - 1:
                time.sleep(max(1.5, (2**attempt) * max(delay, 1.0)))
                continue
            if resp.status_code >= 400:
                if raise_on_error:
                    resp.raise_for_status()
                return None
            raw = resp.content.strip()
            return orjson.loads(raw) if raw else None
        except requests.HTTPError:
            raise
        except (requests.RequestException, orjson.JSONDecodeError):
            if attempt < retries - 1:
                time.sleep(max(1.0, (2**attempt) * max(delay, 1.0)))
                continue
            if raise_on_error:
                raise
            return None
    return None


def _fetch_artist_stats(cur) -> tuple[dict[str, int], dict[str, int], set[int]]:
    """Returns (global_counts, trusted_booru_counts, trusted_booru_tag_ids) for all artist:* tags."""
    cur.execute("SELECT id FROM tags WHERE tag = ANY(%s)", (list(TRUSTED_BOORU_TAGS),))
    trusted_booru_ids = {int(r[0]) for r in cur.fetchall()}

    cur.execute("SELECT id, tag, count FROM tags WHERE tag LIKE 'artist:%%' AND count > 0")
    global_counts: dict[str, int] = {}
    artist_tag_id_to_slug: dict[int, str] = {}
    for tid, tag_name, cnt in cur.fetchall():
        slug = tag_name.split(":", 1)[1].strip().lower()
        if slug and slug != "tagme":
            global_counts[slug] = int(cnt or 0)
            artist_tag_id_to_slug[int(tid)] = slug

    trusted_counts: dict[str, int] = {}
    if trusted_booru_ids and artist_tag_id_to_slug:
        print("[*] Counting trusted-booru occurrences per artist:* tag...")
        cur.execute(
            """
            WITH booru_imgs AS MATERIALIZED (
                SELECT DISTINCT image_id
                FROM image_tags
                WHERE tag_id = ANY(%s)
            )
            SELECT it.tag_id, COUNT(*)
            FROM image_tags it
            JOIN booru_imgs bi ON bi.image_id = it.image_id
            WHERE it.tag_id = ANY(%s)
            GROUP BY it.tag_id
            """,
            (list(trusted_booru_ids), list(artist_tag_id_to_slug)),
        )
        for tid, cnt in cur.fetchall():
            if slug := artist_tag_id_to_slug.get(int(tid)):
                trusted_counts[slug] = int(cnt or 0)

    return global_counts, trusted_counts, trusted_booru_ids


def _scan_source_urls(
    pg_conn,
    trusted_booru_ids: set[int],
    junk_artists: set[str] | None = None,
) -> tuple[
    dict[str, Counter[str]],
    dict[str, Counter[str]],
    dict[str, tuple[str, str]],
    dict[str, Counter[str]],
    Counter[str],
    dict[str, set[str]],
]:
    """Scans images.source once for Pass 1A (single-artist pivots) and Pass 1B (multi-artist source handles)."""
    print("\n[*] Pass 1: Scanning creator source URLs in PostgreSQL...")
    junk_set = junk_artists or set()
    creator_artists: dict[str, Counter[str]] = defaultdict(Counter)
    creator_trusted: dict[str, Counter[str]] = defaultdict(Counter)
    artist_url_counts: dict[str, Counter[tuple[str, str]]] = defaultdict(Counter)
    handle_targets: dict[str, Counter[str]] = defaultdict(Counter)
    handle_total: Counter[str] = Counter()
    non_source_partners: dict[str, set[str]] = defaultdict(set)

    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, tag FROM tags WHERE tag LIKE 'artist:%%' AND tag != 'artist:tagme'")
        artist_id_map = {int(tid): t.split(":", 1)[1].strip().lower() for tid, t in cur.fetchall()}
        if not artist_id_map:
            return (
                creator_artists,
                creator_trusted,
                {},
                handle_targets,
                handle_total,
                non_source_partners,
            )

        artist_ids = list(artist_id_map)
        last_id = 0
        chunk_size = 50000

        with tqdm.tqdm(desc="Scanning image sources", unit="post") as pbar:
            while True:
                cur.execute(
                    """
                    SELECT id, source
                    FROM images
                    WHERE id > %s
                    ORDER BY id ASC
                    LIMIT %s
                    """,
                    (last_id, chunk_size),
                )
                rows = cur.fetchall()
                if not rows:
                    break
                last_id = int(rows[-1][0])
                pbar.update(len(rows))

                matched_keys: dict[int, tuple[str, str]] = {}
                for img_id, src in rows:
                    if src and (ckey := _extract_creator_key(src)):
                        matched_keys[int(img_id)] = (ckey, src.strip())

                if not matched_keys:
                    continue

                matched_ids = list(matched_keys)
                cur.execute(
                    """
                    SELECT image_id, tag_id
                    FROM image_tags
                    WHERE image_id = ANY(%s)
                      AND tag_id = ANY(%s)
                    """,
                    (matched_ids, artist_ids),
                )
                img_artists: dict[int, list[str]] = defaultdict(list)
                for iid, tid in cur.fetchall():
                    if slug := artist_id_map.get(int(tid)):
                        img_artists[int(iid)].append(slug)

                single_artist_ids: list[int] = []
                for iid, arts in img_artists.items():
                    if len(arts) == 1:
                        if arts[0] not in junk_set:
                            single_artist_ids.append(iid)
                        continue

                    # Pass 1B: Multi-artist post where source URL names a handle-based creator
                    ckey, _ = matched_keys[iid]
                    src_handle = _extract_handle_from_creator_key(ckey)
                    if not src_handle:
                        continue
                    art_set = set(arts)
                    if src_handle in art_set and src_handle not in junk_set:
                        valid_others = [a for a in art_set if a != src_handle and a not in junk_set]
                        if valid_others:
                            handle_total[src_handle] += 1
                            for other in valid_others:
                                handle_targets[src_handle][other] += 1
                    for a in art_set:
                        if a != src_handle and a not in junk_set:
                            non_source_partners[a].add(src_handle)

                if not single_artist_ids:
                    continue

                trusted_img_ids: set[int] = set()
                if trusted_booru_ids:
                    cur.execute(
                        """
                        SELECT DISTINCT image_id
                        FROM image_tags
                        WHERE image_id = ANY(%s)
                          AND tag_id = ANY(%s)
                        """,
                        (single_artist_ids, list(trusted_booru_ids)),
                    )
                    trusted_img_ids = {int(r[0]) for r in cur.fetchall()}

                for iid in single_artist_ids:
                    ckey, raw_url = matched_keys[iid]
                    slug = img_artists[iid][0]
                    creator_artists[ckey][slug] += 1
                    artist_url_counts[slug][(ckey, raw_url)] += 1
                    if iid in trusted_img_ids:
                        creator_trusted[ckey][slug] += 1

    artist_sample_urls: dict[str, tuple[str, str]] = {}
    for slug, u_counts in artist_url_counts.items():
        (ckey, sample_url), _ = u_counts.most_common(1)[0]
        artist_sample_urls[slug] = (ckey, sample_url)

    return (
        creator_artists,
        creator_trusted,
        artist_sample_urls,
        handle_targets,
        handle_total,
        non_source_partners,
    )


def _mine_from_source_url_pivots(
    creator_artists: dict[str, Counter[str]],
    creator_trusted: dict[str, Counter[str]],
    global_counts: dict[str, int],
    trusted_counts: dict[str, int],
    canonical_targets: set[str],
    min_posts: int,
) -> list[tuple[str, str, str, int, float]]:
    """Votes alias -> canonical across multi-slug creator URLs discovered in Pass 1."""
    alias_votes: dict[str, Counter[str]] = defaultdict(Counter)
    for ckey, counts in creator_artists.items():
        if len(counts) < 2:
            continue
        t_counts = creator_trusted.get(ckey, Counter())

        def _canon_rank(a: str, tc: Counter[str] = t_counts, c: Counter[str] = counts) -> tuple:
            return (
                1 if tc[a] > 0 else 0,
                1 if trusted_counts.get(a, 0) > 0 else 0,
                1 if a in canonical_targets else 0,
                trusted_counts.get(a, 0),
                global_counts.get(a, 0),
                c[a],
            )

        best_canon = max(counts, key=_canon_rank)
        best_global = global_counts.get(best_canon, 0)
        best_trusted = trusted_counts.get(best_canon, 0)

        for alias, cnt in counts.items():
            if alias == best_canon or cnt < min_posts:
                continue
            alias_trusted = trusted_counts.get(alias, 0)
            alias_global = global_counts.get(alias, 0)
            if alias_trusted >= 25 and alias_trusted * 5 >= max(1, best_trusted):
                continue
            if best_trusted == 0 and best_global < alias_global * 2:
                continue
            alias_votes[alias][best_canon] += cnt

    discovered: list[tuple[str, str, str, int, float]] = []
    for alias, votes in alias_votes.items():
        total_votes = sum(votes.values())
        best_canon, top_votes = votes.most_common(1)[0]
        purity = top_votes / total_votes if total_votes else 0.0
        if top_votes >= min_posts and purity >= 0.85:
            discovered.append((alias, best_canon, "source_url_pivot", top_votes, purity))

    print(f"  -> Found {len(discovered):,} candidate alias(es) from creator source URLs.")
    return discovered


def _mine_from_source_handle_cooccurrence(
    handle_targets: dict[str, Counter[str]],
    handle_total: Counter[str],
    non_source_partners: dict[str, set[str]],
    trusted_counts: dict[str, int],
    known_artists_db: set[str],
    known_general: set[str],
    junk_artists: set[str],
    min_posts: int,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 1B: Mines strict unmapped source-URL handle -> canonical aliases from multi-artist posts."""
    discovered: list[tuple[str, str, str, int, float]] = []
    skipped_hub = 0
    min_unrelated = max(min_posts, 5)

    for handle, targets in handle_targets.items():
        # Never alias handles already in artists.db, general tags, or junk list (prevents retweeter flips)
        if handle in known_artists_db or handle in known_general or handle in junk_artists:
            continue

        top_target, top_shared = targets.most_common(1)[0]
        if top_target == handle or top_target in known_general or top_target in junk_artists:
            continue

        # Target must be a verified canonical artist (in artists.db or backed by trusted boorus)
        if top_target not in known_artists_db and trusted_counts.get(top_target, 0) < min_posts:
            continue

        total_h = handle_total[handle]
        if total_h <= 0:
            continue
        share = top_shared / total_h
        name_match = _names_look_related(handle, top_target)

        if not name_match and SUSPECT_HANDLE_RE.search(handle):
            skipped_hub += 1
            continue
        if not name_match and trusted_counts.get(handle, 0) >= 10:
            skipped_hub += 1
            continue
        # Reject repost/event/retweeter accounts that appear on multiple other creators' source URLs
        if not name_match and len(non_source_partners.get(handle, ())) >= 2:
            skipped_hub += 1
            continue
        if len(targets) >= 5 and share < 0.95:
            skipped_hub += 1
            continue

        required_posts = min_posts if name_match else min_unrelated
        if share >= 0.85 and top_shared >= required_posts:
            discovered.append(
                (handle, top_target, "source_handle_alias", top_shared, round(share, 4))
            )

    print(
        f"  -> Found {len(discovered):,} high-confidence source-handle alias(es) "
        f"(Pass 1B; skipped {skipped_hub:,} hub/suspect handle(s))."
    )
    return discovered


def _mine_from_merged_cooccurrence(
    pg_conn,
    global_counts: dict[str, int],
    trusted_counts: dict[str, int],
    trusted_booru_ids: set[int],
    min_overlap: int,
    junk_artists: set[str] | None = None,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 2: Mines alias -> canonical pairs from multi-artist merged posts using tag_histories."""
    print("\n[*] Pass 2: Mining artist aliases from merged multi-artist posts...")
    if not trusted_booru_ids:
        print("  -> Skipped (no trusted booru:* tags found in PostgreSQL).")
        return []

    with pg_conn.cursor() as cur:
        cur.execute("SELECT id, tag FROM tags WHERE tag LIKE 'artist:%%' AND tag != 'artist:tagme'")
        artist_id_map = {int(tid): t.split(":", 1)[1].strip().lower() for tid, t in cur.fetchall()}
        if not artist_id_map:
            return []

        cur.execute(
            """
            WITH booru_imgs AS MATERIALIZED (
                SELECT DISTINCT image_id
                FROM image_tags
                WHERE tag_id = ANY(%s)
            ),
            multi_artist AS (
                SELECT it.image_id, array_agg(it.tag_id) AS artist_tids
                FROM image_tags it
                JOIN booru_imgs bi ON bi.image_id = it.image_id
                WHERE it.tag_id = ANY(%s)
                GROUP BY it.image_id
                HAVING COUNT(*) = 2
            )
            SELECT
                ma.image_id,
                ma.artist_tids,
                (
                    SELECT th.tags
                    FROM tag_histories th
                    WHERE th.image_id = ma.image_id
                    ORDER BY th.id ASC
                    LIMIT 1
                ) AS earliest_tags
            FROM multi_artist ma
            """,
            (list(trusted_booru_ids), list(artist_id_map)),
        )
        rows = cur.fetchall()

    print(f"  -> Inspecting {len(rows):,} dual-artist trusted-booru post(s)...")
    pair_counts: Counter[tuple[str, str]] = Counter()
    post_merge_votes: Counter[tuple[str, str]] = Counter()
    alias_partner_counts: dict[str, Counter[str]] = defaultdict(Counter)

    junk_set = junk_artists or set()
    for _, artist_tids, earliest_tags in rows:
        slugs = [artist_id_map[int(tid)] for tid in artist_tids if int(tid) in artist_id_map]
        if len(slugs) != 2 or slugs[0] == slugs[1] or slugs[0] in junk_set or slugs[1] in junk_set:
            continue

        a, b = slugs[0], slugs[1]
        earliest_set = {t.strip().lower() for t in (earliest_tags or "").split() if t.strip()}
        a_early = f"artist:{a}" in earliest_set
        b_early = f"artist:{b}" in earliest_set

        if a_early and not b_early:
            canon, alias = a, b
            post_merge_votes[(alias, canon)] += 1
        elif b_early and not a_early:
            canon, alias = b, a
            post_merge_votes[(alias, canon)] += 1
        else:
            if (trusted_counts.get(a, 0), global_counts.get(a, 0)) >= (
                trusted_counts.get(b, 0),
                global_counts.get(b, 0),
            ):
                canon, alias = a, b
            else:
                canon, alias = b, a

        pair_counts[(alias, canon)] += 1
        alias_partner_counts[alias][canon] += 1

    discovered: list[tuple[str, str, str, int, float]] = []
    for (alias, canon), shared in pair_counts.items():
        if shared < min_overlap:
            continue

        total_partner_hits = sum(alias_partner_counts[alias].values())
        partner_purity = shared / total_partner_hits if total_partner_hits else 0.0
        if partner_purity < 0.85:
            continue

        alias_total = global_counts.get(alias, 0)
        alias_trusted = trusted_counts.get(alias, 0)
        canon_trusted = trusted_counts.get(canon, 0)

        solo_trusted_alias = max(0, alias_trusted - shared)
        if solo_trusted_alias > max(3, int(shared * 0.15)):
            continue
        if canon_trusted < shared:
            continue

        post_merge_ratio = post_merge_votes[(alias, canon)] / shared
        inclusion_ratio = shared / max(1, alias_total)

        if post_merge_ratio >= 0.75 or inclusion_ratio >= 0.40:
            conf = round(max(post_merge_ratio, inclusion_ratio) * partner_purity, 4)
            discovered.append((alias, canon, "merged_cooccurrence", shared, conf))

    print(f"  -> Found {len(discovered):,} candidate alias(es) from merged co-occurrence.")
    return discovered


def _parse_wiki_other_names(body: str) -> set[str]:
    """Extracts normalized alias tokens from Danbooru-style HTML/text wiki artist bodies."""
    plain = html.unescape(HTML_TAG_RE.sub("", HTML_BREAK_RE.sub("\n", body)))
    tokens: set[str] = set()

    for raw_line in plain.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        match = WIKI_NAME_LINE_RE.match(line)
        if not match:
            continue
        val = match.group(1).strip()

        # Capture simple parenthesized romanizations like (Akineso), ignoring prose notes
        for p_content in WIKI_PAREN_RE.findall(val):
            for sub in WIKI_SPLIT_RE.split(p_content):
                clean_p = WHITESPACE_RE.sub("_", sub.strip("\"'` .,:;").lower()).strip("_")
                if 2 <= len(clean_p) <= 40 and clean_p.count("_") <= 2 and ":" not in clean_p:
                    tokens.add(clean_p)

        stripped_val = WIKI_PAREN_RE.sub(" ", val)
        for part in WIKI_SPLIT_RE.split(stripped_val):
            clean = WHITESPACE_RE.sub("_", part.strip("\"'` .,:;").lower()).strip("_")
            if 2 <= len(clean) <= 40 and clean.count("_") <= 3 and ":" not in clean:
                tokens.add(clean)

    return tokens


def _mine_from_wiki_pages(
    pg_conn,
    creator_artists: dict[str, Counter[str]],
    global_counts: dict[str, int],
    trusted_counts: dict[str, int],
    existing_map: dict[str, str],
    known_general: set[str],
    min_posts: int,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 3: Parses local Shimmie2 wiki_pages for artist URLs and Other Names."""
    print("\n[*] Pass 3: Mining local PostgreSQL wiki_pages for artist URLs & Other Names...")
    with pg_conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.wiki_pages')")
        if not ((row := cur.fetchone()) and row[0] is not None):
            print("  -> Skipped (wiki_pages table not found).")
            return []

        cur.execute("""
            SELECT DISTINCT ON (LOWER(title))
                LOWER(REPLACE(TRIM(title), ' ', '_')) AS norm_title,
                body
            FROM wiki_pages
            WHERE body IS NOT NULL
              AND BTRIM(body) != ''
              AND title NOT ILIKE 'help:%%'
              AND title NOT ILIKE 'howto:%%'
              AND title NOT ILIKE 'tag_group:%%'
              AND title NOT ILIKE 'about:%%'
              AND title NOT ILIKE 'api:%%'
              AND title NOT ILIKE 'disclaimer:%%'
              AND title NOT ILIKE 'list_of_%%'
            ORDER BY LOWER(title), revision DESC
        """)
        rows = cur.fetchall()

    known_artists = set(existing_map) | set(existing_map.values()) | set(global_counts)
    db_artist_slugs = set(global_counts)

    url_to_wiki: dict[str, set[str]] = defaultdict(set)
    name_to_wiki: dict[str, set[str]] = defaultdict(set)
    artist_pages_parsed = 0

    for norm_title, body in tqdm.tqdm(rows, desc="Parsing wiki_pages", unit="page", leave=False):
        if not norm_title or not body:
            continue
        is_known_artist = norm_title in known_artists or norm_title.endswith("_(artist)")
        if not is_known_artist:
            continue
        if norm_title in known_general and not WIKI_ARTIST_HINT_RE.search(body[:800]):
            continue

        artist_pages_parsed += 1
        for raw_url in URL_EXTRACT_RE.findall(body):
            if ckey := _extract_creator_key(raw_url):
                url_to_wiki[ckey].add(norm_title)

        for alt_name in _parse_wiki_other_names(body):
            if (
                alt_name != norm_title
                and alt_name in db_artist_slugs
                and alt_name not in known_general
            ):
                name_to_wiki[alt_name].add(norm_title)

    discovered: list[tuple[str, str, str, int, float]] = []

    # 3A. Cross-link unique wiki creator URLs against Pass 1's images.source creators
    url_votes: dict[str, Counter[str]] = defaultdict(Counter)
    for ckey, wiki_titles in url_to_wiki.items():
        if len(wiki_titles) != 1 or ckey not in creator_artists:
            continue
        wiki_canon = next(iter(wiki_titles))
        for alias, cnt in creator_artists[ckey].items():
            if alias == wiki_canon or cnt < min_posts:
                continue
            if trusted_counts.get(alias, 0) >= 25:
                continue
            url_votes[alias][wiki_canon] += cnt

    url_hits = 0
    for alias, votes in url_votes.items():
        total = sum(votes.values())
        best_canon, top_cnt = votes.most_common(1)[0]
        purity = top_cnt / total if total else 0.0
        if top_cnt >= min_posts and purity >= 0.85:
            discovered.append((alias, best_canon, "wiki_url_pivot", top_cnt, purity))
            url_hits += 1

    # 3B. Unambiguous wiki Other Names matching an active Shimmie2 artist:* tag
    name_hits = 0
    for alias, wiki_titles in name_to_wiki.items():
        if len(wiki_titles) != 1:
            continue
        wiki_canon = next(iter(wiki_titles))
        if alias == wiki_canon or trusted_counts.get(alias, 0) >= 25:
            continue
        discovered.append(
            (alias, wiki_canon, "wiki_other_names", global_counts.get(alias, 1), 0.95)
        )
        name_hits += 1

    print(
        f"  -> Parsed {artist_pages_parsed:,} artist wiki page(s): "
        f"{url_hits:,} URL-pivot hit(s), {name_hits:,} Other-Names hit(s)."
    )
    return discovered


def _iter_danbooru_artist_records(file_path: Path):
    """Yields artist dicts from either a JSON array (.json) or JSONL (.jsonl/.ndjson) dump."""
    raw_bytes = file_path.read_bytes().lstrip()
    if raw_bytes.startswith(b"["):
        data = orjson.loads(raw_bytes)
        if isinstance(data, list):
            yield from (item for item in data if isinstance(item, dict))
        return

    with file_path.open("rb") as f:
        for line in f:
            stripped = line.strip()
            if not stripped:
                continue
            obj = orjson.loads(stripped)
            if isinstance(obj, dict):
                yield obj


def _mine_from_danbooru_artists_dump(
    dump_path: Path,
    known_general: set[str],
    db_artist_slugs: set[str] | None,
    only_db_matches: bool,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 4: Extracts unambiguous other_names -> name mappings from a local Danbooru dump."""
    print(f"\n[*] Pass 4: Parsing local Danbooru artist dump ({dump_path.name})...")
    canonical_names: set[str] = set()
    alias_to_canons: dict[str, set[str]] = defaultdict(set)

    for rec in _iter_danbooru_artist_records(dump_path):
        if rec.get("is_deleted") or rec.get("is_banned"):
            continue
        raw_name = str(rec.get("name") or "").strip().lower()
        if not raw_name:
            continue
        canon = WHITESPACE_RE.sub("_", raw_name)
        canonical_names.add(canon)

        other_names = rec.get("other_names") or []
        if isinstance(other_names, str):
            other_names = other_names.split()
        for raw_other in other_names:
            clean = WHITESPACE_RE.sub("_", str(raw_other).strip().lower()).strip("_")
            if len(clean) < 2 or clean == canon or ":" in clean:
                continue
            alias_to_canons[clean].add(canon)

    discovered: list[tuple[str, str, str, int, float]] = []
    for alias, targets in alias_to_canons.items():
        if len(targets) != 1:
            continue
        if alias in canonical_names or alias in known_general:
            continue
        if only_db_matches and db_artist_slugs is not None and alias not in db_artist_slugs:
            continue
        canon = next(iter(targets))
        discovered.append((alias, canon, "danbooru_artists_dump", 1, 1.0))

    print(f"  -> Extracted {len(discovered):,} unambiguous alias(es) from Danbooru dump.")
    return discovered


# ==========================================
# Pass 5: Danbooru Public JSON API + SQLite Cache
# ==========================================
def _init_danbooru_cache(db_path: Path = DANBOORU_CACHE_DB_PATH) -> sqlite3.Connection:
    """Initializes database/danbooru_wiki_cache.db for resumable Danbooru API lookups."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS tag_aliases (
            id INTEGER PRIMARY KEY,
            antecedent TEXT NOT NULL,
            consequent TEXT NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_db_alias_ant ON tag_aliases(antecedent)")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS artist_lookups (
            query_key TEXT PRIMARY KEY,
            canonical_name TEXT NOT NULL,
            match_type TEXT NOT NULL,
            checked_at TEXT NOT NULL
        )
    """)
    return conn


def _danbooru_get_json(
    endpoint: str,
    params: dict[str, str | int],
    *,
    auth_header: str | None = None,
    delay: float = 0.35,
) -> Any:
    """Performs a polite rate-limited GET against Danbooru's JSON API with TLS keep-alive."""
    headers = {"Authorization": auth_header} if auth_header else None
    data = http_get_json(
        f"{DANBOORU_BASE_URL}{endpoint}",
        params=params or None,
        headers=headers,
        delay=delay,
        retries=4,
        raise_on_error=True,
    )
    return [] if data is None else data


def _build_danbooru_auth(args) -> str | None:
    user = getattr(args, "danbooru_user", None) or os.environ.get("DANBOORU_USER", "").strip()
    key = getattr(args, "danbooru_key", None) or os.environ.get("DANBOORU_API_KEY", "").strip()
    if user and key:
        token = base64.b64encode(f"{user}:{key}".encode()).decode("ascii")
        return f"Basic {token}"
    return None


def _sync_danbooru_artist_aliases(
    cache_conn: sqlite3.Connection,
    *,
    auth_header: str | None,
    delay: float,
    refresh: bool,
) -> dict[str, str]:
    """Pass 5A: Bulk-syncs all active Danbooru artist tag aliases (1,000 per request) into SQLite."""
    print("\n[*] Pass 5A: Syncing active Danbooru artist tag aliases (/tag_aliases.json)...")
    done_row = cache_conn.execute(
        "SELECT value FROM meta WHERE key = 'aliases_complete'"
    ).fetchone()
    is_complete = bool(done_row and done_row[0] == "1")

    if refresh:
        cache_conn.execute("DELETE FROM tag_aliases")
        cache_conn.execute("DELETE FROM meta WHERE key IN ('aliases_complete', 'aliases_min_id')")
        cache_conn.commit()
        is_complete = False

    if not is_complete:
        min_row = cache_conn.execute("SELECT MIN(id) FROM tag_aliases").fetchone()
        before_id = int(min_row[0]) if min_row and min_row[0] is not None else None
        fetched_total = 0

        with tqdm.tqdm(desc="Fetching Danbooru artist aliases", unit="alias") as pbar:
            while True:
                params: dict[str, str | int] = {
                    "search[status]": "active",
                    "search[category]": "1",
                    "limit": 1000,
                }
                if before_id is not None:
                    params["page"] = f"b{before_id}"

                batch = _danbooru_get_json(
                    "/tag_aliases.json", params, auth_header=auth_header, delay=delay
                )
                if not isinstance(batch, list) or not batch:
                    break

                rows: list[tuple[int, str, str]] = []
                min_seen: int | None = None
                for item in batch:
                    if not isinstance(item, dict):
                        continue
                    aid = int(item.get("id") or 0)
                    ant = str(item.get("antecedent_name") or "").strip().lower()
                    con = str(item.get("consequent_name") or "").strip().lower()
                    if aid > 0:
                        min_seen = aid if min_seen is None else min(min_seen, aid)
                    if aid > 0 and ant and con and ant != con:
                        rows.append((aid, ant, con))

                if rows:
                    cache_conn.executemany(
                        "INSERT OR REPLACE INTO tag_aliases (id, antecedent, consequent) VALUES (?, ?, ?)",
                        rows,
                    )
                    cache_conn.commit()
                    fetched_total += len(rows)
                    pbar.update(len(rows))

                if (
                    len(batch) < 1000
                    or min_seen is None
                    or (before_id is not None and min_seen >= before_id)
                ):
                    break
                before_id = min_seen

        cache_conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('aliases_complete', '1')"
        )
        cache_conn.commit()
        print(
            f"  -> Synced {fetched_total:,} new artist alias(es) into {DANBOORU_CACHE_DB_PATH.name}."
        )
    else:
        print(f"  -> Using cached Danbooru artist aliases from {DANBOORU_CACHE_DB_PATH.name}.")

    alias_map: dict[str, str] = {}
    for ant, con in cache_conn.execute("SELECT antecedent, consequent FROM tag_aliases"):
        if ant and con and ant != con:
            alias_map[ant] = con
    print(f"  -> Loaded {len(alias_map):,} active Danbooru artist tag alias(es).")
    return alias_map


def _lookup_unresolved_via_danbooru_api(
    cache_conn: sqlite3.Connection,
    unresolved_slugs: list[str],
    artist_sample_urls: dict[str, tuple[str, str]],
    global_counts: dict[str, int],
    *,
    auth_header: str | None,
    delay: float,
    api_limit: int,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 5B: Queries /artists.json (name & URL finder) for remaining unresolved Shimmie2 artists."""
    if not unresolved_slugs:
        return []

    print(
        f"\n[*] Pass 5B: Resolving up to "
        f"{api_limit if api_limit else len(unresolved_slugs):,} unresolved artist(s) via /artists.json..."
    )

    cached_lookups = {
        str(k): (str(v), str(mt))
        for k, v, mt in cache_conn.execute(
            "SELECT query_key, canonical_name, match_type FROM artist_lookups"
        )
    }

    discovered: list[tuple[str, str, str, int, float]] = []
    api_requests = 0
    cache_hits = 0
    now_iso = datetime.now(UTC).isoformat()
    pending_writes: list[tuple[str, str, str, str]] = []

    def _flush_cache() -> None:
        if pending_writes:
            cache_conn.executemany(
                """
                INSERT OR REPLACE INTO artist_lookups (
                    query_key, canonical_name, match_type, checked_at
                ) VALUES (?, ?, ?, ?)
                """,
                pending_writes,
            )
            cache_conn.commit()
            pending_writes.clear()

    try:
        for slug in tqdm.tqdm(unresolved_slugs, desc="Danbooru API artists", unit="artist"):
            if api_limit and api_requests >= api_limit:
                break

            resolved_canon = ""
            resolved_src = ""

            # 1. Exact name / other_names lookup
            name_key = f"name:{slug}"
            if name_key in cached_lookups:
                cache_hits += 1
                c_name, c_type = cached_lookups[name_key]
                if c_name:
                    resolved_canon, resolved_src = c_name, c_type
            else:
                api_requests += 1
                data = _danbooru_get_json(
                    "/artists.json",
                    {
                        "search[any_name_matches]": slug,
                        "search[is_deleted]": "false",
                        "limit": 10,
                    },
                    auth_header=auth_header,
                    delay=delay,
                )
                exact_matches: set[str] = set()
                if isinstance(data, list):
                    for rec in data:
                        if (
                            not isinstance(rec, dict)
                            or rec.get("is_banned")
                            or rec.get("is_deleted")
                        ):
                            continue
                        a_name = WHITESPACE_RE.sub("_", str(rec.get("name") or "").strip().lower())
                        others = {
                            WHITESPACE_RE.sub("_", str(o).strip().lower())
                            for o in (rec.get("other_names") or ())
                            if o
                        }
                        if a_name and (slug == a_name or slug in others):
                            exact_matches.add(a_name)

                if len(exact_matches) == 1:
                    resolved_canon = next(iter(exact_matches))
                    resolved_src = "danbooru_api_name"
                cached_lookups[name_key] = (resolved_canon, resolved_src)
                pending_writes.append((name_key, resolved_canon, resolved_src or "miss", now_iso))

            # 2. Fallback: Danbooru Artist URL Finder using sample creator URL from images.source
            if not resolved_canon and slug in artist_sample_urls:
                if api_limit and api_requests >= api_limit:
                    break
                ckey, sample_url = artist_sample_urls[slug]
                url_key = f"url:{ckey}"
                if url_key in cached_lookups:
                    cache_hits += 1
                    c_name, c_type = cached_lookups[url_key]
                    if c_name:
                        resolved_canon, resolved_src = c_name, c_type
                else:
                    api_requests += 1
                    data = _danbooru_get_json(
                        "/artists.json",
                        {
                            "search[url_matches]": sample_url,
                            "search[is_deleted]": "false",
                            "limit": 10,
                        },
                        auth_header=auth_header,
                        delay=delay,
                    )
                    url_matches: set[str] = set()
                    if isinstance(data, list):
                        for rec in data:
                            if (
                                not isinstance(rec, dict)
                                or rec.get("is_banned")
                                or rec.get("is_deleted")
                            ):
                                continue
                            if a_name := WHITESPACE_RE.sub(
                                "_", str(rec.get("name") or "").strip().lower()
                            ):
                                url_matches.add(a_name)

                    if len(url_matches) == 1:
                        resolved_canon = next(iter(url_matches))
                        resolved_src = "danbooru_api_url"
                    cached_lookups[url_key] = (resolved_canon, resolved_src)
                    pending_writes.append(
                        (url_key, resolved_canon, resolved_src or "miss", now_iso)
                    )

            if resolved_canon and resolved_canon != slug:
                discovered.append(
                    (slug, resolved_canon, resolved_src, global_counts.get(slug, 1), 1.0)
                )

            if len(pending_writes) >= 50:
                _flush_cache()
    finally:
        _flush_cache()

    print(
        f"  -> API resolved {len(discovered):,} artist(s) "
        f"({api_requests:,} HTTP request(s), {cache_hits:,} cache hit(s))."
    )
    return discovered


def _fetch_candidate_auth_counts(
    db_config: dict | None,
    candidate_slugs: set[str],
) -> dict[str, int]:
    """Counts posts per candidate artist that carry at least one authoritative booru:* tag."""
    if not db_config or not candidate_slugs:
        return {}

    target_tags = [f"artist:{s}" for s in candidate_slugs]
    auth_counts: dict[str, int] = {}
    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id FROM tags WHERE tag = ANY(%s)",
            (list(AUTHORITATIVE_BOORU_TAGS),),
        )
        auth_booru_ids = [int(r[0]) for r in cur.fetchall()]
        if not auth_booru_ids:
            return {}

        cur.execute("SELECT id, tag FROM tags WHERE tag = ANY(%s)", (target_tags,))
        tag_rows = cur.fetchall()
        if not tag_rows:
            return {}

        tid_to_slug = {int(tid): t.split(":", 1)[1].lower() for tid, t in tag_rows}
        cur.execute(
            """
            SELECT it.tag_id, COUNT(*)
            FROM image_tags it
            WHERE it.tag_id = ANY(%s)
              AND EXISTS (
                  SELECT 1
                  FROM image_tags it_b
                  WHERE it_b.image_id = it.image_id
                    AND it_b.tag_id = ANY(%s)
              )
            GROUP BY it.tag_id
            """,
            (list(tid_to_slug), auth_booru_ids),
        )
        for tid, cnt in cur.fetchall():
            if slug := tid_to_slug.get(int(tid)):
                auth_counts[slug] = int(cnt or 0)

    return auth_counts


def _is_stylized_split(alias: str, canon: str, alias_cnt: int, canon_cnt: int) -> bool:
    """Blocks stylized syllable/single-letter splits (e.g. morphin_e, ki_yo_sa_n) unless canon dominates."""
    p_diff = abs((alias.count("_") + alias.count("-")) - (canon.count("_") + canon.count("-")))
    if p_diff >= 3:
        return True
    a_single = any(len(p) == 1 and p.isalpha() for p in ARTIST_PUNCT_RE.split(alias))
    c_single = any(len(p) == 1 and p.isalpha() for p in ARTIST_PUNCT_RE.split(canon))
    return (a_single != c_single) and canon_cnt < alias_cnt * 5


def _mine_from_punct_variants(
    db_config: dict | None,
    global_counts: dict[str, int],
    canonical_targets: set[str],
    known_general: set[str],
    *,
    junk_artists: set[str] | None = None,
    min_norm_len: int = 7,
) -> list[tuple[str, str, str, int, float]]:
    """Pass 6: Matches underscore/hyphen-only artist variants using authoritative booru backing."""
    print("\n[*] Pass 6: Mining underscore/hyphen artist variants (source-verified)...")
    junk_set = junk_artists or set()
    canon_by_norm: dict[str, set[str]] = defaultdict(set)
    for c_slug in canonical_targets:
        if "(" in c_slug or ")" in c_slug or c_slug in known_general or c_slug in junk_set:
            continue
        norm = ARTIST_PUNCT_RE.sub("", c_slug)
        if len(norm) >= min_norm_len:
            canon_by_norm[norm].add(c_slug)

    db_by_norm: dict[str, list[str]] = defaultdict(list)
    for slug in global_counts:
        if "(" in slug or ")" in slug or slug in known_general or slug in junk_set:
            continue
        norm = ARTIST_PUNCT_RE.sub("", slug)
        if len(norm) >= min_norm_len:
            db_by_norm[norm].append(slug)

    # Collect only slugs involved in multi-variant groups on the board for a fast SQL lookup
    candidate_slugs: set[str] = set()
    active_groups: list[tuple[list[str], set[str]]] = []
    skipped_ambiguous = 0
    for norm, slugs in db_by_norm.items():
        if len(slugs) < 2:
            continue
        known_canons = canon_by_norm.get(norm, set())
        if len(known_canons) >= 2:
            skipped_ambiguous += 1
            continue
        active_groups.append((slugs, known_canons))
        candidate_slugs.update(slugs)

    auth_counts = _fetch_candidate_auth_counts(db_config, candidate_slugs)

    discovered: list[tuple[str, str, str, int, float]] = []
    skipped_guarded = 0

    for slugs, known_canons in active_groups:
        if len(known_canons) == 1:
            canon = next(iter(known_canons))
            if canon not in global_counts:
                skipped_guarded += 1
                continue
            canon_cnt = global_counts[canon]
            canon_auth = auth_counts.get(canon, 0)
            if canon_auth < 5:
                skipped_guarded += 1
                continue

            for alias in slugs:
                if alias == canon or alias in canonical_targets:
                    continue
                alias_cnt = global_counts[alias]
                alias_auth = auth_counts.get(alias, 0)
                if _is_stylized_split(alias, canon, alias_cnt, canon_cnt):
                    skipped_guarded += 1
                    continue

                alias_noisy_only = alias_auth <= 2 or (alias_auth / max(1, alias_cnt)) <= 0.10
                canon_dominates = canon_cnt >= alias_cnt * 5 and canon_auth >= alias_auth * 5
                if (alias_noisy_only and canon_auth >= alias_auth * 5) or canon_dominates:
                    conf = 0.95 if alias_noisy_only else 0.90
                    discovered.append((alias, canon, "punct_variant", alias_cnt, conf))
                else:
                    skipped_guarded += 1
            continue

        # Neither variant is in artists.db: require strong authoritative dominance (>= 5x)
        best_canon = max(
            slugs,
            key=lambda s: (auth_counts.get(s, 0), global_counts.get(s, 0), s),
        )
        best_cnt = global_counts[best_canon]
        best_auth = auth_counts.get(best_canon, 0)
        if best_auth < 10:
            skipped_guarded += 1
            continue

        for alias in slugs:
            if alias == best_canon:
                continue
            alias_cnt = global_counts[alias]
            alias_auth = auth_counts.get(alias, 0)
            if _is_stylized_split(alias, best_canon, alias_cnt, best_cnt):
                skipped_guarded += 1
                continue
            alias_noisy_only = alias_auth <= 2 or (alias_auth / max(1, alias_cnt)) <= 0.10
            if best_cnt >= alias_cnt * 5 and (alias_noisy_only or best_auth >= alias_auth * 5):
                discovered.append((alias, best_canon, "punct_variant", alias_cnt, 0.85))
            else:
                skipped_guarded += 1

    print(
        f"  -> Found {len(discovered):,} source-verified punctuation alias(es) "
        f"(skipped {skipped_ambiguous:,} ambiguous, {skipped_guarded:,} guarded)."
    )
    return discovered


def _resolve_chain(alias: str, mapping: dict[str, str]) -> str:
    """Resolves transitive alias chains while breaking cycles safely."""
    seen = {alias}
    curr = mapping.get(alias, alias)
    while curr in mapping and mapping[curr] != curr and curr not in seen:
        seen.add(curr)
        curr = mapping[curr]
    return curr


def _apply_to_artists_db(
    db_path: Path,
    col_names: tuple[str, str],
    final_map: dict[str, str],
    new_or_updated: list[tuple[str, str, str, int, float]],
    overwrite: bool,
) -> tuple[int, int]:
    """Upserts discovered alias -> canonical rows into database/artists.db."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    c0, c1 = _quote_ident(col_names[0]), _quote_ident(col_names[1])

    inserted = 0
    updated = 0
    with sqlite3.connect(db_path) as conn:
        conn.execute(f"CREATE TABLE IF NOT EXISTS data ({c0} TEXT, {c1} TEXT)")
        existing_rows: dict[str, str] = {}
        existing_rowids: dict[str, list[int]] = defaultdict(list)
        for rowid, raw_a, raw_fixed in conn.execute(f"SELECT rowid, {c0}, {c1} FROM data"):
            if not raw_a or not str(raw_a).strip():
                continue
            key = str(raw_a).strip().lower()
            existing_rows[key] = str(raw_fixed).strip().lower() if raw_fixed else ""
            existing_rowids[key].append(int(rowid))

        to_insert: list[tuple[str, str]] = []
        to_update: list[tuple[str, int]] = []
        for alias, _, _, _, _ in new_or_updated:
            resolved_canon = _resolve_chain(alias, final_map)
            if resolved_canon == alias:
                continue
            if alias not in existing_rows:
                to_insert.append((alias, resolved_canon))
            elif overwrite and existing_rows[alias] != resolved_canon:
                for rid in existing_rowids[alias]:
                    to_update.append((resolved_canon, rid))

        if to_insert:
            conn.executemany(f"INSERT INTO data ({c0}, {c1}) VALUES (?, ?)", to_insert)
            inserted = len(to_insert)
        if to_update:
            conn.executemany(
                f"UPDATE data SET {c1} = ? WHERE rowid = ?",
                to_update,
            )
            updated = len(to_update)
        conn.commit()

    return inserted, updated


def run_mine_artists(args) -> None:
    """Main CLI entry point for mine-artists."""
    dry_run = bool(getattr(args, "dry_run", False))
    overwrite = bool(getattr(args, "overwrite", False))
    min_posts = max(1, int(getattr(args, "min_posts", 3) or 3))
    min_overlap = max(1, int(getattr(args, "min_overlap", 3) or 3))
    danbooru_path = Path(args.danbooru_artists) if getattr(args, "danbooru_artists", None) else None
    use_danbooru_api = bool(getattr(args, "danbooru_api", False))
    lookup_unresolved = bool(getattr(args, "api_lookup_unresolved", False))
    only_db_matches = not bool(getattr(args, "all_danbooru", False))

    if not getattr(args, "spath", None) and not danbooru_path and not use_danbooru_api:
        print(
            "[ERROR] Provide --spath (Postgres/wiki), --danbooru-artists <file>, and/or --danbooru-api."
        )
        return

    if danbooru_path and not danbooru_path.is_file():
        print(f"[ERROR] Danbooru artist dump not found: {danbooru_path}")
        return

    junk_artists = _load_junk_artists(getattr(args, "junk_artists", None))
    if junk_artists is None:
        return

    _, known_general, _, _ = load_tag_groups_metadata()
    existing_map, col_names = load_existing_artists_db(ADB_PATH)
    canonical_targets = set(existing_map.values())
    known_artists_db = set(existing_map) | canonical_targets
    print(f"[INFO] Loaded {len(existing_map):,} existing entries from {ADB_PATH}.")

    all_candidates: list[tuple[str, str, str, int, float]] = []
    global_counts: dict[str, int] = {}
    trusted_counts: dict[str, int] = {}
    creator_artists: dict[str, Counter[str]] = {}
    artist_sample_urls: dict[str, tuple[str, str]] = {}
    db_artist_slugs: set[str] | None = None
    db_config: dict | None = None

    if getattr(args, "spath", None):
        db_config = get_shimmie_db_credentials(args.spath)
        if not db_config:
            print(f"[ERROR] Could not load DB credentials from {args.spath}")
            return

        with psycopg2.connect(**db_config) as pg_conn:
            with pg_conn.cursor() as cur:
                global_counts, trusted_counts, trusted_booru_ids = _fetch_artist_stats(cur)
            db_artist_slugs = set(global_counts)
            print(f"[INFO] Found {len(global_counts):,} active artist:* tags in PostgreSQL.")

            need_url_scan = (
                not getattr(args, "skip_urls", False)
                or not getattr(args, "skip_wiki", False)
                or lookup_unresolved
            )
            if need_url_scan:
                (
                    creator_artists,
                    creator_trusted,
                    artist_sample_urls,
                    handle_targets,
                    handle_total,
                    non_source_partners,
                ) = _scan_source_urls(pg_conn, trusted_booru_ids, junk_artists=junk_artists)
                if not getattr(args, "skip_urls", False):
                    all_candidates.extend(
                        _mine_from_source_url_pivots(
                            creator_artists,
                            creator_trusted,
                            global_counts,
                            trusted_counts,
                            canonical_targets,
                            min_posts=min_posts,
                        )
                    )
                    all_candidates.extend(
                        _mine_from_source_handle_cooccurrence(
                            handle_targets,
                            handle_total,
                            non_source_partners,
                            trusted_counts,
                            known_artists_db,
                            known_general,
                            junk_artists,
                            min_posts=min_posts,
                        )
                    )

            if not getattr(args, "skip_cooccurrence", False):
                all_candidates.extend(
                    _mine_from_merged_cooccurrence(
                        pg_conn,
                        global_counts,
                        trusted_counts,
                        trusted_booru_ids,
                        min_overlap=min_overlap,
                        junk_artists=junk_artists,
                    )
                )

            if not getattr(args, "skip_wiki", False):
                all_candidates.extend(
                    _mine_from_wiki_pages(
                        pg_conn,
                        creator_artists,
                        global_counts,
                        trusted_counts,
                        existing_map,
                        known_general,
                        min_posts=min_posts,
                    )
                )

    if danbooru_path:
        all_candidates.extend(
            _mine_from_danbooru_artists_dump(
                danbooru_path,
                known_general,
                db_artist_slugs,
                only_db_matches=only_db_matches,
            )
        )

    danbooru_tag_aliases: dict[str, str] = {}
    if use_danbooru_api or lookup_unresolved:
        auth_header = _build_danbooru_auth(args)
        api_delay = max(0.0, float(getattr(args, "api_delay", 0.35)))
        refresh_aliases = bool(getattr(args, "refresh_api_aliases", False))
        with _init_danbooru_cache(DANBOORU_CACHE_DB_PATH) as cache_conn:
            danbooru_tag_aliases = _sync_danbooru_artist_aliases(
                cache_conn,
                auth_header=auth_header,
                delay=api_delay,
                refresh=refresh_aliases,
            )
            for ant, con in danbooru_tag_aliases.items():
                if ant in known_general:
                    continue
                if only_db_matches and db_artist_slugs is not None and ant not in db_artist_slugs:
                    continue
                all_candidates.append(
                    (ant, con, "danbooru_tag_alias", global_counts.get(ant, 1), 1.0)
                )

            if lookup_unresolved and db_artist_slugs is not None:
                already_resolved = {c[0] for c in all_candidates}
                api_min_posts = max(1, int(getattr(args, "api_min_posts", 5) or 5))
                api_limit = max(0, int(getattr(args, "api_limit", 0) or 0))
                unresolved = [
                    slug
                    for slug in db_artist_slugs
                    if slug not in canonical_targets
                    and (overwrite or slug not in existing_map)
                    and slug not in already_resolved
                    and slug not in known_general
                    and slug not in junk_artists
                    and global_counts.get(slug, 0) >= api_min_posts
                ]
                unresolved.sort(key=lambda s: global_counts.get(s, 0), reverse=True)
                all_candidates.extend(
                    _lookup_unresolved_via_danbooru_api(
                        cache_conn,
                        unresolved,
                        artist_sample_urls,
                        global_counts,
                        auth_header=auth_header,
                        delay=api_delay,
                        api_limit=api_limit,
                    )
                )

    if global_counts and not getattr(args, "skip_punct", False):
        all_candidates.extend(
            _mine_from_punct_variants(
                db_config,
                global_counts,
                canonical_targets,
                known_general,
                junk_artists=junk_artists,
            )
        )

    # Deduplicate candidates by alias (official Danbooru aliases take top priority)
    source_rank = {
        "danbooru_tag_alias": 5,
        "danbooru_api_name": 4,
        "danbooru_api_url": 4,
        "danbooru_artists_dump": 3,
        "source_url_pivot": 2,
        "source_handle_alias": 2,
        "wiki_url_pivot": 2,
        "wiki_other_names": 1,
        "merged_cooccurrence": 1,
        "punct_variant": 1,
    }
    best_by_alias: dict[str, tuple[str, str, str, int, float]] = {}

    def _strip_artist_suffix(slug: str) -> str:
        """Matches source_resolver.py by stripping Danbooru's redundant _(artist) suffix."""
        clean = slug.strip().lower()
        if clean.endswith("_(artist)"):
            stripped = clean[:-9].strip("_")
            if stripped:
                return stripped
        return clean

    for raw_alias, raw_canon, src, samples, conf in all_candidates:
        # Resolve stale wiki/dump targets through live Danbooru tag aliases before stripping _(artist)
        resolved_canon = (
            _resolve_chain(raw_canon, danbooru_tag_aliases) if danbooru_tag_aliases else raw_canon
        )
        alias = _strip_artist_suffix(raw_alias)
        canon = _strip_artist_suffix(resolved_canon)
        if (
            alias == canon
            or alias in known_general
            or alias in junk_artists
            or canon in junk_artists
        ):
            continue
        prev = best_by_alias.get(alias)
        if prev is None or (source_rank.get(src, 0), samples, conf) > (
            source_rank.get(prev[2], 0),
            prev[3],
            prev[4],
        ):
            best_by_alias[alias] = (alias, canon, src, samples, conf)

    merged_map = dict(existing_map)
    if danbooru_tag_aliases:
        for ant, con in danbooru_tag_aliases.items():
            clean_ant = _strip_artist_suffix(ant)
            clean_con = _strip_artist_suffix(con)
            if clean_ant != clean_con and (clean_ant not in merged_map or overwrite):
                merged_map[clean_ant] = clean_con

    accepted: list[tuple[str, str, str, int, float]] = []
    skipped_existing = 0

    for alias, canon, src, samples, conf in sorted(
        best_by_alias.values(), key=lambda x: (-x[3], x[0])
    ):
        prev_target = existing_map.get(alias)
        is_official_alias = src == "danbooru_tag_alias"
        if prev_target and prev_target != alias:
            if not overwrite or prev_target == canon:
                skipped_existing += 1
                continue
        elif prev_target == alias and not (overwrite or is_official_alias):
            skipped_existing += 1
            continue
        merged_map[alias] = canon
        accepted.append((alias, canon, src, samples, conf))

    flattened: list[tuple[str, str, str, int, float]] = []
    for alias, _, src, samples, conf in accepted:
        resolved = _strip_artist_suffix(_resolve_chain(alias, merged_map))
        if resolved != alias:
            flattened.append((alias, resolved, src, samples, conf))

    out_csv = resolve_log_path(
        getattr(args, "out", None),
        "mined_artists_dry_run.csv" if dry_run else "mined_artists.csv",
    )
    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Alias", "Canonical", "Source", "Samples", "Canon_Posts", "Confidence"])
        for alias, canon, src, samples, conf in flattened:
            writer.writerow(
                [alias, canon, src, samples, global_counts.get(canon, 0), f"{conf:.4f}"]
            )

    print(f"\n[INFO] Candidate review CSV written to {out_csv.resolve()}")
    print(f"       Accepted: {len(flattened):,} | Skipped existing: {skipped_existing:,}")

    if dry_run:
        print("[DRY RUN] database/artists.db was not modified.")
        return

    # Always allow official Danbooru tag aliases to upgrade stale identity rows in artists.db
    inserted, updated = _apply_to_artists_db(
        ADB_PATH,
        col_names,
        merged_map,
        flattened,
        overwrite=(overwrite or bool(danbooru_tag_aliases)),
    )
    print(
        f"[✓] Updated {ADB_PATH.resolve()}: inserted {inserted:,}, updated {updated:,} alias(es)."
    )
    print("    Run `curate-db` next to rewrite existing artist:* tags in Shimmie2 PostgreSQL.")
