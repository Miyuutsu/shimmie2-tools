"""Validates unknown unprefixed booru tags and hydrates post metadata from upstream boorus."""

import csv
import html
import json
import os
import re
import sqlite3
import time
from collections import defaultdict
from pathlib import Path

import psycopg2
import requests
import tqdm

from functions.common import ADB_PATH, CACHE_PATH, CDB_PATH, TAGMAP_DB_PATH, resolve_log_path
from functions.db_cache import (
    get_shimmie_db_credentials,
    init_posts_cache,
    load_rating_weights,
    load_tagmap,
    save_tagmap_entries,
)
from functions.source_resolver import convert_cdn_url, get_source_score
from functions.tags_curation import TagCurationContext, load_tag_groups_metadata
from tools.mine_artists import (
    DANBOORU_CACHE_DB_PATH,
    _build_danbooru_auth,
    _danbooru_get_json,
    _init_danbooru_cache,
    _quote_ident,
    _resolve_chain,
)
from tools.mine_characters import _apply_characters_db, _load_existing_characters_db

_HTTP_SESSION = requests.Session()

DEFAULT_USER_AGENT = "shimmie2-tools/1.0 (local board metadata sync)"
BOORU_SOURCE_SQL_REGEX = r"(danbooru|safebooru\.donmai|gelbooru|yande\.re|konachan|sankaku)"

DANBOORU_POST_RE = re.compile(r"https?://(?:danbooru|safebooru)\.donmai\.us/posts/(\d+)", re.I)
GELBOORU_POST_RE = re.compile(r"https?://(?:www\.)?gelbooru\.com/.*[?&]id=(\d+)", re.I)
YANDERE_POST_RE = re.compile(r"https?://yande\.re/post/show/(\d+)", re.I)
KONACHAN_POST_RE = re.compile(r"https?://konachan\.(?:com|net)/post/show/(\d+)", re.I)
SANKAKU_POST_RE = re.compile(
    r"https?://(?:chan|beta|www)?\.?sankakucomplex\.com/(?:[a-z]{2}/)?posts?(?:/show)?/(\d+)",
    re.I,
)
SKIP_UNPREFIXED_RE = re.compile(r"^(?:\d+|\d+x\d+|md5:[0-9a-f]{32})$", re.I)

# Standard Danbooru / Gelbooru category IDs
CAT_NOT_FOUND = -1
CAT_GENERAL = 0
CAT_ARTIST = 1
CAT_COPYRIGHT = 3
CAT_CHARACTER = 4
CAT_META = 5

MOEBOORU_TYPE_MAP = {
    "general": CAT_GENERAL,
    "artist": CAT_ARTIST,
    "copyright": CAT_COPYRIGHT,
    "character": CAT_CHARACTER,
}


def _ensure_booru_sync_tables(conn: sqlite3.Connection) -> None:
    """Adds tag-category and post-hydration cache tables to danbooru_wiki_cache.db."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS booru_tag_categories (
            source TEXT NOT NULL,
            tag TEXT NOT NULL,
            category INTEGER NOT NULL,
            post_count INTEGER NOT NULL DEFAULT 0,
            is_deprecated INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (source, tag)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS booru_post_hydrations (
            md5 TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            post_id TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL
        )
    """)
    conn.commit()


def _load_cached_danbooru_aliases(
    cache_conn: sqlite3.Connection,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Loads cached Danbooru artist, series, and character alias maps from danbooru_wiki_cache.db."""
    artist_aliases: dict[str, str] = {}
    series_aliases: dict[str, str] = {}
    char_aliases: dict[str, str] = {}

    tables = {
        str(r[0]) for r in cache_conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    if "tag_aliases" in tables:
        for ant, con in cache_conn.execute("SELECT antecedent, consequent FROM tag_aliases"):
            a, c = _clean_tag(str(ant or "")), _clean_tag(str(con or ""))
            if a and c and a != c:
                artist_aliases[a] = c

    if "char_series_aliases" in tables:
        for cat, ant, con in cache_conn.execute(
            "SELECT category, antecedent, consequent FROM char_series_aliases"
        ):
            a, c = _clean_tag(str(ant or "")), _clean_tag(str(con or ""))
            if not a or not c or a == c:
                continue
            if int(cat) == CAT_COPYRIGHT:
                series_aliases[a] = c
            elif int(cat) == CAT_CHARACTER:
                char_aliases[a] = c

    return artist_aliases, series_aliases, char_aliases


def _http_get_json(
    url: str,
    params: dict[str, str | int] | None = None,
    *,
    headers: dict[str, str] | None = None,
    delay: float = 0.4,
    timeout: int = 25,
) -> object | None:
    """Issues a polite GET request with TLS keep-alive, returning parsed JSON or None."""
    if delay > 0:
        time.sleep(delay)
    req_headers = {"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"}
    if headers:
        req_headers.update(headers)

    for attempt in range(3):
        try:
            resp = _HTTP_SESSION.get(url, params=params, headers=req_headers, timeout=timeout)
            if resp.status_code == 404:
                return None
            if resp.status_code in {429, 500, 502, 503, 504} and attempt < 2:
                time.sleep(max(1.5, delay * (attempt + 2)))
                continue
            if resp.status_code >= 400:
                return None
            text = resp.text.strip()
            return json.loads(text) if text else None
        except (requests.RequestException, json.JSONDecodeError):
            if attempt < 2:
                time.sleep(max(1.0, delay * (attempt + 1)))
                continue
            return None
    return None


def _clean_tag(raw: str) -> str:
    return re.sub(r"\s+", "_", html.unescape(raw or "").strip().lower())


def _normalize_rating(raw: str | None, *, booru: str) -> str:
    """Maps upstream booru ratings into Shimmie2 ('s', 'q', 'e', '?')."""
    val = (raw or "").strip().lower()
    if val in {"e", "explicit"}:
        return "e"
    if val in {"q", "questionable", "sensitive"}:
        return "q"
    if booru == "danbooru":
        if val == "g":
            return "s"
        if val == "s":
            return "q"
    if val in {"g", "general", "s", "safe"}:
        return "s"
    return "?"


def _parse_booru_source(url: str) -> tuple[str, str] | None:
    """Extracts (booru_name, post_id) from a known booru post URL."""
    if not url:
        return None
    for booru, rx in (
        ("danbooru", DANBOORU_POST_RE),
        ("gelbooru", GELBOORU_POST_RE),
        ("yandere", YANDERE_POST_RE),
        ("konachan", KONACHAN_POST_RE),
        ("sankaku", SANKAKU_POST_RE),
    ):
        if m := rx.search(url):
            return booru, m.group(1)
    return None


def _load_existing_artists_db(db_path: Path) -> tuple[dict[str, str], tuple[str, str]]:
    """Loads existing {alias: canonical} and column names from database/artists.db."""
    if not db_path.is_file():
        return {}, ("alias", "canonical")
    existing: dict[str, str] = {}
    with sqlite3.connect(db_path) as conn:
        cols_info = conn.execute("PRAGMA table_info(data)").fetchall()
        if len(cols_info) >= 2:
            col_names = (str(cols_info[0][1]), str(cols_info[1][1]))
        else:
            return existing, ("alias", "canonical")
        for row in conn.execute("SELECT * FROM data"):
            if not row or not row[0] or not str(row[0]).strip():
                continue
            a_key = str(row[0]).strip().lower()
            c_val = str(row[1]).strip().lower() if len(row) >= 2 and row[1] else a_key
            existing[a_key] = c_val or a_key
    return existing, col_names


def _apply_artists_db(
    db_path: Path,
    col_names: tuple[str, str],
    inserts: list[tuple[str, str]],
) -> int:
    """Inserts new (alias, canonical) artist rows into database/artists.db."""
    if not inserts:
        return 0
    db_path.parent.mkdir(parents=True, exist_ok=True)
    c0, c1 = _quote_ident(col_names[0]), _quote_ident(col_names[1])
    with sqlite3.connect(db_path) as conn:
        conn.execute(f"CREATE TABLE IF NOT EXISTS data ({c0} TEXT, {c1} TEXT)")
        conn.executemany(f"INSERT INTO data ({c0}, {c1}) VALUES (?, ?)", inserts)
        conn.commit()
    return len(inserts)


def _lookup_danbooru_tags_batch(
    tags: list[str],
    cache_conn: sqlite3.Connection,
    *,
    auth_header: str | None,
    delay: float,
    refresh: bool,
) -> dict[str, tuple[int, int, int]]:
    """Batch-resolves tag categories on Danbooru via /tags.json?search[name_comma]=..."""
    results: dict[str, tuple[int, int, int]] = {}
    if not tags:
        return results

    if not refresh:
        for i in range(0, len(tags), 900):
            chunk = tags[i : i + 900]
            ph = ",".join(["?"] * len(chunk))
            for t, cat, cnt, dep in cache_conn.execute(
                f"SELECT tag, category, post_count, is_deprecated "
                f"FROM booru_tag_categories WHERE source = 'danbooru' AND tag IN ({ph})",
                chunk,
            ):
                results[str(t)] = (int(cat), int(cnt), int(dep))

    to_query = [t for t in tags if t not in results and "," not in t]
    if not to_query:
        return results

    batch_size = 80
    with tqdm.tqdm(total=len(to_query), desc="Danbooru tag lookup", unit="tag") as pbar:
        for i in range(0, len(to_query), batch_size):
            chunk = to_query[i : i + batch_size]
            data = _danbooru_get_json(
                "/tags.json",
                {"search[name_comma]": ",".join(chunk), "limit": 100},
                auth_header=auth_header,
                delay=delay,
            )
            found_in_chunk: dict[str, tuple[int, int, int]] = {}
            if isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    t_name = _clean_tag(str(item.get("name") or ""))
                    if not t_name:
                        continue
                    cat = int(item.get("category") if item.get("category") is not None else -1)
                    cnt = int(item.get("post_count") or 0)
                    dep = 1 if item.get("is_deprecated") else 0
                    found_in_chunk[t_name] = (cat, cnt, dep)

            rows_to_cache: list[tuple[str, str, int, int, int]] = []
            for t_name in chunk:
                val = found_in_chunk.get(t_name, (CAT_NOT_FOUND, 0, 0))
                results[t_name] = val
                rows_to_cache.append(("danbooru", t_name, val[0], val[1], val[2]))

            cache_conn.executemany(
                """
                INSERT OR REPLACE INTO booru_tag_categories (
                    source, tag, category, post_count, is_deprecated
                ) VALUES (?, ?, ?, ?, ?)
                """,
                rows_to_cache,
            )
            cache_conn.commit()
            pbar.update(len(chunk))

    return results


def _lookup_gelbooru_tags_batch(
    tags: list[str],
    cache_conn: sqlite3.Connection,
    *,
    user_id: str,
    api_key: str,
    delay: float,
    refresh: bool,
) -> dict[str, tuple[int, int, int]]:
    """Batch-resolves tag categories on Gelbooru via dapi s=tag&q=index&names=..."""
    results: dict[str, tuple[int, int, int]] = {}
    if not tags:
        return results

    if not refresh:
        for i in range(0, len(tags), 900):
            chunk = tags[i : i + 900]
            ph = ",".join(["?"] * len(chunk))
            for t, cat, cnt, dep in cache_conn.execute(
                f"SELECT tag, category, post_count, is_deprecated "
                f"FROM booru_tag_categories WHERE source = 'gelbooru' AND tag IN ({ph})",
                chunk,
            ):
                results[str(t)] = (int(cat), int(cnt), int(dep))

    to_query = [t for t in tags if t not in results and " " not in t]
    if not to_query:
        return results
    if not user_id or not api_key:
        print(
            "[WARNING] Skipping Gelbooru API lookup: set --gelbooru-user-id / --gelbooru-api-key "
            "(or GELBOORU_USER_ID / GELBOORU_API_KEY)."
        )
        return results

    batch_size = 60
    with tqdm.tqdm(total=len(to_query), desc="Gelbooru tag lookup", unit="tag") as pbar:
        for i in range(0, len(to_query), batch_size):
            chunk = to_query[i : i + batch_size]
            data = _http_get_json(
                "https://gelbooru.com/index.php",
                {
                    "page": "dapi",
                    "s": "tag",
                    "q": "index",
                    "json": 1,
                    "user_id": user_id,
                    "api_key": api_key,
                    "names": " ".join(chunk),
                    "limit": 100,
                },
                delay=delay,
            )
            found_in_chunk: dict[str, tuple[int, int, int]] = {}
            raw_list = data.get("tag") if isinstance(data, dict) else None
            if isinstance(raw_list, list):
                for item in raw_list:
                    if not isinstance(item, dict):
                        continue
                    t_name = _clean_tag(str(item.get("name") or ""))
                    if not t_name:
                        continue
                    cat = int(item.get("type") if item.get("type") is not None else -1)
                    cnt = int(item.get("count") or 0)
                    dep = 1 if cat == 6 else 0
                    found_in_chunk[t_name] = (cat, cnt, dep)

            rows_to_cache: list[tuple[str, str, int, int, int]] = []
            for t_name in chunk:
                val = found_in_chunk.get(t_name, (CAT_NOT_FOUND, 0, 0))
                results[t_name] = val
                rows_to_cache.append(("gelbooru", t_name, val[0], val[1], val[2]))

            cache_conn.executemany(
                """
                INSERT OR REPLACE INTO booru_tag_categories (
                    source, tag, category, post_count, is_deprecated
                ) VALUES (?, ?, ?, ?, ?)
                """,
                rows_to_cache,
            )
            cache_conn.commit()
            pbar.update(len(chunk))

    return results


def _lookup_sankaku_tags(
    tags: list[str],
    cache_conn: sqlite3.Connection,
    *,
    token: str,
    delay: float,
    refresh: bool,
) -> dict[str, tuple[int, int, int]]:
    """Resolves remaining tag categories against Sankaku capi-v2 (opt-in, per-tag cached)."""
    results: dict[str, tuple[int, int, int]] = {}
    if not tags:
        return results

    if not refresh:
        for i in range(0, len(tags), 900):
            chunk = tags[i : i + 900]
            ph = ",".join(["?"] * len(chunk))
            for t, cat, cnt, dep in cache_conn.execute(
                f"SELECT tag, category, post_count, is_deprecated "
                f"FROM booru_tag_categories WHERE source = 'sankaku' AND tag IN ({ph})",
                chunk,
            ):
                results[str(t)] = (int(cat), int(cnt), int(dep))

    to_query = [t for t in tags if t not in results]
    if not to_query:
        return results

    headers = {"Authorization": f"Bearer {token}"} if token else None
    with tqdm.tqdm(total=len(to_query), desc="Sankaku tag lookup", unit="tag") as pbar:
        for t_name in to_query:
            data = _http_get_json(
                "https://capi-v2.sankakucomplex.com/tags",
                {"tags": t_name, "limit": 20},
                headers=headers,
                delay=max(delay, 0.8),
            )
            val = (CAT_NOT_FOUND, 0, 0)
            if isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    cand_name = _clean_tag(str(item.get("name") or ""))
                    if cand_name == t_name:
                        cat = int(item.get("type") if item.get("type") is not None else -1)
                        cnt = int(item.get("post_count") or 0)
                        val = (cat, cnt, 0)
                        break

            results[t_name] = val
            cache_conn.execute(
                """
                INSERT OR REPLACE INTO booru_tag_categories (
                    source, tag, category, post_count, is_deprecated
                ) VALUES (?, ?, ?, ?, ?)
                """,
                ("sankaku", t_name, val[0], val[1], val[2]),
            )
            cache_conn.commit()
            pbar.update(1)

    return results


def _fetch_booru_filtered_candidates(pg_conn, candidate_ids: list[int]) -> set[int]:
    """Returns the subset of candidate tag_ids appearing on >=1 booru-sourced post (LATERAL LIMIT 1)."""
    if not candidate_ids:
        return set()
    matched: set[int] = set()
    chunk_size = 250

    with pg_conn.cursor() as cur:
        cur.execute("SELECT id FROM tags WHERE tag LIKE 'booru:%%'")
        booru_tag_ids = [int(r[0]) for r in cur.fetchall()]

        # Pass 1: Fast pure image_tags check against booru:* tags (short-circuits at 1 post per tag)
        if booru_tag_ids:
            with tqdm.tqdm(
                total=len(candidate_ids), desc="Filtering booru:* tags", unit="tag"
            ) as pbar:
                for i in range(0, len(candidate_ids), chunk_size):
                    chunk = candidate_ids[i : i + chunk_size]
                    cur.execute(
                        """
                        SELECT c.tag_id
                        FROM unnest(%s::int[]) AS c(tag_id)
                        JOIN LATERAL (
                            SELECT 1
                            FROM image_tags it
                            WHERE it.tag_id = c.tag_id
                              AND EXISTS (
                                  SELECT 1
                                  FROM image_tags it_b
                                  WHERE it_b.image_id = it.image_id
                                    AND it_b.tag_id = ANY(%s)
                              )
                            LIMIT 1
                        ) AS hit ON TRUE
                        """,
                        (chunk, booru_tag_ids),
                    )
                    matched.update(int(r[0]) for r in cur.fetchall())
                    pbar.update(len(chunk))

        # Pass 2: Check images.source only for remaining tags not matched by booru:*
        remaining = [tid for tid in candidate_ids if tid not in matched]
        if remaining:
            with tqdm.tqdm(
                total=len(remaining), desc="Filtering booru sources", unit="tag"
            ) as pbar:
                for i in range(0, len(remaining), chunk_size):
                    chunk = remaining[i : i + chunk_size]
                    cur.execute(
                        """
                        SELECT c.tag_id
                        FROM unnest(%s::int[]) AS c(tag_id)
                        JOIN LATERAL (
                            SELECT 1
                            FROM image_tags it
                            JOIN images img ON img.id = it.image_id
                            WHERE it.tag_id = c.tag_id
                              AND img.source ~* %s
                            LIMIT 1
                        ) AS hit ON TRUE
                        """,
                        (chunk, BOORU_SOURCE_SQL_REGEX),
                    )
                    matched.update(int(r[0]) for r in cur.fetchall())
                    pbar.update(len(chunk))

    return matched


def _infer_series_from_parenthetical(tag: str, series_set: set[str]) -> str:
    """Extracts a verified series from a 'char_(series)' parenthetical if present."""
    if "_(" not in tag or not tag.endswith(")"):
        return ""
    qual = tag.rsplit("_(", 1)[1][:-1].strip()
    clean_q = TagCurationContext._clean_series_name(qual)
    return clean_q if clean_q in series_set else ""


def _run_stage_a_validate_tags(
    pg_conn,
    cache_conn: sqlite3.Connection,
    *,
    sources: list[str],
    all_unprefixed: bool,
    min_posts: int,
    tag_limit: int,
    auth_header: str | None,
    gel_user_id: str,
    gel_api_key: str,
    sankaku_token: str,
    delay: float,
    refresh: bool,
    overwrite: bool,
    dry_run: bool,
    review_rows: list[tuple[str, str, str, str, str, int, int]],
) -> tuple[int, int, int]:
    """Stage A: Batch-validates unknown unprefixed DB tags against upstream booru tag APIs."""
    print("\n=== Stage A: Batched Booru Tag-Category Validation ===")
    _, known_general, copyright_series, _ = load_tag_groups_metadata()
    rating_map = load_rating_weights(require_file=False)
    existing_chars, char_cols = _load_existing_characters_db(CDB_PATH)
    existing_artists, artist_cols = _load_existing_artists_db(ADB_PATH)
    existing_tagmap = load_tagmap(TAGMAP_DB_PATH, min_confidence=0.0)

    series_set: set[str] = {"original"}
    for s in copyright_series:
        series_set.add(TagCurationContext._clean_series_name(s))
    for s_vals in existing_chars.values():
        series_set.update(s_vals)

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, tag, count
            FROM tags
            WHERE count >= %s
              AND tag NOT LIKE '%%:%%'
            ORDER BY count DESC, tag ASC
            """,
            (max(1, min_posts),),
        )
        raw_tags = [
            (int(tid), str(t).strip().lower(), int(cnt or 0)) for tid, t, cnt in cur.fetchall()
        ]

    dan_artist_aliases, dan_series_aliases, dan_char_aliases = _load_cached_danbooru_aliases(
        cache_conn
    )
    cached_dan_veto: set[str] = set()
    if not refresh:
        for (t_name,) in cache_conn.execute(
            """
            SELECT tag FROM booru_tag_categories
            WHERE source = 'danbooru' AND category IN (?, ?)
            """,
            (CAT_GENERAL, CAT_META),
        ):
            cached_dan_veto.add(str(t_name))

    unknown_candidates: list[tuple[int, str, int]] = []
    for tid, t, cnt in raw_tags:
        if not t or len(t) <= 2 or t == "tagme" or SKIP_UNPREFIXED_RE.match(t):
            continue
        if (
            t in known_general
            or t in rating_map
            or t in existing_artists
            or t in existing_chars
            or t in existing_tagmap
            or t in cached_dan_veto
            or TagCurationContext._clean_series_name(t) in series_set
        ):
            continue
        unknown_candidates.append((tid, t, cnt))

    print(
        f"[INFO] Found {len(unknown_candidates):,} unknown unprefixed tag(s) "
        f"(out of {len(raw_tags):,} total unprefixed DB tags)."
    )

    if not all_unprefixed and unknown_candidates:
        print("  -> Filtering to tags appearing on booru-sourced posts...")
        booru_tids = _fetch_booru_filtered_candidates(
            pg_conn, [tid for tid, _, _ in unknown_candidates]
        )
        unknown_candidates = [item for item in unknown_candidates if item[0] in booru_tids]
        print(f"  -> {len(unknown_candidates):,} unknown tag(s) appear on booru-sourced posts.")

    if tag_limit > 0 and len(unknown_candidates) > tag_limit:
        unknown_candidates = unknown_candidates[:tag_limit]
        print(f"  -> Capped to top {len(unknown_candidates):,} tag(s) via --tag-limit.")

    if not unknown_candidates:
        return 0, 0, 0

    tag_counts = {t: cnt for _, t, cnt in unknown_candidates}
    cand_names = [t for _, t, _ in unknown_candidates]

    dan_res: dict[str, tuple[int, int, int]] = {}
    gel_res: dict[str, tuple[int, int, int]] = {}
    san_res: dict[str, tuple[int, int, int]] = {}

    if "danbooru" in sources:
        dan_res = _lookup_danbooru_tags_batch(
            cand_names, cache_conn, auth_header=auth_header, delay=delay, refresh=refresh
        )

    unresolved_for_gel = [
        t
        for t in cand_names
        if t not in dan_res or dan_res[t][0] == CAT_NOT_FOUND or dan_res[t][1] <= 0
    ]
    if "gelbooru" in sources and unresolved_for_gel:
        gel_res = _lookup_gelbooru_tags_batch(
            unresolved_for_gel,
            cache_conn,
            user_id=gel_user_id,
            api_key=gel_api_key,
            delay=delay,
            refresh=refresh,
        )

    unresolved_for_san = [
        t
        for t in unresolved_for_gel
        if t not in gel_res or gel_res[t][0] == CAT_NOT_FOUND or gel_res[t][1] <= 0
    ]
    if "sankaku" in sources and unresolved_for_san:
        san_res = _lookup_sankaku_tags(
            unresolved_for_san, cache_conn, token=sankaku_token, delay=delay, refresh=refresh
        )

    artist_inserts: list[tuple[str, str]] = []
    char_inserts: list[tuple[str, str]] = []
    tagmap_entries: list[tuple[str, str, float, int]] = []
    seen_artists = set(existing_artists)
    seen_chars = set(existing_chars)

    for t in cand_names:
        db_cnt = tag_counts[t]

        # Veto ANY Danbooru General/Meta tag (even post_count=0 aliases like sumata/fennec)
        if t in dan_res and dan_res[t][0] in {CAT_GENERAL, CAT_META}:
            continue

        # 1. Resolve cached Danbooru aliases before falling through to Gelbooru/Sankaku
        if t in dan_char_aliases:
            canon_c = _resolve_chain(t, dan_char_aliases)
            if canon_c and canon_c != t:
                dst_c = f"character:{canon_c}"
                if t not in existing_tagmap or (overwrite and existing_tagmap[t] != dst_c):
                    tagmap_entries.append((t, dst_c, 1.0, db_cnt))
                    review_rows.append(
                        ("tagmap.db", t, dst_c, "danbooru_char_alias", "stage_a", db_cnt, 0)
                    )
                if canon_c not in seen_chars:
                    seen_chars.add(canon_c)
                    inferred_s = _infer_series_from_parenthetical(canon_c, series_set)
                    char_inserts.append((canon_c, inferred_s))
                    review_rows.append(
                        (
                            "characters.db",
                            canon_c,
                            inferred_s,
                            "danbooru_character",
                            "stage_a",
                            db_cnt,
                            0,
                        )
                    )
                continue

        if t in dan_series_aliases:
            canon_s = TagCurationContext._clean_series_name(_resolve_chain(t, dan_series_aliases))
            if canon_s:
                mapped_s = existing_tagmap.get(f"series:{canon_s}")
                dst_s = (
                    mapped_s
                    if mapped_s and mapped_s.startswith("series:") and mapped_s != "_DROP_"
                    else f"series:{canon_s}"
                )
                if t not in existing_tagmap or (overwrite and existing_tagmap[t] != dst_s):
                    tagmap_entries.append((t, dst_s, 1.0, db_cnt))
                    review_rows.append(
                        ("tagmap.db", t, dst_s, "danbooru_series_alias", "stage_a", db_cnt, 0)
                    )
                continue

        if t in dan_artist_aliases:
            canon_a = _resolve_chain(t, dan_artist_aliases)
            canon_a = existing_artists.get(canon_a, canon_a)
            if t not in seen_artists and canon_a:
                seen_artists.add(t)
                artist_inserts.append((t, canon_a))
                review_rows.append(
                    ("artists.db", t, canon_a, "danbooru_artist_alias", "stage_a", db_cnt, 0)
                )
            continue

        # Block bare 3-character tags without _(qualifier) (e.g. 'ore') from auto-promotion
        has_qual = "_(" in t and t.endswith(")")
        if len(t) <= 3 and not has_qual:
            continue

        chosen_src = ""
        chosen_cat = CAT_NOT_FOUND
        chosen_up_cnt = 0
        for src_name, src_map in (
            ("danbooru", dan_res),
            ("gelbooru", gel_res),
            ("sankaku", san_res),
        ):
            if t not in src_map:
                continue
            cat, cnt, dep = src_map[t]
            if dep or cnt <= 0 or cat not in {CAT_ARTIST, CAT_COPYRIGHT, CAT_CHARACTER}:
                continue
            # Homonym ratio guard for non-Danbooru bare tags (stops tiny artists hijacking common words)
            if (
                src_name != "danbooru"
                and not has_qual
                and (cnt < 10 or (db_cnt >= 50 and db_cnt > cnt * 5))
            ):
                continue
            chosen_src = src_name
            chosen_cat = cat
            chosen_up_cnt = cnt
            break

        if chosen_cat == CAT_NOT_FOUND:
            continue

        if chosen_cat == CAT_ARTIST:
            canon_a = existing_artists.get(t, t)
            if t not in seen_artists:
                seen_artists.add(t)
                artist_inserts.append((t, canon_a))
                review_rows.append(
                    (
                        "artists.db",
                        t,
                        canon_a,
                        f"{chosen_src}_artist",
                        "stage_a",
                        db_cnt,
                        chosen_up_cnt,
                    )
                )
        elif chosen_cat == CAT_CHARACTER:
            mapped_char = existing_tagmap.get(f"character:{t}")
            target_c = (
                mapped_char.split(":", 1)[1]
                if mapped_char and mapped_char.startswith("character:") and " " not in mapped_char
                else t
            )
            inferred_s = _infer_series_from_parenthetical(target_c, series_set)
            if target_c not in seen_chars:
                seen_chars.add(target_c)
                char_inserts.append((target_c, inferred_s))
                review_rows.append(
                    (
                        "characters.db",
                        target_c,
                        inferred_s,
                        f"{chosen_src}_character",
                        "stage_a",
                        db_cnt,
                        chosen_up_cnt,
                    )
                )
            if target_c != t and (t not in existing_tagmap or overwrite):
                tagmap_entries.append((t, f"character:{target_c}", 1.0, db_cnt))
                review_rows.append(
                    (
                        "tagmap.db",
                        t,
                        f"character:{target_c}",
                        f"{chosen_src}_char_alias",
                        "stage_a",
                        db_cnt,
                        chosen_up_cnt,
                    )
                )
        elif chosen_cat == CAT_COPYRIGHT:
            clean_s = TagCurationContext._clean_series_name(t)
            mapped_s = existing_tagmap.get(f"series:{clean_s}")
            dst_val = (
                mapped_s
                if mapped_s and mapped_s.startswith("series:") and mapped_s != "_DROP_"
                else f"series:{clean_s}"
            )
            if t not in existing_tagmap or (overwrite and existing_tagmap[t] != dst_val):
                tagmap_entries.append((t, dst_val, 1.0, db_cnt))
                review_rows.append(
                    (
                        "tagmap.db",
                        t,
                        dst_val,
                        f"{chosen_src}_series",
                        "stage_a",
                        db_cnt,
                        chosen_up_cnt,
                    )
                )

    print(
        f"  -> Stage A findings: +{len(artist_inserts):,} artist(s), "
        f"+{len(char_inserts):,} character(s), +{len(tagmap_entries):,} series/tagmap rule(s)."
    )

    if not dry_run:
        if artist_inserts:
            _apply_artists_db(ADB_PATH, artist_cols, artist_inserts)
        if char_inserts:
            _apply_characters_db(CDB_PATH, char_cols, char_inserts, [])
        if tagmap_entries:
            save_tagmap_entries(tagmap_entries, TAGMAP_DB_PATH)

    return len(artist_inserts), len(char_inserts), len(tagmap_entries)


def _parse_danbooru_post_item(item: dict) -> dict[str, object]:
    gen = [_clean_tag(t) for t in str(item.get("tag_string_general") or "").split() if t]
    meta = [_clean_tag(t) for t in str(item.get("tag_string_meta") or "").split() if t]
    chars = [_clean_tag(t) for t in str(item.get("tag_string_character") or "").split() if t]
    arts = [_clean_tag(t) for t in str(item.get("tag_string_artist") or "").split() if t]
    series = [
        TagCurationContext._clean_series_name(_clean_tag(t))
        for t in str(item.get("tag_string_copyright") or "").split()
        if t
    ]
    return {
        "booru": "danbooru",
        "post_id": str(item.get("id") or ""),
        "rating": _normalize_rating(str(item.get("rating") or ""), booru="danbooru"),
        "source": convert_cdn_url(str(item.get("source") or "").strip()),
        "general": sorted(set(gen + meta)),
        "character": sorted(set(chars)),
        "artist": sorted(set(arts)),
        "series": sorted({s for s in series if s}),
    }


def _fetch_danbooru_posts_batch(
    md5s: list[str],
    *,
    auth_header: str | None,
    delay: float,
) -> dict[str, dict[str, object]]:
    """Fetches Danbooru posts by MD5 in batches of 50."""
    out: dict[str, dict[str, object]] = {}
    batch_size = 50
    with tqdm.tqdm(total=len(md5s), desc="Danbooru post hydration", unit="post") as pbar:
        for i in range(0, len(md5s), batch_size):
            chunk = md5s[i : i + batch_size]
            data = _danbooru_get_json(
                "/posts.json",
                {"tags": f"md5:{','.join(chunk)}", "limit": 100},
                auth_header=auth_header,
                delay=delay,
            )
            if isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    h = str(item.get("md5") or "").strip().lower()
                    if h:
                        out[h] = _parse_danbooru_post_item(item)
            pbar.update(len(chunk))
    return out


def _fetch_danbooru_post_by_id(
    post_id: str,
    *,
    auth_header: str | None,
    delay: float,
) -> dict[str, object] | None:
    data = _danbooru_get_json(f"/posts/{post_id}.json", {}, auth_header=auth_header, delay=delay)
    if not isinstance(data, dict) or not data.get("id"):
        return None
    return _parse_danbooru_post_item(data)


def _fetch_gelbooru_post(
    md5: str,
    post_id: str | None,
    *,
    user_id: str,
    api_key: str,
    delay: float,
) -> dict[str, object] | None:
    """Fetches a single Gelbooru post by post_id or MD5 (returns flat tags for category resolution)."""
    if not user_id or not api_key:
        return None
    params: dict[str, str | int] = {
        "page": "dapi",
        "s": "post",
        "q": "index",
        "json": 1,
        "user_id": user_id,
        "api_key": api_key,
    }
    if post_id:
        params["id"] = post_id
    else:
        params["tags"] = f"md5:{md5}"
    data = _http_get_json("https://gelbooru.com/index.php", params, delay=delay)
    posts = data.get("post") if isinstance(data, dict) else None
    if not isinstance(posts, list) or not posts or not isinstance(posts[0], dict):
        return None
    item = posts[0]
    raw_tags = [_clean_tag(t) for t in str(item.get("tags") or "").split() if t]
    return {
        "booru": "gelbooru",
        "post_id": str(item.get("id") or post_id or ""),
        "rating": _normalize_rating(str(item.get("rating") or ""), booru="gelbooru"),
        "source": convert_cdn_url(str(item.get("source") or "").strip()),
        "flat_tags": sorted({t for t in raw_tags if t}),
    }


def _fetch_moebooru_post(
    booru: str,
    md5: str,
    post_id: str | None,
    *,
    delay: float,
) -> dict[str, object] | None:
    """Fetches a Yande.re or Konachan post using API v2 with typed tags included."""
    base = "https://yande.re" if booru == "yandere" else "https://konachan.com"
    query_tag = f"id:{post_id}" if post_id else f"md5:{md5}"
    data = _http_get_json(
        f"{base}/post.json",
        {"api_version": 2, "include_tags": 1, "tags": query_tag},
        delay=delay,
    )
    if not isinstance(data, dict):
        return None
    posts = data.get("posts")
    tag_types = data.get("tags") if isinstance(data.get("tags"), dict) else {}
    if not isinstance(posts, list) or not posts or not isinstance(posts[0], dict):
        return None
    item = posts[0]
    buckets: dict[str, list[str]] = {"general": [], "character": [], "artist": [], "series": []}
    for raw_t in str(item.get("tags") or "").split():
        t = _clean_tag(raw_t)
        if not t:
            continue
        t_type = str(tag_types.get(raw_t) or tag_types.get(t) or "general").lower()
        cat = MOEBOORU_TYPE_MAP.get(t_type, CAT_GENERAL)
        if cat == CAT_ARTIST:
            buckets["artist"].append(t)
        elif cat == CAT_CHARACTER:
            buckets["character"].append(t)
        elif cat == CAT_COPYRIGHT:
            clean_s = TagCurationContext._clean_series_name(t)
            if clean_s:
                buckets["series"].append(clean_s)
        else:
            buckets["general"].append(t)

    return {
        "booru": booru,
        "post_id": str(item.get("id") or post_id or ""),
        "rating": _normalize_rating(str(item.get("rating") or ""), booru=booru),
        "source": convert_cdn_url(str(item.get("source") or "").strip()),
        **{k: sorted(set(v)) for k, v in buckets.items()},
    }


def _fetch_sankaku_post(
    md5: str,
    post_id: str | None,
    *,
    token: str,
    delay: float,
) -> dict[str, object] | None:
    """Fetches a single Sankaku post with typed tag objects."""
    headers = {"Authorization": f"Bearer {token}"} if token else None
    query_tag = f"id_range:{post_id}" if post_id else f"md5:{md5}"
    data = _http_get_json(
        "https://capi-v2.sankakucomplex.com/posts",
        {"tags": query_tag, "limit": 1},
        headers=headers,
        delay=max(delay, 0.8),
    )
    if not isinstance(data, list) or not data or not isinstance(data[0], dict):
        return None
    item = data[0]
    buckets: dict[str, list[str]] = {"general": [], "character": [], "artist": [], "series": []}
    for t_obj in item.get("tags") or ():
        if not isinstance(t_obj, dict):
            continue
        t = _clean_tag(str(t_obj.get("name") or ""))
        if not t:
            continue
        t_type = int(t_obj.get("type") if t_obj.get("type") is not None else 0)
        if t_type == CAT_ARTIST:
            buckets["artist"].append(t)
        elif t_type == CAT_CHARACTER:
            buckets["character"].append(t)
        elif t_type == CAT_COPYRIGHT:
            clean_s = TagCurationContext._clean_series_name(t)
            if clean_s:
                buckets["series"].append(clean_s)
        elif t_type in {CAT_GENERAL, CAT_META, 8, 9}:
            buckets["general"].append(t)

    return {
        "booru": "sankaku",
        "post_id": str(item.get("id") or post_id or ""),
        "rating": _normalize_rating(str(item.get("rating") or ""), booru="sankaku"),
        "source": convert_cdn_url(str(item.get("source") or "").strip()),
        **{k: sorted(set(v)) for k, v in buckets.items()},
    }


def _select_posts_for_hydration(
    pg_conn,
    cache_conn: sqlite3.Connection,
    *,
    post_limit: int,
    min_id: int,
    only_tagme: bool,
    refresh: bool,
) -> tuple[list[tuple[int, str, str]], int]:
    """Selects booru-sourced posts needing hydration and returns (selected_rows, total_backlog)."""
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT tag, id
            FROM tags
            WHERE tag IN (
                'artist:tagme', 'character:tagme', 'series:tagme', 'tagme', 'series:original'
            )
            """
        )
        special_ids = {str(t): int(tid) for t, tid in cur.fetchall()}
        core_tagme_ids = [
            special_ids[k] for k in ("artist:tagme", "series:tagme", "tagme") if k in special_ids
        ]
        char_tagme_id = special_ids.get("character:tagme")
        orig_series_id = special_ids.get("series:original")

        cur.execute("SELECT id FROM tags WHERE tag LIKE 'booru:%%'")
        booru_ids = [int(r[0]) for r in cur.fetchall()]

        by_md5: dict[str, tuple[int, str, str]] = {}

        if only_tagme:
            if core_tagme_ids:
                cur.execute(
                    """
                    SELECT DISTINCT i.id, LOWER(TRIM(i.hash)), COALESCE(TRIM(i.source), '')
                    FROM image_tags it_tm
                    JOIN images i ON i.id = it_tm.image_id
                    WHERE it_tm.tag_id = ANY(%s)
                      AND i.id >= %s
                      AND (
                          i.source ~* %s
                          OR (
                              %s::int[] <> '{}'
                              AND EXISTS (
                                  SELECT 1 FROM image_tags it_b
                                  WHERE it_b.image_id = i.id AND it_b.tag_id = ANY(%s)
                              )
                          )
                      )
                    ORDER BY i.id DESC
                    """,
                    (core_tagme_ids, min_id, BOORU_SOURCE_SQL_REGEX, booru_ids, booru_ids),
                )
                for iid, hsh, src in cur.fetchall():
                    if hsh and hsh not in by_md5:
                        by_md5[hsh] = (int(iid), hsh, src)

            if char_tagme_id is not None:
                cur.execute(
                    """
                    SELECT DISTINCT i.id, LOWER(TRIM(i.hash)), COALESCE(TRIM(i.source), '')
                    FROM image_tags it_tm
                    JOIN images i ON i.id = it_tm.image_id
                    WHERE it_tm.tag_id = %s
                      AND i.id >= %s
                      AND (
                          %s IS NULL
                          OR NOT EXISTS (
                              SELECT 1 FROM image_tags it_o
                              WHERE it_o.image_id = i.id AND it_o.tag_id = %s
                          )
                      )
                      AND (
                          i.source ~* %s
                          OR (
                              %s::int[] <> '{}'
                              AND EXISTS (
                                  SELECT 1 FROM image_tags it_b
                                  WHERE it_b.image_id = i.id AND it_b.tag_id = ANY(%s)
                              )
                          )
                      )
                    ORDER BY i.id DESC
                    """,
                    (
                        char_tagme_id,
                        min_id,
                        orig_series_id,
                        orig_series_id,
                        BOORU_SOURCE_SQL_REGEX,
                        booru_ids,
                        booru_ids,
                    ),
                )
                for iid, hsh, src in cur.fetchall():
                    if hsh and hsh not in by_md5:
                        by_md5[hsh] = (int(iid), hsh, src)
        else:
            cur.execute(
                """
                SELECT i.id, LOWER(TRIM(i.hash)), COALESCE(TRIM(i.source), '')
                FROM images i
                WHERE i.id >= %s
                  AND i.source ~* %s
                ORDER BY i.id DESC
                """,
                (min_id, BOORU_SOURCE_SQL_REGEX),
            )
            for iid, hsh, src in cur.fetchall():
                if hsh and hsh not in by_md5:
                    by_md5[hsh] = (int(iid), hsh, src)

            all_tagme_ids = [
                special_ids[k]
                for k in ("artist:tagme", "character:tagme", "series:tagme", "tagme")
                if k in special_ids
            ]
            if all_tagme_ids and booru_ids:
                cur.execute(
                    """
                    SELECT DISTINCT i.id, LOWER(TRIM(i.hash)), COALESCE(TRIM(i.source), '')
                    FROM image_tags it_tm
                    JOIN images i ON i.id = it_tm.image_id
                    WHERE it_tm.tag_id = ANY(%s)
                      AND i.id >= %s
                      AND EXISTS (
                          SELECT 1 FROM image_tags it_b
                          WHERE it_b.image_id = it_tm.image_id
                            AND it_b.tag_id = ANY(%s)
                      )
                    ORDER BY i.id DESC
                    """,
                    (all_tagme_ids, min_id, booru_ids),
                )
                for iid, hsh, src in cur.fetchall():
                    if hsh and hsh not in by_md5:
                        by_md5[hsh] = (int(iid), hsh, src)

    already_checked: set[str] = set()
    if not refresh:
        for (h,) in cache_conn.execute("SELECT md5 FROM booru_post_hydrations"):
            already_checked.add(str(h).lower())

    rich_in_posts_cache: set[str] = set()
    if not refresh and CACHE_PATH.is_file():
        all_md5s = [h for h in by_md5 if h not in already_checked]
        with sqlite3.connect(CACHE_PATH) as pconn:
            for i in range(0, len(all_md5s), 900):
                chunk = all_md5s[i : i + 900]
                ph = ",".join(["?"] * len(chunk))
                for h, a, c, s in pconn.execute(
                    f"SELECT md5, artist, character, series FROM posts WHERE md5 IN ({ph})",
                    chunk,
                ):
                    if a and (c or s):
                        rich_in_posts_cache.add(str(h).lower())

    candidates = [
        row
        for h, row in by_md5.items()
        if h not in already_checked and h not in rich_in_posts_cache
    ]
    candidates.sort(key=lambda r: r[0], reverse=True)
    total_backlog = len(candidates)
    if post_limit > 0 and len(candidates) > post_limit:
        candidates = candidates[:post_limit]
    return candidates, total_backlog


def _run_stage_b_hydrate_posts(
    pg_conn,
    cache_conn: sqlite3.Connection,
    *,
    sources: list[str],
    post_limit: int,
    min_id: int,
    only_tagme: bool,
    chunk_size: int,
    auth_header: str | None,
    gel_user_id: str,
    gel_api_key: str,
    sankaku_token: str,
    delay: float,
    refresh: bool,
    overwrite: bool,
    dry_run: bool,
    review_rows: list[tuple[str, str, str, str, str, int, int]],
) -> int:
    """Stage B: Hydrates booru posts into posts_cache.db in checkpointed chunks."""
    print("\n=== Stage B: Post-Level Booru Hydration (into posts_cache.db) ===")
    candidates, total_backlog = _select_posts_for_hydration(
        pg_conn,
        cache_conn,
        post_limit=post_limit,
        min_id=min_id,
        only_tagme=only_tagme,
        refresh=refresh,
    )
    print(
        f"[INFO] Found {total_backlog:,} eligible booru post(s); "
        f"processing {len(candidates):,} this run (checkpoint chunk={chunk_size})."
    )
    if not candidates:
        return 0

    existing_chars, char_cols = _load_existing_characters_db(CDB_PATH)
    existing_artists, artist_cols = _load_existing_artists_db(ADB_PATH)
    existing_tagmap = load_tagmap(TAGMAP_DB_PATH, min_confidence=0.0)
    _, known_general, copyright_series, _ = load_tag_groups_metadata()
    rating_map = load_rating_weights(require_file=False)

    series_set: set[str] = {"original"}
    for s in copyright_series:
        series_set.add(TagCurationContext._clean_series_name(s))
    for s_vals in existing_chars.values():
        series_set.update(s_vals)

    total_hydrated = 0
    total_artists = 0
    total_new_chars = 0
    total_upd_chars = 0
    total_series_rules = 0
    num_chunks = (len(candidates) + chunk_size - 1) // chunk_size

    try:
        for chunk_idx in range(num_chunks):
            chunk = candidates[chunk_idx * chunk_size : (chunk_idx + 1) * chunk_size]
            if num_chunks > 1:
                print(
                    f"\n--- Stage B Chunk {chunk_idx + 1}/{num_chunks} "
                    f"({len(chunk):,} post(s), IDs {chunk[0][0]}..{chunk[-1][0]}) ---"
                )

            hydrated: dict[str, dict[str, object]] = {}

            # 1. Batch Danbooru MD5 lookup first (50 posts per call)
            if "danbooru" in sources:
                dan_hits = _fetch_danbooru_posts_batch(
                    [h for _, h, _ in chunk], auth_header=auth_header, delay=delay
                )
                hydrated.update(dan_hits)

            # 2. Fallback per-post lookup by parsed source URL (or Gelbooru MD5)
            remaining = [row for row in chunk if row[1] not in hydrated]
            gel_flat_posts: dict[str, dict[str, object]] = {}

            if remaining:
                with tqdm.tqdm(
                    total=len(remaining), desc="Hydrating non-Danbooru posts", unit="post"
                ) as pbar:
                    for _, md5, src_url in remaining:
                        parsed = _parse_booru_source(src_url)
                        hit: dict[str, object] | None = None
                        queried_gelbooru = False

                        if parsed:
                            b_name, pid = parsed
                            if b_name == "danbooru" and "danbooru" in sources:
                                hit = _fetch_danbooru_post_by_id(
                                    pid, auth_header=auth_header, delay=delay
                                )
                            elif b_name == "gelbooru" and "gelbooru" in sources:
                                queried_gelbooru = True
                                hit = _fetch_gelbooru_post(
                                    md5, pid, user_id=gel_user_id, api_key=gel_api_key, delay=delay
                                )
                            elif b_name in {"yandere", "konachan"} and b_name in sources:
                                hit = _fetch_moebooru_post(b_name, md5, pid, delay=delay)
                            elif b_name == "sankaku" and "sankaku" in sources:
                                hit = _fetch_sankaku_post(
                                    md5, pid, token=sankaku_token, delay=delay
                                )

                        if (
                            hit is None
                            and not queried_gelbooru
                            and "gelbooru" in sources
                            and gel_user_id
                            and gel_api_key
                        ):
                            hit = _fetch_gelbooru_post(
                                md5, None, user_id=gel_user_id, api_key=gel_api_key, delay=delay
                            )

                        if hit is not None:
                            if "flat_tags" in hit:
                                gel_flat_posts[md5] = hit
                            else:
                                hydrated[md5] = hit
                        pbar.update(1)

            # 3. Resolve flat Gelbooru post tags in batches via Gelbooru tag API
            if gel_flat_posts:
                unknown_gel_tags: set[str] = set()
                for post_obj in gel_flat_posts.values():
                    for t in post_obj["flat_tags"]:  # type: ignore[union-attr]
                        if (
                            t not in known_general
                            and t not in rating_map
                            and t not in existing_artists
                            and t not in existing_chars
                            and TagCurationContext._clean_series_name(t) not in series_set
                        ):
                            unknown_gel_tags.add(t)

                gel_cat_map = _lookup_gelbooru_tags_batch(
                    sorted(unknown_gel_tags),
                    cache_conn,
                    user_id=gel_user_id,
                    api_key=gel_api_key,
                    delay=delay,
                    refresh=refresh,
                )

                for md5, post_obj in gel_flat_posts.items():
                    buckets: dict[str, list[str]] = {
                        "general": [],
                        "character": [],
                        "artist": [],
                        "series": [],
                    }
                    for t in post_obj["flat_tags"]:  # type: ignore[union-attr]
                        if t in existing_artists:
                            buckets["artist"].append(existing_artists[t])
                        elif t in existing_chars:
                            buckets["character"].append(t)
                        elif TagCurationContext._clean_series_name(t) in series_set:
                            buckets["series"].append(TagCurationContext._clean_series_name(t))
                        elif t in gel_cat_map and gel_cat_map[t][0] == CAT_ARTIST:
                            buckets["artist"].append(t)
                        elif t in gel_cat_map and gel_cat_map[t][0] == CAT_CHARACTER:
                            buckets["character"].append(t)
                        elif t in gel_cat_map and gel_cat_map[t][0] == CAT_COPYRIGHT:
                            buckets["series"].append(TagCurationContext._clean_series_name(t))
                        else:
                            buckets["general"].append(t)

                    hydrated[md5] = {
                        "booru": "gelbooru",
                        "post_id": post_obj["post_id"],
                        "rating": post_obj["rating"],
                        "source": post_obj["source"],
                        **{k: sorted(set(v)) for k, v in buckets.items()},
                    }

            # 4. Harvest new artists, character->series pairs, series rules, and commit this chunk
            post_upserts: list[tuple[str, str, str, str, str, str, str, str]] = []
            hydration_log: list[tuple[str, str, str, str]] = []
            new_artists: dict[str, str] = {}
            new_char_series: dict[str, set[str]] = defaultdict(set)
            new_series_rules: dict[str, str] = {}

            for iid, md5, cur_src in chunk:
                post_obj = hydrated.get(md5)
                if not post_obj:
                    hydration_log.append((md5, "none", "", "not_found"))
                    continue

                booru_name = str(post_obj["booru"])
                pid = str(post_obj.get("post_id") or "")
                arts = [existing_artists.get(a, a) for a in post_obj["artist"]]  # type: ignore[union-attr]
                chars = []
                for c in post_obj["character"]:  # type: ignore[union-attr]
                    m_c = existing_tagmap.get(f"character:{c}")
                    chars.append(
                        m_c.split(":", 1)[1]
                        if m_c and m_c.startswith("character:") and " " not in m_c
                        else c
                    )
                series_list = []
                for s in post_obj["series"]:  # type: ignore[union-attr]
                    clean_s = TagCurationContext._clean_series_name(s)
                    m_s = existing_tagmap.get(f"series:{clean_s}")
                    if m_s and m_s.startswith("series:") and " " not in m_s:
                        series_list.append(m_s.split(":", 1)[1])
                    elif clean_s:
                        series_list.append(clean_s)

                arts = sorted({a for a in arts if a and a != "tagme"})
                chars = sorted({c for c in chars if c and c != "tagme"})
                series_list = sorted({s for s in series_list if s and s != "tagme"})
                gen_list = sorted({g for g in post_obj["general"] if g and g != "tagme"})  # type: ignore[union-attr]

                raw_src = str(post_obj.get("source") or "").strip()
                best_src = raw_src
                if cur_src and (
                    not best_src or get_source_score(cur_src) < get_source_score(best_src)
                ):
                    best_src = cur_src

                post_upserts.append(
                    (
                        md5,
                        "",
                        str(post_obj.get("rating") or "?"),
                        best_src,
                        ",".join(gen_list) or "tagme",
                        ",".join(chars),
                        ",".join(arts),
                        ",".join(series_list),
                    )
                )
                hydration_log.append((md5, booru_name, pid, "hydrated"))
                review_rows.append(
                    (
                        "posts_cache.db",
                        f"post:{iid} ({md5[:8]})",
                        f"artist={','.join(arts)} | char={','.join(chars)} | series={','.join(series_list)}",
                        f"{booru_name}_post",
                        "stage_b",
                        1,
                        0,
                    )
                )

                for a in arts:
                    if a not in existing_artists and a not in known_general and a not in rating_map:
                        new_artists[a] = a
                for s in series_list:
                    if s not in series_set and s not in existing_tagmap and s not in known_general:
                        new_series_rules[s] = f"series:{s}"
                non_orig_series = [s for s in series_list if s != "original"]
                for c in chars:
                    if c in known_general or c in rating_map:
                        continue
                    if len(non_orig_series) == 1:
                        new_char_series[c].add(non_orig_series[0])
                    else:
                        inferred = _infer_series_from_parenthetical(
                            c, series_set | set(series_list)
                        )
                        if inferred:
                            new_char_series[c].add(inferred)
                        elif c not in existing_chars:
                            new_char_series.setdefault(c, set())

            artist_inserts = sorted(new_artists.items())
            char_inserts: list[tuple[str, str]] = []
            char_updates: list[tuple[str, str]] = []
            for c_name, s_set in sorted(new_char_series.items()):
                if c_name not in existing_chars:
                    char_inserts.append((c_name, ",".join(sorted(s_set))))
                else:
                    cur_s = existing_chars[c_name]
                    if s_set - cur_s and (not cur_s or overwrite):
                        char_updates.append((c_name, ",".join(sorted(cur_s | s_set))))
            tagmap_entries = [(k, v, 1.0, 0) for k, v in sorted(new_series_rules.items())]

            # Keep in-memory dictionaries synchronized across chunks
            for a_k, a_v in artist_inserts:
                existing_artists[a_k] = a_v
            for c_k, s_v in char_inserts:
                existing_chars[c_k] = {x for x in s_v.split(",") if x}
                series_set.update(existing_chars[c_k])
            for c_k, s_v in char_updates:
                existing_chars[c_k] = {x for x in s_v.split(",") if x}
                series_set.update(existing_chars[c_k])
            for k, v, _, _ in tagmap_entries:
                existing_tagmap[k] = v
                if v.startswith("series:"):
                    series_set.add(v.split(":", 1)[1])

            if not dry_run:
                if post_upserts:
                    init_posts_cache(CACHE_PATH)
                    with sqlite3.connect(CACHE_PATH) as pconn:
                        pconn.executemany(
                            """
                            INSERT INTO posts (
                                md5, pixel_hash, rating, source, general, character, artist, series
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(md5) DO UPDATE SET
                                rating = CASE WHEN excluded.rating != '?' THEN excluded.rating ELSE posts.rating END,
                                source = CASE WHEN excluded.source != '' THEN excluded.source ELSE posts.source END,
                                general = CASE WHEN excluded.general NOT IN ('', 'tagme') THEN excluded.general ELSE posts.general END,
                                character = CASE WHEN excluded.character != '' THEN excluded.character ELSE posts.character END,
                                artist = CASE WHEN excluded.artist != '' THEN excluded.artist ELSE posts.artist END,
                                series = CASE WHEN excluded.series != '' THEN excluded.series ELSE posts.series END
                            """,
                            post_upserts,
                        )
                        pconn.commit()
                if hydration_log:
                    cache_conn.executemany(
                        """
                        INSERT OR REPLACE INTO booru_post_hydrations (md5, source, post_id, status)
                        VALUES (?, ?, ?, ?)
                        """,
                        hydration_log,
                    )
                    cache_conn.commit()
                if artist_inserts:
                    _apply_artists_db(ADB_PATH, artist_cols, artist_inserts)
                if char_inserts or char_updates:
                    _apply_characters_db(CDB_PATH, char_cols, char_inserts, char_updates)
                if tagmap_entries:
                    save_tagmap_entries(tagmap_entries, TAGMAP_DB_PATH)

            total_hydrated += len(post_upserts)
            total_artists += len(artist_inserts)
            total_new_chars += len(char_inserts)
            total_upd_chars += len(char_updates)
            total_series_rules += len(tagmap_entries)
    except KeyboardInterrupt:
        print(
            f"\n[INFO] Interrupted by user. Saved all completed chunks "
            f"({total_hydrated:,} post(s) hydrated so far); re-run to resume cleanly."
        )

    print(
        f"  -> Stage B hydrated {total_hydrated:,}/{len(candidates):,} post(s) "
        f"(harvested +{total_artists:,} artist(s), +{total_new_chars:,} new/"
        f"{total_upd_chars:,} updated char(s), +{total_series_rules:,} series rule(s))."
    )
    return total_hydrated
    print("\n=== Stage B: Post-Level Booru Hydration (into posts_cache.db) ===")
    candidates = _select_posts_for_hydration(
        pg_conn, cache_conn, post_limit=post_limit, refresh=refresh
    )
    print(f"[INFO] Selected {len(candidates):,} booru post(s) for hydration.")
    if not candidates:
        return 0

    existing_chars, char_cols = _load_existing_characters_db(CDB_PATH)
    existing_artists, artist_cols = _load_existing_artists_db(ADB_PATH)
    existing_tagmap = load_tagmap(TAGMAP_DB_PATH, min_confidence=0.0)
    _, known_general, copyright_series, _ = load_tag_groups_metadata()
    rating_map = load_rating_weights(require_file=False)

    series_set: set[str] = {"original"}
    for s in copyright_series:
        series_set.add(TagCurationContext._clean_series_name(s))
    for s_vals in existing_chars.values():
        series_set.update(s_vals)

    hydrated: dict[str, dict[str, object]] = {}

    # 1. Batch Danbooru MD5 lookup first (50 posts per call)
    if "danbooru" in sources:
        dan_hits = _fetch_danbooru_posts_batch(
            [h for _, h, _ in candidates], auth_header=auth_header, delay=delay
        )
        hydrated.update(dan_hits)

    # 2. Fallback per-post lookup by parsed source URL (or Gelbooru MD5)
    remaining = [row for row in candidates if row[1] not in hydrated]
    gel_flat_posts: dict[str, dict[str, object]] = {}

    if remaining:
        with tqdm.tqdm(
            total=len(remaining), desc="Hydrating non-Danbooru posts", unit="post"
        ) as pbar:
            for _, md5, src_url in remaining:
                parsed = _parse_booru_source(src_url)
                hit: dict[str, object] | None = None

                if parsed:
                    b_name, pid = parsed
                    if b_name == "danbooru" and "danbooru" in sources:
                        hit = _fetch_danbooru_post_by_id(pid, auth_header=auth_header, delay=delay)
                    elif b_name == "gelbooru" and "gelbooru" in sources:
                        hit = _fetch_gelbooru_post(
                            md5, pid, user_id=gel_user_id, api_key=gel_api_key, delay=delay
                        )
                    elif b_name in {"yandere", "konachan"} and b_name in sources:
                        hit = _fetch_moebooru_post(b_name, md5, pid, delay=delay)
                    elif b_name == "sankaku" and "sankaku" in sources:
                        hit = _fetch_sankaku_post(md5, pid, token=sankaku_token, delay=delay)

                if hit is None and "gelbooru" in sources and gel_user_id and gel_api_key:
                    hit = _fetch_gelbooru_post(
                        md5, None, user_id=gel_user_id, api_key=gel_api_key, delay=delay
                    )

                if hit is not None:
                    if "flat_tags" in hit:
                        gel_flat_posts[md5] = hit
                    else:
                        hydrated[md5] = hit
                pbar.update(1)

    # 3. Resolve flat Gelbooru post tags in batches via Gelbooru tag API
    if gel_flat_posts:
        unknown_gel_tags: set[str] = set()
        for post_obj in gel_flat_posts.values():
            for t in post_obj["flat_tags"]:  # type: ignore[union-attr]
                if (
                    t not in known_general
                    and t not in rating_map
                    and t not in existing_artists
                    and t not in existing_chars
                    and TagCurationContext._clean_series_name(t) not in series_set
                ):
                    unknown_gel_tags.add(t)

        gel_cat_map = _lookup_gelbooru_tags_batch(
            sorted(unknown_gel_tags),
            cache_conn,
            user_id=gel_user_id,
            api_key=gel_api_key,
            delay=delay,
            refresh=refresh,
        )

        for md5, post_obj in gel_flat_posts.items():
            buckets: dict[str, list[str]] = {
                "general": [],
                "character": [],
                "artist": [],
                "series": [],
            }
            for t in post_obj["flat_tags"]:  # type: ignore[union-attr]
                if t in existing_artists:
                    buckets["artist"].append(existing_artists[t])
                elif t in existing_chars:
                    buckets["character"].append(t)
                elif TagCurationContext._clean_series_name(t) in series_set:
                    buckets["series"].append(TagCurationContext._clean_series_name(t))
                elif t in gel_cat_map and gel_cat_map[t][0] == CAT_ARTIST:
                    buckets["artist"].append(t)
                elif t in gel_cat_map and gel_cat_map[t][0] == CAT_CHARACTER:
                    buckets["character"].append(t)
                elif t in gel_cat_map and gel_cat_map[t][0] == CAT_COPYRIGHT:
                    buckets["series"].append(TagCurationContext._clean_series_name(t))
                else:
                    buckets["general"].append(t)

            hydrated[md5] = {
                "booru": "gelbooru",
                "post_id": post_obj["post_id"],
                "rating": post_obj["rating"],
                "source": post_obj["source"],
                **{k: sorted(set(v)) for k, v in buckets.items()},
            }

    # 4. Harvest new artists, character->series pairs, series rules, and prepare posts_cache.db upserts
    post_upserts: list[tuple[str, str, str, str, str, str, str, str]] = []
    hydration_log: list[tuple[str, str, str, str]] = []
    new_artists: dict[str, str] = {}
    new_char_series: dict[str, set[str]] = defaultdict(set)
    new_series_rules: dict[str, str] = {}

    for iid, md5, cur_src in candidates:
        post_obj = hydrated.get(md5)
        if not post_obj:
            hydration_log.append((md5, "none", "", "not_found"))
            continue

        booru_name = str(post_obj["booru"])
        pid = str(post_obj.get("post_id") or "")
        arts = [existing_artists.get(a, a) for a in post_obj["artist"]]  # type: ignore[union-attr]
        chars = []
        for c in post_obj["character"]:  # type: ignore[union-attr]
            m_c = existing_tagmap.get(f"character:{c}")
            chars.append(
                m_c.split(":", 1)[1]
                if m_c and m_c.startswith("character:") and " " not in m_c
                else c
            )
        series_list = []
        for s in post_obj["series"]:  # type: ignore[union-attr]
            clean_s = TagCurationContext._clean_series_name(s)
            m_s = existing_tagmap.get(f"series:{clean_s}")
            if m_s and m_s.startswith("series:") and " " not in m_s:
                series_list.append(m_s.split(":", 1)[1])
            elif clean_s:
                series_list.append(clean_s)

        arts = sorted({a for a in arts if a and a != "tagme"})
        chars = sorted({c for c in chars if c and c != "tagme"})
        series_list = sorted({s for s in series_list if s and s != "tagme"})
        gen_list = sorted({g for g in post_obj["general"] if g and g != "tagme"})  # type: ignore[union-attr]

        raw_src = str(post_obj.get("source") or "").strip()
        best_src = raw_src
        if cur_src and (not best_src or get_source_score(cur_src) < get_source_score(best_src)):
            best_src = cur_src

        post_upserts.append(
            (
                md5,
                "",
                str(post_obj.get("rating") or "?"),
                best_src,
                ",".join(gen_list) or "tagme",
                ",".join(chars),
                ",".join(arts),
                ",".join(series_list),
            )
        )
        hydration_log.append((md5, booru_name, pid, "hydrated"))
        review_rows.append(
            (
                "posts_cache.db",
                f"post:{iid} ({md5[:8]})",
                f"artist={','.join(arts)} | char={','.join(chars)} | series={','.join(series_list)}",
                f"{booru_name}_post",
                "stage_b",
                1,
                0,
            )
        )

        for a in arts:
            if a not in existing_artists and a not in known_general and a not in rating_map:
                new_artists[a] = a
        for s in series_list:
            if s not in series_set and s not in existing_tagmap and s not in known_general:
                new_series_rules[s] = f"series:{s}"
        non_orig_series = [s for s in series_list if s != "original"]
        for c in chars:
            if c in known_general or c in rating_map:
                continue
            if len(non_orig_series) == 1:
                new_char_series[c].add(non_orig_series[0])
            else:
                inferred = _infer_series_from_parenthetical(c, series_set | set(series_list))
                if inferred:
                    new_char_series[c].add(inferred)
                elif c not in existing_chars:
                    new_char_series.setdefault(c, set())

    artist_inserts = sorted(new_artists.items())
    char_inserts: list[tuple[str, str]] = []
    char_updates: list[tuple[str, str]] = []
    for c_name, s_set in sorted(new_char_series.items()):
        if c_name not in existing_chars:
            char_inserts.append((c_name, ",".join(sorted(s_set))))
        else:
            cur_s = existing_chars[c_name]
            if s_set - cur_s and (not cur_s or overwrite):
                char_updates.append((c_name, ",".join(sorted(cur_s | s_set))))
    tagmap_entries = [(k, v, 1.0, 0) for k, v in sorted(new_series_rules.items())]

    print(
        f"  -> Stage B hydrated {len(post_upserts):,}/{len(candidates):,} post(s) "
        f"(harvested +{len(artist_inserts):,} artist(s), +{len(char_inserts):,} new/"
        f"{len(char_updates):,} updated char(s), +{len(tagmap_entries):,} series rule(s))."
    )

    if not dry_run:
        if post_upserts:
            init_posts_cache(CACHE_PATH)
            with sqlite3.connect(CACHE_PATH) as pconn:
                pconn.executemany(
                    """
                    INSERT INTO posts (
                        md5, pixel_hash, rating, source, general, character, artist, series
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(md5) DO UPDATE SET
                        rating = CASE WHEN excluded.rating != '?' THEN excluded.rating ELSE posts.rating END,
                        source = CASE WHEN excluded.source != '' THEN excluded.source ELSE posts.source END,
                        general = CASE WHEN excluded.general NOT IN ('', 'tagme') THEN excluded.general ELSE posts.general END,
                        character = CASE WHEN excluded.character != '' THEN excluded.character ELSE posts.character END,
                        artist = CASE WHEN excluded.artist != '' THEN excluded.artist ELSE posts.artist END,
                        series = CASE WHEN excluded.series != '' THEN excluded.series ELSE posts.series END
                    """,
                    post_upserts,
                )
                pconn.commit()
        if hydration_log:
            cache_conn.executemany(
                """
                INSERT OR REPLACE INTO booru_post_hydrations (md5, source, post_id, status)
                VALUES (?, ?, ?, ?)
                """,
                hydration_log,
            )
            cache_conn.commit()
        if artist_inserts:
            _apply_artists_db(ADB_PATH, artist_cols, artist_inserts)
        if char_inserts or char_updates:
            _apply_characters_db(CDB_PATH, char_cols, char_inserts, char_updates)
        if tagmap_entries:
            save_tagmap_entries(tagmap_entries, TAGMAP_DB_PATH)

    return len(post_upserts)


def run_sync_booru(args) -> None:
    """Main CLI entry point for sync-booru."""
    dry_run = bool(getattr(args, "dry_run", False))
    refresh = bool(getattr(args, "refresh", False))
    overwrite = bool(getattr(args, "overwrite", False))
    all_unprefixed = bool(getattr(args, "all_unprefixed", False))
    min_posts = max(1, int(getattr(args, "min_posts", 1) or 1))
    tag_limit = max(0, int(getattr(args, "tag_limit", 0) or 0))
    post_limit = max(0, int(getattr(args, "post_limit", 500) or 0))
    min_id = max(0, int(getattr(args, "min_id", 0) or 0))
    only_tagme = bool(getattr(args, "only_tagme", False))
    chunk_size = max(1, int(getattr(args, "chunk_size", 100) or 100))
    api_delay = max(0.0, float(getattr(args, "api_delay", 0.4)))

    run_stage_a = bool(getattr(args, "validate_tags", False))
    run_stage_b = bool(getattr(args, "hydrate_posts", False))
    if not run_stage_a and not run_stage_b:
        run_stage_a = True

    raw_sources = str(getattr(args, "sources", "danbooru,gelbooru,yandere,konachan") or "")
    sources = [s.strip().lower() for s in raw_sources.split(",") if s.strip()]
    if getattr(args, "include_sankaku", False) and "sankaku" not in sources:
        sources.append("sankaku")

    auth_header = _build_danbooru_auth(args)
    gel_user_id = str(
        getattr(args, "gelbooru_user_id", None) or os.environ.get("GELBOORU_USER_ID", "")
    ).strip()
    gel_api_key = str(
        getattr(args, "gelbooru_api_key", None) or os.environ.get("GELBOORU_API_KEY", "")
    ).strip()
    sankaku_token = str(
        getattr(args, "sankaku_token", None) or os.environ.get("SANKAKU_TOKEN", "")
    ).strip()

    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    review_rows: list[tuple[str, str, str, str, str, int, int]] = []
    out_csv = resolve_log_path(
        getattr(args, "out", None),
        "sync_booru_dry_run.csv" if dry_run else "sync_booru.csv",
    )

    with (
        psycopg2.connect(**db_config) as pg_conn,
        _init_danbooru_cache(DANBOORU_CACHE_DB_PATH) as cache_conn,
    ):
        _ensure_booru_sync_tables(cache_conn)
        if run_stage_a:
            _run_stage_a_validate_tags(
                pg_conn,
                cache_conn,
                sources=sources,
                all_unprefixed=all_unprefixed,
                min_posts=min_posts,
                tag_limit=tag_limit,
                auth_header=auth_header,
                gel_user_id=gel_user_id,
                gel_api_key=gel_api_key,
                sankaku_token=sankaku_token,
                delay=api_delay,
                refresh=refresh,
                overwrite=overwrite,
                dry_run=dry_run,
                review_rows=review_rows,
            )
        if run_stage_b:
            _run_stage_b_hydrate_posts(
                pg_conn,
                cache_conn,
                sources=sources,
                post_limit=post_limit,
                min_id=min_id,
                only_tagme=only_tagme,
                chunk_size=chunk_size,
                auth_header=auth_header,
                gel_user_id=gel_user_id,
                gel_api_key=gel_api_key,
                sankaku_token=sankaku_token,
                delay=api_delay,
                refresh=refresh,
                overwrite=overwrite,
                dry_run=dry_run,
                review_rows=review_rows,
            )

    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "Target_DB",
                "Source_Key",
                "Target_Value",
                "Kind",
                "Stage",
                "DB_Posts",
                "Upstream_Count",
            ]
        )
        writer.writerows(review_rows)

    print(f"\n[INFO] Review CSV written to {out_csv.resolve()} ({len(review_rows):,} row(s)).")
    if dry_run:
        print("[DRY RUN] No SQLite dictionaries or posts_cache.db rows were modified.")
    else:
        print("[✓] sync-booru complete.")
        if run_stage_a:
            print("    Next: ./shimmie_tool.py curate-db --rewrites-only --dry-run")
        if run_stage_b:
            print("    Next: ./shimmie_tool.py update-tags --from-cache --only-tagme --dry-run")
