"""Syncs Danbooru character/series aliases and implications into characters.db and tagmap.db."""

import csv
import sqlite3
from collections import defaultdict
from pathlib import Path

import psycopg2
import tqdm

from functions.common import CDB_PATH, TAGMAP_DB_PATH, resolve_log_path
from functions.db_cache import get_shimmie_db_credentials, load_tagmap, save_tagmap_entries
from functions.tags_curation import TagCurationContext
from tools.mine_artists import (
    DANBOORU_CACHE_DB_PATH,
    _build_danbooru_auth,
    _danbooru_get_json,
    _init_danbooru_cache,
    _quote_ident,
    _resolve_chain,
)


def _ensure_char_cache_tables(conn: sqlite3.Connection) -> None:
    """Adds character/series alias and implication cache tables to danbooru_wiki_cache.db."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS char_series_aliases (
            id INTEGER PRIMARY KEY,
            category INTEGER NOT NULL,
            antecedent TEXT NOT NULL,
            consequent TEXT NOT NULL
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cs_alias_cat ON char_series_aliases(category, antecedent)"
    )
    conn.execute("""
        CREATE TABLE IF NOT EXISTS char_series_implications (
            id INTEGER PRIMARY KEY,
            ant_cat INTEGER NOT NULL,
            con_cat INTEGER NOT NULL,
            antecedent TEXT NOT NULL,
            consequent TEXT NOT NULL
        )
    """)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_cs_impl_cats ON char_series_implications(ant_cat, con_cat)"
    )
    conn.commit()


def _sync_category_aliases(
    cache_conn: sqlite3.Connection,
    category: int,
    label: str,
    *,
    auth_header: str | None,
    delay: float,
    refresh: bool,
) -> dict[str, str]:
    """Fetches and caches all active Danbooru tag aliases for a given tag category (3=series, 4=char)."""
    meta_key = f"cat_{category}_aliases_complete"
    if refresh:
        cache_conn.execute("DELETE FROM char_series_aliases WHERE category = ?", (category,))
        cache_conn.execute("DELETE FROM meta WHERE key = ?", (meta_key,))
        cache_conn.commit()

    done_row = cache_conn.execute("SELECT value FROM meta WHERE key = ?", (meta_key,)).fetchone()
    if not (done_row and done_row[0] == "1"):
        min_row = cache_conn.execute(
            "SELECT MIN(id) FROM char_series_aliases WHERE category = ?", (category,)
        ).fetchone()
        before_id = int(min_row[0]) if min_row and min_row[0] is not None else None
        fetched = 0

        with tqdm.tqdm(desc=f"Fetching Danbooru {label} aliases", unit="alias") as pbar:
            while True:
                params: dict[str, str | int] = {
                    "search[status]": "active",
                    "search[category]": str(category),
                    "limit": 1000,
                }
                if before_id is not None:
                    params["page"] = f"b{before_id}"

                batch = _danbooru_get_json(
                    "/tag_aliases.json", params, auth_header=auth_header, delay=delay
                )
                if not isinstance(batch, list) or not batch:
                    break

                rows: list[tuple[int, int, str, str]] = []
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
                        rows.append((aid, category, ant, con))

                if rows:
                    cache_conn.executemany(
                        """
                        INSERT OR REPLACE INTO char_series_aliases (
                            id, category, antecedent, consequent
                        ) VALUES (?, ?, ?, ?)
                        """,
                        rows,
                    )
                    cache_conn.commit()
                    fetched += len(rows)
                    pbar.update(len(rows))

                if (
                    len(batch) < 1000
                    or min_seen is None
                    or (before_id is not None and min_seen >= before_id)
                ):
                    break
                before_id = min_seen

        cache_conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, '1')", (meta_key,))
        cache_conn.commit()
        print(f"  -> Synced {fetched:,} {label} alias(es) into {DANBOORU_CACHE_DB_PATH.name}.")
    else:
        print(f"  -> Using cached Danbooru {label} aliases from {DANBOORU_CACHE_DB_PATH.name}.")

    out: dict[str, str] = {}
    for ant, con in cache_conn.execute(
        "SELECT antecedent, consequent FROM char_series_aliases WHERE category = ?", (category,)
    ):
        if ant and con and ant != con:
            out[str(ant)] = str(con)
    return out


def _sync_category_implications(
    cache_conn: sqlite3.Connection,
    ant_cat: int,
    con_cat: int,
    label: str,
    *,
    auth_header: str | None,
    delay: float,
    refresh: bool,
) -> list[tuple[str, str]]:
    """Fetches and caches active Danbooru tag implications pointing to con_cat, filtered by ant_cat."""
    meta_key = f"impl_con_{con_cat}_complete"
    if refresh:
        cache_conn.execute("DELETE FROM char_series_implications WHERE con_cat = ?", (con_cat,))
        cache_conn.execute("DELETE FROM meta WHERE key = ?", (meta_key,))
        cache_conn.commit()

    done_row = cache_conn.execute("SELECT value FROM meta WHERE key = ?", (meta_key,)).fetchone()
    cached_cnt = int(
        cache_conn.execute(
            "SELECT COUNT(*) FROM char_series_implications WHERE con_cat = ?", (con_cat,)
        ).fetchone()[0]
    )
    if not (done_row and done_row[0] == "1" and cached_cnt > 0):
        min_row = cache_conn.execute(
            "SELECT MIN(id) FROM char_series_implications WHERE con_cat = ?", (con_cat,)
        ).fetchone()
        before_id = int(min_row[0]) if min_row and min_row[0] is not None else None
        fetched = 0

        with tqdm.tqdm(desc=f"Fetching Danbooru cat={con_cat} implications", unit="impl") as pbar:
            while True:
                params: dict[str, str | int] = {
                    "search[status]": "active",
                    "search[category]": str(con_cat),
                    "only": "id,antecedent_name,consequent_name,antecedent_tag[category]",
                    "limit": 1000,
                }
                if before_id is not None:
                    params["page"] = f"b{before_id}"

                batch = _danbooru_get_json(
                    "/tag_implications.json", params, auth_header=auth_header, delay=delay
                )
                if not isinstance(batch, list) or not batch:
                    break

                rows: list[tuple[int, int, int, str, str]] = []
                min_seen: int | None = None
                for item in batch:
                    if not isinstance(item, dict):
                        continue
                    iid = int(item.get("id") or 0)
                    ant = str(item.get("antecedent_name") or "").strip().lower()
                    con = str(item.get("consequent_name") or "").strip().lower()
                    ant_tag_obj = item.get("antecedent_tag")
                    item_ant_cat = (
                        int(ant_tag_obj["category"])
                        if isinstance(ant_tag_obj, dict) and ant_tag_obj.get("category") is not None
                        else -1
                    )
                    if iid > 0:
                        min_seen = iid if min_seen is None else min(min_seen, iid)
                    if iid > 0 and ant and con and ant != con and item_ant_cat >= 0:
                        rows.append((iid, item_ant_cat, con_cat, ant, con))

                if rows:
                    cache_conn.executemany(
                        """
                        INSERT OR REPLACE INTO char_series_implications (
                            id, ant_cat, con_cat, antecedent, consequent
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        rows,
                    )
                    cache_conn.commit()
                    fetched += len(rows)
                    pbar.update(len(rows))

                if (
                    len(batch) < 1000
                    or min_seen is None
                    or (before_id is not None and min_seen >= before_id)
                ):
                    break
                before_id = min_seen

        if fetched > 0 or cached_cnt > 0:
            cache_conn.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?, '1')", (meta_key,)
            )
            cache_conn.commit()
        print(
            f"  -> Synced {fetched:,} cat={con_cat} implication(s) into {DANBOORU_CACHE_DB_PATH.name}."
        )
    else:
        print(
            f"  -> Using cached Danbooru {label} implications from {DANBOORU_CACHE_DB_PATH.name}."
        )

    return [
        (str(ant), str(con))
        for ant, con in cache_conn.execute(
            """
            SELECT antecedent, consequent
            FROM char_series_implications
            WHERE ant_cat = ? AND con_cat = ?
            """,
            (ant_cat, con_cat),
        )
        if ant and con and ant != con
    ]


def _load_existing_characters_db(db_path: Path) -> tuple[dict[str, set[str]], tuple[str, str]]:
    """Loads existing {character: {series...}} and column names from database/characters.db."""
    if not db_path.is_file():
        return {}, ("character", "series")

    existing: dict[str, set[str]] = {}
    with sqlite3.connect(db_path) as conn:
        cols_info = conn.execute("PRAGMA table_info(data)").fetchall()
        if len(cols_info) >= 2:
            col_names = (str(cols_info[0][1]), str(cols_info[1][1]))
        else:
            return existing, ("character", "series")

        for row in conn.execute("SELECT * FROM data"):
            if not row or not row[0] or not str(row[0]).strip():
                continue
            c_key = str(row[0]).strip().lower()
            s_raw = str(row[1]).strip().lower() if len(row) >= 2 and row[1] else ""
            s_set = {
                TagCurationContext._clean_series_name(p) for p in s_raw.split(",") if p.strip()
            }
            existing.setdefault(c_key, set()).update(s for s in s_set if s and s != "tagme")

    return existing, col_names


def _apply_characters_db(
    db_path: Path,
    col_names: tuple[str, str],
    char_inserts: list[tuple[str, str]],
    char_updates: list[tuple[str, str]],
) -> tuple[int, int]:
    """Inserts and updates character -> series rows in database/characters.db."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    c0, c1 = _quote_ident(col_names[0]), _quote_ident(col_names[1])

    with sqlite3.connect(db_path) as conn:
        conn.execute(f"CREATE TABLE IF NOT EXISTS data ({c0} TEXT, {c1} TEXT)")
        if char_inserts:
            conn.executemany(f"INSERT INTO data ({c0}, {c1}) VALUES (?, ?)", char_inserts)
        if char_updates:
            conn.executemany(
                f"UPDATE data SET {c1} = ? WHERE LOWER(TRIM({c0})) = ?",
                [(series_val, char_key) for char_key, series_val in char_updates],
            )
        conn.commit()
    return len(char_inserts), len(char_updates)


def run_mine_characters(args) -> None:
    """Main CLI entry point for mine-characters."""
    dry_run = bool(getattr(args, "dry_run", False))
    overwrite = bool(getattr(args, "overwrite", False))
    refresh = bool(getattr(args, "refresh", False))
    skip_aliases = bool(getattr(args, "skip_aliases", False))
    skip_implications = bool(getattr(args, "skip_implications", False))
    include_series_impl = bool(getattr(args, "include_series_implications", False))
    all_danbooru = bool(getattr(args, "all_danbooru", False))
    api_delay = max(0.0, float(getattr(args, "api_delay", 0.35)))
    auth_header = _build_danbooru_auth(args)

    db_tag_counts: dict[str, int] | None = None
    if getattr(args, "spath", None):
        db_config = get_shimmie_db_credentials(args.spath)
        if not db_config:
            print(f"[ERROR] Could not load DB credentials from {args.spath}")
            return
        with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT tag, count
                FROM tags
                WHERE count > 0
                  AND (tag LIKE 'character:%%' OR tag LIKE 'series:%%')
                """
            )
            db_tag_counts = {str(t).lower(): int(cnt or 0) for t, cnt in cur.fetchall()}
        print(
            f"[INFO] Loaded {len(db_tag_counts):,} active character:/series: tags from PostgreSQL."
        )

    with _init_danbooru_cache(DANBOORU_CACHE_DB_PATH) as cache_conn:
        _ensure_char_cache_tables(cache_conn)
        char_aliases = (
            {}
            if skip_aliases and skip_implications
            else _sync_category_aliases(
                cache_conn,
                4,
                "character",
                auth_header=auth_header,
                delay=api_delay,
                refresh=refresh,
            )
        )
        series_aliases = (
            {}
            if skip_aliases and skip_implications and not include_series_impl
            else _sync_category_aliases(
                cache_conn, 3, "series", auth_header=auth_header, delay=api_delay, refresh=refresh
            )
        )
        char_series_impls = (
            []
            if skip_implications
            else _sync_category_implications(
                cache_conn,
                4,
                3,
                "character->series",
                auth_header=auth_header,
                delay=api_delay,
                refresh=refresh,
            )
        )
        series_series_impls = (
            _sync_category_implications(
                cache_conn,
                3,
                3,
                "series->series",
                auth_header=auth_header,
                delay=api_delay,
                refresh=refresh,
            )
            if include_series_impl
            else []
        )

    existing_chars, char_cols = _load_existing_characters_db(CDB_PATH)
    existing_tagmap = load_tagmap(TAGMAP_DB_PATH, min_confidence=0.0)
    review_rows: list[tuple[str, str, str, str, int]] = []

    # 1. Build characters.db inserts/updates from character -> series implications
    char_inserts: list[tuple[str, str]] = []
    char_updates: list[tuple[str, str]] = []
    if not skip_implications and char_series_impls:
        grouped_series: dict[str, set[str]] = defaultdict(set)
        for raw_char, raw_series in char_series_impls:
            canon_c = _resolve_chain(raw_char, char_aliases)
            canon_s = TagCurationContext._clean_series_name(
                _resolve_chain(raw_series, series_aliases)
            )
            if canon_c and canon_s and canon_s != "tagme":
                grouped_series[canon_c].add(canon_s)

        for canon_c, new_series in sorted(grouped_series.items()):
            db_cnt = (
                db_tag_counts.get(f"character:{canon_c}", 0) if db_tag_counts is not None else 0
            )
            if canon_c not in existing_chars:
                val = ",".join(sorted(new_series))
                char_inserts.append((canon_c, val))
                review_rows.append(("characters.db", canon_c, val, "char_series_insert", db_cnt))
            else:
                cur_series = existing_chars[canon_c]
                missing_s = new_series - cur_series
                if missing_s and (not cur_series or overwrite):
                    val = ",".join(sorted(cur_series | new_series))
                    char_updates.append((canon_c, val))
                    review_rows.append(
                        ("characters.db", canon_c, val, "char_series_update", db_cnt)
                    )

    # 2. Build tagmap.db entries from character/series aliases (+ optional series->series)
    tagmap_entries: list[tuple[str, str, float, int]] = []
    filter_to_db = db_tag_counts is not None and not all_danbooru
    added_series_keys: set[str] = set()

    if not skip_aliases:
        for ant in sorted(char_aliases):
            con = _resolve_chain(ant, char_aliases)
            if not con or con == ant:
                continue
            src_key = f"character:{ant}"
            dst_val = f"character:{con}"
            db_cnt = db_tag_counts.get(src_key, 0) if db_tag_counts is not None else 0
            if filter_to_db and db_cnt <= 0:
                continue
            if src_key in existing_tagmap and (
                not overwrite or existing_tagmap[src_key] == dst_val
            ):
                continue
            tagmap_entries.append((src_key, dst_val, 1.0, db_cnt))
            review_rows.append(("tagmap.db", src_key, dst_val, "character_alias", db_cnt))

        active_series = (
            {s for s_set in existing_chars.values() for s in s_set}
            | {TagCurationContext._clean_series_name(v) for v in series_aliases.values()}
            | {
                TagCurationContext._clean_series_name(x)
                for pair in series_series_impls
                for x in pair
            }
        )
        for ant in sorted(series_aliases):
            con = TagCurationContext._clean_series_name(_resolve_chain(ant, series_aliases))
            clean_ant = TagCurationContext._clean_series_name(ant)
            if not con or con in (ant, clean_ant):
                continue
            candidates = [ant]
            if clean_ant != ant and clean_ant not in active_series:
                candidates.append(clean_ant)
            for candidate_ant in candidates:
                src_key = f"series:{candidate_ant}"
                if src_key in added_series_keys:
                    continue
                dst_val = f"series:{con}"
                db_cnt = db_tag_counts.get(src_key, 0) if db_tag_counts is not None else 0
                if filter_to_db and db_cnt <= 0:
                    continue
                if src_key in existing_tagmap and (
                    not overwrite or existing_tagmap[src_key] == dst_val
                ):
                    continue
                added_series_keys.add(src_key)
                tagmap_entries.append((src_key, dst_val, 1.0, db_cnt))
                review_rows.append(("tagmap.db", src_key, dst_val, "series_alias", db_cnt))

    if include_series_impl and series_series_impls:
        parent_map: dict[str, set[str]] = defaultdict(set)
        for child_s, parent_s in series_series_impls:
            c_clean = TagCurationContext._clean_series_name(_resolve_chain(child_s, series_aliases))
            p_clean = TagCurationContext._clean_series_name(
                _resolve_chain(parent_s, series_aliases)
            )
            if c_clean and p_clean and c_clean != p_clean:
                parent_map[c_clean].add(p_clean)

        # Transitively close multi-hop series chains (e.g., u149 -> cinderella_girls -> idolmaster)
        for child_k in list(parent_map):
            expanded = set(parent_map[child_k])
            queue = list(expanded)
            while queue:
                curr = queue.pop()
                for gp in parent_map.get(curr, ()):
                    if gp != child_k and gp not in expanded:
                        expanded.add(gp)
                        queue.append(gp)
            parent_map[child_k] = expanded

        for c_clean, parents in sorted(parent_map.items()):
            src_key = f"series:{c_clean}"
            if src_key in added_series_keys:
                continue
            db_cnt = db_tag_counts.get(src_key, 0) if db_tag_counts is not None else 0
            if filter_to_db and db_cnt <= 0:
                continue
            dst_val = " ".join([src_key, *(f"series:{p}" for p in sorted(parents))])
            if src_key in existing_tagmap and (
                not overwrite or existing_tagmap[src_key] == dst_val
            ):
                continue
            tagmap_entries.append((src_key, dst_val, 1.0, db_cnt))
            review_rows.append(("tagmap.db", src_key, dst_val, "series_implication", db_cnt))

    review_rows.sort(key=lambda r: (r[0], -r[4], r[1]))
    out_csv = resolve_log_path(
        getattr(args, "out", None),
        "mined_characters_dry_run.csv" if dry_run else "mined_characters.csv",
    )
    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Target_DB", "Source_Key", "Target_Value", "Kind", "DB_Posts"])
        writer.writerows(review_rows)

    print(f"\n[INFO] Review CSV written to {out_csv.resolve()}")
    print(
        f"       characters.db: +{len(char_inserts):,} new, {len(char_updates):,} updated | "
        f"tagmap.db: +{len(tagmap_entries):,} rule(s)"
    )

    if dry_run:
        print("[DRY RUN] characters.db and tagmap.db were not modified.")
        return

    if char_inserts or char_updates:
        ins_n, upd_n = _apply_characters_db(CDB_PATH, char_cols, char_inserts, char_updates)
        print(f"[✓] Updated {CDB_PATH.resolve()}: inserted {ins_n:,}, updated {upd_n:,}.")
    if tagmap_entries:
        saved = save_tagmap_entries(tagmap_entries, TAGMAP_DB_PATH)
        print(f"[✓] Upserted {saved:,} rule(s) into {TAGMAP_DB_PATH.resolve()}.")
    has_implications = bool(char_inserts or char_updates) or any(
        r[3] == "series_implication" for r in review_rows
    )
    if has_implications:
        print(
            "    Run full `curate-db --dry-run` / `curate-db` next to propagate new "
            "character->series / series->series implications (`--rewrites-only` only applies aliases)."
        )
    else:
        print("    Run `curate-db --rewrites-only` next to apply new aliases in PostgreSQL.")
