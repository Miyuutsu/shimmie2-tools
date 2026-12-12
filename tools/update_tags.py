"""Updates Shimmie2 tags from posts_cache.db and audits/enriches tags using cached triage-db EVA02 scores."""

import sqlite3

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import CACHE_PATH, resolve_log_path
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    load_mappings,
    load_tagmap,
    post_has_tags,
    recalculate_tag_counts,
    rollback_if_aborted,
    row_to_post_dict,
)
from functions.source_resolver import convert_cdn_url, get_source_score, is_recognized_prefix
from functions.tags_curation import (
    TagCurationContext,
    apply_tag_curation,
    calculate_rating,
    get_curation_context,
)
from tools.importer import _clean_merged_tags, _resolve_user_id
from tools.triage_db import TRIAGE_DB_STATE_PATH, _parse_tag_csv, _unpack_scores_blob

TAGME_TAGS = ("tagme", "artist:tagme", "character:tagme", "series:tagme")


def _lookup_cache_posts(cache_conn: sqlite3.Connection, md5s: list[str]) -> dict[str, dict]:
    """Batch-fetches populated posts_cache.db entries keyed by lowercase MD5."""
    if not md5s:
        return {}
    out: dict[str, dict] = {}
    unique = list(dict.fromkeys(md5s))
    for i in range(0, len(unique), 999):
        chunk = unique[i : i + 999]
        placeholders = ",".join(["?"] * len(chunk))
        for row in cache_conn.execute(
            f"SELECT * FROM posts WHERE md5 IN ({placeholders})",
            chunk,
        ):
            post = row_to_post_dict(row)
            if post_has_tags(post):
                out[str(post["md5"]).lower()] = post
    return out


def _apply_post_merges(
    pg_conn,
    pg_cur,
    plans: list[tuple[int, set[str], set[str], list[str], str | None, str | None]],
    tag_id_map: dict[str, int],
    affected_tag_ids: set[int],
    user_id: int,
) -> None:
    """Commits a batch of tag, source, rating, and history updates to PostgreSQL."""
    if not plans:
        return

    all_new_tags = {t[:255] for _, added, _, _, _, _ in plans for t in added if t}
    if all_new_tags:
        ensure_tags_in_db(pg_cur, all_new_tags, tag_id_map)

    tags_to_add: list[tuple[int, int]] = []
    tags_to_remove: list[tuple[int, int]] = []
    tag_histories: list[tuple[int, int, str, str]] = []
    source_updates: list[tuple[int, str]] = []
    source_histories: list[tuple[int, int, str, str]] = []
    rating_updates: list[tuple[int, str]] = []

    for img_id, added, removed, merged_list, up_src, up_rating in plans:
        if added or removed:
            for t in added:
                tid = tag_id_map[t[:255]]
                tags_to_add.append((img_id, tid))
                affected_tag_ids.add(tid)
            for t in removed:
                if t in tag_id_map:
                    tid = tag_id_map[t]
                    tags_to_remove.append((img_id, tid))
                    affected_tag_ids.add(tid)
            tag_histories.append((img_id, user_id, "127.0.0.1", " ".join(merged_list)))

        if up_src:
            source_updates.append((img_id, up_src))
            source_histories.append((img_id, user_id, "127.0.0.1", up_src))

        if up_rating:
            rating_updates.append((img_id, up_rating))

    if tags_to_remove:
        pg_cur.execute("CREATE TEMP TABLE tmp_ut_del (img_id INT, tag_id INT) ON COMMIT DROP")
        psycopg2.extras.execute_values(
            pg_cur, "INSERT INTO tmp_ut_del VALUES %s", tags_to_remove, page_size=10000
        )
        pg_cur.execute("""
            DELETE FROM image_tags
            USING tmp_ut_del
            WHERE image_tags.image_id = tmp_ut_del.img_id
              AND image_tags.tag_id = tmp_ut_del.tag_id
        """)

    if tags_to_add:
        psycopg2.extras.execute_values(
            pg_cur,
            "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
            tags_to_add,
            page_size=10000,
        )

    if tag_histories:
        psycopg2.extras.execute_values(
            pg_cur,
            "INSERT INTO tag_histories (image_id, user_id, user_ip, tags) VALUES %s",
            tag_histories,
            page_size=5000,
        )

    if source_updates:
        psycopg2.extras.execute_values(
            pg_cur,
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
            pg_cur,
            "INSERT INTO source_histories (image_id, user_id, user_ip, source) VALUES %s",
            source_histories,
            page_size=5000,
        )

    if rating_updates:
        psycopg2.extras.execute_values(
            pg_cur,
            """
            UPDATE images AS i
            SET rating = v.new_rating
            FROM (VALUES %s) AS v(id, new_rating)
            WHERE i.id = v.id
            """,
            rating_updates,
            page_size=5000,
        )

    pg_conn.commit()


def _run_cache_refresh(
    pg_conn,
    pg_cur,
    tag_id_map: dict[str, int],
    affected_tag_ids: set[int],
    user_id: int,
    ctx: TagCurationContext,
    mappings,
    dynamic_mappings: dict[str, str],
    args,
    log_f,
) -> int:
    """Refreshes Shimmie2 posts from database/posts_cache.db by MD5."""
    print("\n=== Layer 1: Refreshing Tags from posts_cache.db ===")
    if not CACHE_PATH.is_file():
        print(f"[WARNING] {CACHE_PATH} not found. Skipping cache refresh.")
        return 0

    only_tagme = bool(getattr(args, "only_tagme", False))
    overwrite_ratings = bool(getattr(args, "overwrite_ratings", False))
    target_tag_name = (getattr(args, "target_tag", "") or "").strip() or None
    exclude_tag_names = _parse_tag_csv(getattr(args, "exclude_tag", ""))
    start_id = max(1, int(getattr(args, "start_id", 1) or 1))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    dry_run = bool(getattr(args, "dry_run", False))

    target_tag_id: int | None = None
    if target_tag_name:
        target_tag_id = tag_id_map.get(target_tag_name)
        if target_tag_id is None:
            print(f"[!] Target tag '{target_tag_name}' not found in PostgreSQL.")
            return 0

    tagme_ids = [tag_id_map[t] for t in TAGME_TAGS if t in tag_id_map] if only_tagme else []
    if only_tagme and not tagme_ids:
        print("[✓] No tagme placeholder tags exist in PostgreSQL.")
        return 0

    exclude_tag_ids = [tag_id_map[t] for t in exclude_tag_names if t in tag_id_map]

    single_tag_cache: dict[str, tuple[str, ...]] = {}
    updated_posts = 0
    scanned_posts = 0
    last_id = start_id - 1
    chunk_size = 10000

    with (
        sqlite3.connect(CACHE_PATH) as cache_conn,
        tqdm.tqdm(desc="Refreshing from posts_cache", unit="post") as pbar,
    ):
        while True:
            where_parts = ["i.id > %s"]
            params: list[object] = [last_id]
            join_sql = ""

            if target_tag_id is not None:
                join_sql = "JOIN image_tags it_t ON it_t.image_id = i.id AND it_t.tag_id = %s"
                params = [target_tag_id, *params]
            if tagme_ids:
                where_parts.append(
                    "EXISTS (SELECT 1 FROM image_tags it_m WHERE it_m.image_id = i.id AND it_m.tag_id = ANY(%s))"
                )
                params.append(tagme_ids)
            if exclude_tag_ids:
                where_parts.append(
                    "NOT EXISTS (SELECT 1 FROM image_tags it_e WHERE it_e.image_id = i.id AND it_e.tag_id = ANY(%s))"
                )
                params.append(exclude_tag_ids)

            fetch_lim = min(chunk_size, limit - scanned_posts) if limit else chunk_size
            if fetch_lim <= 0:
                break
            params.append(fetch_lim)

            pg_cur.execute(
                f"""
                SELECT i.id, i.hash, i.source, i.rating
                FROM images i
                {join_sql}
                WHERE {" AND ".join(where_parts)}
                ORDER BY i.id ASC
                LIMIT %s
                """,
                tuple(params),
            )
            rows = pg_cur.fetchall()
            if not rows:
                break

            last_id = int(rows[-1][0])
            scanned_posts += len(rows)
            pbar.update(len(rows))

            row_by_hash = {
                str(h).strip().lower(): (int(iid), src, rating) for iid, h, src, rating in rows if h
            }
            cache_hits = _lookup_cache_posts(cache_conn, list(row_by_hash))
            if not cache_hits:
                continue

            hit_ids = [row_by_hash[h][0] for h in cache_hits]
            pg_cur.execute(
                """
                SELECT it.image_id, array_agg(t.tag)
                FROM image_tags it
                JOIN tags t ON t.id = it.tag_id
                WHERE it.image_id = ANY(%s)
                GROUP BY it.image_id
                """,
                (hit_ids,),
            )
            existing_tags_map = {
                int(iid): {t for t in (t_arr or ()) if t} for iid, t_arr in pg_cur.fetchall()
            }

            plans: list[tuple[int, set[str], set[str], list[str], str | None, str | None]] = []
            for hsh, post in cache_hits.items():
                img_id, curr_src, curr_rating = row_by_hash[hsh]
                db_tags = existing_tags_map.get(img_id, set())

                incoming: list[str] = []
                incoming.extend(post.get("general", ()))
                incoming.extend(f"character:{t}" for t in post.get("character", ()))
                incoming.extend(f"series:{t}" for t in post.get("series", ()))
                incoming.extend(f"artist:{t}" for t in post.get("artist", ()))

                apply_tag_curation(
                    incoming,
                    dynamic_mappings=dynamic_mappings,
                    context=ctx,
                    single_tag_cache=single_tag_cache,
                )
                incoming = [
                    t for t in incoming if t.lower() not in {"rating:e", "rating:q", "rating:s"}
                ]

                merged_list = _clean_merged_tags(db_tags, incoming)
                merged_set = set(merged_list)
                added = merged_set - db_tags
                removed = db_tags - merged_set

                curr_src_clean = (curr_src or "").strip()
                raw_cache_src = str(post.get("source") or "").strip()
                cand_src = convert_cdn_url(raw_cache_src)[:255] if raw_cache_src else ""
                up_src: str | None = None
                if (
                    cand_src
                    and cand_src != curr_src_clean
                    and (
                        not curr_src_clean
                        or get_source_score(cand_src) < get_source_score(curr_src_clean)
                    )
                ):
                    up_src = cand_src

                up_rating: str | None = None
                curr_r = (curr_rating or "").strip().lower()
                if overwrite_ratings or curr_r in {"", "?"}:
                    calc_r = calculate_rating(
                        merged_list, post.get("rating"), mappings.rating, args.smax, args.qmax
                    )
                    if calc_r in {"s", "q", "e"} and calc_r != curr_r:
                        up_rating = calc_r

                if added or removed or up_src or up_rating:
                    updated_posts += 1
                    plans.append((img_id, added, removed, merged_list, up_src, up_rating))
                    src_part = f" src={up_src}" if up_src else ""
                    rating_part = f" rating={curr_r or '?'}->{up_rating}" if up_rating else ""
                    log_f.write(
                        f"[CACHE_UPDATE] ID: {img_id} | +tags={len(added)} -tags={len(removed)}"
                        f"{src_part}{rating_part}\n"
                    )

            if not dry_run and plans:
                _apply_post_merges(pg_conn, pg_cur, plans, tag_id_map, affected_tag_ids, user_id)

    print(f"  -> Scanned {scanned_posts:,} post(s); updated {updated_posts:,} from posts_cache.db.")
    return updated_posts


def _detect_mistag_reasons(
    db_tags: set[str],
    eva_chars: dict[str, float],
    eva_gens: dict[str, float],
    ctx: TagCurationContext,
    dynamic_mappings: dict[str, str],
) -> list[str]:
    """Compares live Postgres tags against cached EVA02 predictions to surface clear contradictions."""
    reasons: list[str] = []
    db_low = {t.lower() for t in db_tags}
    db_gens = {
        t
        for t in db_low
        if not t.startswith(("tagai:", "booru:", "triage:", "source:"))
        and not is_recognized_prefix(t)
        and t != "tagme"
    }

    # 1. Subject count / gender contradictions
    has_1girl = "1girl" in db_gens and not ({"1boy", "2boys", "multiple_boys"} & db_gens)
    has_1boy = "1boy" in db_gens and not ({"1girl", "2girls", "multiple_girls"} & db_gens)

    if has_1girl and eva_gens.get("1boy", 0.0) >= 0.85 and eva_gens.get("1girl", 0.0) < 0.15:
        reasons.append(f"gender_mismatch(db=1girl,eva_1boy={eva_gens['1boy']:.2f})")
    elif has_1boy and eva_gens.get("1girl", 0.0) >= 0.85 and eva_gens.get("1boy", 0.0) < 0.15:
        reasons.append(f"gender_mismatch(db=1boy,eva_1girl={eva_gens['1girl']:.2f})")

    if "solo" in db_gens and eva_gens.get("solo", 0.0) < 0.15:
        multi_tags = ("2girls", "3girls", "multiple_girls", "2boys", "multiple_boys")
        best_multi = max(((t, eva_gens.get(t, 0.0)) for t in multi_tags), key=lambda kv: kv[1])
        if best_multi[1] >= 0.85:
            reasons.append(f"count_mismatch(db=solo,eva_{best_multi[0]}={best_multi[1]:.2f})")

    if (
        "no_humans" in db_gens
        and eva_gens.get("no_humans", 0.0) < 0.10
        and not ({"furry", "anthro", "pokemon_(creature)"} & db_gens)
        and max(eva_gens.get("1girl", 0.0), eva_gens.get("1boy", 0.0)) >= 0.90
    ):
        reasons.append("subject_mismatch(db=no_humans,eva_human>=0.90)")

    # 2. Single-character contradiction
    db_chars = [
        t.split(":", 1)[1] for t in db_low if t.startswith("character:") and t != "character:tagme"
    ]
    if len(db_chars) == 1 and eva_chars:
        db_char = db_chars[0]
        db_stem = db_char.split("_(", 1)[0]
        best_eva_char, best_eva_conf = max(eva_chars.items(), key=lambda kv: kv[1])
        eva_stem = best_eva_char.split("_(", 1)[0]
        raw_mapped = (
            dynamic_mappings.get(f"character:{best_eva_char}")
            or dynamic_mappings.get(best_eva_char)
            or best_eva_char
        )
        mapped_eva = raw_mapped.removeprefix("character:")
        if (
            best_eva_conf >= 0.88
            and best_eva_char != db_char
            and eva_stem != db_stem
            and mapped_eva != db_char
            and eva_chars.get(db_char, 0.0) < 0.15
        ):
            reasons.append(f"char_mismatch(db={db_char},eva={best_eva_char}:{best_eva_conf:.2f})")

    # 3. Severe general-tag divergence on heavily tagged posts
    high_eva_gens = {t for t, v in eva_gens.items() if v >= 0.65}
    if len(db_gens) >= 10 and len(high_eva_gens) >= 10:
        expanded_db = set(db_gens)
        for t in db_gens:
            expanded_db.update(ctx.child_to_parents.get(t, ()))
        expanded_eva = set(high_eva_gens)
        for t in high_eva_gens:
            expanded_eva.update(ctx.child_to_parents.get(t, ()))
        overlap = len(expanded_db & expanded_eva) / len(high_eva_gens)
        if overlap < 0.15:
            reasons.append(f"low_tag_overlap(overlap={overlap:.2f})")

    return reasons


def _run_triage_cache_audit(
    pg_conn,
    pg_cur,
    tag_id_map: dict[str, int],
    affected_tag_ids: set[int],
    user_id: int,
    ctx: TagCurationContext,
    dynamic_mappings: dict[str, str],
    args,
    log_f,
) -> tuple[int, int, int]:
    """Pure-CPU audit & enrichment driven by cached EVA02 scores in database/triage_db_state.db."""
    print("\n=== Layer 2: Auditing & Enriching from triage_db_state.db (CPU-Only) ===")
    if not TRIAGE_DB_STATE_PATH.is_file():
        print(f"[WARNING] {TRIAGE_DB_STATE_PATH} not found. Run triage-db first.")
        return 0, 0, 0

    flag_mistagged = bool(getattr(args, "flag_mistagged", False))
    fill_characters = bool(getattr(args, "fill_characters", False))
    fill_tagai = bool(getattr(args, "fill_tagai", False))
    if not (flag_mistagged or fill_characters or fill_tagai):
        flag_mistagged = True

    model_name = getattr(args, "model", "eva02") or "eva02"
    char_threshold = float(getattr(args, "char_threshold", 0.85))
    gen_threshold = float(getattr(args, "gen_threshold", 0.35))
    tag_prefix = (getattr(args, "tag_prefix", "triage") or "triage").strip().lower().rstrip(":")
    mistagged_tag = f"{tag_prefix}:mistagged"
    target_tag_name = (getattr(args, "target_tag", "") or "").strip() or None
    exclude_tag_names = _parse_tag_csv(getattr(args, "exclude_tag", ""))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    dry_run = bool(getattr(args, "dry_run", False))

    target_tag_id = tag_id_map.get(target_tag_name) if target_tag_name else None
    if target_tag_name and target_tag_id is None:
        print(f"[!] Target tag '{target_tag_name}' not found in PostgreSQL.")
        return 0, 0, 0
    exclude_tag_ids = [tag_id_map[t] for t in exclude_tag_names if t in tag_id_map]

    flagged_cnt = 0
    chars_filled_cnt = 0
    tagai_filled_cnt = 0
    processed = 0
    single_tag_cache: dict[str, tuple[str, ...]] = {}

    with sqlite3.connect(TRIAGE_DB_STATE_PATH) as sconn:
        total_cached = int(
            sconn.execute(
                "SELECT COUNT(*) FROM triage_scores WHERE model_name = ? AND has_eva = 1",
                (model_name,),
            ).fetchone()[0]
        )
        if not total_cached:
            print(f"[!] No EVA02 score rows cached for model='{model_name}'.")
            return 0, 0, 0

        scur = sconn.execute(
            "SELECT image_hash, scores_blob FROM triage_scores WHERE model_name = ? AND has_eva = 1",
            (model_name,),
        )
        with tqdm.tqdm(
            total=limit if limit else total_cached,
            desc="Auditing triage_scores",
            unit="post",
        ) as pbar:
            while batch := scur.fetchmany(5000):
                if limit and processed >= limit:
                    break

                scores_by_hash = {}
                for hsh, blob in batch:
                    if parsed := _unpack_scores_blob(blob, has_eva=True):
                        scores_by_hash[str(hsh).lower()] = parsed
                if not scores_by_hash:
                    if not limit:
                        pbar.update(len(batch))
                    continue

                where_parts = ["i.hash = ANY(%s)"]
                params: list[object] = [list(scores_by_hash)]
                join_sql = ""
                if target_tag_id is not None:
                    join_sql = "JOIN image_tags it_t ON it_t.image_id = i.id AND it_t.tag_id = %s"
                    params = [target_tag_id, *params]
                if exclude_tag_ids:
                    where_parts.append(
                        "NOT EXISTS (SELECT 1 FROM image_tags it_e WHERE it_e.image_id = i.id AND it_e.tag_id = ANY(%s))"
                    )
                    params.append(exclude_tag_ids)

                pg_cur.execute(
                    f"""
                    SELECT i.id, i.hash, array_agg(t.tag)
                    FROM images i
                    {join_sql}
                    LEFT JOIN image_tags it ON it.image_id = i.id
                    LEFT JOIN tags t ON t.id = it.tag_id
                    WHERE {" AND ".join(where_parts)}
                    GROUP BY i.id, i.hash
                    """,
                    tuple(params),
                )
                pg_rows = pg_cur.fetchall()
                if limit and processed + len(pg_rows) > limit:
                    pg_rows = pg_rows[: limit - processed]

                plans: list[tuple[int, set[str], set[str], list[str], str | None, str | None]] = []
                flag_pairs: list[tuple[int, str]] = []

                for img_id, raw_hash, raw_tags in pg_rows:
                    hsh = str(raw_hash).strip().lower()
                    cached = scores_by_hash.get(hsh)
                    if cached is None:
                        continue
                    db_tags = {t for t in (raw_tags or ()) if t}

                    if (
                        flag_mistagged
                        and mistagged_tag not in db_tags
                        and (
                            reasons := _detect_mistag_reasons(
                                db_tags, cached.chars, cached.gens, ctx, dynamic_mappings
                            )
                        )
                    ):
                        flagged_cnt += 1
                        flag_pairs.append((int(img_id), mistagged_tag))
                        log_f.write(
                            f"[MISTAGGED] ID: {img_id} | Hash: {hsh} | {'; '.join(reasons)}\n"
                        )

                    incoming: list[str] = []
                    did_char = False
                    did_tagai = False

                    if fill_characters and "character:tagme" in db_tags:
                        has_real_char = any(
                            t.startswith("character:") and t != "character:tagme" for t in db_tags
                        )
                        if not has_real_char:
                            strong_chars = [
                                c for c, v in cached.chars.items() if v >= char_threshold
                            ]
                            if strong_chars:
                                char_in = [f"character:{c}" for c in strong_chars]
                                apply_tag_curation(
                                    char_in,
                                    dynamic_mappings=dynamic_mappings,
                                    context=ctx,
                                    single_tag_cache=single_tag_cache,
                                )
                                incoming.extend(char_in)
                                did_char = True

                    if fill_tagai:
                        base_db = {
                            (t.split(":", 1)[-1] if ":" in t else t).lower() for t in db_tags
                        }
                        for c_name, conf in cached.chars.items():
                            if conf >= char_threshold and c_name not in base_db:
                                incoming.append(f"tagai:{c_name}")
                                did_tagai = True
                        for g_name, conf in cached.gens.items():
                            if conf >= gen_threshold and g_name not in base_db:
                                incoming.append(f"tagai:{g_name}")
                                did_tagai = True

                    if incoming:
                        merged_list = _clean_merged_tags(db_tags, incoming)
                        merged_set = set(merged_list)
                        added = merged_set - db_tags
                        removed = db_tags - merged_set
                        if added or removed:
                            if did_char:
                                chars_filled_cnt += 1
                                log_f.write(
                                    f"[FILL_CHAR] ID: {img_id} | added={', '.join(sorted(added))}\n"
                                )
                            if did_tagai:
                                tagai_filled_cnt += 1
                            plans.append((int(img_id), added, removed, merged_list, None, None))

                if not dry_run:
                    if flag_pairs:
                        ensure_tags_in_db(pg_cur, {mistagged_tag}, tag_id_map)
                        mtid = tag_id_map[mistagged_tag]
                        affected_tag_ids.add(mtid)
                        psycopg2.extras.execute_values(
                            pg_cur,
                            "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
                            [(iid, mtid) for iid, _ in flag_pairs],
                            page_size=10000,
                        )
                        pg_conn.commit()
                    if plans:
                        _apply_post_merges(
                            pg_conn, pg_cur, plans, tag_id_map, affected_tag_ids, user_id
                        )

                processed += len(pg_rows)
                pbar.update(len(pg_rows) if limit else len(batch))
                if limit and processed >= limit:
                    break

    print(
        f"  -> Audited {processed:,} cached post(s): flagged {flagged_cnt:,} mistagged, "
        f"filled characters on {chars_filled_cnt:,}, filled tagai:* on {tagai_filled_cnt:,}."
    )
    return flagged_cnt, chars_filled_cnt, tagai_filled_cnt


def run_update_tags(args) -> None:
    """Main CLI entry point for update-tags."""
    from_cache = bool(getattr(args, "from_cache", False))
    from_triage = bool(getattr(args, "from_triage_cache", False))
    if not from_cache and not from_triage:
        from_cache = True

    dry_run = bool(getattr(args, "dry_run", False))
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    mappings = load_mappings()
    dynamic_mappings = load_tagmap(getattr(args, "use_map_csv", None))
    ctx = get_curation_context(mappings)

    log_path = resolve_log_path(
        getattr(args, "log", None),
        "update_tags_dry_run.log" if dry_run else "update_tags.log",
    )
    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"
    print(f"=== Shimmie2 Tag Updater ({mode_lbl}) ===")

    affected_tag_ids: set[int] = set()
    pg_conn = psycopg2.connect(**db_config)
    try:
        with pg_conn.cursor() as pg_cur, log_path.open("w", encoding="utf-8") as log_f:
            log_f.write(f"=== SHIMMIE2 UPDATE-TAGS LOG ({mode_lbl}) ===\n")
            effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")
            user_id = _resolve_user_id(pg_cur, effective_user)

            pg_cur.execute("SELECT tag, id, count FROM tags")
            tag_rows = pg_cur.fetchall()
            tag_id_map = {t: int(tid) for t, tid, _ in tag_rows}
            tag_counts = {t: int(cnt or 0) for t, _, cnt in tag_rows}
            ctx.register_db_vocabulary(tag_id_map.keys(), tag_counts=tag_counts)

            if from_cache:
                _run_cache_refresh(
                    pg_conn,
                    pg_cur,
                    tag_id_map,
                    affected_tag_ids,
                    user_id,
                    ctx,
                    mappings,
                    dynamic_mappings,
                    args,
                    log_f,
                )
            if from_triage:
                _run_triage_cache_audit(
                    pg_conn,
                    pg_cur,
                    tag_id_map,
                    affected_tag_ids,
                    user_id,
                    ctx,
                    dynamic_mappings,
                    args,
                    log_f,
                )
    finally:
        if affected_tag_ids and not dry_run:
            rollback_if_aborted(pg_conn)
            print(
                f"\nRecalculating tag usage counts for {len(affected_tag_ids):,} touched tag(s)..."
            )
            with pg_conn.cursor() as pg_cur:
                recalculate_tag_counts(pg_cur, affected_tag_ids, prune_orphans=True)
            pg_conn.commit()
        pg_conn.close()

    print(f"\n[✓] update-tags complete ({mode_lbl}). Log: {log_path.resolve()}")
