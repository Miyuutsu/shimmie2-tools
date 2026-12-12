"""Retroactively applies tag curation, source upgrades, and rating rules to Shimmie2 PostgreSQL."""

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import psycopg2
import psycopg2.extras
import tqdm

from functions.common import resolve_log_path
from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    load_mappings,
    load_tagmap,
    recalculate_tag_counts,
    rollback_if_aborted,
)
from functions.source_resolver import (
    convert_cdn_url,
    get_source_score,
    is_recognized_prefix,
    resolve_prefixed_tag,
)
from functions.tags_curation import (
    TagCurationContext,
    apply_tag_curation,
    ensure_tagme_placeholders,
    get_curation_context,
)
from tools.importer import _resolve_user_id

RATING_PRIORITY = {"e": 3, "q": 2, "s": 1}
CANONICAL_RATING_TAGS = {"rating:e", "rating:q", "rating:s"}


FLUSH_LINK_THRESHOLD = 250_000


@dataclass(slots=True)
class CurationChangeset:
    """Holds pending tag, source, and rating updates buffered for the next DB flush."""

    tags_to_add: list[tuple[int, str]] = field(default_factory=list)
    tags_to_remove: list[tuple[int, int]] = field(default_factory=list)
    tag_history_entries: list[tuple[int, str]] = field(default_factory=list)
    source_updates: list[tuple[int, str]] = field(default_factory=list)
    rating_updates: list[tuple[int, str]] = field(default_factory=list)
    new_unique_tags: set[str] = field(default_factory=set)

    def is_empty(self) -> bool:
        """Returns True if no database modifications are buffered."""
        return not (
            self.tags_to_add or self.tags_to_remove or self.source_updates or self.rating_updates
        )

    def pending_ops(self) -> int:
        """Returns total buffered link and metadata operations."""
        return (
            len(self.tags_to_add)
            + len(self.tags_to_remove)
            + len(self.source_updates)
            + len(self.rating_updates)
        )

    def clear(self) -> None:
        """Clears buffered changes after a chunk commit."""
        self.tags_to_add.clear()
        self.tags_to_remove.clear()
        self.tag_history_entries.clear()
        self.source_updates.clear()
        self.rating_updates.clear()
        self.new_unique_tags.clear()


@dataclass(slots=True)
class _FastCurationIndex:
    """Pre-computed integer tag metadata used to skip already-clean posts without string work."""

    id_to_tag: dict[int, str]
    always_dirty_tids: set[int]
    rewrite_tids: list[int]
    implied_tids_map: dict[int, frozenset[int]]
    source_tid_to_norm_url: dict[int, str]
    tagai_base_map: dict[int, frozenset[int]]
    unprefixed_clash_map: dict[int, frozenset[int]]
    qualifiable_char_tids: set[int]
    real_artist_tids: set[int]
    real_char_tids: set[int]
    real_series_tids: set[int]
    tagme_tid: int | None
    artist_tagme_tid: int | None
    char_tagme_tid: int | None
    series_tagme_tid: int | None
    non_real_tids: frozenset[int]

    def post_needs_curation(self, tid_set: set[int], current_source: str | None) -> bool:
        """Returns False only when the post is guaranteed to produce zero tag/source/rating changes."""
        if not tid_set.isdisjoint(self.always_dirty_tids):
            return True

        real_cnt = len(tid_set - self.non_real_tids)
        has_tagme = self.tagme_tid is not None and self.tagme_tid in tid_set
        if (has_tagme and real_cnt >= 15) or (not has_tagme and real_cnt < 15):
            return True

        has_real_artist = not tid_set.isdisjoint(self.real_artist_tids)
        has_artist_tm = self.artist_tagme_tid is not None and self.artist_tagme_tid in tid_set
        if has_real_artist == has_artist_tm:
            return True

        has_real_char = not tid_set.isdisjoint(self.real_char_tids)
        has_char_tm = self.char_tagme_tid is not None and self.char_tagme_tid in tid_set
        if has_real_char == has_char_tm:
            return True

        has_real_series = not tid_set.isdisjoint(self.real_series_tids)
        has_series_tm = self.series_tagme_tid is not None and self.series_tagme_tid in tid_set
        if has_real_series == has_series_tm:
            return True

        if self.qualifiable_char_tids and not tid_set.isdisjoint(self.qualifiable_char_tids):
            return True

        clean_curr_src = current_source.strip() if current_source else ""
        if clean_curr_src and convert_cdn_url(clean_curr_src)[:255] != clean_curr_src:
            return True

        for tid in tid_set:
            if (req := self.implied_tids_map.get(tid)) and not req.issubset(tid_set):
                return True
            if (clash := self.tagai_base_map.get(tid)) and not tid_set.isdisjoint(clash):
                return True
            if (u_clash := self.unprefixed_clash_map.get(tid)) and not tid_set.isdisjoint(u_clash):
                return True
            if (norm_u := self.source_tid_to_norm_url.get(tid)) and norm_u != clean_curr_src:
                return True

        return False


def _build_fast_index(
    tag_id_map: dict[str, int],
    single_tag_cache: dict[str, tuple[str, ...]],
    ctx: TagCurationContext,
) -> _FastCurationIndex:
    """Builds the integer fast-path lookup tables from tag_id_map and pre-computed expansions."""
    id_to_tag = {tid: t for t, tid in tag_id_map.items()}
    tagme_tid = tag_id_map.get("tagme")
    artist_tagme_tid = tag_id_map.get("artist:tagme")
    char_tagme_tid = tag_id_map.get("character:tagme")
    series_tagme_tid = tag_id_map.get("series:tagme")
    placeholder_tids = frozenset(
        tid
        for tid in (tagme_tid, artist_tagme_tid, char_tagme_tid, series_tagme_tid)
        if tid is not None
    )
    non_real_tids = frozenset(
        tid
        for t, tid in tag_id_map.items()
        if tid in placeholder_tids
        or t.startswith(("tagai:", "booru:", "triage:", "source:", "rating:"))
    )

    real_artist_tids: set[int] = set()
    real_char_tids: set[int] = set()
    real_series_tids: set[int] = set()
    prefixed_by_base: dict[str, set[int]] = defaultdict(set)
    real_by_base: dict[str, set[int]] = defaultdict(set)
    prefixes = ("artist:", "character:", "series:", "source:", "language:", "meta:")

    for t, tid in tag_id_map.items():
        if tid in placeholder_tids or t.startswith("tagai:"):
            continue
        if t.startswith("artist:"):
            real_artist_tids.add(tid)
        elif t.startswith("character:"):
            real_char_tids.add(tid)
        elif t.startswith("series:"):
            real_series_tids.add(tid)

        if not t.startswith(("booru:", "source:", "rating:")):
            real_by_base[t].add(tid)
            if is_recognized_prefix(t):
                base_val = t.split(":", 1)[1]
                real_by_base[base_val].add(tid)
                if t.startswith(prefixes):
                    prefixed_by_base[base_val].add(tid)
                if t.startswith("character:") and "_(" in base_val and base_val.endswith(")"):
                    stem_val = base_val.rsplit("_(", 1)[0]
                    prefixed_by_base[stem_val].add(tid)
                    real_by_base[stem_val].add(tid)
                if t.startswith("language:"):
                    real_by_base[f"{base_val}_text"].add(tid)
                    real_by_base[f"{base_val}_language"].add(tid)

    always_dirty_tids: set[int] = set()
    rewrite_tids: list[int] = []
    implied_tids_map: dict[int, frozenset[int]] = {}
    source_tid_to_norm_url: dict[int, str] = {}
    tagai_base_map: dict[int, frozenset[int]] = {}
    unprefixed_clash_map: dict[int, frozenset[int]] = {}
    qualifiable_char_tids: set[int] = set()

    for t, tid in tag_id_map.items():
        if tid in placeholder_tids:
            continue
        exp = single_tag_cache[t]
        t_low = t.lower()

        if t_low in CANONICAL_RATING_TAGS:
            always_dirty_tids.add(tid)
            rewrite_tids.append(tid)
            continue

        if t.endswith("_(cosplay)"):
            always_dirty_tids.add(tid)
            rewrite_tids.append(tid)
            continue

        if t not in exp:
            always_dirty_tids.add(tid)
            rewrite_tids.append(tid)
            continue

        if len(exp) > 1:
            missing_implied = False
            extra_ids: list[int] = []
            for e_tag in exp:
                if e_tag == t:
                    continue
                e_tid = tag_id_map.get(e_tag[:255])
                if e_tid is None:
                    missing_implied = True
                    break
                extra_ids.append(e_tid)
            if missing_implied:
                always_dirty_tids.add(tid)
            elif extra_ids:
                implied_tids_map[tid] = frozenset(extra_ids)

        if t_low.startswith("source:") and len(t) > 7:
            raw_u = t.split(":", 1)[1].strip()
            if raw_u:
                source_tid_to_norm_url[tid] = convert_cdn_url(raw_u)[:255]
        elif t.startswith("tagai:"):
            ai_base = t.split(":", 1)[1]
            clash_ids = set(real_by_base.get(ai_base, ()))
            if ai_res := resolve_prefixed_tag(ai_base):
                clash_ids |= real_by_base.get(ai_res, set())
                clash_ids |= real_by_base.get(ai_res.split(":", 1)[-1], set())
            if clash_ids:
                tagai_base_map[tid] = frozenset(clash_ids)
        elif not is_recognized_prefix(t):
            if t in prefixed_by_base:
                unprefixed_clash_map[tid] = frozenset(prefixed_by_base[t])
            if ctx.qualified_char_map and t in ctx.char_stems:
                qualifiable_char_tids.add(tid)
        elif t.startswith("character:") and "_(" not in t:
            c_base = t.split(":", 1)[1]
            if ctx.qualified_char_map and c_base in ctx.char_stems:
                qualifiable_char_tids.add(tid)
            if c_base in prefixed_by_base:
                unprefixed_clash_map[tid] = frozenset(prefixed_by_base[c_base])

    return _FastCurationIndex(
        id_to_tag=id_to_tag,
        always_dirty_tids=always_dirty_tids,
        rewrite_tids=rewrite_tids,
        implied_tids_map=implied_tids_map,
        source_tid_to_norm_url=source_tid_to_norm_url,
        tagai_base_map=tagai_base_map,
        unprefixed_clash_map=unprefixed_clash_map,
        qualifiable_char_tids=qualifiable_char_tids,
        real_artist_tids=real_artist_tids,
        real_char_tids=real_char_tids,
        real_series_tids=real_series_tids,
        tagme_tid=tagme_tid,
        artist_tagme_tid=artist_tagme_tid,
        char_tagme_tid=char_tagme_tid,
        series_tagme_tid=series_tagme_tid,
        non_real_tids=non_real_tids,
    )


def _fetch_target_images(
    conn,
    target_tag: str | None,
    *,
    rewrite_tag_ids: list[int] | None = None,
    batch_size: int = 15000,
):
    """Streams (id, source, rating, tag_id[]) via keyset pagination without joining the tags table."""
    target_tag_id: int | None = None
    if target_tag:
        print(f"Fetching image tags from Postgres strictly for batch '{target_tag}'...")
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM tags WHERE tag = %s LIMIT 1", (target_tag,))
            row = cur.fetchone()
            if not row:
                print(f"[!] Target tag '{target_tag}' not found in Postgres.")
                return
            target_tag_id = int(row[0])
    elif rewrite_tag_ids is not None:
        if not rewrite_tag_ids:
            print("[✓] No directly rewritten or dropped tags exist in PostgreSQL.")
            return
        print(
            f"Fetching posts carrying any of {len(rewrite_tag_ids):,} rewritten/dropped tag(s)..."
        )
    else:
        print("Fetching all images and tag IDs from Postgres (keyset-paginated)...")

    last_id = 0
    with conn.cursor() as read_cur:
        while True:
            if target_tag_id is not None:
                read_cur.execute(
                    """
                    WITH batch AS (
                        SELECT i.id, i.source, i.rating
                        FROM image_tags it0
                        JOIN images i ON i.id = it0.image_id
                        WHERE it0.tag_id = %s AND it0.image_id > %s
                        ORDER BY it0.image_id ASC
                        LIMIT %s
                    )
                    SELECT b.id, b.source, b.rating, array_agg(it.tag_id)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    GROUP BY b.id, b.source, b.rating
                    ORDER BY b.id ASC
                    """,
                    (target_tag_id, last_id, batch_size),
                )
            elif rewrite_tag_ids is not None:
                read_cur.execute(
                    """
                    WITH cand_ids AS (
                        SELECT DISTINCT it0.image_id
                        FROM image_tags it0
                        WHERE it0.tag_id = ANY(%s) AND it0.image_id > %s
                        ORDER BY it0.image_id ASC
                        LIMIT %s
                    ),
                    batch AS (
                        SELECT i.id, i.source, i.rating
                        FROM cand_ids c
                        JOIN images i ON i.id = c.image_id
                    )
                    SELECT b.id, b.source, b.rating, array_agg(it.tag_id)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    GROUP BY b.id, b.source, b.rating
                    ORDER BY b.id ASC
                    """,
                    (rewrite_tag_ids, last_id, batch_size),
                )
            else:
                read_cur.execute(
                    """
                    WITH batch AS (
                        SELECT i.id, i.source, i.rating
                        FROM images i
                        WHERE i.id > %s
                        ORDER BY i.id ASC
                        LIMIT %s
                    )
                    SELECT b.id, b.source, b.rating, array_agg(it.tag_id)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    GROUP BY b.id, b.source, b.rating
                    ORDER BY b.id ASC
                    """,
                    (last_id, batch_size),
                )

            batch = read_cur.fetchall()
            if not batch:
                break
            yield batch
            last_id = int(batch[-1][0])


def _flush_curation_chunk(
    conn,
    cur,
    changeset: CurationChangeset,
    tag_id_map: dict[str, int],
    affected_tag_ids: set[int],
    user_id: int,
) -> None:
    """Commits one buffered CurationChangeset chunk to PostgreSQL with history entries."""
    if changeset.is_empty():
        return

    user_ip = "127.0.0.1"

    if changeset.source_updates:
        psycopg2.extras.execute_values(
            cur,
            """
            UPDATE images AS i
            SET source = v.new_source
            FROM (VALUES %s) AS v(id, new_source)
            WHERE i.id = v.id
            AND i.source IS DISTINCT FROM v.new_source
            """,
            changeset.source_updates,
            page_size=10000,
        )
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO source_histories (image_id, user_id, user_ip, source) VALUES %s",
            [(img_id, user_id, user_ip, new_src) for img_id, new_src in changeset.source_updates],
            page_size=5000,
        )

    if changeset.rating_updates:
        psycopg2.extras.execute_values(
            cur,
            """
            UPDATE images AS i
            SET rating = v.new_rating
            FROM (VALUES %s) AS v(id, new_rating)
            WHERE i.id = v.id
            AND (i.rating IS NULL OR BTRIM(i.rating) IN ('', '?'))
            """,
            changeset.rating_updates,
            page_size=10000,
        )

    if changeset.new_unique_tags:
        ensure_tags_in_db(cur, changeset.new_unique_tags, tag_id_map)

    if changeset.tags_to_remove:
        cur.execute("CREATE TEMP TABLE tmp_del (img_id INT, tag_id INT) ON COMMIT DROP")
        psycopg2.extras.execute_values(
            cur, "INSERT INTO tmp_del VALUES %s", changeset.tags_to_remove, page_size=10000
        )
        cur.execute("""
            DELETE FROM image_tags
            USING tmp_del
            WHERE image_tags.image_id = tmp_del.img_id AND image_tags.tag_id = tmp_del.tag_id
        """)

    if changeset.tags_to_add:
        insert_records = [(img_id, tag_id_map[t]) for img_id, t in changeset.tags_to_add]
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO image_tags (image_id, tag_id) VALUES %s ON CONFLICT DO NOTHING",
            insert_records,
            page_size=10000,
        )
        affected_tag_ids.update(tid for _, tid in insert_records)

    if changeset.tags_to_remove:
        affected_tag_ids.update(tid for _, tid in changeset.tags_to_remove)

    if changeset.tag_history_entries:
        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO tag_histories (image_id, user_id, user_ip, tags) VALUES %s",
            [
                (img_id, user_id, user_ip, tag_str)
                for img_id, tag_str in changeset.tag_history_entries
            ],
            page_size=5000,
        )

    conn.commit()
    changeset.clear()


def _write_dry_run_report(
    totals: dict[str, int],
    add_counts: Counter[str],
    rem_counts: Counter[int],
    new_unique_tags: set[str],
    sample_sources: list[tuple[int, str]],
    sample_ratings: list[tuple[int, str]],
    tag_id_map: dict[str, int],
    log_path: Path,
) -> None:
    """Prints a compact preview and writes a full dry-run report without modifying PostgreSQL."""
    id_to_tag = {tid: t for t, tid in tag_id_map.items()}
    named_rem = Counter({id_to_tag.get(tid, f"#{tid}"): cnt for tid, cnt in rem_counts.items()})

    if named_rem:
        print("\nTop removed tags:")
        for tag_name, cnt in named_rem.most_common(15):
            print(f"  - {tag_name}: {cnt:,}")
    if add_counts:
        print("\nTop added tags:")
        for tag_name, cnt in add_counts.most_common(15):
            print(f"  + {tag_name}: {cnt:,}")

    with log_path.open("w", encoding="utf-8") as f:
        f.write("=== CURATE-DB DRY RUN REPORT ===\n")
        f.write(f"Posts with tag changes:   {totals['posts_changed']:,}\n")
        f.write(f"Tag links to add:         {totals['added']:,}\n")
        f.write(f"Tag links to remove:      {totals['removed']:,}\n")
        f.write(f"Brand-new unique tags:    {len(new_unique_tags):,}\n")
        f.write(f"Image sources to update:  {totals['sources']:,}\n")
        f.write(f"Null ratings to populate: {totals['ratings']:,}\n\n")

        f.write("=== TOP 200 REMOVED TAGS ===\n")
        for tag_name, cnt in named_rem.most_common(200):
            f.write(f"  - {tag_name}: {cnt:,}\n")

        f.write("\n=== TOP 200 ADDED TAGS ===\n")
        for tag_name, cnt in add_counts.most_common(200):
            f.write(f"  + {tag_name}: {cnt:,}\n")

        if sample_sources:
            f.write("\n=== SAMPLE SOURCE UPDATES (FIRST 100) ===\n")
            for img_id, new_src in sample_sources:
                f.write(f"  post={img_id} -> {new_src}\n")

        if sample_ratings:
            f.write("\n=== SAMPLE RATING UPDATES (FIRST 100) ===\n")
            for img_id, new_rating in sample_ratings:
                f.write(f"  post={img_id} -> {new_rating}\n")

    print(f"\n[DRY RUN] PostgreSQL was not modified. Full report written to {log_path.resolve()}")


def _stream_and_apply_curation(
    conn,
    cur,
    target_tag: str | None,
    merged_map: dict[str, str],
    ctx: TagCurationContext,
    single_tag_cache: dict[str, tuple[str, ...]],
    tag_id_map: dict[str, int],
    *,
    user_id: int = 0,
    dry_run: bool = False,
    log_path: Path | None = None,
    rewrites_only: bool = False,
) -> tuple[set[int], dict[str, int]]:
    """Evaluates images in streaming batches and flushes changes periodically to keep RAM bounded."""
    fast_idx = _build_fast_index(tag_id_map, single_tag_cache, ctx)
    rewrite_filter = fast_idx.rewrite_tids if (rewrites_only and not target_tag) else None

    changeset = CurationChangeset()
    affected_tag_ids: set[int] = set()
    totals = {
        "scanned": 0,
        "fast_skipped": 0,
        "added": 0,
        "removed": 0,
        "posts_changed": 0,
        "sources": 0,
        "ratings": 0,
        "flushes": 0,
    }
    dry_add_counts: Counter[str] = Counter()
    dry_rem_counts: Counter[int] = Counter()
    dry_new_tags: set[str] = set()
    dry_sample_sources: list[tuple[int, str]] = []
    dry_sample_ratings: list[tuple[int, str]] = []

    def _flush() -> None:
        if changeset.is_empty():
            return
        totals["added"] += len(changeset.tags_to_add)
        totals["removed"] += len(changeset.tags_to_remove)
        totals["sources"] += len(changeset.source_updates)
        totals["ratings"] += len(changeset.rating_updates)
        totals["flushes"] += 1

        if dry_run:
            for _, t in changeset.tags_to_add:
                dry_add_counts[t] += 1
            for _, tid in changeset.tags_to_remove:
                dry_rem_counts[tid] += 1
            dry_new_tags.update(changeset.new_unique_tags)
            if len(dry_sample_sources) < 100:
                dry_sample_sources.extend(changeset.source_updates[: 100 - len(dry_sample_sources)])
            if len(dry_sample_ratings) < 100:
                dry_sample_ratings.extend(changeset.rating_updates[: 100 - len(dry_sample_ratings)])
            changeset.clear()
            return

        _flush_curation_chunk(conn, cur, changeset, tag_id_map, affected_tag_ids, user_id)

    try:
        with tqdm.tqdm(desc="Scanning Posts", unit="post") as pbar:
            for batch in _fetch_target_images(conn, target_tag, rewrite_tag_ids=rewrite_filter):
                totals["scanned"] += len(batch)
                pbar.update(len(batch))
                for img_id, current_source, current_rating, raw_tids in batch:
                    tid_set = {int(tid) for tid in (raw_tids or ()) if tid is not None}
                    if not fast_idx.post_needs_curation(tid_set, current_source):
                        totals["fast_skipped"] += 1
                        continue

                    current_tags = [
                        fast_idx.id_to_tag[tid] for tid in tid_set if tid in fast_idx.id_to_tag
                    ]
                    curated_tags = list(current_tags)

                    apply_tag_curation(
                        curated_tags,
                        dynamic_mappings=merged_map,
                        context=ctx,
                        single_tag_cache=single_tag_cache,
                    )

                    extracted_ratings = [
                        t.split(":", 1)[1].lower()
                        for t in curated_tags
                        if t.lower() in CANONICAL_RATING_TAGS
                    ]
                    if extracted_ratings:
                        if not current_rating or current_rating.strip() in {"", "?"}:
                            best_rating = max(
                                extracted_ratings, key=lambda r: RATING_PRIORITY.get(r, 0)
                            )
                            changeset.rating_updates.append((img_id, best_rating))
                        curated_tags = [
                            t for t in curated_tags if t.lower() not in CANONICAL_RATING_TAGS
                        ]

                    clean_curr_src = current_source.strip() if current_source else ""
                    candidate_urls = {
                        convert_cdn_url(t.split(":", 1)[1].strip())
                        for t in curated_tags
                        if t.lower().startswith("source:")
                        and len(t) > 7
                        and t.split(":", 1)[1].strip()
                    }
                    if clean_curr_src:
                        candidate_urls.add(convert_cdn_url(clean_curr_src))

                    if candidate_urls:
                        best_url = min(candidate_urls, key=lambda u: (get_source_score(u), u))[:255]
                        if best_url != clean_curr_src:
                            changeset.source_updates.append((img_id, best_url))

                    ensure_tagme_placeholders(curated_tags)

                    curr_set = set(current_tags)
                    cur_set = {t[:255] for t in curated_tags if t}
                    added = cur_set - curr_set
                    removed = curr_set - cur_set

                    for t in added:
                        changeset.tags_to_add.append((img_id, t))
                        if t not in tag_id_map:
                            changeset.new_unique_tags.add(t)

                    for t in removed:
                        if t in tag_id_map:
                            changeset.tags_to_remove.append((img_id, tag_id_map[t]))

                    if added or removed:
                        totals["posts_changed"] += 1
                        if not dry_run:
                            changeset.tag_history_entries.append(
                                (img_id, " ".join(sorted(cur_set)))
                            )

                if changeset.pending_ops() >= FLUSH_LINK_THRESHOLD:
                    _flush()

        _flush()
        print(
            f"[INFO] Scanned {totals['scanned']:,} post(s) "
            f"(fast-skipped {totals['fast_skipped']:,} already-clean post(s))."
        )
    finally:
        if affected_tag_ids and not dry_run:
            rollback_if_aborted(conn)
            print(
                f"\nRecalculating UI tag counts for {len(affected_tag_ids):,} affected tags "
                "and pruning orphans..."
            )
            recalculate_tag_counts(cur, affected_tag_ids, prune_orphans=True)
            conn.commit()

    if dry_run and totals["flushes"] > 0:
        _write_dry_run_report(
            totals,
            dry_add_counts,
            dry_rem_counts,
            dry_new_tags,
            dry_sample_sources,
            dry_sample_ratings,
            tag_id_map,
            log_path or resolve_log_path(None, "curate_db_dry_run.log"),
        )

    return affected_tag_ids, totals


def curate_existing_tags(args) -> None:
    """Main CLI entry point for curate-db."""
    merged_map = load_tagmap(getattr(args, "use_map_csv", None))
    print(f"[INFO] Loaded {len(merged_map):,} dynamic tag mappings.")

    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    dry_run = bool(getattr(args, "dry_run", False))
    effective_user = getattr(args, "user", None) or str(db_config.get("user") or "")
    log_path = resolve_log_path(getattr(args, "log", None), "curate_db_dry_run.log")

    mappings = load_mappings()
    ctx = get_curation_context(mappings)
    single_tag_cache: dict[str, tuple[str, ...]] = {}

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        user_id = 0 if dry_run else _resolve_user_id(cur, effective_user)

        print("Fetching global tag map...")
        cur.execute("SELECT tag, id, count FROM tags")
        tag_rows = cur.fetchall()
        tag_id_map = {t: tid for t, tid, _ in tag_rows}
        tag_counts = {t: (cnt or 0) for t, _, cnt in tag_rows}

        ctx.register_db_vocabulary(tag_id_map.keys(), tag_counts=tag_counts)

        print(f"Pre-computing tag expansion cache across {len(tag_id_map):,} unique DB tags...")
        for tag_name in tag_id_map:
            single_tag_cache[tag_name] = ctx.expand_single_tag(tag_name, merged_map)

        affected_tag_ids, totals = _stream_and_apply_curation(
            conn,
            cur,
            getattr(args, "target_tag", None),
            merged_map,
            ctx,
            single_tag_cache,
            tag_id_map,
            user_id=user_id,
            dry_run=dry_run,
            log_path=log_path,
            rewrites_only=bool(getattr(args, "rewrites_only", False)),
        )

    if totals["flushes"] == 0:
        print("\n[✓] All tags are already clean. No changes needed.")
        return

    if dry_run:
        return

    print(
        f"\n[INFO] Applied {totals['added']:,} added links, "
        f"{totals['removed']:,} dropped links across {totals['posts_changed']:,} post(s), "
        f"{totals['sources']:,} updated sources, and "
        f"{totals['ratings']:,} populated ratings across {totals['flushes']:,} flush(es)."
    )

    if affected_tag_ids or totals["sources"] or totals["ratings"]:
        print(
            "Running VACUUM ANALYZE on tags, image_tags, and images to rebuild visibility maps..."
        )
        vac_conn = psycopg2.connect(**db_config)
        try:
            vac_conn.autocommit = True
            with vac_conn.cursor() as vac_cur:
                vac_cur.execute("VACUUM ANALYZE tags, image_tags, images;")
        finally:
            vac_conn.close()

    print("\n[✓] Retroactive curation complete.")
