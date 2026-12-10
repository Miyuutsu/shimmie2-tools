"""Retroactively applies tag curation, source upgrades, and rating rules to Shimmie2 PostgreSQL."""

from dataclasses import dataclass, field

import psycopg2
import psycopg2.extras
import tqdm

from functions.db_cache import (
    ensure_tags_in_db,
    get_shimmie_db_credentials,
    load_mappings,
    load_tagmap,
    recalculate_tag_counts,
)
from functions.source_resolver import convert_cdn_url, get_source_score
from functions.tags_curation import (
    TagCurationContext,
    apply_tag_curation,
    ensure_tagme_placeholders,
    get_curation_context,
)

RATING_PRIORITY = {"e": 3, "q": 2, "s": 1}
CANONICAL_RATING_TAGS = {"rating:e", "rating:q", "rating:s"}


FLUSH_LINK_THRESHOLD = 250_000


@dataclass(slots=True)
class CurationChangeset:
    """Holds pending tag, source, and rating updates buffered for the next DB flush."""

    tags_to_add: list[tuple[int, str]] = field(default_factory=list)
    tags_to_remove: list[tuple[int, int]] = field(default_factory=list)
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
        self.source_updates.clear()
        self.rating_updates.clear()
        self.new_unique_tags.clear()


def _fetch_target_images(conn, target_tag: str | None, batch_size: int = 5000):
    """Streams image rows via keyset pagination (safe across chunked commits, zero temp spill)."""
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
    else:
        print("Fetching all images and tags from Postgres (keyset-paginated)...")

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
                    SELECT b.id, b.source, b.rating, array_agg(t.tag)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    LEFT JOIN tags t ON it.tag_id = t.id
                    GROUP BY b.id, b.source, b.rating
                    ORDER BY b.id ASC
                    """,
                    (target_tag_id, last_id, batch_size),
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
                    SELECT b.id, b.source, b.rating, array_agg(t.tag)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    LEFT JOIN tags t ON it.tag_id = t.id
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
) -> None:
    """Commits one buffered CurationChangeset chunk to PostgreSQL without recalculating counts yet."""
    if changeset.is_empty():
        return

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

    conn.commit()
    changeset.clear()


def _stream_and_apply_curation(
    conn,
    cur,
    target_tag: str | None,
    merged_map: dict[str, str],
    ctx: TagCurationContext,
    single_tag_cache: dict[str, tuple[str, ...]],
    tag_id_map: dict[str, int],
) -> tuple[set[int], dict[str, int]]:
    """Evaluates images in streaming batches and flushes changes periodically to keep RAM bounded."""
    changeset = CurationChangeset()
    affected_tag_ids: set[int] = set()
    totals = {"added": 0, "removed": 0, "sources": 0, "ratings": 0, "flushes": 0}

    def _flush() -> None:
        if changeset.is_empty():
            return
        totals["added"] += len(changeset.tags_to_add)
        totals["removed"] += len(changeset.tags_to_remove)
        totals["sources"] += len(changeset.source_updates)
        totals["ratings"] += len(changeset.rating_updates)
        totals["flushes"] += 1
        _flush_curation_chunk(conn, cur, changeset, tag_id_map, affected_tag_ids)

    try:
        for batch in _fetch_target_images(conn, target_tag):
            for img_id, current_source, current_rating, raw_tags in tqdm.tqdm(
                batch, desc="Curating Tags", leave=False
            ):
                current_tags = [t for t in (raw_tags or ()) if t is not None]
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
                    if t.lower().startswith("source:") and len(t) > 7 and t.split(":", 1)[1].strip()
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

                for t in cur_set - curr_set:
                    changeset.tags_to_add.append((img_id, t))
                    if t not in tag_id_map:
                        changeset.new_unique_tags.add(t)

                for t in curr_set - cur_set:
                    if t in tag_id_map:
                        changeset.tags_to_remove.append((img_id, tag_id_map[t]))

            if changeset.pending_ops() >= FLUSH_LINK_THRESHOLD:
                _flush()

        _flush()
    finally:
        if affected_tag_ids:
            print(
                f"\nRecalculating UI tag counts for {len(affected_tag_ids):,} affected tags "
                "and pruning orphans..."
            )
            recalculate_tag_counts(cur, affected_tag_ids, prune_orphans=True)
            conn.commit()

    return affected_tag_ids, totals


def curate_existing_tags(args) -> None:
    """Main CLI entry point for curate-db."""
    merged_map = load_tagmap(getattr(args, "use_map_csv", None))
    print(f"[INFO] Loaded {len(merged_map):,} dynamic tag mappings.")

    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    mappings = load_mappings()
    ctx = get_curation_context(mappings)
    single_tag_cache: dict[str, tuple[str, ...]] = {}

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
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
        )

    if totals["flushes"] == 0:
        print("\n[✓] All tags are already clean. No changes needed.")
        return

    print(
        f"\n[INFO] Applied {totals['added']:,} added links, "
        f"{totals['removed']:,} dropped links, "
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
