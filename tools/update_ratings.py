"""Updates existing image ratings in Shimmie2 PostgreSQL based on dominant tag weights."""

from collections.abc import Iterable

import psycopg2
import psycopg2.extras
import tqdm

from functions.db_cache import get_shimmie_db_credentials, load_rating_weights
from functions.source_resolver import is_recognized_prefix
from functions.tags_curation import is_real_content_tag, rating_from_score


def _calculate_new_rating(
    tags: Iterable[str | None],
    current_rating: str,
    tag_rating_map: dict[str, int],
    smax: int,
    qmax: int,
) -> str:
    """Calculates a single image's new rating from its real content tags."""
    total_score = 0
    real_tag_count = 0
    has_tagme = False

    for tag in tags:
        if not tag:
            continue

        tag_lower = tag.lower()
        if tag_lower == "tagme":
            has_tagme = True
        if not is_real_content_tag(tag):
            continue

        real_tag_count += 1
        if is_recognized_prefix(tag):
            continue

        weight = tag_rating_map.get(tag_lower)
        if weight is None:
            continue
        if weight == 1 and total_score == 0:
            total_score = 1
        elif weight > 1:
            total_score += weight

    if total_score <= 0:
        return current_rating or "?"
    if total_score <= smax and (has_tagme or real_tag_count < 15):
        return current_rating or "?"
    return rating_from_score(total_score, smax, qmax)


def update_ratings(args) -> None:
    """Evaluates and updates existing ratings in Shimmie2's PostgreSQL `images` table."""
    tag_rating_map = load_rating_weights(require_file=True)
    dry_run = bool(getattr(args, "dry_run", False))

    pg_config = get_shimmie_db_credentials(args.spath)
    if not pg_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"
    print(f"=== Shimmie2 Rating Updater ({mode_lbl}) ===")

    total_scanned = 0
    total_updated = 0
    last_id = 0
    chunk_size = 5000

    with psycopg2.connect(**pg_config) as pg_conn, pg_conn.cursor() as pg_cur:
        pg_cur.execute("SELECT COUNT(*) FROM images")
        total_images = int(pg_cur.fetchone()[0] or 0)

        with tqdm.tqdm(total=total_images, desc="Evaluating Ratings", unit="post") as pbar:
            while True:
                pg_cur.execute(
                    """
                    WITH batch AS (
                        SELECT i.id, i.rating
                        FROM images i
                        WHERE i.id > %s
                        ORDER BY i.id ASC
                        LIMIT %s
                    )
                    SELECT b.id, b.rating, array_agg(t.tag)
                    FROM batch b
                    LEFT JOIN image_tags it ON b.id = it.image_id
                    LEFT JOIN tags t ON it.tag_id = t.id
                    GROUP BY b.id, b.rating
                    ORDER BY b.id ASC
                    """,
                    (last_id, chunk_size),
                )
                rows = pg_cur.fetchall()
                if not rows:
                    break

                last_id = int(rows[-1][0])
                total_scanned += len(rows)
                pbar.update(len(rows))

                chunk_updates: list[tuple[int, str]] = []
                for image_id, current_rating, tags in rows:
                    curr_r = (current_rating or "?").strip()
                    new_rating = _calculate_new_rating(
                        tags or (), curr_r, tag_rating_map, args.smax, args.qmax
                    )
                    if new_rating != curr_r:
                        chunk_updates.append((int(image_id), new_rating))

                if chunk_updates:
                    total_updated += len(chunk_updates)
                    if not dry_run:
                        psycopg2.extras.execute_values(
                            pg_cur,
                            """
                            UPDATE images AS i
                            SET rating = v.new_rating
                            FROM (VALUES %s) AS v(id, new_rating)
                            WHERE i.id = v.id
                            """,
                            chunk_updates,
                            page_size=5000,
                        )
                        pg_conn.commit()

    verb = "Would update" if dry_run else "Updated"
    print(
        f"[✓] {verb} {total_updated:,} of {total_scanned:,} image rating"
        f"{'s' if total_updated != 1 else ''}.\n"
    )
