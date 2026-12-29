"""Purges images matching blacklist.txt rules from Shimmie2 PostgreSQL and disk."""

import re
import sqlite3
from collections import defaultdict
from pathlib import Path

import psycopg2
import tqdm

from functions.common import (
    DB_DIR,
    ROOT_DIR,
    BlacklistConfig,
    expand_tags_for_blacklist,
    load_blacklist,
    resolve_log_path,
)
from functions.db_cache import get_shimmie_db_credentials, recalculate_tag_counts

SAFE_HASH_RE = re.compile(r"^[a-fA-F0-9]{32,64}$")


def _is_safe_hash(hsh: str) -> bool:
    """Verifies a database hash is a valid hex digest before unlinking files on disk."""
    return bool(hsh and SAFE_HASH_RE.fullmatch(hsh))


def _fetch_suspects(
    cur,
    rules: list[dict[str, list[str] | str]],
) -> tuple[list[tuple[int, str, str]], dict[str, list[tuple[set[str], set[str], str]]]]:
    """Indexes database tag frequencies to anchor each rule on its rarest positive tag and fetches suspect images."""
    cur.execute("SELECT tag, id, count FROM tags")
    tag_counts: dict[str, int] = defaultdict(int)
    tag_to_ids: dict[str, list[int]] = defaultdict(list)

    for t_name, t_id, t_count in cur.fetchall():
        if not t_name:
            continue
        safe_count = t_count or 0
        for expanded in expand_tags_for_blacklist((t_name.lower(),)):
            tag_counts[expanded] += safe_count
            tag_to_ids[expanded].append(t_id)

    rules_by_anchor: dict[str, list[tuple[set[str], set[str], str]]] = defaultdict(list)
    anchor_tag_ids: set[int] = set()

    for rule in rules:
        pos_list: list[str] = rule["pos"]  # type: ignore[assignment]
        neg_list: list[str] = rule["neg"]  # type: ignore[assignment]
        raw_rule = str(rule["raw"])

        if any(p not in tag_to_ids for p in pos_list):
            continue

        anchor = min(pos_list, key=lambda p: tag_counts[p])
        rules_by_anchor[anchor].append((set(pos_list), set(neg_list), raw_rule))
        anchor_tag_ids.update(tag_to_ids[anchor])

    if not anchor_tag_ids:
        return [], rules_by_anchor

    cur.execute(
        """
        WITH suspect_images AS (
            SELECT DISTINCT it.image_id
            FROM image_tags it
            WHERE it.tag_id = ANY(%s)
        )
        SELECT i.id, i.hash, string_agg(t.tag, ' ') AS all_tags
        FROM suspect_images s
        JOIN images i ON s.image_id = i.id
        JOIN image_tags it ON i.id = it.image_id
        JOIN tags t ON it.tag_id = t.id
        GROUP BY i.id, i.hash
        """,
        (list(anchor_tag_ids),),
    )
    return cur.fetchall(), rules_by_anchor


def _evaluate_suspects(
    suspects: list[tuple[int, str, str]],
    rules: list[dict[str, list[str] | str]],
    rules_by_anchor: dict[str, list[tuple[set[str], set[str], str]]],
    preserve_tags: set[str],
) -> tuple[list[tuple[int, str, str, list[str]]], list[tuple[str, int]]]:
    """Evaluates suspect images against anchored blacklist rules and global preservation tags."""
    trash_images: list[tuple[int, str, str, list[str]]] = []
    breakdown_counts = {str(r["raw"]): 0 for r in rules}

    for img_id, hsh, tag_string in tqdm.tqdm(suspects, desc="Evaluating Suspects", leave=False):
        raw_tags = (tag_string or "").lower().split()
        clean_tags = expand_tags_for_blacklist(raw_tags)

        if preserve_tags and not preserve_tags.isdisjoint(clean_tags):
            continue

        triggered_rules: list[str] = []
        for tag in clean_tags:
            if tag not in rules_by_anchor:
                continue
            for pos_set, neg_set, raw_rule in rules_by_anchor[tag]:
                if pos_set.issubset(clean_tags) and neg_set.isdisjoint(clean_tags):
                    triggered_rules.append(raw_rule)

        if triggered_rules:
            unique_triggered = list(dict.fromkeys(triggered_rules))
            for r in unique_triggered:
                breakdown_counts[r] += 1
            trash_images.append((img_id, hsh, tag_string, unique_triggered))

    sorted_breakdown = [
        item
        for item in sorted(breakdown_counts.items(), key=lambda x: x[1], reverse=True)
        if item[1] > 0
    ]
    return trash_images, sorted_breakdown


def _write_dry_run_report(
    cur,
    trash_images: list[tuple[int, str, str, list[str]]],
    sorted_breakdown: list[tuple[str, int]],
    blacklist_cfg: BlacklistConfig,
    report_path: Path,
) -> None:
    """Generates the dry-run casualty and collateral tag report without modifying disk or DB."""
    ignore_prefixes = ("booru:", "tagai:")
    associated_tags: dict[str, dict[str, int | dict[str, int]]] = {}

    for _, _, tag_string, triggered_rules in trash_images:
        for t in tag_string.split():
            t_lower = t.lower()
            if t_lower.startswith(ignore_prefixes) or t_lower in blacklist_cfg.ignore_tags:
                continue

            expanded_t = expand_tags_for_blacklist((t_lower,))
            if not expanded_t.isdisjoint(blacklist_cfg.prefilter_tags):
                continue

            if t not in associated_tags:
                associated_tags[t] = {"total": 0, "rules": {}}

            associated_tags[t]["total"] = int(associated_tags[t]["total"]) + 1
            rules_dict: dict[str, int] = associated_tags[t]["rules"]  # type: ignore[assignment]
            for rule in triggered_rules:
                rules_dict[rule] = rules_dict.get(rule, 0) + 1

    top_by_purge = sorted(associated_tags.items(), key=lambda x: int(x[1]["total"]), reverse=True)[
        :100
    ]
    top_tag_names = [t[0] for t in top_by_purge]

    db_totals: dict[str, int] = {}
    if top_tag_names:
        cur.execute("SELECT tag, count FROM tags WHERE tag = ANY(%s)", (top_tag_names,))
        db_totals = dict(cur.fetchall())

    final_top_100: list[dict[str, str | int]] = []
    for tag_name, tag_data in top_by_purge:
        purge_count = int(tag_data["total"])
        total = db_totals.get(tag_name, 0)
        remaining = max(0, total - purge_count)
        rules_dict = tag_data["rules"]  # type: ignore[assignment]
        top_rule, top_rule_count = max(rules_dict.items(), key=lambda item: item[1])

        final_top_100.append(
            {
                "tag_name": tag_name,
                "purge_count": purge_count,
                "remaining": remaining,
                "top_rule": top_rule,
                "top_rule_count": top_rule_count,
            }
        )

    final_top_100.sort(key=lambda x: (int(x["remaining"]), -int(x["purge_count"])))

    with report_path.open("w", encoding="utf-8") as f:
        f.write("=== CASUALTY BREAKDOWN BY RULE ===\n")
        for rule_text, count in sorted_breakdown:
            f.write(f"  - '{rule_text}': {count:,} images\n")

        f.write("\n=== TOP 100 MOST COMMON ASSOCIATED TAGS ===\n")
        f.write(
            "(Sorted by lowest remaining count. Shows tags heavily impacted by the crossfire.)\n"
        )
        for item in final_top_100:
            f.write(
                f"  - {item['tag_name']}: {item['remaining']:,} remaining images "
                f"({item['purge_count']:,} purging) "
                f"(Primary Offender: '{item['top_rule']}' with {item['top_rule_count']:,} hits)\n"
            )

        f.write("\n=== IMAGES FLAGGED FOR DELETION ===\n")
        for img_id, hsh, tag_string, triggered_rules in trash_images:
            f.write(
                f"ID: {img_id} | Hash: {hsh} | Triggered By: [{', '.join(triggered_rules)}] | Tags: {tag_string}\n"
            )

    print(
        f"[ℹ️ DRY RUN] Safe abort. Wrote full breakdown, collateral tags, and {len(trash_images):,} targets to {report_path.resolve()}"
    )


def _prune_local_caches_for_deleted(
    deleted_ids: list[int],
    deleted_hashes: list[str],
    *,
    vacuum_threshold: int = 5000,
) -> None:
    """Removes purged post IDs/hashes from local dhash_index.db and triage_db_state.db."""
    if not deleted_ids and not deleted_hashes:
        return

    norm_hashes = [h.strip().lower() for h in deleted_hashes if h and h.strip()]

    dhash_db = DB_DIR / "dhash_index.db"
    if dhash_db.is_file() and deleted_ids:
        with sqlite3.connect(dhash_db) as sconn:
            tables = {
                r[0] for r in sconn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            rm_dh = 0
            rm_dp = 0
            if "image_dhashes" in tables:
                for i in range(0, len(deleted_ids), 900):
                    chunk = deleted_ids[i : i + 900]
                    ph = ",".join("?" * len(chunk))
                    rm_dh += sconn.execute(
                        f"DELETE FROM image_dhashes WHERE image_id IN ({ph})", chunk
                    ).rowcount
            if "downscale_pairs" in tables:
                for i in range(0, len(deleted_ids), 450):
                    chunk = deleted_ids[i : i + 450]
                    ph = ",".join("?" * len(chunk))
                    rm_dp += sconn.execute(
                        f"DELETE FROM downscale_pairs WHERE small_id IN ({ph}) OR master_id IN ({ph})",
                        (*chunk, *chunk),
                    ).rowcount
            if rm_dh or rm_dp:
                sconn.commit()
                if rm_dh + rm_dp >= vacuum_threshold:
                    sconn.execute("VACUUM")
                print(
                    f"  -> Pruned dhash_index.db: -{rm_dh:,} image_dhashes, -{rm_dp:,} downscale_pairs."
                )

    triage_db = DB_DIR / "triage_db_state.db"
    if triage_db.is_file() and (deleted_ids or norm_hashes):
        with sqlite3.connect(triage_db) as sconn:
            tables = {
                r[0] for r in sconn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            rm_tp = 0
            rm_sc = 0
            if "triaged_posts" in tables and deleted_ids:
                for i in range(0, len(deleted_ids), 900):
                    chunk = deleted_ids[i : i + 900]
                    ph = ",".join("?" * len(chunk))
                    rm_tp += sconn.execute(
                        f"DELETE FROM triaged_posts WHERE image_id IN ({ph})", chunk
                    ).rowcount
            if "triage_scores" in tables and norm_hashes:
                for i in range(0, len(norm_hashes), 900):
                    chunk = norm_hashes[i : i + 900]
                    ph = ",".join("?" * len(chunk))
                    rm_sc += sconn.execute(
                        f"DELETE FROM triage_scores WHERE image_hash IN ({ph})", chunk
                    ).rowcount
            if rm_tp or rm_sc:
                sconn.commit()
                if rm_tp + rm_sc >= vacuum_threshold:
                    sconn.execute("VACUUM")
                print(
                    f"  -> Pruned triage_db_state.db: -{rm_tp:,} triaged_posts, -{rm_sc:,} triage_scores."
                )


def _execute_purge(
    conn,
    cur,
    trash_images: list[tuple[int, str, str, list[str]]],
    shimmie_root: Path,
    *,
    cleanup: bool = True,
) -> None:
    """Commits PostgreSQL deletions and tag count updates first, then unlinks physical files from disk."""
    images_dir = shimmie_root / "data" / "images"
    thumbs_dir = shimmie_root / "data" / "thumbs"
    if not images_dir.is_dir():
        raise FileNotFoundError(f"Shimmie images directory not found: {images_dir}")

    img_ids_to_drop = [img_id for img_id, *_ in trash_images]

    print("\n[Step 1/3] Scrubbing PostgreSQL database...")
    affected_pool_ids: list[int] = []
    cur.execute("SELECT to_regclass('public.pool_images')")
    if (reg_row := cur.fetchone()) and reg_row[0] is not None:
        cur.execute(
            "SELECT DISTINCT pool_id FROM pool_images WHERE image_id = ANY(%s)",
            (img_ids_to_drop,),
        )
        affected_pool_ids = [int(r[0]) for r in cur.fetchall() if r[0] is not None]

    print("  -> Dropping metadata links (image_tags)...")
    cur.execute(
        "DELETE FROM image_tags WHERE image_id = ANY(%s) RETURNING tag_id",
        (img_ids_to_drop,),
    )
    affected_tag_ids = list({row[0] for row in cur.fetchall() if row[0] is not None})

    print("  -> Dropping core image records (images)...")
    cur.execute("DELETE FROM images WHERE id = ANY(%s)", (img_ids_to_drop,))

    if affected_pool_ids:
        print(f"  -> Syncing post counts for {len(affected_pool_ids):,} affected pool(s)...")
        cur.execute(
            """
            UPDATE pools AS p
            SET posts = (
                    SELECT COUNT(*)
                    FROM pool_images pi
                    WHERE pi.pool_id = p.id
                ),
                lastupdated = CURRENT_TIMESTAMP
            WHERE p.id = ANY(%s)
            """,
            (affected_pool_ids,),
        )
        if cleanup:
            cur.execute(
                "DELETE FROM pools WHERE id = ANY(%s) AND posts <= 0 RETURNING id",
                (affected_pool_ids,),
            )
            if pruned_pools := cur.fetchall():
                print(f"  -> Pruned {len(pruned_pools):,} newly empty pool(s).")

    print("\n[Step 2/3] Updating Shimmie tag UI counts and pruning orphans...")
    recalculate_tag_counts(cur, affected_tag_ids, prune_orphans=True)
    conn.commit()

    print("\n[Step 3/3] Deleting physical files from disk...")
    deleted_files = 0
    disk_failures = []
    # Sort by MD5 hash so data/images/xx/yy/ and data/thumbs/xx/yy/ unlinks stay sequential on HDD
    ordered_trash = sorted(trash_images, key=lambda item: (item[1] or "").lower())
    for _, hsh, *_ in tqdm.tqdm(ordered_trash, desc="Files Purged", unit="file"):
        if not _is_safe_hash(hsh):
            print(f"\n[WARNING] Skipping invalid hash format on disk: {hsh!r}")
            continue

        prefix1, prefix2 = hsh[0:2], hsh[2:4]
        img_file = images_dir / prefix1 / prefix2 / hsh
        thumb_file = thumbs_dir / prefix1 / prefix2 / hsh

        try:
            if img_file.is_file():
                img_file.unlink()
                deleted_files += 1
            if thumb_file.is_file():
                thumb_file.unlink()
        except OSError as e:
            disk_failures.append(f"{hsh}: {e}")

    if disk_failures:
        print(f"\n[WARNING] {len(disk_failures)} files could not be deleted (DB records removed):")
        for f in disk_failures[:10]:
            print(f"  - {f}")
        if len(disk_failures) > 10:
            print(f"  ... and {len(disk_failures) - 10} more")

    if cleanup:
        print("\n[Cleanup] Pruning deleted rows from local SQLite caches...")
        _prune_local_caches_for_deleted(img_ids_to_drop, [hsh for _, hsh, *_ in trash_images])

    print(
        f"\n[✓] Purge Complete: Destroyed {len(img_ids_to_drop):,} DB entries and {deleted_files:,} image files."
    )


def _build_tag_purge_config(raw_tag_arg: str, blacklist_path: Path) -> BlacklistConfig:
    """Builds a BlacklistConfig from comma-separated --tag rules, inheriting whitelist/ignore."""
    cfg = BlacklistConfig()
    if blacklist_path.is_file():
        try:
            file_cfg = load_blacklist(blacklist_path)
            cfg.preserve_tags = set(file_cfg.preserve_tags)
            cfg.ignore_tags = set(file_cfg.ignore_tags)
        except ValueError as e:
            print(f"[WARNING] Ignoring invalid blacklist file while using --tag: {e}")

    for raw_rule in raw_tag_arg.split(","):
        clean_rule = raw_rule.strip().lower()
        if not clean_rule:
            continue
        pos_tags: list[str] = []
        neg_tags: list[str] = []
        for token in clean_rule.split():
            if token.startswith("-"):
                if token[1:]:
                    neg_tags.append(token[1:])
            else:
                pos_tags.append(token)
                cfg.prefilter_tags.add(token)
        if not pos_tags:
            raise ValueError(
                f"Invalid --tag rule '{clean_rule}': must include at least one positive tag."
            )
        cfg.rules.append({"pos": pos_tags, "neg": neg_tags, "raw": clean_rule})

    if not cfg.rules:
        raise ValueError("No valid rules supplied to --tag.")
    return cfg


def purge_images(args) -> None:
    """Main CLI entry point for purge."""
    blacklist_path = Path(args.blacklist)
    if not blacklist_path.is_file() and args.blacklist == "blacklist.txt":
        blacklist_path = ROOT_DIR / "blacklist.txt"

    raw_tag_arg = (getattr(args, "tag", "") or "").strip()
    ignore_whitelist = bool(getattr(args, "ignore_whitelist", False))

    try:
        if raw_tag_arg:
            blacklist_cfg = _build_tag_purge_config(raw_tag_arg, blacklist_path)
        else:
            blacklist_cfg = load_blacklist(blacklist_path)
    except (FileNotFoundError, ValueError) as e:
        print(f"[ERROR] {e}")
        return

    if ignore_whitelist:
        blacklist_cfg.preserve_tags.clear()

    wl_note = " (whitelist disabled)" if ignore_whitelist else ""
    print(
        f"[INFO] Loaded {len(blacklist_cfg.rules):,} rules and "
        f"{len(blacklist_cfg.preserve_tags):,} global preservation tags{wl_note}. Hunting..."
    )

    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    shimmie_root = Path(args.spath)

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        suspects, rules_by_anchor = _fetch_suspects(cur, blacklist_cfg.rules)
        if not suspects:
            print("[✓] Database is clean. No images found matching the blacklist.")
            return

        trash_images, sorted_breakdown = _evaluate_suspects(
            suspects, blacklist_cfg.rules, rules_by_anchor, blacklist_cfg.preserve_tags
        )
        if not trash_images:
            print("[✓] Database is clean. No images found matching the blacklist.")
            return

        print(f"\n[⚠️ WARNING] Found {len(trash_images):,} unique images to permanently delete.")
        print("\n=== CASUALTY BREAKDOWN BY RULE ===")
        for rule_text, count in sorted_breakdown[:20]:
            print(f"  - '{rule_text}': {count:,} images")
        if len(sorted_breakdown) > 20:
            print(f"  ... and {len(sorted_breakdown) - 20:,} more rules.")
        print("==================================\n")

        if args.dry_run:
            _write_dry_run_report(
                cur,
                trash_images,
                sorted_breakdown,
                blacklist_cfg,
                resolve_log_path(None, "purge_dry_run.txt"),
            )
            return

        confirm = input("Type 'YES' to delete files and database records: ")
        if confirm != "YES":
            print("Aborting.")
            return

        _execute_purge(
            conn,
            cur,
            trash_images,
            shimmie_root,
            cleanup=not bool(getattr(args, "no_cleanup", False)),
        )
