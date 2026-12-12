"""One-off CLI utility to add an artist alias or tagmap rule and optionally apply it live."""

import sqlite3
from types import SimpleNamespace

from functions.common import ADB_PATH, TAGMAP_DB_PATH
from functions.db_cache import load_mappings, save_tagmap_entries
from functions.tags_curation import _CONTEXT_CACHE, get_curation_context
from tools.curate_db import curate_existing_tags
from tools.mine_artists import _load_existing_artists_db, _quote_ident


def _upsert_artist_alias(old_slug: str, new_slug: str, *, dry_run: bool) -> None:
    """Upserts (old_slug -> new_slug) into database/artists.db and flattens transitive chains."""
    existing, col_names = _load_existing_artists_db(ADB_PATH)
    c0, c1 = _quote_ident(col_names[0]), _quote_ident(col_names[1])

    # Resolve target through any existing mapping so we never create a 2-hop chain
    final_target = new_slug
    seen = {old_slug}
    while (
        final_target in existing
        and existing[final_target] != final_target
        and final_target not in seen
    ):
        seen.add(final_target)
        final_target = existing[final_target]

    if final_target == old_slug:
        print(f"[ERROR] Rule '{old_slug} -> {new_slug}' creates a cycle in {ADB_PATH}.")
        return

    chained_count = sum(1 for k, v in existing.items() if k != old_slug and v == old_slug)
    prev_val = existing.get(old_slug)
    action = "update" if prev_val is not None else "insert"
    print(
        f"[INFO] artists.db ({action}): '{old_slug}' -> '{final_target}'"
        + (f" (was '{prev_val}')" if prev_val and prev_val != final_target else "")
        + (f" + flattening {chained_count:,} chained alias(es)" if chained_count else "")
    )
    if dry_run:
        return

    ADB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(ADB_PATH) as conn:
        conn.execute(f"CREATE TABLE IF NOT EXISTS data ({c0} TEXT, {c1} TEXT)")
        rowids = [
            int(r[0])
            for r in conn.execute(
                f"SELECT rowid FROM data WHERE LOWER(TRIM({c0})) = ?", (old_slug,)
            )
        ]
        if rowids:
            conn.executemany(
                f"UPDATE data SET {c1} = ? WHERE rowid = ?",
                [(final_target, rid) for rid in rowids],
            )
        else:
            conn.execute(
                f"INSERT INTO data ({c0}, {c1}) VALUES (?, ?)",
                (old_slug, final_target),
            )

        if chained_count:
            conn.execute(
                f"UPDATE data SET {c1} = ? WHERE LOWER(TRIM({c1})) = ?",
                (final_target, old_slug),
            )
        conn.commit()
    print(f"[✓] Saved artist alias into {ADB_PATH}.")


def run_add_rule(args) -> None:
    """Main CLI entry point for add-rule."""
    raw_src = args.source_tag.strip()
    raw_dst = args.target_tag.strip()
    dry_run = bool(getattr(args, "dry_run", False))
    force = bool(getattr(args, "force", False))
    apply_live = bool(getattr(args, "apply", False))

    if apply_live and not getattr(args, "spath", None):
        print("[ERROR] --spath is required when --apply is set.")
        return

    is_artist = bool(getattr(args, "artist", False)) or (
        raw_src.lower().startswith("artist:") and raw_dst.lower().startswith("artist:")
    )

    mappings = load_mappings()
    ctx = get_curation_context(mappings)

    if is_artist:
        old_slug = raw_src.lower().removeprefix("artist:").strip().replace(" ", "_")
        new_slug = raw_dst.lower().removeprefix("artist:").strip().replace(" ", "_")
        if not old_slug or not new_slug or old_slug == new_slug:
            print("[ERROR] Artist alias source and target must be non-empty and distinct.")
            return
        if old_slug in ctx.known_general and not force:
            print(
                f"[ERROR] '{old_slug}' is a known general tag. "
                "Re-run with --force if you really want to alias it as an artist."
            )
            return

        _upsert_artist_alias(old_slug, new_slug, dry_run=dry_run)
        target_db_tag = f"artist:{old_slug}"
    else:
        old_tag = raw_src.replace(" ", "_").lower()
        new_tag = "_DROP_" if raw_dst.upper() == "_DROP_" else " ".join(raw_dst.lower().split())
        if not old_tag or not new_tag or old_tag == new_tag:
            print("[ERROR] Tag rule source and target must be non-empty and distinct.")
            return
        if not force and not ctx.is_safe_mapping(old_tag, new_tag):
            print(
                f"[ERROR] Blocked unsafe mapping '{old_tag} -> {new_tag}'. "
                "Pass --force to override."
            )
            return

        print(f"[INFO] tagmap.db: '{old_tag}' -> '{new_tag}'")
        if not dry_run:
            save_tagmap_entries([(old_tag, new_tag, 1.0, 0)], TAGMAP_DB_PATH)
            print(f"[✓] Saved tag rule into {TAGMAP_DB_PATH}.")
        target_db_tag = old_tag

    if not apply_live:
        return

    if dry_run:
        print(
            f"[DRY RUN] Would run targeted curate-db on '{target_db_tag}' "
            "(write rule first without --dry-run, or run curate-db --dry-run after saving)."
        )
        return

    # Clear cached TagCurationContext so curate-db reloads the newly saved artists.db / tagmap.db
    _CONTEXT_CACHE.clear()
    print(f"\n[*] Applying rule live to posts tagged '{target_db_tag}'...")
    curate_args = SimpleNamespace(
        spath=args.spath,
        user=getattr(args, "user", None),
        use_map_csv=None,
        target_tag=target_db_tag,
        dry_run=False,
        log=None,
    )
    curate_existing_tags(curate_args)
    if is_artist:
        print("[INFO] Run `sync-pools` afterward if this artist has a timeline pool.")
