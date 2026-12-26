"""Filtered post and sidecar exporter from Shimmie2 PostgreSQL and data/images."""

import errno
import os
import random
import shutil
from collections import Counter, defaultdict
from pathlib import Path

import psycopg2
import tqdm

from functions.common import VIDEO_EXTS, sanitize_path_component
from functions.db_cache import get_shimmie_db_credentials, load_char_and_artist_maps
from tools.triage_db import _parse_tag_csv

_VIDEO_EXT_LIST = [ext.lstrip(".") for ext in VIDEO_EXTS]
_NON_PERSON_ARTISTS = {
    "tagme",
    "banned_artist",
    "anonymous_artist",
    "unknown_artist",
    "various_artists",
}
_DEFAULT_STRIP_PREFIXES = ("booru:", "source:", "triage:", "tagai:", "site:", "imported_on:")
_PLACEHOLDER_TAGS = {"tagme", "artist:tagme", "character:tagme", "series:tagme"}
_STRIP_NS_PREFIXES = ("artist:", "character:", "series:", "meta:", "language:")


def _load_artist_filters(args) -> list[str]:
    """Parses --artists and --artists-file, canonicalizing via database/artists.db."""
    raw_slugs: list[str] = []
    if raw_cli := (getattr(args, "artists", "") or "").strip():
        raw_slugs.extend(p.strip() for p in raw_cli.split(",") if p.strip())

    if file_arg := getattr(args, "artists_file", None):
        apath = Path(file_arg)
        if not apath.is_file():
            raise FileNotFoundError(f"Artists file not found: {apath}")
        for line in apath.read_text(encoding="utf-8").splitlines():
            clean = line.split("#", 1)[0].strip()
            if clean:
                raw_slugs.append(clean)

    if not raw_slugs:
        return []

    _, raw_artist_map = load_char_and_artist_maps(require_files=False)
    artist_map = {
        k.strip().lower(): v.strip().lower() for k, v in raw_artist_map.items() if k and v
    }

    tags: set[str] = set()
    for item in raw_slugs:
        slug = item.lower().removeprefix("artist:").strip().replace(" ", "_")
        if not slug:
            continue
        tags.add(f"artist:{slug}")
        if canon := artist_map.get(slug):
            tags.add(f"artist:{canon}")
    return sorted(tags)


def _format_sidecar_tags(
    raw_tags: list[str],
    *,
    raw_mode: bool,
    strip_namespaces: bool,
    replace_underscores: bool,
) -> str:
    """Formats a post's PostgreSQL tags into a clean comma-separated sidecar line."""
    out: list[str] = []
    seen: set[str] = set()
    for tag in sorted(raw_tags):
        low = tag.lower()
        if not raw_mode and (low in _PLACEHOLDER_TAGS or low.startswith(_DEFAULT_STRIP_PREFIXES)):
            continue
        formatted = tag
        if strip_namespaces and low.startswith(_STRIP_NS_PREFIXES):
            formatted = formatted.split(":", 1)[1]
        if replace_underscores:
            formatted = formatted.replace("_", " ")
        if formatted and formatted not in seen:
            seen.add(formatted)
            out.append(formatted)
    return ", ".join(out)


def _link_or_copy(src: Path, dst: Path, mode: str) -> None:
    """Places src at dst using symlink, hardlink, or copy (skipping existing destinations)."""
    if dst.exists() or dst.is_symlink():
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    if mode == "symlink":
        os.symlink(src, dst)
    elif mode == "hardlink":
        os.link(src, dst)
    else:
        shutil.copy2(src, dst)


def run_export_posts(args) -> None:
    """Main CLI entry point for export-posts."""
    print("=== Shimmie2 Filtered Post Exporter ===")
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    images_dir = Path(args.spath) / "data" / "images"
    if not images_dir.is_dir():
        print(f"[ERROR] Images directory not found: {images_dir}")
        return

    out_dir = Path(args.out).resolve()
    req_tags = _parse_tag_csv(getattr(args, "tags", ""))
    any_tags = _parse_tag_csv(getattr(args, "any_tags", ""))
    excl_tags = _parse_tag_csv(getattr(args, "exclude_tags", ""))
    ratings = _parse_tag_csv(getattr(args, "ratings", ""))
    try:
        artist_tags = _load_artist_filters(args)
    except FileNotFoundError as exc:
        print(f"[ERROR] {exc}")
        return

    min_w = max(0, int(getattr(args, "min_width", 0) or 0))
    min_h = max(0, int(getattr(args, "min_height", 0) or 0))
    min_long = max(0, int(getattr(args, "min_long_side", 0) or 0))
    min_pixels = max(0, int(getattr(args, "min_pixels", 0) or 0))
    max_per_artist = max(0, int(getattr(args, "max_per_artist", 0) or 0))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    include_videos = bool(getattr(args, "include_videos", False))
    do_shuffle = bool(getattr(args, "shuffle", False))
    seed = int(getattr(args, "seed", 42))
    link_mode = str(getattr(args, "link_mode", "symlink"))
    layout = str(getattr(args, "layout", "flat"))
    write_sidecars = not bool(getattr(args, "no_sidecars", False))
    raw_tags = bool(getattr(args, "raw_tags", False))
    strip_ns = bool(getattr(args, "strip_namespaces", False))
    replace_us = bool(getattr(args, "replace_underscores", False))
    dry_run = bool(getattr(args, "dry_run", False))

    with psycopg2.connect(**db_config) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            lookup_names = list({*req_tags, *any_tags, *excl_tags, *artist_tags})
            tag_id_map: dict[str, int] = {}
            if lookup_names:
                cur.execute("SELECT tag, id FROM tags WHERE tag = ANY(%s)", (lookup_names,))
                tag_id_map = {str(t).lower(): int(tid) for t, tid in cur.fetchall()}

            missing_req = [t for t in req_tags if t not in tag_id_map]
            if missing_req:
                print(f"[!] Required tag(s) not found in PostgreSQL: {', '.join(missing_req)}")
                return

            any_tids = [tag_id_map[t] for t in any_tags if t in tag_id_map]
            if any_tags and not any_tids:
                print("[!] None of the --any-tags exist in PostgreSQL.")
                return

            artist_tids = [tag_id_map[t] for t in artist_tags if t in tag_id_map]
            if artist_tags and not artist_tids:
                print("[!] None of the requested --artists exist in PostgreSQL.")
                return

            excl_tids = [tag_id_map[t] for t in excl_tags if t in tag_id_map]

            where_parts = ["i.hash IS NOT NULL"]
            params: list[object] = []

            if not include_videos:
                where_parts.append("LOWER(COALESCE(i.ext, '')) != ALL(%s)")
                params.append(_VIDEO_EXT_LIST)
            if ratings:
                where_parts.append("LOWER(COALESCE(NULLIF(BTRIM(i.rating), ''), '?')) = ANY(%s)")
                params.append(ratings)
            if min_w:
                where_parts.append("COALESCE(i.width, 0) >= %s")
                params.append(min_w)
            if min_h:
                where_parts.append("COALESCE(i.height, 0) >= %s")
                params.append(min_h)
            if min_long:
                where_parts.append("GREATEST(COALESCE(i.width, 0), COALESCE(i.height, 0)) >= %s")
                params.append(min_long)
            if min_pixels:
                where_parts.append(
                    "(COALESCE(i.width, 0)::BIGINT * COALESCE(i.height, 0)::BIGINT) >= %s"
                )
                params.append(min_pixels)

            for r_tag in req_tags:
                where_parts.append(
                    "EXISTS (SELECT 1 FROM image_tags it_r WHERE it_r.image_id = i.id AND it_r.tag_id = %s)"
                )
                params.append(tag_id_map[r_tag])
            if any_tids:
                where_parts.append(
                    "EXISTS (SELECT 1 FROM image_tags it_a WHERE it_a.image_id = i.id AND it_a.tag_id = ANY(%s))"
                )
                params.append(any_tids)
            if artist_tids:
                where_parts.append(
                    "EXISTS (SELECT 1 FROM image_tags it_ar WHERE it_ar.image_id = i.id AND it_ar.tag_id = ANY(%s))"
                )
                params.append(artist_tids)
            if excl_tids:
                where_parts.append(
                    "NOT EXISTS (SELECT 1 FROM image_tags it_e WHERE it_e.image_id = i.id AND it_e.tag_id = ANY(%s))"
                )
                params.append(excl_tids)

            print("[*] Querying matching posts from PostgreSQL...")
            cur.execute(
                f"""
                SELECT
                    i.id,
                    i.hash,
                    LOWER(COALESCE(i.ext, '')),
                    COALESCE(i.width, 0),
                    COALESCE(i.height, 0),
                    COALESCE(i.filesize, 0)
                FROM images i
                WHERE {" AND ".join(where_parts)}
                ORDER BY i.id ASC
                """,
                tuple(params),
            )
            matched = [
                (int(r[0]), str(r[1]).strip().lower(), str(r[2]), int(r[3]), int(r[4]), int(r[5]))
                for r in cur.fetchall()
                if r[1] and len(str(r[1]).strip()) >= 4
            ]

            if not matched:
                print("[!] No posts matched the specified filters.")
                return

            print(f"[INFO] Query matched {len(matched):,} post(s).")

            # Fetch primary artist tags when needed for per-artist caps, by-artist layout, or dry-run breakdown
            artist_by_id: dict[int, str] = {}
            need_artists = max_per_artist > 0 or layout == "by-artist" or dry_run
            if need_artists:
                matched_ids = [m[0] for m in matched]
                artists_sets: dict[int, list[str]] = defaultdict(list)
                for i in range(0, len(matched_ids), 10000):
                    chunk = matched_ids[i : i + 10000]
                    cur.execute(
                        """
                        SELECT it.image_id, substring(t.tag FROM 8)
                        FROM image_tags it
                        JOIN tags t ON t.id = it.tag_id
                        WHERE it.image_id = ANY(%s)
                          AND t.tag LIKE 'artist:%%'
                        """,
                        (chunk,),
                    )
                    for iid, slug in cur.fetchall():
                        clean_s = str(slug).strip().lower()
                        if clean_s and clean_s not in _NON_PERSON_ARTISTS:
                            artists_sets[int(iid)].append(clean_s)
                for iid, slugs in artists_sets.items():
                    artist_by_id[iid] = sorted(slugs)[0]

            rng = random.Random(seed)
            if do_shuffle:
                rng.shuffle(matched)
            else:
                matched.sort(key=lambda row: (-(row[3] * row[4]), row[0]))

            if max_per_artist > 0:
                per_artist_counts: Counter[str] = Counter()
                capped: list[tuple[int, str, str, int, int, int]] = []
                for row in matched:
                    a_key = artist_by_id.get(row[0], "unknown_artist")
                    if per_artist_counts[a_key] < max_per_artist:
                        per_artist_counts[a_key] += 1
                        capped.append(row)
                matched = capped

            if limit > 0 and len(matched) > limit:
                matched = matched[:limit]

            total_bytes = sum(r[5] for r in matched)
            if dry_run:
                print(
                    f"\n[DRY RUN] Would export {len(matched):,} post(s) "
                    f"({total_bytes / 1_048_576:,.2f} MB) -> {out_dir} "
                    f"(mode={link_mode}, layout={layout}, sidecars={write_sidecars})"
                )
                if artist_by_id:
                    a_counts = Counter(artist_by_id.get(r[0], "unknown_artist") for r in matched)
                    print(f"          Unique artists: {len(a_counts):,}")
                    for a_name, cnt in a_counts.most_common(15):
                        print(f"            - {a_name}: {cnt:,}")
                return

            tags_by_id: dict[int, list[str]] = defaultdict(list)
            if write_sidecars:
                selected_ids = [r[0] for r in matched]
                for i in tqdm.tqdm(
                    range(0, len(selected_ids), 10000), desc="Fetching sidecar tags", leave=False
                ):
                    chunk = selected_ids[i : i + 10000]
                    cur.execute(
                        """
                        SELECT it.image_id, t.tag
                        FROM image_tags it
                        JOIN tags t ON t.id = it.tag_id
                        WHERE it.image_id = ANY(%s)
                        """,
                        (chunk,),
                    )
                    for iid, tag_name in cur.fetchall():
                        if tag_name:
                            tags_by_id[int(iid)].append(str(tag_name))

    # Sort by hash for sequential HDD reads when copying physical data
    export_rows = sorted(matched, key=lambda r: r[1]) if link_mode == "copy" else matched
    out_dir.mkdir(parents=True, exist_ok=True)
    exported = 0
    missing_disk = 0

    for img_id, hsh, ext, _, _, _ in tqdm.tqdm(export_rows, desc="Exporting posts", unit="post"):
        src_img = images_dir / hsh[0:2] / hsh[2:4] / hsh
        if not src_img.is_file():
            missing_disk += 1
            continue

        safe_ext = ext or "bin"
        if layout == "by-artist":
            artist_dir = sanitize_path_component(
                artist_by_id.get(img_id, "unknown_artist"), fallback="unknown_artist"
            )
            dst_img = out_dir / artist_dir / f"{img_id}_{hsh}.{safe_ext}"
        else:
            dst_img = out_dir / f"{img_id}_{hsh}.{safe_ext}"

        try:
            _link_or_copy(src_img, dst_img, link_mode)
        except OSError as exc:
            if exc.errno == errno.EXDEV and link_mode == "hardlink":
                print(
                    "\n[ERROR] Cannot create hardlinks across filesystems. "
                    "Re-run with --link-mode symlink or --link-mode copy."
                )
                return
            raise

        if write_sidecars:
            sidecar_text = _format_sidecar_tags(
                tags_by_id.get(img_id, []),
                raw_mode=raw_tags,
                strip_namespaces=strip_ns,
                replace_underscores=replace_us,
            )
            dst_img.with_suffix(".txt").write_text(sidecar_text, encoding="utf-8")

        exported += 1

    print(
        f"\n[✓] Exported {exported:,} post(s) to {out_dir} "
        f"(mode={link_mode}, missing on disk: {missing_disk:,})."
    )
