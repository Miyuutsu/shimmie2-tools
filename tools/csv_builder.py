"""Batch CSV generator, thumbnailer, and direct importer for Shimmie2."""

import csv
import os
import sqlite3
import warnings
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import tqdm
from PIL import Image

from functions.common import (
    CACHE_PATH,
    IMAGE_EXTS,
    ROOT_DIR,
    STAGING_STATE_DB_PATH,
    TAGMAP_DB_PATH,
    TIMELINE_DB_PATH,
    VIDEO_EXTS,
    BlacklistConfig,
    abs_no_follow,
    compute_md5,
    expand_tags_for_blacklist,
    load_blacklist,
    read_xattr_media_meta,
    sort_paths_by_disk_order,
)
from functions.db_cache import (
    Mappings,
    ResolutionData,
    get_cache_conn,
    get_existing_shimmie_hashes,
    get_shimmie_db_credentials,
    init_posts_cache,
    load_mappings,
    load_tagmap,
    resolve_post,
    save_post_to_cache,
    save_posts_batch_to_cache,
)
from functions.media import get_image_resolution, get_video_resolution, process_webp
from functions.source_resolver import resolve_best_source
from functions.tags_curation import (
    TagCurationContext,
    apply_tag_curation,
    calculate_rating,
    ensure_tagme_placeholders,
    get_curation_context,
    get_sidecar_tags,
)
from functions.tags_mining import mine_tag_equivalencies
from tools.importer import ImportItem, import_items_to_shimmie

Image.MAX_IMAGE_PIXELS = None
warnings.simplefilter("ignore", Image.DecompressionBombWarning)
warnings.filterwarnings("ignore", "(?s).*Corrupt EXIF data.*", category=UserWarning)

RESOLUTION_TAGS = {
    "lowres",
    "highres",
    "absurdres",
    "incredibly_absurdres",
    "wide_image",
    "tall_image",
}


def _scan_media_no_deref(root: Path, allowed_exts: set[str]) -> list[Path]:
    """Recursively collects matching media paths via os.scandir without dereferencing symlinks."""
    found: list[Path] = []
    stack = [root]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.is_dir(follow_symlinks=False):
                        if entry.name != "thumbnails":
                            stack.append(Path(entry.path))
                        continue
                    if not (entry.is_symlink() or entry.is_file(follow_symlinks=False)):
                        continue
                    if os.path.splitext(entry.name)[1].lower() in allowed_exts:
                        found.append(Path(entry.path))
        except OSError:
            continue
    return found


def collect_files(
    image_path: str | Path | None,
    video_path: str | Path | None,
    batch_size: int,
) -> tuple[list[Path], list[list[Path]]]:
    """Finds all valid media files in disk order, resolves stem duplicates, and chunks them."""
    raw_files: list[Path] = []
    img_dir = Path(image_path).resolve() if image_path else None
    vid_dir = Path(video_path).resolve() if video_path else None

    # Single-pass scan if --path was used or --images and --videos point to the same directory
    if img_dir and vid_dir and img_dir == vid_dir:
        if img_dir.is_dir():
            raw_files.extend(_scan_media_no_deref(img_dir, IMAGE_EXTS | VIDEO_EXTS))
    else:
        if img_dir and img_dir.is_dir():
            raw_files.extend(_scan_media_no_deref(img_dir, IMAGE_EXTS))
        if vid_dir and vid_dir.is_dir():
            raw_files.extend(_scan_media_no_deref(vid_dir, VIDEO_EXTS))

    # Sort by physical target path BEFORE calling stat() so HDD seeks stay sequential
    ordered_candidates = sort_paths_by_disk_order(raw_files)
    valid_files: list[Path] = []
    for f in ordered_candidates:
        try:
            if f.is_file() and f.stat().st_size > 0:
                valid_files.append(f)
        except OSError:
            continue

    grouped_files: dict[Path, list[Path]] = defaultdict(list)
    for f in valid_files:
        grouped_files[f.with_suffix("")].append(f)

    final_files: list[Path] = []
    for stem, group in grouped_files.items():
        if len(group) == 1:
            final_files.append(group[0])
            continue

        exact_sidecars = [f for f in group if f.with_name(f"{f.name}.txt").is_file()]
        with_sidecars = [
            f
            for f in group
            if f.with_suffix(".txt").is_file() or f.with_name(f"{f.name}.txt").is_file()
        ]
        if exact_sidecars and len(exact_sidecars) == len(with_sidecars):
            final_files.extend(exact_sidecars)
        elif len(with_sidecars) == 1:
            final_files.append(with_sidecars[0])
        else:
            print(
                f"[WARNING] Skipping {stem}.* - Ambiguous multiple formats without unique sidecar."
            )

    batch_size = max(1, batch_size)
    batches = [final_files[i : i + batch_size] for i in range(0, len(final_files), batch_size)]
    return final_files, batches


def clean_resolution_tags(tags: list[str], media_path: Path) -> list[str]:
    """Strips stale resolution tags and appends accurate ones based on dimensions and aspect ratio."""
    res_tags = [t for t in tags if t not in RESOLUTION_TAGS]

    if cached_meta := read_xattr_media_meta(media_path):
        width, height, _ = cached_meta
    else:
        width, height = (
            get_video_resolution(media_path)
            if media_path.suffix.lower() in VIDEO_EXTS
            else get_image_resolution(media_path)
        )
    if not width or not height:
        return res_tags

    pixels = width * height
    ratio = width / height

    if width > 10000 or height > 10000:
        res_tags.append("incredibly_absurdres")

    if pixels >= 7680000:
        res_tags.append("absurdres")
    elif pixels >= 3686400:
        res_tags.append("highres")
    elif pixels <= 589824:
        res_tags.append("lowres")

    if ratio >= 4.0:
        res_tags.append("wide_image")
    elif ratio <= 0.25:
        res_tags.append("tall_image")

    return res_tags


def _load_staging_metadata(
    search_roots: list[Path],
    state_db_path: Path = STAGING_STATE_DB_PATH,
) -> tuple[dict[str, list[str]], dict[str, list[str]], set[str]]:
    """Loads artist/source/pretags from staging_state.db if any search root is a prep-paid batch."""
    if not search_roots or not state_db_path.is_file():
        return {}, {}, set()

    resolved_roots = [p.resolve() for p in search_roots]
    by_path: dict[str, list[str]] = {}
    by_md5: dict[str, list[str]] = {}
    matched_dirs: set[str] = set()

    try:
        with sqlite3.connect(state_db_path) as conn:
            has_table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='staged_files'"
            ).fetchone()
            if not has_table:
                return {}, {}, set()

            all_sdirs = [
                str(r[0])
                for r in conn.execute(
                    "SELECT DISTINCT staging_dir FROM staged_files WHERE staging_dir != ''"
                ).fetchall()
                if r[0]
            ]
            for sdir_str in all_sdirs:
                sdir_path = Path(sdir_str).resolve()
                if any(
                    root == sdir_path or root.is_relative_to(sdir_path) for root in resolved_roots
                ):
                    matched_dirs.add(sdir_str)

            for sdir_str in sorted(matched_dirs):
                cur = conn.execute(
                    "SELECT staged_path, md5, artist, source_url, extra_tags "
                    "FROM staged_files WHERE staging_dir = ? AND staged_path != ''",
                    (sdir_str,),
                )
                while batch := cur.fetchmany(5000):
                    for staged_str, md5, artist, source_url, extra_csv in batch:
                        tags = [t.strip() for t in (extra_csv or "").split(",") if t.strip()]
                        lower_seen = {t.lower() for t in tags}
                        if artist and f"artist:{artist.lower()}" not in lower_seen:
                            tags.append(f"artist:{artist}")
                            lower_seen.add(f"artist:{artist.lower()}")
                        if source_url and f"source:{source_url.lower()}" not in lower_seen:
                            tags.append(f"source:{source_url}")
                            lower_seen.add(f"source:{source_url.lower()}")
                        if tags:
                            by_path[os.path.abspath(staged_str)] = tags
                            if md5:
                                by_md5.setdefault(str(md5).strip().lower(), tags)
    except sqlite3.Error as exc:
        print(f"[WARNING] Could not read staging_state.db: {exc}")
        return {}, {}, set()

    return by_path, by_md5, matched_dirs


def _detect_timeline_buckets(
    imported_md5s: list[str],
    timeline_db_path: Path = TIMELINE_DB_PATH,
) -> list[str]:
    """Returns distinct timeline_index.db bucket names matched by the imported MD5s."""
    unique_md5s = sorted({m.strip().lower() for m in imported_md5s if m and m.strip()})
    if not unique_md5s or not timeline_db_path.is_file():
        return []

    buckets: set[str] = set()
    try:
        with sqlite3.connect(timeline_db_path) as conn:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(timeline_items)")}
            if not cols:
                return []
            has_bucket = "bucket" in cols
            for i in range(0, len(unique_md5s), 900):
                chunk = unique_md5s[i : i + 900]
                ph = ",".join("?" * len(chunk))
                if has_bucket:
                    for (b,) in conn.execute(
                        f"SELECT DISTINCT bucket FROM timeline_items WHERE md5 IN ({ph})",
                        chunk,
                    ):
                        if b and str(b).strip():
                            buckets.add(str(b).strip().lower())
                elif conn.execute(
                    f"SELECT 1 FROM timeline_items WHERE md5 IN ({ph}) LIMIT 1",
                    chunk,
                ).fetchone():
                    buckets.add("paid_reward")
                    break
    except sqlite3.Error as exc:
        print(f"[WARNING] Could not read timeline_index.db for --sync-pools: {exc}")
        return []

    return sorted(buckets)


def compile_metadata(
    image: Path,
    post: dict[str, str | list[str]],
    mappings: Mappings,
    args,
    dynamic_mappings: dict[str, str],
    single_tag_cache: dict[str, tuple[str, ...]] | None = None,
    context: TagCurationContext | None = None,
    extra_tags: list[str] | None = None,
) -> tuple[str, str, list[str], str | None]:
    """Curates tags, resolves the highest-priority source URL, and calculates the post rating."""
    tags: list[str] = []
    tags.extend(args.pretags)
    if extra_tags:
        tags.extend(extra_tags)
    tags.extend(post.get("general", ()))  # type: ignore[arg-type]
    tags.extend(f"character:{t}" for t in post.get("character", ()))
    tags.extend(f"series:{t}" for t in post.get("series", ()))
    tags.extend(f"artist:{t}" for t in post.get("artist", ()))
    tags.extend(get_sidecar_tags(image))

    tags = clean_resolution_tags(tags, image)

    ctx = context if context is not None else get_curation_context(mappings)
    apply_tag_curation(tags, dynamic_mappings, context=ctx, single_tag_cache=single_tag_cache)

    rescued_sources = [
        t.split(":", 1)[1].strip() for t in tags if t.startswith("source:") and len(t) > 7
    ]
    best_source = resolve_best_source(post.get("source"), image, extra_sources=rescued_sources)
    if best_source and f"source:{best_source}" not in tags:
        tags.append(f"source:{best_source}")

    rating = calculate_rating(tags, post.get("rating"), mappings.rating, args.smax, args.qmax)
    tags = [t for t in tags if t.lower() not in {"rating:e", "rating:q", "rating:s"}]

    ensure_tagme_placeholders(tags)

    sorted_unique = sorted(set(tags))
    return ", ".join(sorted_unique), rating, sorted_unique, best_source


def _get_base_dir(img: Path, args) -> Path:
    """Returns the matching root input directory for a media file."""
    img_abs = abs_no_follow(img)
    if args.image_path:
        base_img = Path(args.image_path).resolve()
        if img_abs.is_relative_to(base_img) or img.resolve().is_relative_to(base_img):
            return base_img
    return Path(args.video_path).resolve()


def _safe_rel_to(img: Path, base_dir: Path) -> Path:
    """Computes relative path cleanly for both normal files and symlinks inside base_dir."""
    img_abs = abs_no_follow(img)
    if img_abs.is_relative_to(base_dir):
        return img_abs.relative_to(base_dir)
    return img.resolve().relative_to(base_dir)


def _get_thumbnail_path(img: Path, args) -> Path:
    """Determines the output thumbnail path for a given media file."""
    base_dir = _get_base_dir(img, args)
    return base_dir / "thumbnails" / _safe_rel_to(img, base_dir)


def _matches_blacklist(tag_list: list[str], blacklist_cfg: BlacklistConfig | None) -> list[str]:
    """Evaluates a curated tag list against the blacklist, returning up to 5 matched rule strings."""
    if not blacklist_cfg or not blacklist_cfg.rules:
        return []

    clean_tags = expand_tags_for_blacklist(tag_list)
    if blacklist_cfg.preserve_tags and not blacklist_cfg.preserve_tags.isdisjoint(clean_tags):
        return []

    matched_rules: list[str] = []
    for rule in blacklist_cfg.rules:
        has_all_pos = all(p in clean_tags for p in rule["pos"])
        has_any_neg = any(n in clean_tags for n in rule["neg"])
        if has_all_pos and not has_any_neg:
            matched_rules.append(str(rule["raw"]))
            if len(matched_rules) >= 5:
                break
    return matched_rules


def process_image_result(
    image: Path,
    res_data: ResolutionData,
    args,
    mappings: Mappings,
    dynamic_mappings: dict[str, str],
    blacklist_cfg: BlacklistConfig | None,
    cache_updates: list[tuple[ResolutionData, str, list[str], str | None]] | None = None,
    single_tag_cache: dict[str, tuple[str, ...]] | None = None,
    context: TagCurationContext | None = None,
    extra_tags: list[str] | None = None,
) -> tuple[list[str] | None, ImportItem | None, str | None, tuple[str, str] | None]:
    """Processes a single resolved media file into a CSV row, ImportItem, thumbnail key, or skip log entry."""
    if res_data.exists == "error":
        print(f"\n{image} skipped due to error!")
        return None, None, None, ("corrupt or unreadable", image.name)

    base_path = _get_base_dir(image, args)
    rel_path = _safe_rel_to(image, base_path)
    thumb_path = Path(args.prefix) / "thumbnails" / rel_path if args.thumbnail else ""
    local_thumb = _get_thumbnail_path(image, args)

    # Only skip completely if --skip-existing was explicitly passed
    if res_data.exists and args.skip_existing:
        return None, None, str(local_thumb), None

    tag_str, rating, tag_list, best_source = compile_metadata(
        image,
        res_data.post,
        mappings,
        args,
        dynamic_mappings,
        single_tag_cache=single_tag_cache,
        context=context,
        extra_tags=extra_tags,
    )

    if matched_rules := _matches_blacklist(tag_list, blacklist_cfg):
        skip_entry = f"{image.name} | {' | '.join(matched_rules)}"
        return None, None, None, ("blacklist", skip_entry)

    if args.update_cache:
        if cache_updates is not None:
            cache_updates.append((res_data, rating, tag_list, best_source))
        else:
            save_post_to_cache(res_data, rating, tag_list, best_source, CACHE_PATH)

    # If the image already exists in Shimmie2, mark its thumbnail as already existing so we don't generate one
    thumb_skip_key = str(local_thumb) if res_data.exists else None

    row = [
        f"{args.prefix}/{rel_path}",
        tag_str,
        best_source or "",
        rating,
        str(thumb_path) if args.thumbnail else "",
    ]
    import_item = ImportItem(
        file_path=image.resolve(),
        tags=tag_list,
        source=best_source or "",
        rating=rating,
        thumb_path=local_thumb if args.thumbnail else None,
        md5=res_data.md5,
    )
    return row, import_item, thumb_skip_key, None


def _print_summary(args) -> None:
    """Prints the active make-csv configuration."""
    map_target = args.use_map_csv if getattr(args, "use_map_csv", None) else TAGMAP_DB_PATH
    print("=== Tagger Run Summary ===")
    if args.image_path and args.image_path == args.video_path:
        print(f"📁  Media Path:      {args.image_path}")
    else:
        if args.image_path:
            print(f"📁  Images:          {args.image_path}")
        if args.video_path:
            print(f"🎞️  Videos:          {args.video_path}")
    print(f"📥  Input Cache:     {CACHE_PATH}")
    print(f"🗺️  Tagmap Source:   {map_target}")
    print(f"🗄️  Update Cache:    {args.update_cache}")
    print(f"🚀  Direct Import:   {getattr(args, 'direct_import', False)}")
    print(f"📦  Batch Size:      {args.batch}")
    print(f"🧵  Threads:         {args.threads}")
    print(f"📂  Prefix:          {args.prefix}\n")


def write_output(base_path: str | Path, rows: list[list[str]], chunk_size: int) -> None:
    """Writes the CSV file(s), splitting into numbered parts if len(rows) exceeds chunk_size."""
    if not rows:
        return

    out_dir = Path(base_path)
    if len(rows) <= chunk_size:
        csv_path = out_dir / "import.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, quoting=csv.QUOTE_ALL)
            writer.writerows(rows)
        print(f"\n[✓] Shimmie CSV written to {csv_path}")
        return

    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]
    print(f"\n[INFO] Splitting {len(rows):,} rows into {len(chunks):,} chunked CSVs...")

    for idx, chunk in enumerate(chunks, 1):
        csv_path = out_dir / f"import_part_{idx:03d}.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, quoting=csv.QUOTE_ALL)
            writer.writerows(chunk)

    print(f"[✓] Successfully wrote {len(chunks):,} chunked files to {out_dir}")


def write_skips_log(base_path: str | Path, skips: list[tuple[str, str]]) -> None:
    """Writes a log of skipped files grouped by reason."""
    if not skips:
        return

    log_path = Path(base_path) / "skipped_files.txt"
    grouped: dict[str, list[str]] = defaultdict(list)
    for reason, filename in skips:
        grouped[reason].append(filename)

    with log_path.open("w", encoding="utf-8") as f:
        for reason, filenames in grouped.items():
            f.write(f"=== Skipped due to {reason} ===\n")
            for name in sorted(filenames):
                f.write(f"{name}\n")
            f.write("\n")

    print(f"[INFO] Skipped files log written to {log_path}")


def _resolve_batch_metadata(
    batch: list[Path],
    executor: ThreadPoolExecutor,
    existing_hashes: set[str],
    md5_by_file: dict[Path, str],
) -> list[ResolutionData]:
    """Resolves post metadata across worker threads for a single batch."""
    resolver = executor.map(
        lambda img: resolve_post(
            img,
            cache_path=CACHE_PATH,
            existing_hashes=existing_hashes,
            precomputed_md5=md5_by_file.get(img),
        ),
        batch,
    )
    return list(tqdm.tqdm(resolver, total=len(batch), desc="Resolving", position=2, leave=False))


def _generate_thumbnails(tasks: list[tuple[Path, Path]], executor: ThreadPoolExecutor) -> None:
    """Generates WebP thumbnails in parallel across worker threads."""
    if not tasks:
        return
    list(executor.map(process_webp, tasks))


def run(args) -> None:
    """Main execution flow for make-csv."""
    init_posts_cache(CACHE_PATH)
    if getattr(args, "path", None):
        args.image_path = args.image_path or args.path
        args.video_path = args.video_path or args.path

    if args.image_path and not Path(args.image_path).is_dir():
        raise FileNotFoundError(f"Image path not found: {args.image_path}")
    if args.video_path and not Path(args.video_path).is_dir():
        raise FileNotFoundError(f"Video path not found: {args.video_path}")

    _print_summary(args)

    blacklist_cfg: BlacklistConfig | None = None
    if getattr(args, "blacklist", None):
        blacklist_path = Path(args.blacklist)
        if not blacklist_path.is_file() and args.blacklist == "blacklist.txt":
            blacklist_path = ROOT_DIR / "blacklist.txt"
        if blacklist_path.is_file() or args.blacklist != "blacklist.txt":
            blacklist_cfg = load_blacklist(blacklist_path)
            print(
                f"[INFO] Loaded {len(blacklist_cfg.rules):,} blacklist rules and {len(blacklist_cfg.preserve_tags):,} whitelist tags."
            )

    mappings = load_mappings()
    files, batches = collect_files(args.image_path, args.video_path, args.batch)

    if args.create_map_csv:
        db_conn = get_shimmie_db_credentials(args.spath)
        with get_cache_conn(CACHE_PATH) as sqlite_conn:
            mine_tag_equivalencies(
                image_list=files,
                conns=(db_conn, sqlite_conn),
                output_path=args.create_map_csv,
                mappings=mappings,
                threads=args.threads,
            )
        print("Mining complete. Exiting before standard import processing.")
        return

    md5_by_file: dict[Path, str] = {}
    existing_hashes: set[str] = set()
    if getattr(args, "spath", None):
        print("[INFO] Extracting MD5 hashes to check against Shimmie PostgreSQL database...")
        with ThreadPoolExecutor(max_workers=args.threads) as pool:
            md5_list = list(
                tqdm.tqdm(
                    pool.map(compute_md5, files),
                    total=len(files),
                    desc="Hashing Files",
                    leave=False,
                )
            )
        md5_by_file = dict(zip(files, md5_list, strict=True))
        db_config = get_shimmie_db_credentials(args.spath)
        existing_hashes = get_existing_shimmie_hashes(md5_by_file.values(), db_config)
        action_label = "skip" if args.skip_existing else "tag-merge (skipping thumb generation)"
        print(f"[INFO] Found {len(existing_hashes):,} existing files in Shimmie to {action_label}.")

    dynamic_mappings = load_tagmap(getattr(args, "use_map_csv", None))
    print(f"[INFO] Loaded {len(dynamic_mappings):,} dynamic tag mappings.")

    staged_by_path: dict[str, list[str]] = {}
    staged_by_md5: dict[str, list[str]] = {}
    matched_staging_dirs: set[str] = set()
    if getattr(args, "staging_meta", True):
        search_roots = [
            Path(p) for p in dict.fromkeys(x for x in (args.image_path, args.video_path) if x)
        ]
        staged_by_path, staged_by_md5, matched_staging_dirs = _load_staging_metadata(search_roots)
        if matched_staging_dirs:
            print(
                f"[INFO] Staging batch detected: loaded metadata for {len(staged_by_path):,} file(s) "
                "from staging_state.db (skipping need for --stamp-sidecars)."
            )

    csv_rows: list[list[str]] = []
    import_items: list[ImportItem] = []
    existing_thumbs: set[str] = set()
    all_skips: list[tuple[str, str]] = []
    untracked_staged = 0

    curation_ctx = get_curation_context(mappings)
    single_tag_cache: dict[str, tuple[str, ...]] = {}
    with ThreadPoolExecutor(max_workers=args.threads) as executor:
        for batch in tqdm.tqdm(batches, desc="Media batches", position=1, leave=False):
            results = _resolve_batch_metadata(batch, executor, existing_hashes, md5_by_file)
            thumb_tasks: list[tuple[Path, Path]] = []
            cache_updates: list[tuple[ResolutionData, str, list[str], str | None]] = []

            for img, res_data in zip(batch, results, strict=True):
                staging_tags = None
                if matched_staging_dirs:
                    staging_tags = staged_by_path.get(str(abs_no_follow(img)))
                    if staging_tags is None and res_data.md5:
                        staging_tags = staged_by_md5.get(res_data.md5.lower())
                    if staging_tags is None:
                        untracked_staged += 1

                row, import_item, thumb_key, skip_info = process_image_result(
                    img,
                    res_data,
                    args,
                    mappings,
                    dynamic_mappings,
                    blacklist_cfg,
                    cache_updates=cache_updates,
                    single_tag_cache=single_tag_cache,
                    context=curation_ctx,
                    extra_tags=staging_tags,
                )
                if skip_info:
                    all_skips.append(skip_info)
                if thumb_key:
                    existing_thumbs.add(thumb_key)
                if row and import_item:
                    csv_rows.append(row)
                    import_items.append(import_item)
                    if args.thumbnail and not getattr(args, "direct_import", False):
                        t_src = _get_thumbnail_path(img, args)
                        if str(t_src) not in existing_thumbs and not t_src.is_file():
                            thumb_tasks.append((img, t_src))

            if cache_updates:
                save_posts_batch_to_cache(cache_updates, CACHE_PATH)
            if thumb_tasks:
                _generate_thumbnails(thumb_tasks, executor)

    if matched_staging_dirs and untracked_staged:
        print(
            f"[⚠️ WARNING] {untracked_staged:,} file(s) in staging batch had no matching row in "
            "staging_state.db (likely stray files added outside prep-paid)."
        )

    out_dir = args.image_path or args.video_path
    if all_skips:
        write_skips_log(out_dir, all_skips)

    if getattr(args, "direct_import", False):
        import_items_to_shimmie(
            import_items,
            spath=args.spath,
            username=getattr(args, "user", None),
            threads=args.threads,
            skip_existing=args.skip_existing,
        )
        if getattr(args, "sync_pools", False):
            if not import_items:
                print("[INFO] --sync-pools skipped (0 items imported).")
            else:
                buckets = _detect_timeline_buckets([item.md5 for item in import_items if item.md5])
                if not buckets:
                    print(
                        "[INFO] --sync-pools skipped (no matching timeline_index.db rows for this batch)."
                    )
                else:
                    from tools import sync_pools

                    sp_defaults = dict(getattr(args, "_sync_pools_defaults", None) or {})
                    want_prune = bool(sp_defaults.get("prune_empty", True))
                    print(
                        f"\n[*] --sync-pools: syncing {len(buckets)} timeline bucket(s): "
                        f"{', '.join(buckets)}"
                    )
                    for b_idx, bucket in enumerate(buckets):
                        is_last = b_idx == len(buckets) - 1
                        pool_ns = dict(sp_defaults)
                        pool_ns.update(
                            spath=args.spath,
                            user=getattr(args, "user", None),
                            tag=bucket,
                            from_db=False,
                            from_sources=False,
                            dry_run=False,
                            prune_empty=want_prune if is_last else False,
                        )
                        sync_pools.run_sync_pools(SimpleNamespace(**pool_ns))
    else:
        csv_rows.sort()
        write_output(out_dir, csv_rows, args.chunk_size)
        if getattr(args, "sync_pools", False):
            print(
                "[INFO] --sync-pools skipped (requires --direct-import so posts exist in PostgreSQL first)."
            )

    print(f"\n[✓] Processed {len(files):,} file(s) across {len(batches):,} batch(es).")
