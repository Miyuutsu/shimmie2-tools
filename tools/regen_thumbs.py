"""Rebuilds unreadable, 0-byte, or missing Shimmie2 thumbnails from data/images."""

import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path

import psycopg2
import tqdm
from PIL import Image

from functions.common import VIDEO_EXTS
from functions.db_cache import get_shimmie_db_credentials, recalculate_tag_counts
from functions.media import (
    convert_to_webp,
    extract_video_thumbnail,
    fallback_to_webp,
    magick_to_webp,
)
from tools.triage_db import TRIAGE_DB_STATE_PATH

Image.MAX_IMAGE_PIXELS = None
_VIDEO_EXT_SET = {ext.lstrip(".") for ext in VIDEO_EXTS}


def _thumb_is_readable(path: Path) -> bool:
    try:
        if not path.is_file() or path.stat().st_size <= 0:
            return False
        with Image.open(path) as im:
            im.load()
        return True
    except Exception:
        return False


def _rebuild_one(task: tuple[int, str, str, Path, Path]) -> tuple[int, str, str]:
    """Worker: regenerates a single WebP thumbnail atomically and verifies readability."""
    img_id, hsh, ext, src_img, dst_thumb = task
    if not src_img.is_file() or src_img.stat().st_size <= 0:
        return img_id, hsh, "missing_source"

    tmp_dst = dst_thumb.with_name(f"{dst_thumb.name}.regen.tmp")
    try:
        if ext in _VIDEO_EXT_SET:
            extract_video_thumbnail(src_img, tmp_dst)
        else:
            last_err: Exception | None = None
            for converter in (convert_to_webp, fallback_to_webp, magick_to_webp):
                try:
                    converter(src_img, tmp_dst)
                    last_err = None
                    break
                except Exception as exc:
                    last_err = exc
            if last_err is not None:
                return img_id, hsh, f"convert_failed ({type(last_err).__name__}: {last_err})"

        if not _thumb_is_readable(tmp_dst):
            return img_id, hsh, "verify_failed"

        tmp_dst.replace(dst_thumb)
        return img_id, hsh, "ok"
    except Exception as exc:
        return img_id, hsh, f"error ({type(exc).__name__}: {exc})"
    finally:
        if tmp_dst.exists():
            with suppress(OSError):
                tmp_dst.unlink()


def run_regen_thumbs(args) -> None:
    """Main CLI entry point for regen-thumbs."""
    print("=== Shimmie2 Thumbnail Regenerator ===")
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    shimmie_root = Path(args.spath)
    images_dir = shimmie_root / "data" / "images"
    thumbs_dir = Path(args.thumbs).resolve() if args.thumbs else shimmie_root / "data" / "thumbs"
    if not images_dir.is_dir():
        print(f"[ERROR] Images directory not found: {images_dir}")
        return

    scan_missing = bool(getattr(args, "scan_missing", False))
    verify_decode = bool(getattr(args, "verify_decode", False))
    target_tag = (getattr(args, "target_tag", "") or "").strip()
    if not scan_missing and not target_tag:
        target_tag = "triage:unreadable_thumb"

    keep_tag = bool(getattr(args, "keep_tag", False))
    dry_run = bool(getattr(args, "dry_run", False))
    limit = max(0, int(getattr(args, "limit", 0) or 0))
    threads = max(1, int(getattr(args, "threads", (os.cpu_count() or 1) // 2)))

    candidates: list[tuple[int, str, str, Path, Path]] = []
    unreadable_tid: int | None = None

    with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM tags WHERE tag = 'triage:unreadable_thumb' LIMIT 1")
        if row := cur.fetchone():
            unreadable_tid = int(row[0])

        if target_tag:
            cur.execute("SELECT id FROM tags WHERE tag = %s LIMIT 1", (target_tag,))
            row = cur.fetchone()
            if not row:
                print(f"[✓] Tag '{target_tag}' not found in PostgreSQL. Nothing to rebuild.")
                return
            t_tid = int(row[0])
            cur.execute(
                """
                SELECT i.id, i.hash, LOWER(COALESCE(i.ext, ''))
                FROM image_tags it
                JOIN images i ON i.id = it.image_id
                WHERE it.tag_id = %s
                ORDER BY i.hash ASC
                """,
                (t_tid,),
            )
            rows = cur.fetchall()
            print(f"[INFO] Found {len(rows):,} post(s) tagged '{target_tag}'.")
            for img_id, raw_h, ext in rows:
                hsh = (raw_h or "").strip().lower()
                if len(hsh) < 4:
                    continue
                p1, p2 = hsh[0:2], hsh[2:4]
                candidates.append(
                    (int(img_id), hsh, ext, images_dir / p1 / p2 / hsh, thumbs_dir / p1 / p2 / hsh)
                )
        else:
            print("[INFO] Scanning live PostgreSQL posts for missing/0-byte thumbnails...")
            cur.execute("SELECT id, hash, LOWER(COALESCE(ext, '')) FROM images ORDER BY hash ASC")
            rows = cur.fetchall()
            for img_id, raw_h, ext in tqdm.tqdm(rows, desc="Checking thumbs", unit="post"):
                hsh = (raw_h or "").strip().lower()
                if len(hsh) < 4:
                    continue
                p1, p2 = hsh[0:2], hsh[2:4]
                t_path = thumbs_dir / p1 / p2 / hsh
                broken = (
                    not _thumb_is_readable(t_path)
                    if verify_decode
                    else (not t_path.is_file() or t_path.stat().st_size <= 0)
                )
                if broken:
                    candidates.append((int(img_id), hsh, ext, images_dir / p1 / p2 / hsh, t_path))

        if limit and len(candidates) > limit:
            candidates = candidates[:limit]

        if not candidates:
            print("[✓] All scanned thumbnails are present and healthy.")
            return

        if dry_run:
            missing_src = sum(
                1 for _, _, _, src, _ in candidates if not src.is_file() or src.stat().st_size <= 0
            )
            print(
                f"[DRY RUN] Would rebuild {len(candidates):,} thumbnail(s) "
                f"({missing_src:,} missing/0-byte source image(s) in data/images)."
            )
            return

        rebuilt_ids: list[int] = []
        missing_sources = 0
        failures: list[tuple[int, str, str]] = []

        with (
            ThreadPoolExecutor(max_workers=threads) as pool,
            tqdm.tqdm(total=len(candidates), desc="Regenerating thumbs", unit="img") as pbar,
        ):
            for img_id, hsh, status in pool.map(_rebuild_one, candidates):
                if status == "ok":
                    rebuilt_ids.append(img_id)
                elif status == "missing_source":
                    missing_sources += 1
                    failures.append((img_id, hsh, status))
                else:
                    failures.append((img_id, hsh, status))
                pbar.update(1)

        if rebuilt_ids and unreadable_tid is not None and not keep_tag:
            cur.execute(
                """
                DELETE FROM image_tags
                WHERE tag_id = %s AND image_id = ANY(%s)
                """,
                (unreadable_tid, rebuilt_ids),
            )
            recalculate_tag_counts(cur, [unreadable_tid], prune_orphans=True)
            conn.commit()

            if TRIAGE_DB_STATE_PATH.is_file():
                with sqlite3.connect(TRIAGE_DB_STATE_PATH) as sconn:
                    for i in range(0, len(rebuilt_ids), 900):
                        chunk = rebuilt_ids[i : i + 900]
                        placeholders = ",".join(["?"] * len(chunk))
                        sconn.execute(
                            f"DELETE FROM triaged_posts WHERE image_id IN ({placeholders})",
                            chunk,
                        )
                    sconn.commit()

    print(
        f"\n[✓] Rebuilt {len(rebuilt_ids):,}/{len(candidates):,} thumbnail(s) "
        f"(missing source images: {missing_sources:,}, other errors: {len(failures) - missing_sources:,})."
    )
    if failures:
        print("Sample failures (first 15):")
        for img_id, hsh, err in failures[:15]:
            print(f"  - post={img_id} hash={hsh}: {err}")
