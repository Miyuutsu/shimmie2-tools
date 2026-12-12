"""Reconciles Shimmie2 data/images and data/thumbs directories against PostgreSQL."""

import os
import re
from pathlib import Path

import psycopg2
import tqdm

from functions.common import resolve_log_path
from functions.db_cache import get_shimmie_db_credentials

HEX_MD5_RE = re.compile(r"^[a-f0-9]{32}$")


def _walk_fanout_dir(
    base_dir: Path,
    live_hashes: set[str],
    label: str,
) -> tuple[set[str], list[tuple[Path, int]], list[tuple[Path, str]]]:
    """Walks a Shimmie2 fanout directory, returning (seen_live_hashes, orphans, zero_byte_live)."""
    seen_live: set[str] = set()
    orphans: list[tuple[Path, int]] = []
    zero_byte_live: list[tuple[Path, str]] = []

    with tqdm.tqdm(desc=f"Scanning {label}", unit="file") as pbar:
        for root, _, filenames in os.walk(base_dir):
            root_path = Path(root)
            for fname in filenames:
                pbar.update(1)
                low = fname.lower()
                if not HEX_MD5_RE.fullmatch(low):
                    continue
                fpath = root_path / fname
                try:
                    fsize = fpath.stat().st_size
                except OSError:
                    continue

                if low in live_hashes:
                    seen_live.add(low)
                    if fsize <= 0:
                        zero_byte_live.append((fpath, low))
                else:
                    orphans.append((fpath, fsize))

    return seen_live, orphans, zero_byte_live


def run_verify_disk(args) -> None:
    """Main CLI entry point for verify-disk."""
    print("=== Shimmie2 Disk <-> PostgreSQL Integrity Verifier ===")
    db_config = get_shimmie_db_credentials(args.spath)
    if not db_config:
        print(f"[ERROR] Could not load DB credentials from {args.spath}")
        return

    shimmie_root = Path(args.spath)
    images_dir = (
        Path(args.images).resolve()
        if getattr(args, "images", None)
        else shimmie_root / "data" / "images"
    )
    thumbs_dir = (
        Path(args.thumbs).resolve()
        if getattr(args, "thumbs", None)
        else shimmie_root / "data" / "thumbs"
    )
    skip_thumbs = bool(getattr(args, "skip_thumbs", False))
    dry_run = bool(getattr(args, "dry_run", False))
    delete_orphans = bool(getattr(args, "delete_orphans", False)) and not dry_run
    log_path = resolve_log_path(getattr(args, "log", None), "verify_disk.log")

    if not images_dir.is_dir():
        print(f"[ERROR] Images directory not found: {images_dir}")
        return

    print("[*] Loading live image hashes from PostgreSQL...")
    with psycopg2.connect(**db_config) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("SELECT id, hash FROM images")
            hash_to_id = {str(h).strip().lower(): int(iid) for iid, h in cur.fetchall() if h}

    live_hashes = set(hash_to_id)
    print(f"[INFO] Loaded {len(live_hashes):,} live post hash(es).")

    seen_imgs, orphan_imgs, zero_imgs = _walk_fanout_dir(images_dir, live_hashes, "data/images")
    missing_imgs = sorted(live_hashes - seen_imgs)

    orphan_thumbs: list[tuple[Path, int]] = []
    zero_thumbs: list[tuple[Path, str]] = []
    missing_thumbs: list[str] = []
    if not skip_thumbs and thumbs_dir.is_dir():
        seen_thumbs, orphan_thumbs, zero_thumbs = _walk_fanout_dir(
            thumbs_dir, live_hashes, "data/thumbs"
        )
        missing_thumbs = sorted(live_hashes - seen_thumbs)

    orphan_img_bytes = sum(sz for _, sz in orphan_imgs)
    orphan_thumb_bytes = sum(sz for _, sz in orphan_thumbs)

    with log_path.open("w", encoding="utf-8") as f:
        f.write("=== SHIMMIE2 VERIFY-DISK REPORT ===\n")
        f.write(f"Live PostgreSQL posts:  {len(live_hashes):,}\n")
        f.write(f"Missing image files:    {len(missing_imgs):,}\n")
        f.write(f"0-byte image files:     {len(zero_imgs):,}\n")
        f.write(
            f"Orphan image files:     {len(orphan_imgs):,} "
            f"({orphan_img_bytes / 1_048_576:,.2f} MB)\n"
        )
        if not skip_thumbs:
            f.write(f"Missing thumb files:    {len(missing_thumbs):,}\n")
            f.write(f"0-byte thumb files:     {len(zero_thumbs):,}\n")
            f.write(
                f"Orphan thumb files:     {len(orphan_thumbs):,} "
                f"({orphan_thumb_bytes / 1_048_576:,.2f} MB)\n"
            )
        f.write("\n")

        for hsh in missing_imgs:
            f.write(f"[MISSING_IMAGE] post={hash_to_id[hsh]} hash={hsh}\n")
        for p, hsh in zero_imgs:
            f.write(f"[ZERO_BYTE_IMAGE] post={hash_to_id[hsh]} path={p}\n")
        for hsh in missing_thumbs:
            f.write(f"[MISSING_THUMB] post={hash_to_id[hsh]} hash={hsh}\n")
        for p, hsh in zero_thumbs:
            f.write(f"[ZERO_BYTE_THUMB] post={hash_to_id[hsh]} path={p}\n")
        for p, sz in orphan_imgs:
            f.write(f"[ORPHAN_IMAGE] bytes={sz} path={p}\n")
        for p, sz in orphan_thumbs:
            f.write(f"[ORPHAN_THUMB] bytes={sz} path={p}\n")

    print("\n=== Disk Verification Summary ===")
    print(f"  Missing image files: {len(missing_imgs):,} | 0-byte images: {len(zero_imgs):,}")
    print(f"  Orphan image files:  {len(orphan_imgs):,} ({orphan_img_bytes / 1_048_576:,.2f} MB)")
    if not skip_thumbs:
        print(
            f"  Missing thumb files: {len(missing_thumbs):,} | 0-byte thumbs: {len(zero_thumbs):,}"
        )
        print(
            f"  Orphan thumb files:  {len(orphan_thumbs):,} ({orphan_thumb_bytes / 1_048_576:,.2f} MB)"
        )
    print(f"[INFO] Detailed report written to {log_path.resolve()}")

    all_orphans = orphan_imgs + orphan_thumbs
    if not delete_orphans or not all_orphans:
        return

    total_mb = (orphan_img_bytes + orphan_thumb_bytes) / 1_048_576
    print(
        f"\n[⚠️ WARNING] Ready to permanently unlink {len(all_orphans):,} orphan file(s) "
        f"({total_mb:,.2f} MB)."
    )
    if input("Type 'YES' to delete orphan files from disk: ") != "YES":
        print("Aborting orphan deletion.")
        return

    deleted = 0
    errors = 0
    for fpath, _ in tqdm.tqdm(all_orphans, desc="Unlinking orphans", unit="file"):
        try:
            fpath.unlink()
            deleted += 1
        except OSError:
            errors += 1
    print(f"[✓] Deleted {deleted:,} orphan file(s) ({errors:,} error(s)).")
