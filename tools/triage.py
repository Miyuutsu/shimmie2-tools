"""High-throughput content identification, 3-way routing (keep / comic / fluff), and sidecar generator."""

import logging
import os
import shutil
import sqlite3
import warnings
from collections import Counter, defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import open_clip
import psycopg2
import torch
import tqdm
from PIL import Image, ImageFilter
from torch.nn import functional as F

from functions.ai_tagger import (
    RAW_TAG_FLOOR,
    SmilingWolfTagger,
    aggregate_frame_predictions,
    pil_ensure_rgb_448,
    prep_tagger_pad_uint8,
    resolve_torch_device,
)
from functions.common import (
    CACHE_PATH,
    IMAGE_EXTS,
    STAGING_STATE_DB_PATH,
    VIDEO_EXTS,
    abs_no_follow,
    compute_md5,
    is_xattr_write_enabled,
    read_xattr_dhash,
    read_xattr_media_meta,
    sort_paths_by_disk_order,
    write_xattr_dhash,
    write_xattr_media_meta,
)
from functions.db_cache import (
    get_cache_conn,
    get_shimmie_db_credentials,
    load_rating_weights,
)
from functions.media import extract_video_frames, get_image_resolution, get_video_resolution
from functions.tags_curation import load_tag_groups_metadata

Image.MAX_IMAGE_PIXELS = None
warnings.filterwarnings("ignore", message=".*unauthenticated requests.*")
logging.getLogger("huggingface_hub").setLevel(logging.ERROR)

SIGLIP_REPO = "hf-hub:timm/ViT-B-16-SigLIP-256"
SIGLIP_SIZE = 256
TRIAGE_HEADER_PREFIX = b"# Verdict:"

TRUSTED_BOORU_TAGS = (
    "booru:danbooru",
    "booru:gelbooru",
)
MIN_TRUSTED_GENERAL_TAGS = 5

# EXIF Tag IDs for physical camera detection
EXIF_MAKE = 271
EXIF_MODEL = 272
EXIF_SUB_IFD = 0x8769
EXIF_CAMERA_PARAMS = {33434, 33437, 34855, 37386, 42036}
IGNORED_EXIF_MODELS = {"scanner", "virtual", "canon canoscan", "epson", "hp scanjet"}

CORE_SUBJECT_TAGS = {
    "1girl",
    "2girls",
    "3girls",
    "4girls",
    "5girls",
    "6+girls",
    "multiple_girls",
    "1boy",
    "2boys",
    "3boys",
    "4boys",
    "5boys",
    "6+boys",
    "multiple_boys",
    "1other",
    "2others",
    "multiple_others",
    "furry",
    "anthro",
    "kemonomimi_mode",
    "monster_girl",
    "monster_boy",
    "pokemon_(creature)",
    "digimon_(creature)",
}

VISIBLE_EYE_COLOR_TAGS = {
    "blue_eyes",
    "red_eyes",
    "brown_eyes",
    "green_eyes",
    "purple_eyes",
    "yellow_eyes",
    "pink_eyes",
    "aqua_eyes",
    "orange_eyes",
    "black_eyes",
    "grey_eyes",
    "silver_eyes",
    "white_eyes",
    "multicolored_eyes",
    "heterochromia",
    "gradient_eyes",
    "two-tone_eyes",
}

VISIBLE_FACE_ANCHOR_TAGS = VISIBLE_EYE_COLOR_TAGS | {
    "closed_eyes",
    "one_eye_closed",
    "wink",
    "half-closed_eyes",
    "empty_eyes",
}

FAKE_SCREENSHOT_TAGS = {
    "fake_screenshot",
    "fake_phone_screenshot",
    "phone_screenshot",
}

EVA_REAL_FLUFF_TAGS = {
    "real_life",
    "real_life_insert",
    "photo_(medium)",
    "action_figure",
    "merchandise",
    "acrylic_stand",
    "tin_badge",
}

EVA_UI_FLUFF_TAGS = {
    "screenshot",
    "interface",
    "website",
    "text_focus",
    "calendar",
    "chart",
    "chat_log",
    "gameplay_mechanics",
    "health_bar",
    "text_messaging",
}

EVA_SOFT_FLUFF_TAGS = {
    "dialogue_box",
    "copyright_notice",
    "timestamp",
    "ad",
    "logo",
    "identity_censor",
    "before_and_after",
}

COMIC_BLOCKER_TAGS = {
    "chat_log",
    "gameplay_mechanics",
    "interface",
    "screenshot",
    "website",
    "calendar",
    "chart",
}

COMIC_DANBOORU_TAGS = {
    "comic",
    "4koma",
    "2koma",
    "3koma",
    "5koma",
    "manga",
    "silent_comic",
    "multiple_pages",
}

TEXT_LANG_TAGS = {
    "english_text",
    "japanese_text",
    "chinese_text",
    "korean_text",
}


def _load_thumbnail_only_paths(target_dir: Path) -> set[str]:
    """Loads staged symlink paths marked thumbnail_only in staging_state.db for target_dir."""
    if not STAGING_STATE_DB_PATH.is_file():
        return set()
    target_str = str(target_dir.resolve())
    with sqlite3.connect(STAGING_STATE_DB_PATH) as conn:
        rows = conn.execute(
            """
            SELECT staged_path FROM staged_files
            WHERE staging_dir = ?
              AND staged_path != ''
              AND (',' || extra_tags || ',') LIKE '%,thumbnail_only,%'
            """,
            (target_str,),
        ).fetchall()
    return {os.path.abspath(r[0]) for r in rows if r[0]}


def _compute_dhash_and_size(file_path: Path) -> tuple[Path, int, int, int | None]:
    """Computes (path, width, height, 64-bit dHash) for an image using PIL + NumPy (or xattr cache)."""
    if file_path.suffix.lower() not in IMAGE_EXTS:
        return file_path, 0, 0, None

    if cached := read_xattr_dhash(file_path):
        w, h, dhash = cached
        return file_path, w, h, dhash

    write_xattr = is_xattr_write_enabled()
    camera_info: str | None = None

    try:
        with Image.open(file_path) as im:
            w, h = im.size
            if w <= 0 or h <= 0:
                return file_path, 0, 0, None
            if write_xattr:
                camera_info = _extract_exif_camera(im)
            if im.mode in ("RGBA", "LA") or "transparency" in im.info:
                rgba = im.convert("RGBA")
                canvas = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
                canvas.alpha_composite(rgba)
                gray = canvas.convert("L")
            else:
                with suppress(Exception):
                    im.draft("L", (64, 64))
                gray = im.convert("L")
            small = gray.resize((9, 8), Image.Resampling.BILINEAR)
            arr = np.asarray(small, dtype=np.int16)
    except Exception:
        return file_path, 0, 0, None

    diff = (arr[:, 1:] > arr[:, :-1]).ravel()
    dhash = 0
    for bit in diff:
        dhash = (dhash << 1) | int(bit)

    if write_xattr:
        st: os.stat_result | None = None
        with suppress(OSError):
            st = file_path.stat()
        write_xattr_dhash(file_path, w, h, dhash, st=st)
        write_xattr_media_meta(file_path, w, h, camera_info, st=st)
    return file_path, w, h, dhash


def _load_verify_rgb_array(image_path: Path) -> np.ndarray | None:
    """Loads an image as a lightly smoothed 128x128 interior RGB float32 array for downscale verification."""
    try:
        with Image.open(image_path) as im:
            if im.mode in ("RGBA", "LA") or "transparency" in im.info:
                rgba = im.convert("RGBA")
                canvas = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
                canvas.alpha_composite(rgba)
                rgb = canvas.convert("RGB")
            else:
                rgb = im.convert("RGB")
            resized = rgb.resize((136, 136), Image.Resampling.BILINEAR)
            smoothed = resized.filter(ImageFilter.GaussianBlur(radius=0.8))
            cropped = smoothed.crop((4, 4, 132, 132))
            return np.asarray(cropped, dtype=np.float32)
    except Exception:
        return None


def _find_downscaled_duplicates(
    image_paths: list[Path],
    threads: int,
    max_hamming: int = 1,
    min_area_ratio: float = 1.25,
    max_ratio_diff: float = 0.025,
    max_mae: float = 1.5,
    max_block_diff: float = 2.0,
) -> dict[Path, tuple[tuple[int, int], Path, tuple[int, int], int]]:
    """Finds RGB-verified downscaled copies within each parent directory.

    Returns {small_path: ((sw, sh), large_path, (lw, lh), hamming_dist)}.
    """
    if len(image_paths) < 2:
        return {}

    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = list(
            tqdm.tqdm(
                pool.map(_compute_dhash_and_size, image_paths),
                total=len(image_paths),
                desc="Hashing images (dHash)",
                leave=False,
            )
        )

    by_dir: dict[Path, list[tuple[Path, int, int, int, float]]] = defaultdict(list)
    for path, w, h, dhash in results:
        if dhash is not None and w > 0 and h > 0 and 4 <= dhash.bit_count() <= 60:
            by_dir[path.parent].append((path, w, h, dhash, w / h))

    candidates: dict[Path, tuple[tuple[int, int], Path, tuple[int, int], int]] = {}

    for entries in by_dir.values():
        if len(entries) < 2:
            continue
        entries.sort(key=lambda item: item[4])
        n = len(entries)

        for i in range(n):
            p_i, w_i, h_i, d_i, r_i = entries[i]
            area_i = w_i * h_i
            for j in range(i + 1, n):
                p_j, w_j, h_j, d_j, r_j = entries[j]
                if (r_j - r_i) / r_j > max_ratio_diff:
                    break

                dist = (d_i ^ d_j).bit_count()
                if dist > max_hamming:
                    continue

                area_j = w_j * h_j
                if area_j >= area_i * min_area_ratio:
                    prev = candidates.get(p_i)
                    if prev is None or area_j > (prev[2][0] * prev[2][1]):
                        candidates[p_i] = ((w_i, h_i), p_j, (w_j, h_j), dist)
                elif area_i >= area_j * min_area_ratio:
                    prev = candidates.get(p_j)
                    if prev is None or area_i > (prev[2][0] * prev[2][1]):
                        candidates[p_j] = ((w_j, h_j), p_i, (w_i, h_i), dist)

    if not candidates:
        return {}

    # RGB pixel verification grouped by master (matching dedup-db precision)
    by_master: dict[Path, list[Path]] = defaultdict(list)
    for small_p, (_, master_p, _, _) in candidates.items():
        by_master[master_p].append(small_p)

    master_order = sort_paths_by_disk_order(by_master.keys())
    master_tasks = [(m_p, by_master[m_p]) for m_p in master_order]

    def _verify_group(item: tuple[Path, list[Path]]) -> list[tuple[Path, bool]]:
        master_p, small_paths = item
        m_arr = _load_verify_rgb_array(master_p)
        if m_arr is None:
            return [(sp, False) for sp in small_paths]
        out: list[tuple[Path, bool]] = []
        for sp in small_paths:
            s_arr = _load_verify_rgb_array(sp)
            if s_arr is None:
                out.append((sp, False))
                continue
            abs_diff = np.abs(s_arr - m_arr)
            global_mae = float(abs_diff.mean())
            worst_block = float(abs_diff.reshape(16, 8, 16, 8, 3).mean(axis=(1, 3, 4)).max())
            out.append((sp, global_mae <= max_mae and worst_block <= max_block_diff))
        return out

    verified: dict[Path, tuple[tuple[int, int], Path, tuple[int, int], int]] = {}
    with (
        ThreadPoolExecutor(max_workers=threads) as pool,
        tqdm.tqdm(total=len(candidates), desc="Verifying RGB downscales", leave=False) as pbar,
    ):
        for group_res in pool.map(_verify_group, master_tasks):
            for sp, passed in group_res:
                if passed:
                    verified[sp] = candidates[sp]
            pbar.update(len(group_res))

    return verified


def _scan_dir_media_no_deref(
    base_dir: Path,
    allowed_exts: set[str],
    fluff_dir: Path,
    comic_dir: Path,
) -> list[Path]:
    """Recursively lists media files via os.scandir without dereferencing symlinks."""
    res_fluff = fluff_dir.resolve()
    res_comic = comic_dir.resolve()
    found: list[Path] = []
    stack = [base_dir]

    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for entry in it:
                    if entry.is_dir(follow_symlinks=False):
                        if entry.name == "thumbnails":
                            continue
                        p = Path(entry.path)
                        p_abs = abs_no_follow(p)
                        if p_abs.is_relative_to(res_fluff) or p_abs.is_relative_to(res_comic):
                            continue
                        stack.append(p)
                        continue
                    if not (entry.is_symlink() or entry.is_file(follow_symlinks=False)):
                        continue
                    if os.path.splitext(entry.name)[1].lower() in allowed_exts:
                        found.append(Path(entry.path))
        except OSError:
            continue
    return found


def _run_mine_reso_fluff(base_dir: Path, fluff_dir: Path, comic_dir: Path, threads: int) -> None:
    """Read-only scan that reports downscaled duplicate resolutions and longest-side caps."""
    raw_images = _scan_dir_media_no_deref(base_dir, IMAGE_EXTS, fluff_dir, comic_dir)
    all_images = [f for f in sort_paths_by_disk_order(raw_images) if f.is_file()]

    if not all_images:
        print("[!] No images found to mine.")
        return

    print(f"[*] Mining downscaled duplicates across {len(all_images):,} images in {base_dir}...")
    downscales = _find_downscaled_duplicates(all_images, threads)
    if not downscales:
        print("[✓] No perceptually identical downscaled duplicates found.")
        return

    max_side_counts: Counter[int] = Counter()
    reso_counts: Counter[tuple[int, int]] = Counter()
    for (sw, sh), _, _, _ in downscales.values():
        max_side_counts[max(sw, sh)] += 1
        reso_counts[(sw, sh)] += 1

    print(f"\n[✓] Found {len(downscales):,} verified downscaled duplicate(s).\n")
    print("Top longest-side caps (e.g. 800px resize previews):")
    for side, cnt in max_side_counts.most_common(10):
        print(f"  max_side={side:4d}px : {cnt:,} file(s)")

    print("\nTop exact smaller resolutions:")
    for (sw, sh), cnt in reso_counts.most_common(25):
        print(f"  {sw}x{sh:<5d} : {cnt:,} file(s)")

    print("\nSample verified pairs:")
    for small_p, ((sw, sh), large_p, (lw, lh), dist) in list(downscales.items())[:15]:
        print(
            f"  {_safe_rel_path(small_p, base_dir)} ({sw}x{sh}) "
            f"-> {large_p.name} ({lw}x{lh}) [dhash={dist}]"
        )

    top_csv = ",".join(f"{w}x{h}" for (w, h), _ in reso_counts.most_common(30))
    print(f'\nSuggested exact list (top 30):\n  --reso-fluff "{top_csv}"')
    print(
        "\nTip: If most hits share a longest-side cap (like 800px), run triage with "
        "--dedup-downscales instead of adding every 800xNNN size to --reso-fluff."
    )


# ==========================================
# SigLIP Zero-Shot Semantic Prompts
# ==========================================
SIGLIP_KEEP_PROMPTS = {
    "anime_illustration": "a 2d anime character illustration or digital fanart drawing",
    "kemono_furry_art": "a 2d furry or kemono character illustration or digital drawing",
    "reference_sheet": "a character reference sheet, turnaround views, or character design sheet",
    "3d_character_portrait": "a high quality 3d anime character portrait or posed 3d avatar render",
}

SIGLIP_COMIC_PROMPTS = {
    "comic_strip": "a multi-panel manga page, 4koma comic strip, or monochrome comic with speech bubbles",
}

SIGLIP_FLUFF_PROMPTS = {
    "ui_screenshot": "a screenshot of a web browser, computer desktop, google search bar, or software interface",
    "social_media_or_chat": "a screenshot of a social media profile, twitter feed, follower list, or chat message bubbles",
    "game_roster_or_menu": "a video game menu, character selection grid, level roster screen, or dialogue box screenshot",
    "promo_or_price_sheet": "an advertisement poster, event promotional graphic, schedule banner, or commission price menu",
    "merch_on_desk": "a photograph of printed stickers, acrylic keychains, badges, or merchandise on a desk",
    "doll_or_figurine": "a real life camera photograph of a physical plastic toy or doll in a room",
    "irl_photo": "a real life photograph of food, pets, a room, computer monitor, street, or outdoor scenery",
    "vrchat_hud_or_doodle": "a vrchat camera interface with sliders, a simple line scribble in a 3d room, or an empty 3d world",
    "fps_gameplay": "a first-person shooter video game, gameplay footage, or 3d action game screenshot",
}


@dataclass(slots=True)
class TriageVerdict:
    """Represents the routing decision and diagnostic data for a single media file."""

    file_path: Path
    category: str  # 'KEEP', 'COMIC', or 'FLUFF'
    stage: str
    reason: str
    siglip_scores: dict[str, float] = field(default_factory=dict)
    raw_char_tags: dict[str, float] = field(default_factory=dict)
    raw_gen_tags: dict[str, float] = field(default_factory=dict)
    raw_ratings: dict[str, float] = field(default_factory=dict)
    import_tags: list[str] = field(default_factory=list)
    existing_shimmie_id: int | None = None


ALL_SIGLIP_KEYS = set(SIGLIP_KEEP_PROMPTS) | set(SIGLIP_COMIC_PROMPTS) | set(SIGLIP_FLUFF_PROMPTS)


@dataclass(slots=True)
class CachedTriageData:
    """Cached SigLIP scores, EVA02 raw tags, and import tags parsed from a '# Verdict:' sidecar."""

    siglip_scores: dict[str, float] = field(default_factory=dict)
    raw_char_tags: dict[str, float] = field(default_factory=dict)
    raw_gen_tags: dict[str, float] = field(default_factory=dict)
    raw_ratings: dict[str, float] = field(default_factory=dict)
    import_tags: list[str] = field(default_factory=list)


def _parse_triage_sidecar(
    media_path: Path, *, has_sibling: bool = False
) -> CachedTriageData | None:
    """Parses cached SigLIP and EVA02 scores from an existing '# Verdict:' .txt sidecar."""
    full_txt = media_path.with_name(f"{media_path.name}.txt")
    stem_txt = media_path.with_suffix(".txt")
    if full_txt.is_file() and _is_triage_sidecar(full_txt):
        txt_path = full_txt
    elif not has_sibling and stem_txt.is_file() and _is_triage_sidecar(stem_txt):
        txt_path = stem_txt
    else:
        return None

    data = CachedTriageData()
    try:
        lines = txt_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("# SigLIP:"):
            parsed: dict[str, float] = {}
            for tok in line[len("# SigLIP:") :].split(","):
                if "=" not in tok:
                    continue
                k, v_str = tok.rsplit("=", 1)
                with suppress(ValueError):
                    parsed[k.strip()] = float(v_str.strip())
            if ALL_SIGLIP_KEYS.issubset(parsed):
                data.siglip_scores = parsed
        elif line.startswith("# Full Tags:"):
            for tok in line[len("# Full Tags:") :].split(","):
                if "=" not in tok:
                    continue
                k, v_str = tok.rsplit("=", 1)
                k = k.strip()
                try:
                    val = float(v_str.strip())
                except ValueError:
                    continue
                if k.startswith("rating:"):
                    data.raw_ratings[k[7:]] = val
                elif k.startswith("char:"):
                    data.raw_char_tags[k[5:]] = val
                else:
                    data.raw_gen_tags[k] = val
        elif not line.startswith("#"):
            data.import_tags.extend(t.strip() for t in line.split(",") if t.strip())

    return data


def _safe_rel_path(file_path: Path, base_dir: Path) -> Path:
    """Computes relative path safely even if intermediate directories or files are symlinks."""
    try:
        return file_path.relative_to(base_dir)
    except ValueError:
        return file_path.resolve().relative_to(base_dir.resolve())


def _is_triage_sidecar(txt_path: Path) -> bool:
    """Returns True ONLY if the .txt file was generated by triage (starts with '# Verdict:')."""
    try:
        with txt_path.open("rb") as f:
            return f.read(len(TRIAGE_HEADER_PREFIX)) == TRIAGE_HEADER_PREFIX
    except OSError:
        return False


def _reset_triage_state(
    base_dir: Path,
    fluff_dir: Path,
    comic_dir: Path,
    delete_triage_sidecars: bool = True,
) -> tuple[int, int]:
    """Restores moved media from fluff_dir/comic_dir back to base_dir.

    When delete_triage_sidecars is False, '# Verdict:' sidecars are moved back and preserved
    so --retriage can re-evaluate rules without re-running GPU inference.
    """
    allowed_exts = IMAGE_EXTS | VIDEO_EXTS
    restored_files = 0
    removed_sidecars = 0

    for side_dir in (fluff_dir, comic_dir):
        if not side_dir.is_dir():
            continue

        for f in sorted(side_dir.rglob("*")):
            if not f.is_file() or f.suffix.lower() not in allowed_exts:
                continue
            rel = _safe_rel_path(f, side_dir)
            dst = base_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(f), str(dst))
            restored_files += 1

            for cand_txt in (f.with_suffix(".txt"), f.with_name(f"{f.name}.txt")):
                if cand_txt.is_file():
                    if delete_triage_sidecars and _is_triage_sidecar(cand_txt):
                        cand_txt.unlink()
                        removed_sidecars += 1
                    else:
                        shutil.move(str(cand_txt), str(dst.parent / cand_txt.name))

        for log_name in ("triage.log", "existing_fluff.log"):
            log_file = side_dir / log_name
            if log_file.is_file():
                log_file.unlink()

        for d in sorted((p for p in side_dir.rglob("*") if p.is_dir()), reverse=True):
            with suppress(OSError):
                d.rmdir()
        with suppress(OSError):
            side_dir.rmdir()

    if delete_triage_sidecars:
        for txt_file in base_dir.rglob("*.txt"):
            if txt_file.is_file() and _is_triage_sidecar(txt_file):
                txt_file.unlink()
                removed_sidecars += 1

    return restored_files, removed_sidecars


def _parse_reso_list(raw_spec: str | None) -> set[tuple[int, int]]:
    """Parses comma-separated 'WxH' strings into a set of (width, height) integer tuples."""
    if not raw_spec:
        return set()
    res_set: set[tuple[int, int]] = set()
    for item in raw_spec.split(","):
        clean = item.strip().lower()
        if not clean or "x" not in clean:
            continue
        w_str, h_str = clean.split("x", 1)
        try:
            w, h = int(w_str.strip()), int(h_str.strip())
            if w > 0 and h > 0:
                res_set.add((w, h))
        except ValueError:
            pass
    return res_set


def _parse_thumb_fluff(raw_spec: str | None) -> set[int]:
    """Parses comma-separated longest-side pixel caps (e.g., '800' or '600,800') into a set of ints."""
    if not raw_spec:
        return set()
    caps: set[int] = set()
    for item in raw_spec.split(","):
        clean = item.strip().lower().removesuffix("px")
        if not clean:
            continue
        with suppress(ValueError):
            val = int(clean)
            if val > 0:
                caps.add(val)
    return caps


def _collect_candidate_files(
    target_dir: Path,
    allowed_exts: set[str],
    fluff_dir: Path,
    comic_dir: Path,
    include_triage_sidecars: bool = False,
) -> tuple[list[Path], set[Path]]:
    """Finds valid media files missing a non-triage .txt sidecar and returns (candidates, multi_stems)."""
    if not target_dir or not target_dir.is_dir():
        return [], set()

    raw_media = _scan_dir_media_no_deref(target_dir, allowed_exts, fluff_dir, comic_dir)
    stem_counts = Counter(f.with_suffix("") for f in raw_media)
    multi_stems = {stem for stem, cnt in stem_counts.items() if cnt > 1}
    candidates: list[Path] = []

    for f in raw_media:
        has_sibling = f.with_suffix("") in multi_stems
        full_txt = f.with_name(f"{f.name}.txt")
        stem_txt = f.with_suffix(".txt")

        if full_txt.exists():
            if not (include_triage_sidecars and _is_triage_sidecar(full_txt)):
                continue
        elif (
            not has_sibling
            and stem_txt.exists()
            and not (include_triage_sidecars and _is_triage_sidecar(stem_txt))
        ):
            continue

        candidates.append(f)

    return [f for f in sort_paths_by_disk_order(candidates) if f.is_file()], multi_stems


def _get_cached_tagged_hashes(
    md5_iterable: Iterable[str],
    cache_path: Path = CACHE_PATH,
    min_general_tags: int = MIN_TRUSTED_GENERAL_TAGS,
) -> set[str]:
    """Performs a fast bulk MD5-only lookup against posts_cache.db for rows with real general tags."""
    if not cache_path.is_file():
        return set()

    md5_list = list({m.lower() for m in md5_iterable if m})
    if not md5_list:
        return set()

    tagged_hashes: set[str] = set()
    with get_cache_conn(cache_path) as conn:
        cur = conn.cursor()
        for idx in range(0, len(md5_list), 999):
            chunk = md5_list[idx : idx + 999]
            placeholders = ",".join(["?"] * len(chunk))
            cur.execute(
                f"SELECT md5, general FROM posts WHERE md5 IN ({placeholders})",
                chunk,
            )
            for md5, gen in cur.fetchall():
                if not gen:
                    continue
                real_gens = [
                    t.strip() for t in gen.split(",") if t.strip() and t.strip().lower() != "tagme"
                ]
                if len(real_gens) >= min_general_tags:
                    tagged_hashes.add(md5.lower())
    return tagged_hashes


def _get_shimmie_stage1_info(
    md5_iterable: Iterable[str],
    db_config: dict | None,
    min_general_tags: int = MIN_TRUSTED_GENERAL_TAGS,
) -> tuple[dict[str, int], dict[str, int]]:
    """Returns (existing_ids, trusted_ids) mapping md5 -> Shimmie2 image_id.

    - existing_ids: every MD5 present in public.images.
    - trusted_ids: subset carrying a trusted booru:* tag and >= min_general_tags real general tags.
    """
    md5_list = list({m.lower() for m in md5_iterable if m})
    if not md5_list or not db_config:
        return {}, {}

    existing_ids: dict[str, int] = {}
    trusted_ids: dict[str, int] = {}
    try:
        with psycopg2.connect(**db_config) as conn, conn.cursor() as cur:
            for idx in range(0, len(md5_list), 10000):
                chunk = md5_list[idx : idx + 10000]
                cur.execute("SELECT hash, id FROM images WHERE hash = ANY(%s)", (chunk,))
                for hsh, img_id in cur.fetchall():
                    if hsh:
                        existing_ids[hsh.strip().lower()] = int(img_id)

            if not existing_ids:
                return existing_ids, trusted_ids

            id_to_hash = {img_id: hsh for hsh, img_id in existing_ids.items()}
            matched_ids = list(id_to_hash)
            for idx in range(0, len(matched_ids), 10000):
                chunk = matched_ids[idx : idx + 10000]
                cur.execute(
                    """
                    SELECT
                        it.image_id,
                        BOOL_OR(t.tag = ANY(%s)) AS has_trusted_booru,
                        COUNT(*) FILTER (
                            WHERE t.tag NOT LIKE 'tagai:%%'
                              AND t.tag NOT LIKE 'booru:%%'
                              AND t.tag NOT LIKE 'source:%%'
                              AND t.tag NOT LIKE 'artist:%%'
                              AND t.tag NOT LIKE 'character:%%'
                              AND t.tag NOT LIKE 'series:%%'
                              AND t.tag NOT LIKE 'meta:%%'
                              AND t.tag NOT LIKE 'site:%%'
                              AND t.tag NOT LIKE 'imported_on:%%'
                              AND t.tag NOT LIKE 'triage:%%'
                              AND t.tag != 'tagme'
                        ) AS real_gen_count
                    FROM image_tags it
                    JOIN tags t ON it.tag_id = t.id
                    WHERE it.image_id = ANY(%s)
                    GROUP BY it.image_id
                    """,
                    (list(TRUSTED_BOORU_TAGS), chunk),
                )
                for img_id, has_trusted_booru, real_gen_count in cur.fetchall():
                    if has_trusted_booru and int(real_gen_count or 0) >= min_general_tags:
                        hsh = id_to_hash[int(img_id)]
                        trusted_ids[hsh] = int(img_id)
    except Exception as e:
        print(f"\n[WARNING] Could not query existing hashes from PostgreSQL: {e}")

    return existing_ids, trusted_ids


def _extract_exif_camera(im: Image.Image) -> str | None:
    """Extracts physical camera make/model or exposure parameters from an open PIL Image."""
    try:
        exif = im.getexif()
        if not exif:
            return None
        make = str(exif.get(EXIF_MAKE, "")).strip().strip("\x00")
        model = str(exif.get(EXIF_MODEL, "")).strip().strip("\x00")
        combined_lower = f"{make} {model}".lower()
        if (make or model) and not any(ign in combined_lower for ign in IGNORED_EXIF_MODELS):
            return f"{make} {model}".strip()

        if sub_ifd := exif.get_ifd(EXIF_SUB_IFD):
            matched = [k for k in EXIF_CAMERA_PARAMS if k in sub_ifd]
            if len(matched) >= 2:
                lens = str(sub_ifd.get(42036, "")).strip().strip("\x00")
                return f"lens={lens}" if lens else f"{len(matched)}_exposure_params"
    except Exception:
        pass
    return None


def _evaluate_stage2_file(
    file_path: Path,
    min_size: int,
    max_ratio: float,
    reso_fluff: set[tuple[int, int]],
    thumb_fluff: set[int] | None = None,
    min_long_side: int = 0,
    reso_protect: set[tuple[int, int]] | None = None,
) -> tuple[TriageVerdict | None, float]:
    """Single-open header inspection returning (fluff_verdict_or_None, aspect_ratio)."""
    if cached_meta := read_xattr_media_meta(file_path):
        width, height, camera_info = cached_meta
    else:
        is_video = file_path.suffix.lower() in VIDEO_EXTS
        camera_info = None

        if is_video:
            width, height = get_video_resolution(file_path)
        else:
            width, height = None, None
            try:
                with Image.open(file_path) as im:
                    width, height = im.size
                    camera_info = _extract_exif_camera(im)
            except Exception:
                width, height = get_image_resolution(file_path)

        if width and height:
            write_xattr_media_meta(file_path, width, height, camera_info)

    if not width or not height:
        return (
            TriageVerdict(file_path, "FLUFF", "Stage 2 (Geometry)", "corrupt_or_unreadable"),
            1.0,
        )

    w_over_h = width / height
    shortest = min(width, height)
    longest = max(width, height)
    ratio = longest / shortest
    is_image = file_path.suffix.lower() in IMAGE_EXTS
    is_reso_protected = bool(reso_protect and (width, height) in reso_protect)

    if not is_reso_protected:
        if any(abs(width - rw) <= 2 and abs(height - rh) <= 2 for rw, rh in reso_fluff):
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"matched_reso_fluff ({width}x{height})",
                ),
                w_over_h,
            )

        if thumb_fluff and is_image and longest in thumb_fluff:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"matched_thumb_fluff ({width}x{height}, longest={longest}px)",
                ),
                w_over_h,
            )

        if min_long_side > 0 and is_image and longest < min_long_side:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"small_longest_side ({width}x{height}, longest={longest}px < {min_long_side}px)",
                ),
                w_over_h,
            )

        if shortest < min_size:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Geometry)",
                    f"small_dimensions ({width}x{height}, shortest={shortest}px < {min_size}px)",
                ),
                w_over_h,
            )

        if ratio > max_ratio or w_over_h >= 2.65:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Geometry)",
                    f"banner_or_extreme_aspect_ratio ({width}x{height}, w/h={w_over_h:.2f})",
                ),
                w_over_h,
            )

    if camera_info:
        return (
            TriageVerdict(
                file_path,
                "FLUFF",
                "Stage 2 (EXIF)",
                f"camera_exif_detected ({camera_info})",
            ),
            w_over_h,
        )

    return None, w_over_h


def _decode_and_prep_siglip(
    media_path: Path,
) -> tuple[Path, list[Image.Image], list[np.ndarray]]:
    """Worker function: decodes 1 image (or up to 5 video frames) at 448-max-side and preps 256x256 SigLIP arrays."""
    frames: list[Image.Image] = []
    if media_path.suffix.lower() in VIDEO_EXTS:
        try:
            frames = [pil_ensure_rgb_448(f) for f in extract_video_frames(media_path, max_frames=5)]
        except Exception:
            return media_path, [], []
    else:
        try:
            with Image.open(media_path) as im:
                frames = [pil_ensure_rgb_448(im)]
        except Exception:
            return media_path, [], []

    siglip_arrays = [
        np.asarray(f.resize((SIGLIP_SIZE, SIGLIP_SIZE), Image.Resampling.BILINEAR), dtype=np.uint8)
        for f in frames
    ]
    return media_path, frames, siglip_arrays


class DualTriageEngine:
    """Holds in-VRAM SigLIP-B-16-256 and SmilingWolf tagger models."""

    def __init__(
        self,
        tagger_model_name: str,
        device: torch.device | None = None,
        dtype: torch.dtype | None = None,
    ) -> None:
        if device is None or dtype is None:
            auto_dev, auto_dtype = resolve_torch_device()
            device = device or auto_dev
            dtype = dtype or auto_dtype
        self.device = device
        self.dtype = dtype

        print(
            f"[INFO] Loading SigLIP zero-shot classifier ({SIGLIP_REPO}) on {device} ({dtype})..."
        )
        self.siglip, _ = open_clip.create_model_from_pretrained(SIGLIP_REPO)
        self.siglip = self.siglip.eval().to(device, dtype=self.dtype)
        tokenizer = open_clip.get_tokenizer(SIGLIP_REPO)

        self.prompt_keys: list[str] = []
        prompt_texts: list[str] = []
        for group in (SIGLIP_KEEP_PROMPTS, SIGLIP_COMIC_PROMPTS, SIGLIP_FLUFF_PROMPTS):
            for k, text in group.items():
                self.prompt_keys.append(k)
                prompt_texts.append(text)

        with torch.inference_mode():
            tokens = tokenizer(prompt_texts).to(device)
            text_feat = self.siglip.encode_text(tokens)
            self.text_features = F.normalize(text_feat, dim=-1)

        self.tagger = SmilingWolfTagger(tagger_model_name, device=device, dtype=dtype)

    def infer_siglip(
        self, uint8_frames: list[np.ndarray], batch_size: int
    ) -> list[dict[str, float]]:
        """Runs fast batched SigLIP inference on (256, 256, 3) uint8 arrays."""
        if not uint8_frames:
            return []

        all_siglip_dicts: list[dict[str, float]] = []
        sig_batch_size = max(16, batch_size * 4)

        for i in range(0, len(uint8_frames), sig_batch_size):
            chunk = np.stack(uint8_frames[i : i + sig_batch_size], axis=0)
            with torch.inference_mode():
                s_batch = torch.from_numpy(chunk).to(self.device).permute(0, 3, 1, 2).to(self.dtype)
                s_batch = s_batch.div_(127.5).sub_(1.0)

                img_feat = F.normalize(self.siglip.encode_image(s_batch), dim=-1)
                logits = img_feat @ self.text_features.T
                if getattr(self.siglip, "logit_scale", None) is not None:
                    logits = logits * self.siglip.logit_scale.exp()
                if getattr(self.siglip, "logit_bias", None) is not None:
                    logits = logits + self.siglip.logit_bias

                s_probs = torch.softmax(logits.float(), dim=-1).cpu().numpy()
                for row in s_probs:
                    all_siglip_dicts.append(
                        {k: float(v) for k, v in zip(self.prompt_keys, row, strict=True)}
                    )

        return all_siglip_dicts

    def infer_eva02(self, uint8_frames: list[np.ndarray], batch_size: int) -> list[np.ndarray]:
        """Runs batched SmilingWolf tagger inference on (448, 448, 3) uint8 arrays."""
        return self.tagger.infer_batch(uint8_frames, batch_size)


def _check_stage3a_siglip_fluff(
    src_path: Path,
    siglip_frames: list[dict[str, float]],
) -> tuple[TriageVerdict | None, dict[str, float]]:
    """Short-circuits obvious non-art in Stage 3A only when SigLIP fluff confidence is decisive (>= 0.65)."""
    avg_siglip = {
        k: sum(f[k] for f in siglip_frames) / len(siglip_frames) for k in siglip_frames[0]
    }
    sorted_siglip = dict(sorted(avg_siglip.items(), key=lambda kv: kv[1], reverse=True))

    best_keep_key = max(SIGLIP_KEEP_PROMPTS, key=lambda k: avg_siglip[k])
    best_keep_val = avg_siglip[best_keep_key]
    keep_sum = sum(avg_siglip[k] for k in SIGLIP_KEEP_PROMPTS)

    best_comic_key = max(SIGLIP_COMIC_PROMPTS, key=lambda k: avg_siglip[k])
    best_comic_val = avg_siglip[best_comic_key]

    best_fluff_key = max(SIGLIP_FLUFF_PROMPTS, key=lambda k: avg_siglip[k])
    best_fluff_val = avg_siglip[best_fluff_key]
    fluff_sum = sum(avg_siglip[k] for k in SIGLIP_FLUFF_PROMPTS)

    # Only short-circuit in Stage 3A when fluff probability mass is high (>= 0.65) and beats keep & comic;
    # doll_or_figurine and irl_photo always advance to Stage 3B so EVA02 can separate photos from stylized art.
    if (
        fluff_sum >= 0.65
        and best_fluff_val > best_keep_val
        and best_fluff_val > best_comic_val
        and best_fluff_key not in {"doll_or_figurine", "irl_photo", "merch_on_desk"}
    ):
        return (
            TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3A (SigLIP)",
                f"{best_fluff_key} ({best_fluff_key}={best_fluff_val:.2f}, fluff_sum={fluff_sum:.2f}, keep_sum={keep_sum:.2f})",
                siglip_scores=sorted_siglip,
            ),
            sorted_siglip,
        )

    return None, sorted_siglip


def _build_import_tags_and_raw_maps(
    src_path: Path,
    frame_probs: list[np.ndarray],
    engine: DualTriageEngine,
    dir_as_artist: bool,
    gen_threshold: float,
    char_threshold: float,
    rating_weights: dict[str, int],
    group_info: tuple[dict[str, set[str]], set[str]],
) -> tuple[list[str], dict[str, float], dict[str, float], dict[str, float]]:
    """Aggregates frame predictions into (import_tags, raw_chars, raw_gens, raw_ratings)."""
    preds = aggregate_frame_predictions(
        frame_probs,
        engine.tagger,
        gen_threshold=gen_threshold,
        char_threshold=char_threshold,
        rating_weights=rating_weights,
        group_info=group_info,
        raw_floor=RAW_TAG_FLOOR,
    )
    import_tags: list[str] = []
    if dir_as_artist:
        artist_name = src_path.parent.name.lower().replace(" ", "_")
        import_tags.append(f"artist:{artist_name}")
    import_tags.extend(f"character:{c}" for c in preds.approved_chars)
    import_tags.extend(preds.approved_gens)

    return import_tags, preds.char_scores, preds.gen_scores, preds.rating_scores


def _classify_stage3b_verdict(
    src_path: Path,
    sorted_siglip: dict[str, float],
    raw_chars: dict[str, float],
    raw_gens: dict[str, float],
    raw_ratings: dict[str, float],
    import_tags: list[str],
    gen_threshold: float,
    aspect_ratio: float = 1.0,
    conservative: bool = False,
) -> TriageVerdict:
    """Applies EVA02 + SigLIP rules on Stage 3A survivors to classify KEEP, COMIC, or FLUFF."""
    best_keep_key = max(SIGLIP_KEEP_PROMPTS, key=lambda k: sorted_siglip[k])
    best_keep_val = sorted_siglip[best_keep_key]
    keep_sum = sum(sorted_siglip[k] for k in SIGLIP_KEEP_PROMPTS)

    best_comic_val = max(sorted_siglip[k] for k in SIGLIP_COMIC_PROMPTS)

    best_fluff_key = max(SIGLIP_FLUFF_PROMPTS, key=lambda k: sorted_siglip[k])
    best_fluff_val = sorted_siglip[best_fluff_key]
    fluff_sum = sum(sorted_siglip[k] for k in SIGLIP_FLUFF_PROMPTS)

    # 1. Reference Sheet Protection (when not a commission price menu or UI screenshot)
    is_ref_sheet = (
        raw_gens.get("reference_sheet", 0.0) >= 0.35
        or sorted_siglip.get("reference_sheet", 0.0) >= 0.35
    )
    if is_ref_sheet and sorted_siglip.get("promo_or_price_sheet", 0.0) < 0.30:
        return TriageVerdict(
            src_path,
            "KEEP",
            "Stage 3B (RefSheet)",
            f"reference_sheet (siglip={sorted_siglip.get('reference_sheet', 0.0):.2f}, eva={raw_gens.get('reference_sheet', 0.0):.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # 2. Comic / 4koma / Manga Routing (staging only; conservative DB triage evaluates them via normal fluff rules)
    if not conservative:
        danbooru_comic_conf = max((raw_gens.get(t, 0.0) for t in COMIC_DANBOORU_TAGS), default=0.0)
        comic_blocker_conf = max((raw_gens.get(t, 0.0) for t in COMIC_BLOCKER_TAGS), default=0.0)
        has_dialogue = (
            raw_gens.get("speech_bubble", 0.0) >= 0.28
            or raw_gens.get("thought_bubble", 0.0) >= 0.28
        )
        has_comic_layout = (
            raw_gens.get("multiple_views", 0.0) >= 0.25
            or raw_gens.get("monochrome", 0.0) >= 0.35
            or raw_gens.get("greyscale", 0.0) >= 0.35
        )
        if comic_blocker_conf < 0.22 and (
            danbooru_comic_conf >= 0.30
            or (best_comic_val >= 0.35 and best_comic_val >= best_keep_val * 0.70)
            or (has_dialogue and (danbooru_comic_conf >= 0.15 or has_comic_layout))
        ):
            return TriageVerdict(
                src_path,
                "COMIC",
                "Stage 3B (Comic)",
                f"comic_or_manga (eva_comic={danbooru_comic_conf:.2f}, siglip_comic={best_comic_val:.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    has_face_anchor = any(raw_gens.get(t, 0.0) >= gen_threshold for t in VISIBLE_FACE_ANCHOR_TAGS)
    subject_conf = max((raw_gens.get(t, 0.0) for t in CORE_SUBJECT_TAGS), default=0.0)
    confident_gen_count = sum(1 for v in raw_gens.values() if v >= gen_threshold)
    photo_bg_conf = raw_gens.get("photo_background", 0.0)
    is_fake_ui_art = any(raw_gens.get(t, 0.0) >= 0.15 for t in FAKE_SCREENSHOT_TAGS)

    # 3. EVA02 Hard & Soft Fluff Tags (IRL Photos, Merch, and Non-Parody UI/Screenshots)
    real_fluff_floor = 0.45 if conservative else 0.28
    real_fluff_hits = [
        (t, raw_gens[t]) for t in EVA_REAL_FLUFF_TAGS if raw_gens.get(t, 0.0) >= real_fluff_floor
    ]
    if real_fluff_hits:
        fluff_tag, fluff_conf = max(real_fluff_hits, key=lambda kv: kv[1])
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (EVA02)",
            f"eva_fluff_tag ({fluff_tag}={fluff_conf:.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # Protect drawn fake screenshots / phone UIs / game parodies (and drawn characters in conservative mode)
    allow_ui_fluff = not is_fake_ui_art and (
        not conservative or (subject_conf < 0.60 and not has_face_anchor)
    )
    if allow_ui_fluff:
        ui_fluff_floor = 0.55 if conservative else 0.28
        ui_fluff_hits = [
            (t, raw_gens[t]) for t in EVA_UI_FLUFF_TAGS if raw_gens.get(t, 0.0) >= ui_fluff_floor
        ]
        if ui_fluff_hits:
            fluff_tag, fluff_conf = max(ui_fluff_hits, key=lambda kv: kv[1])
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (EVA02)",
                f"eva_fluff_tag ({fluff_tag}={fluff_conf:.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    if photo_bg_conf >= 0.65 and (subject_conf < 0.45 or (keep_sum < 0.15 and not has_face_anchor)):
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (EVA02)",
            f"eva_photo_fluff (photo_background={photo_bg_conf:.2f}, subj={subject_conf:.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    if not conservative:
        soft_fluff_floor = 0.75 if keep_sum >= 0.85 else 0.55
        soft_fluff_hits = [
            (t, raw_gens[t])
            for t in EVA_SOFT_FLUFF_TAGS
            if raw_gens.get(t, 0.0) >= soft_fluff_floor
        ]
        if soft_fluff_hits:
            fluff_tag, fluff_conf = max(soft_fluff_hits, key=lambda kv: kv[1])
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (EVA02)",
                f"eva_soft_fluff_tag ({fluff_tag}={fluff_conf:.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    fig_conf = raw_gens.get("figure", 0.0)
    is_bar_censored = raw_gens.get("bar_censor", 0.0) >= 0.30
    is_censored_cg = (
        is_bar_censored
        or raw_gens.get("mosaic_censoring", 0.0) >= 0.35
        or raw_gens.get("censored", 0.0) >= 0.50
    )
    has_photo_signal = (
        raw_gens.get("photo_(medium)", 0.0) >= 0.15
        or raw_gens.get("real_life", 0.0) >= 0.15
        or raw_gens.get("cosplay", 0.0) >= 0.30
        or raw_gens.get("realistic", 0.0) >= 0.35
        or raw_gens.get("photorealistic", 0.0) >= 0.25
    )
    fig_floor = 0.50 if conservative else 0.30
    fig_confirmed = (
        (has_photo_signal or sorted_siglip.get("doll_or_figurine", 0.0) >= 0.50)
        if conservative
        else (
            fig_conf >= 0.80
            or has_photo_signal
            or sorted_siglip.get("doll_or_figurine", 0.0) >= 0.35
        )
    )
    if not is_censored_cg and fig_conf >= fig_floor and fig_confirmed:
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (EVA02)",
            f"eva_figure_fluff (figure={fig_conf:.2f}, doll={sorted_siglip.get('doll_or_figurine', 0.0):.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # Rough sketch / WIP filter (staging only; disabled in conservative DB triage)
    if not conservative:
        draft_checks = (
            ("lineart", 0.85),
            ("sketch", 0.70),
            ("monochrome", 0.85),
            ("greyscale", 0.85),
            ("wip", 0.85),
        )
        draft_hits = [
            (t, raw_gens[t]) for t, floor in draft_checks if raw_gens.get(t, 0.0) >= floor
        ]
        if draft_hits:
            d_tag, d_conf = max(draft_hits, key=lambda kv: kv[1])
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (EVA02)",
                f"eva_sketch_fluff ({d_tag}={d_conf:.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    # 4. Schedule Banners, Roster Grids, Diagram Arrows & Silhouette Memes
    max_text_lang = max((raw_gens.get(t, 0.0) for t in TEXT_LANG_TAGS), default=0.0)
    promo_floor = 0.40 if conservative else 0.12
    text_floor = 0.75 if conservative else 0.70
    if (
        not is_fake_ui_art
        and sorted_siglip.get("promo_or_price_sheet", 0.0) >= promo_floor
        and max_text_lang >= text_floor
    ):
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (Schedule/Promo)",
            f"schedule_or_promo_banner (promo={sorted_siglip.get('promo_or_price_sheet', 0.0):.2f}, text={max_text_lang:.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    if not conservative:
        if (raw_gens.get("6+girls", 0.0) >= 0.50 and raw_gens.get("6+boys", 0.0) >= 0.50) or (
            raw_gens.get("4girls", 0.0) >= 0.85
            and raw_gens.get("character_name", 0.0) >= 0.35
            and raw_gens.get("upper_body", 0.0) < 0.30
        ):
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (RosterGrid)",
                f"character_roster_or_icon_grid (4girls={raw_gens.get('4girls', 0.0):.2f}, 6+girls={raw_gens.get('6+girls', 0.0):.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

        if (
            raw_gens.get("arrow_(symbol)", 0.0) >= 0.50
            and raw_gens.get("simple_background", 0.0) >= 0.40
        ):
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (Diagram)",
                f"diagram_or_comparison_arrows (arrow={raw_gens.get('arrow_(symbol)', 0.0):.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

        if (
            raw_gens.get("silhouette", 0.0) >= 0.65
            and raw_gens.get("simple_background", 0.0) >= 0.50
            and raw_gens.get("blank_eyes", 0.0) >= 0.30
        ):
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (Silhouette)",
                f"silhouette_doodle (silhouette={raw_gens.get('silhouette', 0.0):.2f}, blank_eyes={raw_gens.get('blank_eyes', 0.0):.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    # 5. Headless Teaser Crop, PNG Grid Cutout & Wide Header Banner Rules (staging only)
    if not conservative:
        head_out_conf = raw_gens.get("head_out_of_frame", 0.0)
        if not has_face_anchor and head_out_conf >= 0.65:
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (Crop)",
                f"disembodied_crop (head_out_of_frame={head_out_conf:.2f}, no_face_anchor)",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

        body_framing_conf = max(
            raw_gens.get("upper_body", 0.0),
            raw_gens.get("full_body", 0.0),
            raw_gens.get("cowboy_shot", 0.0),
            raw_gens.get("lower_body", 0.0),
        )

        if (
            raw_gens.get("checkered_background", 0.0) >= 0.60
            and raw_gens.get("portrait", 0.0) >= 0.50
            and body_framing_conf < 0.20
        ):
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (Crop)",
                f"png_grid_head_crop (checkered_bg={raw_gens.get('checkered_background', 0.0):.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

        if (
            aspect_ratio >= 1.80
            and raw_gens.get("portrait", 0.0) >= 0.55
            and body_framing_conf < 0.20
            and (
                raw_gens.get("simple_background", 0.0) >= 0.50
                or raw_gens.get("close-up", 0.0) >= 0.20
            )
        ):
            return TriageVerdict(
                src_path,
                "FLUFF",
                "Stage 3B (Crop)",
                f"wide_header_face_crop (w/h={aspect_ratio:.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
                sorted_siglip,
                raw_chars,
                raw_gens,
                raw_ratings,
                import_tags,
            )

    # 6. SigLIP Combined Fluff vs Keep Balance
    has_stylized_art_signal = (
        has_face_anchor
        or raw_gens.get("chromatic_aberration", 0.0) >= 0.20
        or raw_gens.get("anime_coloring", 0.0) >= 0.25
        or raw_gens.get("flat_color", 0.0) >= 0.30
        or keep_sum >= 0.08
    )
    is_strong_cg_override = best_fluff_key == "irl_photo" and (
        is_bar_censored
        or (
            not has_photo_signal
            and photo_bg_conf < 0.50
            and subject_conf >= 0.80
            and confident_gen_count >= (3 if conservative else 8)
            and has_stylized_art_signal
            and best_fluff_val < 0.90
        )
    )
    is_drawn_ui_override = (
        best_fluff_key in {"ui_screenshot", "social_media_or_chat", "game_roster_or_menu"}
        and not has_photo_signal
        and photo_bg_conf < 0.50
        and (
            is_fake_ui_art
            or (
                conservative
                and subject_conf >= 0.75
                and (has_face_anchor or confident_gen_count >= 10)
            )
        )
    )
    ignored_siglip_keys = (
        {"doll_or_figurine", "merch_on_desk", "irl_photo"}
        if conservative
        else {"doll_or_figurine", "merch_on_desk"}
    )
    siglip_fluff_triggered = (
        (fluff_sum >= 0.75 and best_fluff_val >= 0.50 and best_fluff_val > best_keep_val)
        if conservative
        else (fluff_sum >= keep_sum * 0.85 or best_fluff_val > best_keep_val)
    )
    if (
        siglip_fluff_triggered
        and best_fluff_key not in ignored_siglip_keys
        and not is_strong_cg_override
        and not is_drawn_ui_override
    ):
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (SigLIP)",
            f"{best_fluff_key} ({best_fluff_key}={best_fluff_val:.2f}, fluff_sum={fluff_sum:.2f} vs keep_sum={keep_sum:.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # 7. Minimum Booru Subject & Feature Density Gate
    no_humans_conf = raw_gens.get("no_humans", 0.0)
    weak_subject = (
        (confident_gen_count < 3 and subject_conf < 0.25 and keep_sum < 0.30)
        if conservative
        else (
            confident_gen_count < 6
            or subject_conf < 0.45
            or (
                no_humans_conf >= 0.35
                and raw_gens.get("furry", 0.0) < 0.35
                and raw_gens.get("pokemon_(creature)", 0.0) < 0.35
            )
        )
    )
    if weak_subject:
        return TriageVerdict(
            src_path,
            "FLUFF",
            "Stage 3B (Density)",
            f"weak_booru_subject (subj={subject_conf:.2f}, tags={confident_gen_count}, no_humans={no_humans_conf:.2f})",
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    return TriageVerdict(
        src_path,
        "KEEP",
        "Stage 3B (SigLIP+EVA02)",
        f"{best_keep_key} ({best_keep_key}={best_keep_val:.2f}, subj={subject_conf:.2f}, tags={confident_gen_count})",
        sorted_siglip,
        raw_chars,
        raw_gens,
        raw_ratings,
        import_tags,
    )


def _write_unified_sidecar(
    target_media_path: Path,
    verdict: TriageVerdict,
    *,
    use_full_name: bool = False,
) -> None:
    """Writes the unified sidecar with commented diagnostic headers and the clean import tag line."""
    lines: list[str] = [
        f"# Verdict: {verdict.category} | {verdict.stage} | {verdict.reason}",
    ]

    if verdict.siglip_scores:
        sig_str = ", ".join(f"{k}={v:.3f}" for k, v in verdict.siglip_scores.items())
        lines.append(f"# SigLIP: {sig_str}")

    if verdict.raw_ratings or verdict.raw_char_tags or verdict.raw_gen_tags:
        parts: list[str] = []
        parts.extend(f"rating:{k}={v:.3f}" for k, v in verdict.raw_ratings.items())
        parts.extend(f"char:{k}={v:.3f}" for k, v in verdict.raw_char_tags.items())
        parts.extend(f"{k}={v:.3f}" for k, v in verdict.raw_gen_tags.items())
        lines.append(f"# Full Tags: {', '.join(parts)}")

    if verdict.import_tags:
        lines.append(", ".join(verdict.import_tags))

    sidecar_path = (
        target_media_path.with_name(f"{target_media_path.name}.txt")
        if use_full_name
        else target_media_path.with_suffix(".txt")
    )
    sidecar_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _shield_import_tags(tags: list[str]) -> list[str]:
    """Prefixes AI-predicted tags with tagai: while preserving artist/source/booru/tagai tags."""
    out: list[str] = []
    seen: set[str] = set()
    for t in tags:
        low = t.lower()
        if low.startswith(("artist:", "source:", "booru:", "tagai:")):
            norm = t
        elif low.startswith("character:"):
            norm = f"tagai:{t.split(':', 1)[1]}"
        else:
            norm = f"tagai:{t}"
        if norm not in seen:
            out.append(norm)
            seen.add(norm)
    return out


def _annotate_existing_verdict(verdict: TriageVerdict, existing_id: int | None) -> TriageVerdict:
    """Attaches existing Shimmie2 post ID, annotates FLUFF/COMIC reasons, and shields KEEP AI tags."""
    if existing_id is None:
        return verdict
    verdict.existing_shimmie_id = existing_id
    if verdict.category in {"FLUFF", "COMIC"}:
        marker = f"existing_shimmie_id={existing_id}"
        if marker not in verdict.reason:
            verdict.reason = f"{verdict.reason} [{marker}]"
    elif verdict.category == "KEEP" and not verdict.stage.startswith("Stage 1"):
        verdict.import_tags = _shield_import_tags(verdict.import_tags)
    return verdict


def _has_same_stem_media_sibling(media_path: Path) -> bool:
    """Returns True if another media file in the same directory shares media_path's stem."""
    cur_suffix = media_path.suffix
    for ext in IMAGE_EXTS | VIDEO_EXTS:
        for variant in (ext, ext.upper()):
            if variant == cur_suffix:
                continue
            if media_path.with_suffix(variant).is_file():
                return True
    return False


def _route_file_and_sidecar(
    verdict: TriageVerdict,
    base_dir: Path,
    fluff_dir: Path,
    comic_dir: Path,
    *,
    has_sibling: bool = False,
) -> None:
    """Moves COMIC/FLUFF files to their mirrored side-directories and writes the unified .txt sidecar."""
    src_path = verdict.file_path
    if not src_path.exists():
        return

    if verdict.category == "KEEP":
        _write_unified_sidecar(src_path, verdict, use_full_name=has_sibling)
        return

    dest_root = comic_dir if verdict.category == "COMIC" else fluff_dir
    rel_path = _safe_rel_path(src_path, base_dir)
    dst_path = dest_root / rel_path
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    use_full_name = has_sibling or _has_same_stem_media_sibling(dst_path)
    shutil.move(str(src_path), str(dst_path))

    old_full_sidecar = src_path.with_name(f"{src_path.name}.txt")
    if old_full_sidecar.is_file() and _is_triage_sidecar(old_full_sidecar):
        old_full_sidecar.unlink()

    old_sidecar = src_path.with_suffix(".txt")
    if old_sidecar.is_file() and _is_triage_sidecar(old_sidecar) and not has_sibling:
        old_sidecar.unlink()

    _write_unified_sidecar(dst_path, verdict, use_full_name=use_full_name)


def _write_triage_log(
    log_path: Path,
    base_dir: Path,
    fluff_dir: Path,
    comic_dir: Path,
    total_scanned: int,
    kept_stage1: int,
    verdicts: list[TriageVerdict],
    dry_run: bool,
) -> None:
    """Writes the master triage summary log."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    kept_s1 = [v for v in verdicts if v.category == "KEEP" and v.stage.startswith("Stage 1")]
    kept_s3 = [v for v in verdicts if v.category == "KEEP" and not v.stage.startswith("Stage 1")]
    comics = [v for v in verdicts if v.category == "COMIC"]
    fluffs = [v for v in verdicts if v.category == "FLUFF"]
    existing_fluff_cnt = sum(1 for v in fluffs if v.existing_shimmie_id is not None)

    with log_path.open("w", encoding="utf-8") as f:
        mode_str = "DRY RUN (No files moved or sidecars written)" if dry_run else "LIVE RUN"
        f.write(f"=== SHIMMIE2 TRIAGE REPORT ({mode_str}) ===\n")
        f.write(f"Source Directory:      {base_dir}\n")
        f.write(f"Comic Destination:     {comic_dir}\n")
        f.write(f"Fluff Destination:     {fluff_dir}\n")
        f.write(f"Total Files Scanned:   {total_scanned:,}\n")
        f.write(f"Kept (Stage 1 MD5):    {kept_stage1:,}\n")
        f.write(f"Kept (Stage 3 Art):    {len(kept_s3):,}\n")
        f.write(f"Routed to Comic:       {len(comics):,}\n")
        f.write(
            f"Routed to Fluff:       {len(fluffs):,} ({existing_fluff_cnt:,} already in Shimmie2)\n\n"
        )

        for label, bucket in (
            ("COMIC", comics),
            ("FLUFF", fluffs),
            ("KEEP (STAGE 1 MD5)", kept_s1),
            ("KEEP (STAGE 3)", kept_s3),
        ):
            f.write(f"=== {label} ({len(bucket):,} files) ===\n")
            for item in sorted(bucket, key=lambda x: str(x.file_path)):
                rel = _safe_rel_path(item.file_path, base_dir)
                top_sig = ", ".join(f"{k}={v:.2f}" for k, v in list(item.siglip_scores.items())[:3])
                top_eva = ", ".join(f"{k}={v:.2f}" for k, v in list(item.raw_gen_tags.items())[:6])
                sig_part = f" | SigLIP: [{top_sig}]" if top_sig else ""
                eva_part = f" | EVA02: [{top_eva}]" if top_eva else ""
                f.write(f"  - {rel} | {item.stage} | {item.reason}{sig_part}{eva_part}\n")
            f.write("\n")

    print(f"\n[INFO] Master triage report written to {log_path.resolve()}")


def _write_existing_fluff_log(
    log_path: Path,
    base_dir: Path,
    verdicts: list[TriageVerdict],
    md5_by_path: dict[Path, str],
    dry_run: bool,
) -> None:
    """Writes existing_fluff.log containing only FLUFF/COMIC items that already exist in Shimmie2."""
    existing_fluff = [
        v for v in verdicts if v.existing_shimmie_id is not None and v.category == "FLUFF"
    ]
    existing_comic = [
        v for v in verdicts if v.existing_shimmie_id is not None and v.category == "COMIC"
    ]
    if not existing_fluff and not existing_comic:
        return

    log_path.parent.mkdir(parents=True, exist_ok=True)
    mode_str = "DRY RUN" if dry_run else "LIVE RUN"
    with log_path.open("w", encoding="utf-8") as f:
        f.write(f"=== EXISTING SHIMMIE2 POSTS FLAGGED BY TRIAGE ({mode_str}) ===\n")
        f.write(f"Source Directory:        {base_dir}\n")
        f.write(f"Existing DB Fluff Hits:  {len(existing_fluff):,}\n")
        f.write(f"Existing DB Comic Hits:  {len(existing_comic):,}\n\n")

        for label, bucket in (
            ("EXISTING FLUFF", existing_fluff),
            ("EXISTING COMIC", existing_comic),
        ):
            if not bucket:
                continue
            f.write(f"=== {label} ({len(bucket):,} posts) ===\n")
            for item in sorted(bucket, key=lambda x: x.existing_shimmie_id or 0):
                rel = _safe_rel_path(item.file_path, base_dir)
                md5 = md5_by_path.get(item.file_path, "")
                top_sig = ", ".join(f"{k}={v:.2f}" for k, v in list(item.siglip_scores.items())[:3])
                top_eva = ", ".join(f"{k}={v:.2f}" for k, v in list(item.raw_gen_tags.items())[:6])
                sig_part = f" | SigLIP: [{top_sig}]" if top_sig else ""
                eva_part = f" | EVA02: [{top_eva}]" if top_eva else ""
                f.write(
                    f"  - ID: {item.existing_shimmie_id} | Hash: {md5} | {rel} | "
                    f"{item.stage} | {item.reason}{sig_part}{eva_part}\n"
                )
            f.write("\n")

    print(f"[INFO] Existing DB fluff log written to {log_path.resolve()}")


def run_triage(args) -> None:
    """Main CLI entry point for triage."""
    base_dir = Path(args.path).resolve()
    if not base_dir.is_dir():
        print(f"[ERROR] Target directory not found: {base_dir}")
        return

    fluff_dir = (
        Path(args.fluff_dir).resolve()
        if getattr(args, "fluff_dir", None)
        else base_dir.with_name(f"{base_dir.name}-fluff")
    )
    comic_dir = (
        Path(args.comic_dir).resolve()
        if getattr(args, "comic_dir", None)
        else base_dir.with_name(f"{base_dir.name}-comic")
    )

    if getattr(args, "mine_reso_fluff", False):
        _run_mine_reso_fluff(base_dir, fluff_dir, comic_dir, args.threads)
        return

    is_full_reset = bool(getattr(args, "full_reset", False))
    is_full_retriage = bool(getattr(args, "full_retriage", False))
    is_soft_reset = bool(getattr(args, "reset", False))
    is_fast_retriage = bool(getattr(args, "retriage", False))

    if is_full_reset or is_full_retriage:
        print("[*] Full reset: restoring moved files and deleting '# Verdict:' sidecars...")
        restored, removed_txt = _reset_triage_state(
            base_dir, fluff_dir, comic_dir, delete_triage_sidecars=True
        )
        print(
            f"  -> Restored {restored:,} moved files and removed {removed_txt:,} triage (# Verdict:) sidecars.\n"
        )
        if is_full_reset:
            return
    elif is_soft_reset or is_fast_retriage:
        print("[*] Soft reset: restoring moved files while retaining '# Verdict:' sidecars...")
        restored, _ = _reset_triage_state(
            base_dir, fluff_dir, comic_dir, delete_triage_sidecars=False
        )
        print(f"  -> Restored {restored:,} moved files (triage sidecars retained).\n")
        if is_soft_reset:
            return

    thumb_only_paths = _load_thumbnail_only_paths(base_dir)
    protect_thumbs = bool(getattr(args, "protect_thumbs", False))
    protected_thumbs = thumb_only_paths if protect_thumbs else set()

    reso_fluff = _parse_reso_list(getattr(args, "reso_fluff", ""))
    reso_protect = _parse_reso_list(getattr(args, "reso_protect", ""))
    thumb_fluff = _parse_thumb_fluff(getattr(args, "thumb_fluff", ""))
    min_long_side = max(0, int(getattr(args, "min_long_side", 0) or 0))

    candidates, multi_stems = _collect_candidate_files(
        base_dir,
        IMAGE_EXTS | VIDEO_EXTS,
        fluff_dir,
        comic_dir,
        include_triage_sidecars=is_fast_retriage,
    )
    if not candidates:
        print("[✓] No untagged candidate media files found to triage.")
        return

    def _is_multi(path: Path) -> bool:
        return path.with_suffix("") in multi_stems

    print("=== Content Identification & 3-Way Triage ===")
    print(f"📁  Source Path:      {base_dir}")
    print(f"📚  Comic Side-Dir:   {comic_dir}")
    print(f"🗑️  Fluff Side-Dir:   {fluff_dir}")
    if is_fast_retriage:
        print("⚡  Mode:             Fast Retriage (re-evaluating cached sidecar scores)")
    if thumb_only_paths:
        if protect_thumbs:
            print(
                f"🛡️  Thumb-Only Mode:  PROTECT ({len(thumb_only_paths):,} thumbnail_only preview(s))"
            )
        else:
            print(
                f"🗑️  Thumb-Only Mode:  FLUFF ({len(thumb_only_paths):,} thumbnail_only preview(s) -> -fluff)"
            )
    if reso_fluff:
        print(f"📐  Reso Fluff:       {', '.join(f'{w}x{h}' for w, h in sorted(reso_fluff))}")
    if reso_protect:
        print(
            f"🛡️  Reso Protect:     {', '.join(f'{w}x{h}' for w, h in sorted(reso_protect))} (exact)"
        )
    if thumb_fluff:
        print(
            f"📐  Thumb Fluff:      {', '.join(f'{px}px' for px in sorted(thumb_fluff))} (longest side)"
        )
    if min_long_side:
        print(f"📐  Min Long Side:    {min_long_side}px (images)")
    ignore_existing = bool(getattr(args, "ignore_existing", False))
    if ignore_existing:
        print(
            "⚠️  Stage 1 Bypass:   Enabled (--ignore-existing: ignoring Postgres & posts_cache.db)"
        )
    print(f"🔍  Candidates:       {len(candidates):,} files")
    print(f"🧵  Worker Threads:   {args.threads}")
    print(f"🧪  Dry Run:          {args.dry_run}\n")

    all_verdicts: list[TriageVerdict] = []
    md5_by_path: dict[Path, str] = {}
    existing_shimmie_by_path: dict[Path, int] = {}
    kept_stage1 = 0
    cached_reused = 0

    try:
        # --- Stage 1: Fast Bulk MD5-Only Lookup (Zero Image Decoding) ---
        if ignore_existing:
            print(
                f"[Stage 1/3] Bypassed (--ignore-existing): all {len(candidates):,} files advancing to Stage 2."
            )
            stage2_candidates = list(candidates)
        else:
            print("[Stage 1/3] Checking MD5 hashes against posts_cache.db and Shimmie2...")
            with ThreadPoolExecutor(max_workers=args.threads) as pool:
                md5_list = list(
                    tqdm.tqdm(
                        pool.map(compute_md5, candidates),
                        total=len(candidates),
                        desc="Computing MD5s",
                        leave=False,
                    )
                )

            db_config = (
                get_shimmie_db_credentials(args.spath) if getattr(args, "spath", None) else None
            )
            existing_shimmie_ids, trusted_shimmie_ids = _get_shimmie_stage1_info(
                md5_list, db_config
            )
            cached_tagged_hashes = _get_cached_tagged_hashes(md5_list, CACHE_PATH)

            stage2_candidates = []
            untrusted_existing_cnt = 0
            for f_path, md5 in zip(candidates, md5_list, strict=True):
                md5_low = md5.lower()
                md5_by_path[f_path] = md5_low
                existing_id = existing_shimmie_ids.get(md5_low)
                if existing_id is not None:
                    existing_shimmie_by_path[f_path] = existing_id

                in_trusted_pg = md5_low in trusted_shimmie_ids
                in_trusted_cache = md5_low in cached_tagged_hashes
                if in_trusted_pg or in_trusted_cache:
                    sources: list[str] = []
                    if in_trusted_pg:
                        sources.append(f"shimmie2(id={existing_id})")
                    if in_trusted_cache:
                        sources.append("posts_cache")
                    s1_tags: list[str] = []
                    if args.dir_as_artist:
                        artist_name = f_path.parent.name.lower().replace(" ", "_")
                        s1_tags.append(f"artist:{artist_name}")
                    v_s1 = TriageVerdict(
                        f_path,
                        "KEEP",
                        "Stage 1 (MD5)",
                        f"trusted_known_md5 ({'+'.join(sources)})",
                        import_tags=s1_tags,
                        existing_shimmie_id=existing_id,
                    )
                    all_verdicts.append(v_s1)
                    if not args.dry_run:
                        _route_file_and_sidecar(
                            v_s1, base_dir, fluff_dir, comic_dir, has_sibling=_is_multi(f_path)
                        )
                    kept_stage1 += 1
                else:
                    if existing_id is not None:
                        untrusted_existing_cnt += 1
                    stage2_candidates.append(f_path)

            print(
                f"  -> Stage 1 complete: {kept_stage1:,} trusted MD5s kept in-place, "
                f"{len(stage2_candidates):,} advancing to Stage 2 "
                f"({untrusted_existing_cnt:,} sparse/untrusted existing Shimmie2 posts included)."
            )

        # --- Stage 2: Single-Open Header Geometry, Fixed Resolution & Camera EXIF ---
        stage3_candidates: list[Path] = []
        if stage2_candidates:
            thumb_fluffed = 0
            if thumb_only_paths and not protect_thumbs:
                remaining_s2: list[Path] = []
                for f_path in stage2_candidates:
                    if os.path.abspath(f_path) in thumb_only_paths:
                        cached = (
                            _parse_triage_sidecar(f_path, has_sibling=_is_multi(f_path))
                            if is_fast_retriage
                            else None
                        )
                        v_thumb = _annotate_existing_verdict(
                            TriageVerdict(
                                f_path,
                                "FLUFF",
                                "Stage 2 (Thumbnail)",
                                "thumbnail_only_preview",
                                cached.siglip_scores if cached else {},
                                cached.raw_char_tags if cached else {},
                                cached.raw_gen_tags if cached else {},
                                cached.raw_ratings if cached else {},
                                cached.import_tags if cached else [],
                            ),
                            existing_shimmie_by_path.get(f_path),
                        )
                        all_verdicts.append(v_thumb)
                        if not args.dry_run:
                            _route_file_and_sidecar(
                                v_thumb,
                                base_dir,
                                fluff_dir,
                                comic_dir,
                                has_sibling=_is_multi(f_path),
                            )
                        thumb_fluffed += 1
                    else:
                        remaining_s2.append(f_path)
                stage2_candidates = remaining_s2
                if thumb_fluffed:
                    print(
                        f"\n[Stage 2/3] Routed {thumb_fluffed:,} thumbnail_only preview(s) to fluff "
                        "(pass --protect-thumbs to keep them)."
                    )

            downscale_map: dict[Path, tuple[tuple[int, int], Path, tuple[int, int], int]] = {}
            if getattr(args, "dedup_downscales", False) and stage2_candidates:
                print("\n[Stage 2/3] Hashing images for downscaled duplicate detection...")
                master_pool = [
                    f
                    for f in candidates
                    if f.suffix.lower() in IMAGE_EXTS
                    and (protect_thumbs or os.path.abspath(f) not in thumb_only_paths)
                ]
                downscale_map = _find_downscaled_duplicates(master_pool, args.threads)

            if stage2_candidates:
                print(
                    "\n[Stage 2/3] Running single-open resolution, geometry, and camera EXIF checks..."
                )
                with ThreadPoolExecutor(max_workers=args.threads) as pool:
                    s2_iter = pool.map(
                        lambda f: (
                            f,
                            *_evaluate_stage2_file(
                                f,
                                args.min_size,
                                args.max_ratio,
                                reso_fluff,
                                thumb_fluff=thumb_fluff,
                                min_long_side=min_long_side,
                                reso_protect=reso_protect,
                            ),
                        ),
                        stage2_candidates,
                    )
                    for f_path, verdict, aspect_ratio in tqdm.tqdm(
                        s2_iter, total=len(stage2_candidates), desc="Pre-filtering", leave=False
                    ):
                        is_protected = os.path.abspath(f_path) in protected_thumbs
                        cached = (
                            _parse_triage_sidecar(f_path, has_sibling=_is_multi(f_path))
                            if is_fast_retriage
                            else None
                        )
                        existing_id = existing_shimmie_by_path.get(f_path)

                        if verdict is not None and (
                            verdict.reason == "corrupt_or_unreadable"
                            or verdict.stage in {"Stage 2 (Resolution)", "Stage 2 (EXIF)"}
                            or not is_protected
                        ):
                            if cached is not None:
                                verdict.siglip_scores = cached.siglip_scores
                                verdict.raw_char_tags = cached.raw_char_tags
                                verdict.raw_gen_tags = cached.raw_gen_tags
                                verdict.raw_ratings = cached.raw_ratings
                                verdict.import_tags = cached.import_tags
                            _annotate_existing_verdict(verdict, existing_id)
                            all_verdicts.append(verdict)
                            if not args.dry_run:
                                _route_file_and_sidecar(
                                    verdict,
                                    base_dir,
                                    fluff_dir,
                                    comic_dir,
                                    has_sibling=_is_multi(f_path),
                                )
                            continue

                        if hit := downscale_map.get(f_path):
                            (sw, sh), master_p, (lw, lh), dist = hit
                            v_dup = _annotate_existing_verdict(
                                TriageVerdict(
                                    f_path,
                                    "FLUFF",
                                    "Stage 2 (Downscale)",
                                    f"downscaled_duplicate ({sw}x{sh} < {lw}x{lh}, dhash={dist}, master={master_p.name})",
                                    cached.siglip_scores if cached else {},
                                    cached.raw_char_tags if cached else {},
                                    cached.raw_gen_tags if cached else {},
                                    cached.raw_ratings if cached else {},
                                    cached.import_tags if cached else [],
                                ),
                                existing_id,
                            )
                            all_verdicts.append(v_dup)
                            if not args.dry_run:
                                _route_file_and_sidecar(
                                    v_dup,
                                    base_dir,
                                    fluff_dir,
                                    comic_dir,
                                    has_sibling=_is_multi(f_path),
                                )
                            continue

                        # Fast retriage: re-evaluate cached SigLIP + EVA02 sidecar scores on CPU
                        if cached is not None and cached.siglip_scores:
                            fluff_v, sorted_sig = _check_stage3a_siglip_fluff(
                                f_path, [cached.siglip_scores]
                            )
                            if fluff_v is not None and not is_protected:
                                _annotate_existing_verdict(fluff_v, existing_id)
                                all_verdicts.append(fluff_v)
                                if not args.dry_run:
                                    _route_file_and_sidecar(
                                        fluff_v,
                                        base_dir,
                                        fluff_dir,
                                        comic_dir,
                                        has_sibling=_is_multi(f_path),
                                    )
                                cached_reused += 1
                                continue

                            has_eva = bool(
                                cached.raw_gen_tags or cached.raw_char_tags or cached.raw_ratings
                            )
                            if has_eva:
                                cached_v = _classify_stage3b_verdict(
                                    f_path,
                                    sorted_sig,
                                    cached.raw_char_tags,
                                    cached.raw_gen_tags,
                                    cached.raw_ratings,
                                    cached.import_tags,
                                    args.gen_threshold,
                                    aspect_ratio=aspect_ratio,
                                )
                                if cached_v.category == "FLUFF" and is_protected:
                                    cached_v = TriageVerdict(
                                        f_path,
                                        "KEEP",
                                        "Stage 3B (Protected Thumb)",
                                        f"protected_thumb (bypassed: {cached_v.stage} - {cached_v.reason})",
                                        cached_v.siglip_scores,
                                        cached_v.raw_char_tags,
                                        cached_v.raw_gen_tags,
                                        cached_v.raw_ratings,
                                        cached_v.import_tags,
                                    )
                                _annotate_existing_verdict(cached_v, existing_id)
                                all_verdicts.append(cached_v)
                                if not args.dry_run:
                                    _route_file_and_sidecar(
                                        cached_v,
                                        base_dir,
                                        fluff_dir,
                                        comic_dir,
                                        has_sibling=_is_multi(f_path),
                                    )
                                cached_reused += 1
                                continue

                        stage3_candidates.append(f_path)

            s2_rejected = thumb_fluffed + (
                len(stage2_candidates) - len(stage3_candidates) - cached_reused
            )
            print(
                f"  -> Stage 2 complete: {s2_rejected:,} routed to fluff, "
                f"{cached_reused:,} re-evaluated from cached sidecars, "
                f"{len(stage3_candidates):,} advancing to GPU Stage 3."
            )

        # --- Stage 3: Cascaded SigLIP (3A) -> EVA02 (3B) ---
        if stage3_candidates:
            device, dtype = resolve_torch_device()
            engine = DualTriageEngine(args.model, device, dtype)
            rating_weights = load_rating_weights()
            child_to_parents, _, _, sex_group_tags = load_tag_groups_metadata()
            group_info = (child_to_parents, sex_group_tags)

            chunk_size = max(64, args.batch * 8)
            print(
                f"\n[Stage 3/3] Running cascaded SigLIP -> {args.model} on {len(stage3_candidates):,} files (chunk={chunk_size})..."
            )

            with ThreadPoolExecutor(max_workers=args.threads) as pool:
                chunk_starts = range(0, len(stage3_candidates), chunk_size)
                next_decode_futs = [
                    pool.submit(_decode_and_prep_siglip, p) for p in stage3_candidates[0:chunk_size]
                ]

                for idx in tqdm.tqdm(range(len(chunk_starts)), desc="GPU Chunks"):
                    decoded_items = [fut.result() for fut in next_decode_futs]

                    if idx + 1 < len(chunk_starts):
                        next_start = chunk_starts[idx + 1]
                        next_decode_futs = [
                            pool.submit(_decode_and_prep_siglip, p)
                            for p in stage3_candidates[next_start : next_start + chunk_size]
                        ]
                    else:
                        next_decode_futs = []

                    siglip_flat_arrays: list[np.ndarray] = []
                    valid_decoded: list[tuple[Path, list[Image.Image], int, int]] = []

                    for f_path, pil_frames, sig_arrays in decoded_items:
                        if not sig_arrays:
                            v_err = _annotate_existing_verdict(
                                TriageVerdict(
                                    f_path, "FLUFF", "Stage 3 (Decode)", "unreadable_media"
                                ),
                                existing_shimmie_by_path.get(f_path),
                            )
                            all_verdicts.append(v_err)
                            if not args.dry_run:
                                _route_file_and_sidecar(
                                    v_err,
                                    base_dir,
                                    fluff_dir,
                                    comic_dir,
                                    has_sibling=_is_multi(f_path),
                                )
                            continue
                        i_start = len(siglip_flat_arrays)
                        siglip_flat_arrays.extend(sig_arrays)
                        valid_decoded.append((f_path, pil_frames, i_start, len(siglip_flat_arrays)))

                    if not siglip_flat_arrays:
                        continue

                    # Stage 3A: Fast SigLIP Medium Filter
                    siglip_out_list = engine.infer_siglip(siglip_flat_arrays, args.batch)
                    eva_survivors: list[tuple[Path, list[Image.Image], dict[str, float]]] = []

                    for f_path, pil_frames, i_start, i_end in valid_decoded:
                        f_siglip = siglip_out_list[i_start:i_end]
                        fluff_verdict, sorted_siglip = _check_stage3a_siglip_fluff(f_path, f_siglip)
                        if (
                            fluff_verdict is not None
                            and os.path.abspath(f_path) not in protected_thumbs
                        ):
                            _annotate_existing_verdict(
                                fluff_verdict, existing_shimmie_by_path.get(f_path)
                            )
                            all_verdicts.append(fluff_verdict)
                            if not args.dry_run:
                                _route_file_and_sidecar(
                                    fluff_verdict,
                                    base_dir,
                                    fluff_dir,
                                    comic_dir,
                                    has_sibling=_is_multi(f_path),
                                )
                        else:
                            eva_survivors.append((f_path, pil_frames, sorted_siglip))

                    if not eva_survivors:
                        continue

                    # Stage 3B: 448x448 pad (inline so worker pool stays dedicated to prefetching chunk N+1) + EVA02
                    eva_padded_lists = [prep_tagger_pad_uint8(item[1]) for item in eva_survivors]
                    eva_flat_arrays: list[np.ndarray] = []
                    eva_slices: list[tuple[Path, dict[str, float], float, int, int]] = []

                    for (f_path, pil_frames, sorted_siglip), pad_arrays in zip(
                        eva_survivors, eva_padded_lists, strict=True
                    ):
                        fw, fh = pil_frames[0].size
                        aspect_ratio = fw / fh if fh > 0 else 1.0
                        e_start = len(eva_flat_arrays)
                        eva_flat_arrays.extend(pad_arrays)
                        eva_slices.append(
                            (f_path, sorted_siglip, aspect_ratio, e_start, len(eva_flat_arrays))
                        )

                    eva_probs_list = engine.infer_eva02(eva_flat_arrays, args.batch)

                    for f_path, sorted_siglip, aspect_ratio, e_start, e_end in eva_slices:
                        f_tag_probs = eva_probs_list[e_start:e_end]
                        import_tags, raw_chars, raw_gens, raw_ratings = (
                            _build_import_tags_and_raw_maps(
                                f_path,
                                f_tag_probs,
                                engine,
                                args.dir_as_artist,
                                args.gen_threshold,
                                args.char_threshold,
                                rating_weights,
                                group_info,
                            )
                        )
                        verdict = _classify_stage3b_verdict(
                            f_path,
                            sorted_siglip,
                            raw_chars,
                            raw_gens,
                            raw_ratings,
                            import_tags,
                            args.gen_threshold,
                            aspect_ratio=aspect_ratio,
                        )
                        if (
                            verdict.category == "FLUFF"
                            and os.path.abspath(f_path) in protected_thumbs
                        ):
                            verdict = TriageVerdict(
                                f_path,
                                "KEEP",
                                "Stage 3B (Protected Thumb)",
                                f"protected_thumb (bypassed: {verdict.stage} - {verdict.reason})",
                                verdict.siglip_scores,
                                verdict.raw_char_tags,
                                verdict.raw_gen_tags,
                                verdict.raw_ratings,
                                verdict.import_tags,
                            )
                        _annotate_existing_verdict(verdict, existing_shimmie_by_path.get(f_path))
                        all_verdicts.append(verdict)
                        if not args.dry_run:
                            _route_file_and_sidecar(
                                verdict,
                                base_dir,
                                fluff_dir,
                                comic_dir,
                                has_sibling=_is_multi(f_path),
                            )

    finally:
        if all_verdicts or args.dry_run:
            log_dest = (
                (base_dir / "triage_dry_run.log") if args.dry_run else (fluff_dir / "triage.log")
            )
            _write_triage_log(
                log_dest,
                base_dir,
                fluff_dir,
                comic_dir,
                len(candidates),
                kept_stage1,
                all_verdicts,
                args.dry_run,
            )
            existing_log_dest = (
                (base_dir / "existing_fluff_dry_run.log")
                if args.dry_run
                else (fluff_dir / "existing_fluff.log")
            )
            _write_existing_fluff_log(
                existing_log_dest,
                base_dir,
                all_verdicts,
                md5_by_path,
                args.dry_run,
            )

    kept_s3_cnt = sum(
        1 for v in all_verdicts if v.category == "KEEP" and not v.stage.startswith("Stage 1")
    )
    comic_cnt = sum(1 for v in all_verdicts if v.category == "COMIC")
    fluff_cnt = sum(1 for v in all_verdicts if v.category == "FLUFF")
    existing_fluff_cnt = sum(
        1 for v in all_verdicts if v.existing_shimmie_id is not None and v.category == "FLUFF"
    )
    action_word = "Classified" if args.dry_run else "Routed"

    existing_note = f" ({existing_fluff_cnt:,} already in Shimmie2)" if existing_fluff_cnt else ""
    print(
        f"\n[✓] Triage complete ({action_word}): "
        f"Kept {kept_stage1 + kept_s3_cnt:,} ({kept_stage1:,} MD5 + {kept_s3_cnt:,} AI) | "
        f"Comics: {comic_cnt:,} | Fluff: {fluff_cnt:,}{existing_note}"
    )
