"""High-throughput content identification, configurable profile routing, and sidecar generator."""

import logging
import os
import re
import shutil
import sqlite3
import warnings
from collections import Counter, defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import TextIO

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
LAYOUT_MARKER = ".triage_bucketed_layout"
LEGACY_LAYOUT_MARKER = ".triage_fluffy_layout"
_BUCKET_CLEAN_RE = re.compile(r"[^a-z0-9_-]+")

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

# ==========================================
# Loose Profile Default Tag Floor Tables
# ==========================================
LOOSE_REAL_HARD_FLOORS: dict[str, float] = {
    "real_life": 0.20,
    "real_life_insert": 0.20,
    "photo_(medium)": 0.18,
    "photorealistic": 0.22,
    "action_figure": 0.20,
    "merchandise": 0.20,
    "acrylic_stand": 0.20,
    "tin_badge": 0.20,
    "nendoroid": 0.20,
    "dakimakura_(medium)": 0.22,
    "trading_card": 0.25,
}

LOOSE_REAL_OBJECT_FLOORS: dict[str, float] = {
    "plush_toy": 0.35,
    "doll": 0.35,
    "keychain": 0.35,
    "sticker": 0.35,
}

LOOSE_MEME_PARODY_FLOORS: dict[str, float] = {
    "meme": 0.25,
    "parody": 0.30,
    "reaction_image": 0.25,
    "fake_screenshot": 0.20,
    "fake_phone_screenshot": 0.20,
    "phone_screenshot": 0.20,
    "collage": 0.30,
    "before_and_after": 0.30,
    "crudely_drawn": 0.35,
    "ms_paint_(medium)": 0.30,
    "oekaki": 0.35,
    "stick_figure": 0.30,
    "redraw": 0.40,
}

LOOSE_UI_FLOORS: dict[str, float] = {
    "screenshot": 0.20,
    "interface": 0.20,
    "website": 0.20,
    "text_focus": 0.18,
    "calendar": 0.22,
    "chart": 0.22,
    "chat_log": 0.20,
    "gameplay_mechanics": 0.22,
    "health_bar": 0.22,
    "text_messaging": 0.20,
    "qr_code": 0.25,
    "barcode": 0.25,
}

LOOSE_SOFT_UI_TAGS = {
    "dialogue_box",
    "copyright_notice",
    "timestamp",
    "ad",
    "logo",
    "identity_censor",
    "subtitles",
    "sample_watermark",
    "status_bar",
}

LOOSE_DRAFT_FLOORS: dict[str, float] = {
    "sketch": 0.45,
    "unfinished": 0.45,
    "wip": 0.55,
    "lineart": 0.60,
    "monochrome": 0.65,
    "greyscale": 0.65,
}

LOOSE_CROP_TAG_FLOORS: dict[str, float] = {
    "eyes_only": 0.35,
    "cropped": 0.45,
    "cropped_torso": 0.45,
    "cropped_head": 0.45,
    "cropped_legs": 0.50,
    "cropped_arms": 0.50,
    "cropped_shoulders": 0.50,
}

SIGLIP_REALISM_KEYS = {"irl_photo", "doll_or_figurine", "merch_on_desk"}

_PROFILE_CLI_KEYS = frozenset(
    {
        "extends",
        "profile",
        "fluffy",
        "truefluff",
        "path",
        "spath",
        "fluff_dir",
        "comic_dir",
        "truefluff_dir",
        "dir_as_artist",
        "reso_fluff",
        "reso_protect",
        "thumb_fluff",
        "min_long_side",
        "model",
        "batch",
        "min_size",
        "max_ratio",
        "gen_threshold",
        "char_threshold",
        "threads",
        "dry_run",
        "protect_thumbs",
        "dedup_downscales",
        "ignore_existing",
        "no_stage3a_shortcircuit",
        "xattr",
        "xattr_read",
    }
)


@dataclass(slots=True)
class TriageProfile:
    """Configurable rule thresholds and routing layout for triage profiles."""

    name: str = "strict"
    # Routing & layout
    bucket_rejects: bool = False
    use_truefluff: bool = False
    comic_to_fluff_bucket: bool = False
    # Stage & sidecar toggles (allows deterministic/CPU-only profiles in TOML)
    skip_stage1: bool = False
    skip_stage2: bool = False
    skip_stage3: bool = False
    write_keep_sidecars: bool = True
    write_reject_sidecars: bool = True
    # Granular Stage 2 deterministic checks
    dedup_downscales: bool = False
    check_corrupt: bool = True
    check_thumb_only: bool = True
    check_reso_fluff: bool = True
    check_thumb_fluff: bool = True
    check_min_long_side: bool = True
    check_min_size: bool = True
    check_aspect_ratio: bool = True
    check_exif: bool = True
    # Stage 3A SigLIP short-circuit
    s3a_fluff_sum: float = 0.65
    s3a_realism_shortcircuit: bool = False
    s3a_realism_fluff_sum: float = 0.78
    s3a_realism_best: float = 0.65
    # Stage 3B: Reference sheet protection
    ref_sheet_eva_floor: float = 0.35
    ref_sheet_siglip_floor: float = 0.35
    ref_sheet_promo_max: float = 0.30
    ref_sheet_fluff_sum_max: float = 1.01
    ref_sheet_block_real_hard: bool = False
    # Stage 3B: Comic routing
    comic_blocker_max: float = 0.22
    comic_eva_floor: float = 0.30
    comic_siglip_floor: float = 0.35
    comic_siglip_keep_ratio: float = 0.70
    comic_dialogue_floor: float = 0.28
    comic_dialogue_eva_floor: float = 0.15
    comic_layout_mv_floor: float = 0.25
    comic_layout_mono_floor: float = 0.35
    # Stage 3B: Realism, photos, merch, figures
    real_hard_floors: dict[str, float] = field(default_factory=dict)
    real_object_floors: dict[str, float] = field(default_factory=dict)
    real_object_context_floor: float = 0.20
    realistic_direct_floor: float = 1.01
    realistic_context_floor: float = 1.01
    photo_bg_direct_floor: float = 0.65
    photo_bg_context_floor: float = 1.01
    photo_bg_require_weak_subject: bool = True
    cosplay_context_floor: float = 1.01
    photo_signal_strict: bool = True
    figure_floor: float = 0.30
    figure_direct_floor: float = 0.80
    figure_siglip_floor: float = 0.35
    figure_use_all_real_siglip: bool = False
    # Stage 3B: Memes, parodies & UI
    meme_parody_floors: dict[str, float] = field(default_factory=dict)
    ui_floors: dict[str, float] = field(default_factory=dict)
    protect_fake_ui: bool = True
    soft_ui_tags: set[str] = field(default_factory=set)
    soft_ui_floor_high: float = 0.75
    soft_ui_floor_base: float = 0.55
    # Stage 3B: Schedule/Promo & Text-heavy
    promo_siglip_floor: float = 0.12
    promo_text_floor: float = 0.70
    text_heavy_enabled: bool = False
    text_heavy_lang_floor: float = 0.55
    text_heavy_sparse_lang_floor: float = 0.80
    text_heavy_sparse_max_tags: int = 14
    text_heavy_comm_floor: float = 0.35
    text_heavy_trans_floor: float = 0.40
    # Stage 3B: Drafts / Sketches / Monochrome
    draft_floors: dict[str, float] = field(default_factory=dict)
    # Stage 3B: Crops, grids, diagrams, silhouettes
    head_out_no_face_floor: float = 0.65
    head_out_any_floor: float = 1.01
    crop_tag_floors: dict[str, float] = field(default_factory=dict)
    png_grid_bg_floor: float = 0.60
    png_grid_portrait_floor: float = 0.50
    png_grid_body_max: float = 0.20
    png_grid_require_portrait: bool = True
    wide_header_ratio: float = 1.80
    wide_header_portrait_floor: float = 0.55
    wide_header_body_max: float = 0.20
    wide_header_require_bg_or_closeup: bool = True
    closeup_crop_enabled: bool = False
    roster_6plus_floor: float = 0.50
    roster_4girls_floor: float = 0.85
    roster_char_name_floor: float = 0.35
    roster_upper_body_max: float = 0.30
    roster_mv_enabled: bool = False
    diagram_arrow_floor: float = 0.50
    diagram_simple_bg_floor: float = 0.40
    silhouette_floor: float = 0.65
    silhouette_simple_bg_floor: float = 0.50
    silhouette_blank_eyes_floor: float = 0.30
    silhouette_require_both: bool = True
    # Stage 3B: SigLIP balance
    siglip_ignored_keys: set[str] = field(default_factory=set)
    siglip_fluff_keep_ratio: float = 0.85
    siglip_best_keep_ratio: float = 1.0
    siglip_fluff_sum_floor: float = 1.01
    cg_override_irl_max: float = 0.90
    cg_override_photo_bg_max: float = 0.50
    cg_override_subj_min: float = 0.80
    cg_override_tags_min: int = 8
    cg_override_allow_keep_sum: bool = True
    # Stage 3B: Subject & density gate
    no_humans_floor: float = 0.35
    min_confident_tags: int = 6
    min_subject_conf: float = 0.45
    min_keep_sum: float = 0.0


def _build_strict_profile() -> TriageProfile:
    """Returns the built-in strict 3-way (keep / comic / fluff) triage profile."""
    return TriageProfile(
        name="strict",
        real_hard_floors=dict.fromkeys(EVA_REAL_FLUFF_TAGS, 0.28),
        ui_floors=dict.fromkeys(EVA_UI_FLUFF_TAGS, 0.28),
        soft_ui_tags=set(EVA_SOFT_FLUFF_TAGS),
        draft_floors={
            "lineart": 0.85,
            "sketch": 0.70,
            "monochrome": 0.85,
            "greyscale": 0.85,
            "wip": 0.85,
        },
        siglip_ignored_keys={"doll_or_figurine", "merch_on_desk"},
    )


def _build_loose_profile() -> TriageProfile:
    """Returns the built-in loose multi-bucket (keep / truefluff / fluff) triage profile."""
    return TriageProfile(
        name="loose",
        bucket_rejects=True,
        use_truefluff=True,
        comic_to_fluff_bucket=True,
        s3a_fluff_sum=0.58,
        s3a_realism_shortcircuit=True,
        s3a_realism_fluff_sum=0.78,
        s3a_realism_best=0.65,
        ref_sheet_promo_max=0.20,
        ref_sheet_fluff_sum_max=0.45,
        ref_sheet_block_real_hard=True,
        comic_blocker_max=0.25,
        comic_eva_floor=0.24,
        comic_siglip_floor=0.28,
        comic_siglip_keep_ratio=0.55,
        comic_dialogue_floor=0.22,
        comic_dialogue_eva_floor=0.12,
        comic_layout_mv_floor=0.22,
        comic_layout_mono_floor=0.30,
        real_hard_floors=dict(LOOSE_REAL_HARD_FLOORS),
        real_object_floors=dict(LOOSE_REAL_OBJECT_FLOORS),
        real_object_context_floor=0.20,
        realistic_direct_floor=0.32,
        realistic_context_floor=0.20,
        photo_bg_direct_floor=0.45,
        photo_bg_context_floor=0.30,
        photo_bg_require_weak_subject=False,
        cosplay_context_floor=0.25,
        photo_signal_strict=False,
        figure_floor=0.22,
        figure_direct_floor=0.50,
        figure_siglip_floor=0.20,
        figure_use_all_real_siglip=True,
        meme_parody_floors=dict(LOOSE_MEME_PARODY_FLOORS),
        ui_floors=dict(LOOSE_UI_FLOORS),
        protect_fake_ui=False,
        soft_ui_tags=set(LOOSE_SOFT_UI_TAGS),
        soft_ui_floor_high=0.50,
        soft_ui_floor_base=0.35,
        promo_siglip_floor=0.08,
        promo_text_floor=0.45,
        text_heavy_enabled=True,
        draft_floors=dict(LOOSE_DRAFT_FLOORS),
        head_out_no_face_floor=0.40,
        head_out_any_floor=0.65,
        crop_tag_floors=dict(LOOSE_CROP_TAG_FLOORS),
        png_grid_bg_floor=0.45,
        png_grid_portrait_floor=0.35,
        png_grid_body_max=0.25,
        png_grid_require_portrait=False,
        wide_header_ratio=1.60,
        wide_header_portrait_floor=0.40,
        wide_header_body_max=0.25,
        wide_header_require_bg_or_closeup=False,
        closeup_crop_enabled=True,
        roster_6plus_floor=0.40,
        roster_4girls_floor=0.70,
        roster_char_name_floor=0.25,
        roster_upper_body_max=0.35,
        roster_mv_enabled=True,
        diagram_arrow_floor=0.35,
        diagram_simple_bg_floor=0.30,
        silhouette_floor=0.50,
        silhouette_simple_bg_floor=0.40,
        silhouette_blank_eyes_floor=0.25,
        silhouette_require_both=False,
        siglip_ignored_keys=set(),
        siglip_fluff_keep_ratio=0.55,
        siglip_best_keep_ratio=0.75,
        siglip_fluff_sum_floor=0.38,
        cg_override_irl_max=0.55,
        cg_override_photo_bg_max=0.25,
        cg_override_subj_min=0.88,
        cg_override_tags_min=12,
        cg_override_allow_keep_sum=False,
        no_humans_floor=0.25,
        min_confident_tags=8,
        min_subject_conf=0.55,
        min_keep_sum=0.30,
    )


def _build_truefluff_profile() -> TriageProfile:
    """Returns the CPU-only Stage 2 deterministic profile (no MD5/GPU/sidecars; bucketed -truefluff)."""
    return TriageProfile(
        name="truefluff",
        bucket_rejects=True,
        use_truefluff=True,
        comic_to_fluff_bucket=True,
        skip_stage1=True,
        skip_stage3=True,
        write_keep_sidecars=False,
        write_reject_sidecars=False,
        dedup_downscales=True,
    )


BUILTIN_PROFILES = {
    "strict": _build_strict_profile,
    "loose": _build_loose_profile,
    "truefluff": _build_truefluff_profile,
}

_STRICT_PROFILE_SINGLETON = _build_strict_profile()
_PROFILE_FIELD_NAMES = {f.name for f in fields(TriageProfile) if f.name != "name"}


def resolve_triage_profile(
    profile_name: str,
    toml_profiles: dict[str, object] | None = None,
    *,
    bucket_override: bool | None = None,
    dedup_override: bool | None = None,
) -> TriageProfile:
    """Resolves a built-in or TOML-defined [triage.profiles.<name>] profile (with extends support)."""
    target = (profile_name or "strict").strip().lower()
    raw_profiles = {
        str(k).strip().lower(): v for k, v in (toml_profiles or {}).items() if isinstance(v, dict)
    }

    chain: list[tuple[str, dict[str, object]]] = []
    seen: set[str] = set()
    curr = target
    base_builtin = "strict"

    while curr:
        if curr in seen:
            raise ValueError(f"Circular 'extends' chain detected in triage profile '{curr}'.")
        seen.add(curr)

        if curr in raw_profiles:
            override = raw_profiles[curr]
            chain.append((curr, override))
            ext = str(override.get("extends") or "").strip().lower()
            if ext:
                curr = ext
                continue
            if curr in BUILTIN_PROFILES:
                base_builtin = curr
            break

        if curr in BUILTIN_PROFILES:
            base_builtin = curr
            break

        available = sorted(set(BUILTIN_PROFILES) | set(raw_profiles))
        raise ValueError(
            f"Unknown triage profile '{curr}'. Available profiles: {', '.join(available)}"
        )

    profile = BUILTIN_PROFILES[base_builtin]()
    profile.name = target

    for layer_name, layer in reversed(chain):
        for raw_key, val in layer.items():
            key = str(raw_key).strip().replace("-", "_")
            if key in _PROFILE_CLI_KEYS:
                continue
            if key not in _PROFILE_FIELD_NAMES:
                print(
                    f"[WARNING] Unknown key '{raw_key}' in [triage.profiles.{layer_name}] (ignored)."
                )
                continue

            cur_val = getattr(profile, key)
            if isinstance(cur_val, dict):
                if isinstance(val, dict):
                    merged_dict = dict(cur_val)
                    for tag_k, floor_v in val.items():
                        tag_clean = str(tag_k).strip().lower()
                        if floor_v is False or floor_v is None:
                            merged_dict.pop(tag_clean, None)
                        else:
                            f_val = float(floor_v)
                            if f_val <= 0.0:
                                merged_dict.pop(tag_clean, None)
                            else:
                                merged_dict[tag_clean] = f_val
                    setattr(profile, key, merged_dict)
            elif isinstance(cur_val, set):
                if isinstance(val, (list, tuple, set)):
                    setattr(profile, key, {str(x).strip().lower() for x in val if str(x).strip()})
            elif isinstance(cur_val, bool):
                setattr(profile, key, bool(val))
            elif isinstance(cur_val, int):
                setattr(profile, key, int(val))
            elif isinstance(cur_val, float):
                setattr(profile, key, float(val))

    if bucket_override is not None:
        profile.bucket_rejects = bucket_override
    if dedup_override is not None:
        profile.dedup_downscales = dedup_override

    return profile


def _sanitize_bucket_name(raw: str) -> str:
    """Normalizes a reason prefix or Danbooru tag (e.g. 'photo_(medium)') into a safe folder name."""
    cleaned = raw.strip().lower().replace("(", "").replace(")", "")
    cleaned = _BUCKET_CLEAN_RE.sub("_", cleaned).strip("_")
    return cleaned or "other"


def _resolve_bucket(verdict: "TriageVerdict") -> str:
    """Derives the bucket folder name directly from the leading token of verdict.reason."""
    token = verdict.reason.strip().split(" ", 1)[0]
    return _sanitize_bucket_name(token)


def _best_tag_hit(
    raw_gens: dict[str, float],
    floors: dict[str, float],
) -> tuple[str, float] | None:
    """Returns the highest-confidence (tag, score) meeting its floor, or None."""
    hits = [(t, raw_gens[t]) for t, floor in floors.items() if raw_gens.get(t, 0.0) >= floor]
    if not hits:
        return None
    return max(hits, key=lambda kv: kv[1])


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
    truefluff_dir: Path | None = None,
) -> list[Path]:
    """Recursively lists media files via os.scandir without dereferencing symlinks."""
    excluded = [fluff_dir.resolve(), comic_dir.resolve()]
    if truefluff_dir is not None:
        excluded.append(truefluff_dir.resolve())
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
                        if any(p_abs.is_relative_to(ex) for ex in excluded):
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


def _run_mine_reso_fluff(
    base_dir: Path,
    fluff_dir: Path,
    comic_dir: Path,
    threads: int,
    truefluff_dir: Path | None = None,
) -> None:
    """Read-only scan that reports downscaled duplicate resolutions and longest-side caps."""
    raw_images = _scan_dir_media_no_deref(base_dir, IMAGE_EXTS, fluff_dir, comic_dir, truefluff_dir)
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
    category: str  # 'KEEP', 'COMIC', 'FLUFF', or 'TRUEFLUFF'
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
    *,
    truefluff_dir: Path | None = None,
) -> tuple[int, int]:
    """Streaming os.scandir restore from -truefluff/-fluff/-comic (flat or bucketed) back to base_dir.

    When delete_triage_sidecars is False, '# Verdict:' sidecars are moved back and preserved
    so --retriage can re-evaluate rules without re-running GPU inference.
    """
    allowed_exts = IMAGE_EXTS | VIDEO_EXTS
    restored_files = 0
    restored_dirs = 0
    removed_sidecars = 0

    def _move_fast(src: str, dst: str) -> None:
        try:
            os.replace(src, dst)
        except OSError:
            shutil.move(src, dst)

    side_dirs: list[Path] = []
    for cand in (truefluff_dir, fluff_dir, comic_dir):
        if cand is not None and cand != base_dir and cand not in side_dirs and cand.is_dir():
            side_dirs.append(cand)

    with tqdm.tqdm(desc="Restoring files", unit="file", leave=False) as pbar:

        def _restore_dir(src_dir: Path, dst_dir: Path, *, allow_dir_rename: bool) -> None:
            nonlocal restored_files, restored_dirs, removed_sidecars

            if allow_dir_rename and not delete_triage_sidecars and not os.path.exists(dst_dir):
                os.makedirs(dst_dir.parent, exist_ok=True)
                try:
                    os.rename(src_dir, dst_dir)
                    restored_dirs += 1
                    pbar.set_postfix(whole_dirs=restored_dirs, refresh=False)
                    return
                except OSError:
                    pass

            made_dst = False
            try:
                with os.scandir(src_dir) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            _restore_dir(
                                Path(entry.path),
                                dst_dir / entry.name,
                                allow_dir_rename=True,
                            )
                            continue
                        if not (entry.is_file(follow_symlinks=False) or entry.is_symlink()):
                            continue

                        ext = os.path.splitext(entry.name)[1].lower()
                        if ext in allowed_exts:
                            if not made_dst:
                                os.makedirs(dst_dir, exist_ok=True)
                                made_dst = True
                            _move_fast(entry.path, os.path.join(dst_dir, entry.name))
                            restored_files += 1
                            pbar.update(1)
                        elif ext == ".txt":
                            if delete_triage_sidecars and _is_triage_sidecar(Path(entry.path)):
                                os.unlink(entry.path)
                                removed_sidecars += 1
                            else:
                                if not made_dst:
                                    os.makedirs(dst_dir, exist_ok=True)
                                    made_dst = True
                                _move_fast(entry.path, os.path.join(dst_dir, entry.name))
                                pbar.update(1)
            except OSError:
                return

            with suppress(OSError):
                os.rmdir(src_dir)

        for side_dir in side_dirs:
            is_bucketed = (side_dir / LAYOUT_MARKER).is_file() or (
                side_dir / LEGACY_LAYOUT_MARKER
            ).is_file()
            for meta_name in (
                LAYOUT_MARKER,
                LEGACY_LAYOUT_MARKER,
                "triage.log",
                "triage_summary.log",
                "existing_fluff.log",
            ):
                with suppress(OSError):
                    os.unlink(side_dir / meta_name)

            if is_bucketed:
                with os.scandir(side_dir) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            _restore_dir(Path(entry.path), base_dir, allow_dir_rename=False)
                        elif entry.is_file(follow_symlinks=False) or entry.is_symlink():
                            ext = os.path.splitext(entry.name)[1].lower()
                            if ext in allowed_exts:
                                _move_fast(entry.path, os.path.join(base_dir, entry.name))
                                restored_files += 1
                                pbar.update(1)
                            elif ext == ".txt":
                                if delete_triage_sidecars and _is_triage_sidecar(Path(entry.path)):
                                    os.unlink(entry.path)
                                    removed_sidecars += 1
                                else:
                                    _move_fast(entry.path, os.path.join(base_dir, entry.name))
                                    pbar.update(1)
                with suppress(OSError):
                    os.rmdir(side_dir)
            else:
                _restore_dir(side_dir, base_dir, allow_dir_rename=False)

    if restored_dirs:
        print(f"  -> Instant-moved {restored_dirs:,} whole directory tree(s) via os.rename().")

    if delete_triage_sidecars:
        stack = [base_dir]
        while stack:
            cur = stack.pop()
            try:
                with os.scandir(cur) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        elif (
                            entry.is_file(follow_symlinks=False)
                            and entry.name.lower().endswith(".txt")
                            and _is_triage_sidecar(Path(entry.path))
                        ):
                            os.unlink(entry.path)
                            removed_sidecars += 1
            except OSError:
                continue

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
    *,
    truefluff_dir: Path | None = None,
    threads: int | None = None,
) -> tuple[list[Path], set[Path]]:
    """Single-pass os.scandir candidate collector with parallel '# Verdict:' checks and progress bars."""
    if not target_dir or not target_dir.is_dir():
        return [], set()

    excluded = [fluff_dir.resolve(), comic_dir.resolve()]
    if truefluff_dir is not None:
        excluded.append(truefluff_dir.resolve())

    worker_threads = threads or max(1, (os.cpu_count() or 1) // 2)
    candidates: list[Path] = []
    to_check_sidecar: list[tuple[Path, Path]] = []
    multi_stems: set[Path] = set()
    stack = [target_dir]

    with tqdm.tqdm(desc="Scanning media", unit="file", leave=False) as pbar:
        while stack:
            cur = stack.pop()
            dir_media: list[tuple[Path, str]] = []
            dir_txts: set[str] = set()
            try:
                with os.scandir(cur) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            if entry.name == "thumbnails":
                                continue
                            p = Path(entry.path)
                            p_abs = abs_no_follow(p)
                            if any(p_abs.is_relative_to(ex) for ex in excluded):
                                continue
                            stack.append(p)
                            continue

                        if not entry.is_file(follow_symlinks=False) and (
                            not entry.is_symlink() or not os.path.isfile(entry.path)
                        ):
                            continue

                        stem, ext = os.path.splitext(entry.name)
                        ext_low = ext.lower()
                        if ext_low == ".txt":
                            dir_txts.add(entry.name)
                        elif ext_low in allowed_exts:
                            dir_media.append((Path(entry.path), stem))
            except OSError:
                continue

            if not dir_media:
                continue

            pbar.update(len(dir_media))
            stem_counts = Counter(stem for _, stem in dir_media)
            dir_multi = {stem for stem, cnt in stem_counts.items() if cnt > 1}
            for stem in dir_multi:
                multi_stems.add(cur / stem)

            for f, stem in dir_media:
                has_sibling = stem in dir_multi
                full_name = f"{f.name}.txt"
                stem_name = f"{stem}.txt"

                if full_name in dir_txts:
                    if include_triage_sidecars:
                        to_check_sidecar.append((f, f.with_name(full_name)))
                elif not has_sibling and stem_name in dir_txts:
                    if include_triage_sidecars:
                        to_check_sidecar.append((f, f.with_name(stem_name)))
                else:
                    candidates.append(f)

    if to_check_sidecar:

        def _check_one(item: tuple[Path, Path]) -> Path | None:
            media_p, txt_p = item
            return media_p if _is_triage_sidecar(txt_p) else None

        with ThreadPoolExecutor(max_workers=worker_threads) as pool:
            for matched in tqdm.tqdm(
                pool.map(_check_one, to_check_sidecar, chunksize=128),
                total=len(to_check_sidecar),
                desc="Checking sidecars",
                unit="file",
                leave=False,
            ):
                if matched is not None:
                    candidates.append(matched)

    return sort_paths_by_disk_order(candidates), multi_stems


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
    *,
    check_corrupt: bool = True,
    check_reso_fluff: bool = True,
    check_thumb_fluff: bool = True,
    check_min_long_side: bool = True,
    check_min_size: bool = True,
    check_aspect_ratio: bool = True,
    check_exif: bool = True,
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
        if check_corrupt:
            return (
                TriageVerdict(file_path, "FLUFF", "Stage 2 (Geometry)", "corrupt_or_unreadable"),
                1.0,
            )
        return None, 1.0

    w_over_h = width / height
    shortest = min(width, height)
    longest = max(width, height)
    ratio = longest / shortest
    is_image = file_path.suffix.lower() in IMAGE_EXTS
    is_reso_protected = bool(reso_protect and (width, height) in reso_protect)

    if not is_reso_protected:
        if check_reso_fluff and any(
            abs(width - rw) <= 2 and abs(height - rh) <= 2 for rw, rh in reso_fluff
        ):
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"matched_reso_fluff ({width}x{height})",
                ),
                w_over_h,
            )

        if check_thumb_fluff and thumb_fluff and is_image and longest in thumb_fluff:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"matched_thumb_fluff ({width}x{height}, longest={longest}px)",
                ),
                w_over_h,
            )

        if check_min_long_side and min_long_side > 0 and is_image and longest < min_long_side:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Resolution)",
                    f"small_longest_side ({width}x{height}, longest={longest}px < {min_long_side}px)",
                ),
                w_over_h,
            )

        if check_min_size and min_size > 0 and shortest < min_size:
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Geometry)",
                    f"small_dimensions ({width}x{height}, shortest={shortest}px < {min_size}px)",
                ),
                w_over_h,
            )

        if check_aspect_ratio and (ratio > max_ratio or w_over_h >= 2.65):
            return (
                TriageVerdict(
                    file_path,
                    "FLUFF",
                    "Stage 2 (Geometry)",
                    f"banner_or_extreme_aspect_ratio ({width}x{height}, w/h={w_over_h:.2f})",
                ),
                w_over_h,
            )

    if check_exif and camera_info:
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
    *,
    profile: TriageProfile | None = None,
    allow_shortcircuit: bool = True,
) -> tuple[TriageVerdict | None, dict[str, float]]:
    """Computes averaged SigLIP scores and optionally short-circuits decisive Stage 3A fluff."""
    avg_siglip = {
        k: sum(f[k] for f in siglip_frames) / len(siglip_frames) for k in siglip_frames[0]
    }
    sorted_siglip = dict(sorted(avg_siglip.items(), key=lambda kv: kv[1], reverse=True))
    if not allow_shortcircuit:
        return None, sorted_siglip

    prof = profile or _STRICT_PROFILE_SINGLETON
    best_keep_key = max(SIGLIP_KEEP_PROMPTS, key=lambda k: avg_siglip[k])
    best_keep_val = avg_siglip[best_keep_key]
    keep_sum = sum(avg_siglip[k] for k in SIGLIP_KEEP_PROMPTS)

    best_comic_key = max(SIGLIP_COMIC_PROMPTS, key=lambda k: avg_siglip[k])
    best_comic_val = avg_siglip[best_comic_key]

    best_fluff_key = max(SIGLIP_FLUFF_PROMPTS, key=lambda k: avg_siglip[k])
    best_fluff_val = avg_siglip[best_fluff_key]
    fluff_sum = sum(avg_siglip[k] for k in SIGLIP_FLUFF_PROMPTS)

    if best_fluff_val <= best_keep_val or best_fluff_val <= best_comic_val:
        return None, sorted_siglip

    if best_fluff_key in SIGLIP_REALISM_KEYS:
        triggered = (
            prof.s3a_realism_shortcircuit
            and fluff_sum >= prof.s3a_realism_fluff_sum
            and best_fluff_val >= prof.s3a_realism_best
        )
    else:
        triggered = fluff_sum >= prof.s3a_fluff_sum

    if triggered:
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


def _classify_stage3b_conservative(
    src_path: Path,
    sorted_siglip: dict[str, float],
    raw_chars: dict[str, float],
    raw_gens: dict[str, float],
    raw_ratings: dict[str, float],
    import_tags: list[str],
    gen_threshold: float,
) -> TriageVerdict:
    """Conservative DB-safe Stage 3B classifier used by triage-db."""
    best_keep_key = max(SIGLIP_KEEP_PROMPTS, key=lambda k: sorted_siglip[k])
    best_keep_val = sorted_siglip[best_keep_key]
    keep_sum = sum(sorted_siglip[k] for k in SIGLIP_KEEP_PROMPTS)

    best_fluff_key = max(SIGLIP_FLUFF_PROMPTS, key=lambda k: sorted_siglip[k])
    best_fluff_val = sorted_siglip[best_fluff_key]
    fluff_sum = sum(sorted_siglip[k] for k in SIGLIP_FLUFF_PROMPTS)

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

    has_face_anchor = any(raw_gens.get(t, 0.0) >= gen_threshold for t in VISIBLE_FACE_ANCHOR_TAGS)
    subject_conf = max((raw_gens.get(t, 0.0) for t in CORE_SUBJECT_TAGS), default=0.0)
    confident_gen_count = sum(1 for v in raw_gens.values() if v >= gen_threshold)
    photo_bg_conf = raw_gens.get("photo_background", 0.0)
    is_fake_ui_art = any(raw_gens.get(t, 0.0) >= 0.15 for t in FAKE_SCREENSHOT_TAGS)

    real_fluff_hits = [
        (t, raw_gens[t]) for t in EVA_REAL_FLUFF_TAGS if raw_gens.get(t, 0.0) >= 0.45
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

    if not is_fake_ui_art and subject_conf < 0.60 and not has_face_anchor:
        ui_fluff_hits = [
            (t, raw_gens[t]) for t in EVA_UI_FLUFF_TAGS if raw_gens.get(t, 0.0) >= 0.55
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
    if (
        not is_censored_cg
        and fig_conf >= 0.50
        and (has_photo_signal or sorted_siglip.get("doll_or_figurine", 0.0) >= 0.50)
    ):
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

    max_text_lang = max((raw_gens.get(t, 0.0) for t in TEXT_LANG_TAGS), default=0.0)
    if (
        not is_fake_ui_art
        and sorted_siglip.get("promo_or_price_sheet", 0.0) >= 0.40
        and max_text_lang >= 0.75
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

    is_drawn_ui_override = (
        best_fluff_key in {"ui_screenshot", "social_media_or_chat", "game_roster_or_menu"}
        and not has_photo_signal
        and photo_bg_conf < 0.50
        and (
            is_fake_ui_art
            or (subject_conf >= 0.75 and (has_face_anchor or confident_gen_count >= 10))
        )
    )
    if (
        fluff_sum >= 0.75
        and best_fluff_val >= 0.50
        and best_fluff_val > best_keep_val
        and best_fluff_key not in SIGLIP_REALISM_KEYS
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

    no_humans_conf = raw_gens.get("no_humans", 0.0)
    if confident_gen_count < 3 and subject_conf < 0.25 and keep_sum < 0.30:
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
    profile: TriageProfile | None = None,
) -> TriageVerdict:
    """Applies EVA02 + SigLIP rules using the active TriageProfile (or conservative DB-safe rules)."""
    if conservative:
        return _classify_stage3b_conservative(
            src_path,
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
            gen_threshold,
        )

    prof = profile or _STRICT_PROFILE_SINGLETON
    tag_buckets = prof.bucket_rejects

    best_keep_key = max(SIGLIP_KEEP_PROMPTS, key=lambda k: sorted_siglip[k])
    best_keep_val = sorted_siglip[best_keep_key]
    keep_sum = sum(sorted_siglip[k] for k in SIGLIP_KEEP_PROMPTS)

    best_comic_val = max(sorted_siglip[k] for k in SIGLIP_COMIC_PROMPTS)

    best_fluff_key = max(SIGLIP_FLUFF_PROMPTS, key=lambda k: sorted_siglip[k])
    best_fluff_val = sorted_siglip[best_fluff_key]
    fluff_sum = sum(sorted_siglip[k] for k in SIGLIP_FLUFF_PROMPTS)

    irl_score = sorted_siglip.get("irl_photo", 0.0)
    doll_score = sorted_siglip.get("doll_or_figurine", 0.0)
    merch_score = sorted_siglip.get("merch_on_desk", 0.0)
    promo_score = sorted_siglip.get("promo_or_price_sheet", 0.0)
    max_real_siglip = max(irl_score, doll_score, merch_score)

    has_face_anchor = any(raw_gens.get(t, 0.0) >= gen_threshold for t in VISIBLE_FACE_ANCHOR_TAGS)
    subject_conf = max((raw_gens.get(t, 0.0) for t in CORE_SUBJECT_TAGS), default=0.0)
    confident_gen_count = sum(1 for v in raw_gens.values() if v >= gen_threshold)
    photo_bg_conf = raw_gens.get("photo_background", 0.0)
    realistic_conf = raw_gens.get("realistic", 0.0)
    is_fake_ui_art = any(raw_gens.get(t, 0.0) >= 0.15 for t in FAKE_SCREENSHOT_TAGS)
    max_text_lang = max((raw_gens.get(t, 0.0) for t in TEXT_LANG_TAGS), default=0.0)

    def _verdict(category: str, stage: str, reason: str) -> TriageVerdict:
        return TriageVerdict(
            src_path,
            category,
            stage,
            reason,
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # 1. Reference Sheet Protection
    is_ref_sheet = (
        raw_gens.get("reference_sheet", 0.0) >= prof.ref_sheet_eva_floor
        or sorted_siglip.get("reference_sheet", 0.0) >= prof.ref_sheet_siglip_floor
    )
    has_ref_disqualifier = (
        promo_score >= prof.ref_sheet_promo_max
        or fluff_sum >= prof.ref_sheet_fluff_sum_max
        or (
            prof.ref_sheet_block_real_hard
            and _best_tag_hit(raw_gens, prof.real_hard_floors) is not None
        )
    )
    if is_ref_sheet and not has_ref_disqualifier:
        return _verdict(
            "KEEP",
            "Stage 3B (RefSheet)",
            f"reference_sheet (siglip={sorted_siglip.get('reference_sheet', 0.0):.2f}, eva={raw_gens.get('reference_sheet', 0.0):.2f})",
        )

    # 2. Comic / 4koma / Manga Routing
    danbooru_comic_conf = max((raw_gens.get(t, 0.0) for t in COMIC_DANBOORU_TAGS), default=0.0)
    comic_blocker_conf = max((raw_gens.get(t, 0.0) for t in COMIC_BLOCKER_TAGS), default=0.0)
    has_dialogue = (
        raw_gens.get("speech_bubble", 0.0) >= prof.comic_dialogue_floor
        or raw_gens.get("thought_bubble", 0.0) >= prof.comic_dialogue_floor
    )
    has_comic_layout = (
        raw_gens.get("multiple_views", 0.0) >= prof.comic_layout_mv_floor
        or raw_gens.get("monochrome", 0.0) >= prof.comic_layout_mono_floor
        or raw_gens.get("greyscale", 0.0) >= prof.comic_layout_mono_floor
    )
    if comic_blocker_conf < prof.comic_blocker_max and (
        danbooru_comic_conf >= prof.comic_eva_floor
        or (
            best_comic_val >= prof.comic_siglip_floor
            and best_comic_val >= best_keep_val * prof.comic_siglip_keep_ratio
        )
        or (
            has_dialogue
            and (danbooru_comic_conf >= prof.comic_dialogue_eva_floor or has_comic_layout)
        )
    ):
        if prof.comic_to_fluff_bucket:
            return _verdict(
                "FLUFF",
                "Stage 3B (Comic)",
                f"comic (eva_comic={danbooru_comic_conf:.2f}, siglip_comic={best_comic_val:.2f})",
            )
        return _verdict(
            "COMIC",
            "Stage 3B (Comic)",
            f"comic_or_manga (eva_comic={danbooru_comic_conf:.2f}, siglip_comic={best_comic_val:.2f})",
        )

    # 3. Realism, Photos, Cosplay, Merch & Figures
    if hit := _best_tag_hit(raw_gens, prof.real_hard_floors):
        tag, conf = hit
        if tag_buckets:
            return _verdict(
                "FLUFF", "Stage 3B (Realism)", f"{tag} ({tag}={conf:.2f}, irl={irl_score:.2f})"
            )
        return _verdict("FLUFF", "Stage 3B (EVA02)", f"eva_fluff_tag ({tag}={conf:.2f})")

    if realistic_conf >= prof.realistic_direct_floor or (
        realistic_conf >= prof.realistic_context_floor
        and (
            max_real_siglip >= 0.18
            or photo_bg_conf >= 0.18
            or raw_gens.get("photo_(medium)", 0.0) >= 0.08
            or raw_gens.get("cosplay", 0.0) >= 0.12
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Realism)",
            f"realistic (realistic={realistic_conf:.2f}, irl={irl_score:.2f}, photo_bg={photo_bg_conf:.2f})",
        )

    if prof.photo_bg_require_weak_subject:
        photo_bg_hit = photo_bg_conf >= prof.photo_bg_direct_floor and (
            subject_conf < 0.45 or (keep_sum < 0.15 and not has_face_anchor)
        )
    else:
        photo_bg_hit = photo_bg_conf >= prof.photo_bg_direct_floor or (
            photo_bg_conf >= prof.photo_bg_context_floor
            and (max_real_siglip >= 0.15 or realistic_conf >= 0.15 or keep_sum < 0.55)
        )
    if photo_bg_hit:
        if tag_buckets:
            return _verdict(
                "FLUFF",
                "Stage 3B (Realism)",
                f"photo_background (photo_background={photo_bg_conf:.2f}, subj={subject_conf:.2f}, irl={irl_score:.2f})",
            )
        return _verdict(
            "FLUFF",
            "Stage 3B (EVA02)",
            f"eva_photo_fluff (photo_background={photo_bg_conf:.2f}, subj={subject_conf:.2f})",
        )

    has_real_context = (
        max_real_siglip >= 0.18
        or photo_bg_conf >= 0.18
        or realistic_conf >= 0.20
        or raw_gens.get("photo_(medium)", 0.0) >= 0.08
        or raw_gens.get("real_life", 0.0) >= 0.10
        or raw_gens.get("photorealistic", 0.0) >= 0.12
    )

    cosplay_conf = raw_gens.get("cosplay", 0.0)
    if cosplay_conf >= prof.cosplay_context_floor and has_real_context:
        return _verdict(
            "FLUFF",
            "Stage 3B (Realism)",
            f"cosplay (cosplay={cosplay_conf:.2f}, irl={irl_score:.2f}, realistic={realistic_conf:.2f})",
        )

    if prof.real_object_floors and has_real_context:
        obj_hits = [
            (t, raw_gens[t])
            for t in prof.real_object_floors
            if raw_gens.get(t, 0.0) >= prof.real_object_context_floor
        ]
        if obj_hits:
            obj_tag, obj_conf = max(obj_hits, key=lambda kv: kv[1])
            return _verdict(
                "FLUFF",
                "Stage 3B (Realism)",
                f"{obj_tag} ({obj_tag}={obj_conf:.2f}, real_siglip={max_real_siglip:.2f})",
            )

    fig_conf = raw_gens.get("figure", 0.0)
    is_bar_censored = raw_gens.get("bar_censor", 0.0) >= 0.30
    is_censored_cg = (
        is_bar_censored
        or raw_gens.get("mosaic_censoring", 0.0) >= 0.35
        or raw_gens.get("censored", 0.0) >= 0.50
    )
    if prof.photo_signal_strict:
        has_photo_signal = (
            raw_gens.get("photo_(medium)", 0.0) >= 0.15
            or raw_gens.get("real_life", 0.0) >= 0.15
            or cosplay_conf >= 0.30
            or realistic_conf >= 0.35
            or raw_gens.get("photorealistic", 0.0) >= 0.25
        )
    else:
        has_photo_signal = (
            raw_gens.get("photo_(medium)", 0.0) >= 0.10
            or raw_gens.get("real_life", 0.0) >= 0.10
            or cosplay_conf >= 0.18
            or realistic_conf >= 0.22
            or raw_gens.get("photorealistic", 0.0) >= 0.15
        )
    fig_siglip_score = max_real_siglip if prof.figure_use_all_real_siglip else doll_score
    if (
        not is_censored_cg
        and fig_conf >= prof.figure_floor
        and (
            fig_conf >= prof.figure_direct_floor
            or has_photo_signal
            or fig_siglip_score >= prof.figure_siglip_floor
        )
    ):
        if tag_buckets:
            return _verdict(
                "FLUFF",
                "Stage 3B (Realism)",
                f"figure (figure={fig_conf:.2f}, doll={doll_score:.2f}, irl={irl_score:.2f})",
            )
        return _verdict(
            "FLUFF",
            "Stage 3B (EVA02)",
            f"eva_figure_fluff (figure={fig_conf:.2f}, doll={doll_score:.2f})",
        )

    # 4. Memes, Parodies, Fake Screenshots & Edits
    if prof.meme_parody_floors and (hit := _best_tag_hit(raw_gens, prof.meme_parody_floors)):
        tag, conf = hit
        return _verdict("FLUFF", "Stage 3B (Meme/Parody)", f"{tag} ({tag}={conf:.2f})")

    # 5. UI, Screenshots & Soft UI Fluff
    if (not prof.protect_fake_ui or not is_fake_ui_art) and (
        hit := _best_tag_hit(raw_gens, prof.ui_floors)
    ):
        tag, conf = hit
        if tag_buckets:
            return _verdict("FLUFF", "Stage 3B (UI)", f"{tag} ({tag}={conf:.2f})")
        return _verdict("FLUFF", "Stage 3B (EVA02)", f"eva_fluff_tag ({tag}={conf:.2f})")

    if prof.soft_ui_tags:
        soft_floor = prof.soft_ui_floor_high if keep_sum >= 0.85 else prof.soft_ui_floor_base
        soft_hits = [
            (t, raw_gens[t]) for t in prof.soft_ui_tags if raw_gens.get(t, 0.0) >= soft_floor
        ]
        if soft_hits:
            tag, conf = max(soft_hits, key=lambda kv: kv[1])
            if tag_buckets:
                return _verdict("FLUFF", "Stage 3B (SoftUI)", f"{tag} ({tag}={conf:.2f})")
            return _verdict("FLUFF", "Stage 3B (EVA02)", f"eva_soft_fluff_tag ({tag}={conf:.2f})")

    # 6. Schedule/Promo Banners & Text-Heavy Images
    if (
        (not prof.protect_fake_ui or not is_fake_ui_art)
        and promo_score >= prof.promo_siglip_floor
        and max_text_lang >= prof.promo_text_floor
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Schedule/Promo)",
            f"schedule_or_promo_banner (promo={promo_score:.2f}, text={max_text_lang:.2f})",
        )

    if prof.text_heavy_enabled:
        comm_req = raw_gens.get("commentary_request", 0.0)
        trans_req = raw_gens.get("translation_request", 0.0)
        if (
            (
                max_text_lang >= prof.text_heavy_lang_floor
                and (
                    raw_gens.get("text_focus", 0.0) >= 0.12
                    or raw_gens.get("speech_bubble", 0.0) >= 0.18
                    or raw_gens.get("thought_bubble", 0.0) >= 0.18
                    or raw_gens.get("simple_background", 0.0) >= 0.45
                    or raw_gens.get("white_background", 0.0) >= 0.50
                    or comm_req >= 0.20
                    or trans_req >= 0.22
                    or subject_conf < 0.75
                )
            )
            or (
                max_text_lang >= prof.text_heavy_sparse_lang_floor
                and confident_gen_count < prof.text_heavy_sparse_max_tags
            )
            or comm_req >= prof.text_heavy_comm_floor
            or trans_req >= prof.text_heavy_trans_floor
        ):
            return _verdict(
                "FLUFF",
                "Stage 3B (Text)",
                f"text_heavy (text={max_text_lang:.2f}, text_focus={raw_gens.get('text_focus', 0.0):.2f}, tags={confident_gen_count})",
            )

    # 7. Sketches, WIPs, Lineart & Monochrome
    if prof.draft_floors and (hit := _best_tag_hit(raw_gens, prof.draft_floors)):
        tag, conf = hit
        if tag_buckets:
            return _verdict("FLUFF", "Stage 3B (Draft)", f"{tag} ({tag}={conf:.2f})")
        return _verdict("FLUFF", "Stage 3B (EVA02)", f"eva_sketch_fluff ({tag}={conf:.2f})")

    # 8. Crops, Banners, Roster Grids, Diagrams & Silhouettes
    head_out_conf = raw_gens.get("head_out_of_frame", 0.0)
    if (
        not has_face_anchor and head_out_conf >= prof.head_out_no_face_floor
    ) or head_out_conf >= prof.head_out_any_floor:
        return _verdict(
            "FLUFF",
            "Stage 3B (Crop)",
            f"disembodied_crop (head_out_of_frame={head_out_conf:.2f}, face_anchor={has_face_anchor})",
        )

    if prof.crop_tag_floors and (hit := _best_tag_hit(raw_gens, prof.crop_tag_floors)):
        tag, conf = hit
        return _verdict("FLUFF", "Stage 3B (Crop)", f"{tag} ({tag}={conf:.2f})")

    body_framing_conf = max(
        raw_gens.get("upper_body", 0.0),
        raw_gens.get("full_body", 0.0),
        raw_gens.get("cowboy_shot", 0.0),
        raw_gens.get("lower_body", 0.0),
    )

    if raw_gens.get("checkered_background", 0.0) >= prof.png_grid_bg_floor and (
        (
            raw_gens.get("portrait", 0.0) >= prof.png_grid_portrait_floor
            and body_framing_conf < prof.png_grid_body_max
        )
        if prof.png_grid_require_portrait
        else (
            raw_gens.get("portrait", 0.0) >= prof.png_grid_portrait_floor
            or body_framing_conf < prof.png_grid_body_max
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Crop)",
            f"png_grid_head_crop (checkered_bg={raw_gens.get('checkered_background', 0.0):.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
        )

    if (
        aspect_ratio >= prof.wide_header_ratio
        and raw_gens.get("portrait", 0.0) >= prof.wide_header_portrait_floor
        and body_framing_conf < prof.wide_header_body_max
        and (
            not prof.wide_header_require_bg_or_closeup
            or raw_gens.get("simple_background", 0.0) >= 0.50
            or raw_gens.get("close-up", 0.0) >= 0.20
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Crop)",
            f"wide_header_face_crop (w/h={aspect_ratio:.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
        )

    if (
        prof.closeup_crop_enabled
        and (raw_gens.get("close-up", 0.0) >= 0.55 or raw_gens.get("portrait", 0.0) >= 0.60)
        and body_framing_conf < 0.20
        and (
            aspect_ratio >= 1.50
            or aspect_ratio <= 0.55
            or raw_gens.get("simple_background", 0.0) >= 0.55
            or raw_gens.get("out_of_frame", 0.0) >= 0.35
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Crop)",
            f"closeup_crop (close-up={raw_gens.get('close-up', 0.0):.2f}, portrait={raw_gens.get('portrait', 0.0):.2f}, w/h={aspect_ratio:.2f})",
        )

    if (
        (
            raw_gens.get("6+girls", 0.0) >= prof.roster_6plus_floor
            and raw_gens.get("6+boys", 0.0) >= prof.roster_6plus_floor
        )
        or (
            raw_gens.get("4girls", 0.0) >= prof.roster_4girls_floor
            and raw_gens.get("character_name", 0.0) >= prof.roster_char_name_floor
            and raw_gens.get("upper_body", 0.0) < prof.roster_upper_body_max
        )
        or (
            prof.roster_mv_enabled
            and raw_gens.get("multiple_views", 0.0) >= 0.55
            and raw_gens.get("character_name", 0.0) >= 0.30
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (RosterGrid)",
            f"character_roster_or_icon_grid (4girls={raw_gens.get('4girls', 0.0):.2f}, 6+girls={raw_gens.get('6+girls', 0.0):.2f})",
        )

    if (
        raw_gens.get("arrow_(symbol)", 0.0) >= prof.diagram_arrow_floor
        and raw_gens.get("simple_background", 0.0) >= prof.diagram_simple_bg_floor
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Diagram)",
            f"diagram_or_comparison_arrows (arrow={raw_gens.get('arrow_(symbol)', 0.0):.2f})",
        )

    if raw_gens.get("silhouette", 0.0) >= prof.silhouette_floor and (
        (
            raw_gens.get("simple_background", 0.0) >= prof.silhouette_simple_bg_floor
            and raw_gens.get("blank_eyes", 0.0) >= prof.silhouette_blank_eyes_floor
        )
        if prof.silhouette_require_both
        else (
            raw_gens.get("simple_background", 0.0) >= prof.silhouette_simple_bg_floor
            or raw_gens.get("blank_eyes", 0.0) >= prof.silhouette_blank_eyes_floor
        )
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Silhouette)",
            f"silhouette_doodle (silhouette={raw_gens.get('silhouette', 0.0):.2f}, blank_eyes={raw_gens.get('blank_eyes', 0.0):.2f})",
        )

    # 9. SigLIP Combined Fluff vs Keep Balance
    has_stylized_art_signal = (
        has_face_anchor
        or raw_gens.get("chromatic_aberration", 0.0) >= 0.20
        or raw_gens.get("anime_coloring", 0.0) >= 0.25
        or raw_gens.get("flat_color", 0.0) >= 0.30
        or (prof.cg_override_allow_keep_sum and keep_sum >= 0.08)
    )
    is_strong_cg_override = best_fluff_key == "irl_photo" and (
        is_bar_censored
        or (
            best_fluff_val < prof.cg_override_irl_max
            and not has_photo_signal
            and photo_bg_conf < prof.cg_override_photo_bg_max
            and subject_conf >= prof.cg_override_subj_min
            and confident_gen_count >= prof.cg_override_tags_min
            and has_stylized_art_signal
        )
    )
    is_drawn_ui_override = (
        prof.protect_fake_ui
        and best_fluff_key in {"ui_screenshot", "social_media_or_chat", "game_roster_or_menu"}
        and not has_photo_signal
        and photo_bg_conf < 0.50
        and is_fake_ui_art
    )
    siglip_fluff_triggered = (
        fluff_sum >= keep_sum * prof.siglip_fluff_keep_ratio
        or best_fluff_val >= best_keep_val * prof.siglip_best_keep_ratio
        or fluff_sum >= prof.siglip_fluff_sum_floor
    )
    if (
        siglip_fluff_triggered
        and best_fluff_key not in prof.siglip_ignored_keys
        and not is_strong_cg_override
        and not is_drawn_ui_override
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (SigLIP)",
            f"{best_fluff_key} ({best_fluff_key}={best_fluff_val:.2f}, fluff_sum={fluff_sum:.2f} vs keep_sum={keep_sum:.2f})",
        )

    # 10. Minimum Booru Subject & Feature Density Gate
    no_humans_conf = raw_gens.get("no_humans", 0.0)
    if (
        no_humans_conf >= prof.no_humans_floor
        and raw_gens.get("furry", 0.0) < 0.35
        and raw_gens.get("pokemon_(creature)", 0.0) < 0.35
        and raw_gens.get("digimon_(creature)", 0.0) < 0.35
    ):
        reason_lbl = "no_humans" if tag_buckets else "weak_booru_subject"
        return _verdict(
            "FLUFF",
            "Stage 3B (Density)",
            f"{reason_lbl} (no_humans={no_humans_conf:.2f}, subj={subject_conf:.2f}, tags={confident_gen_count})",
        )

    if (
        confident_gen_count < prof.min_confident_tags
        or subject_conf < prof.min_subject_conf
        or (prof.min_keep_sum > 0.0 and keep_sum < prof.min_keep_sum)
    ):
        return _verdict(
            "FLUFF",
            "Stage 3B (Density)",
            f"weak_booru_subject (subj={subject_conf:.2f}, tags={confident_gen_count}, keep_sum={keep_sum:.2f})",
        )

    return _verdict(
        "KEEP",
        "Stage 3B (SigLIP+EVA02)",
        f"{best_keep_key} ({best_keep_key}={best_keep_val:.2f}, subj={subject_conf:.2f}, tags={confident_gen_count})",
    )


def _write_unified_sidecar(
    target_media_path: Path,
    verdict: TriageVerdict,
    *,
    use_full_name: bool = False,
    profile_name: str = "",
) -> None:
    """Writes the unified sidecar with commented diagnostic headers and the clean import tag line."""
    prof_tag = f"[{profile_name}] " if profile_name else ""
    lines: list[str] = [
        f"# Verdict: {prof_tag}{verdict.category} | {verdict.stage} | {verdict.reason}",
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
    """Attaches existing Shimmie2 post ID, annotates rejected reasons, and shields KEEP AI tags."""
    if existing_id is None:
        return verdict
    verdict.existing_shimmie_id = existing_id
    if verdict.category in {"TRUEFLUFF", "FLUFF", "COMIC"}:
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


def _ensure_layout_marker(side_dir: Path, marked_dirs: set[Path]) -> None:
    """Writes .triage_bucketed_layout once inside a bucketed output root."""
    if side_dir in marked_dirs:
        return
    side_dir.mkdir(parents=True, exist_ok=True)
    marker = side_dir / LAYOUT_MARKER
    if not marker.exists():
        marker.write_text("bucketed_v1\n", encoding="utf-8")
    marked_dirs.add(side_dir)


def _route_file_and_sidecar(
    verdict: TriageVerdict,
    base_dir: Path,
    fluff_dir: Path,
    comic_dir: Path,
    *,
    truefluff_dir: Path | None = None,
    bucket_rejects: bool = False,
    marked_dirs: set[Path] | None = None,
    has_sibling: bool = False,
    profile_name: str = "",
    write_keep_sidecars: bool = True,
    write_reject_sidecars: bool = True,
) -> str:
    """Moves rejected/comic files to their mirrored (or bucketed) side-directories and writes sidecars."""
    src_path = verdict.file_path
    if not (src_path.exists() or src_path.is_symlink()):
        return ""

    if verdict.category == "KEEP":
        if write_keep_sidecars:
            _write_unified_sidecar(
                src_path, verdict, use_full_name=has_sibling, profile_name=profile_name
            )
        return ""

    if verdict.category == "TRUEFLUFF":
        dest_root = truefluff_dir if truefluff_dir is not None else fluff_dir
    elif verdict.category == "COMIC":
        dest_root = comic_dir
    else:
        dest_root = fluff_dir

    rel_path = _safe_rel_path(src_path, base_dir)
    if bucket_rejects:
        bucket = _resolve_bucket(verdict)
        if marked_dirs is not None:
            _ensure_layout_marker(dest_root, marked_dirs)
        dst_path = dest_root / bucket / rel_path
    else:
        bucket = ""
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

    if write_reject_sidecars:
        _write_unified_sidecar(
            dst_path, verdict, use_full_name=use_full_name, profile_name=profile_name
        )
    return bucket


class _StreamingTriageLogger:
    """Streams triage verdicts and existing-DB hits directly to disk for O(1) RAM on multi-million runs."""

    def __init__(
        self,
        base_dir: Path,
        fluff_dir: Path,
        comic_dir: Path,
        truefluff_dir: Path | None,
        profile: TriageProfile,
        total_scanned: int,
        dry_run: bool,
    ) -> None:
        self.base_dir = base_dir
        self.fluff_dir = fluff_dir
        self.comic_dir = comic_dir
        self.truefluff_dir = truefluff_dir
        self.profile = profile
        self.total_scanned = total_scanned
        self.dry_run = dry_run

        log_root = (
            truefluff_dir
            if (profile.use_truefluff and profile.skip_stage3 and truefluff_dir is not None)
            else fluff_dir
        )
        self.log_path = (base_dir / "triage_dry_run.log") if dry_run else (log_root / "triage.log")
        self.summary_path = (
            (base_dir / "triage_summary_dry_run.log")
            if dry_run
            else (log_root / "triage_summary.log")
        )
        self.existing_log_path = (
            (base_dir / "existing_fluff_dry_run.log")
            if dry_run
            else (log_root / "existing_fluff.log")
        )

        self.kept_s1 = 0
        self.kept_s2 = 0
        self.kept_s3 = 0
        self.comics = 0
        self.truefluff_buckets: Counter[str] = Counter()
        self.fluff_buckets: Counter[str] = Counter()
        self.existing_truefluff = 0
        self.existing_fluff = 0
        self.existing_comic = 0

        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_f: TextIO = self.log_path.open("w", encoding="utf-8")
        self._existing_f: TextIO | None = None
        self._written_since_flush = 0

        mode_str = "DRY RUN (No files moved or sidecars written)" if dry_run else "LIVE RUN"
        self._log_f.write(
            f"=== SHIMMIE2 TRIAGE STREAMING REPORT (profile={profile.name}, {mode_str}) ===\n"
        )
        self._log_f.write(f"Source Directory:       {base_dir}\n")
        if profile.use_truefluff and truefluff_dir is not None:
            self._log_f.write(f"TrueFluff Destination:  {truefluff_dir}\n")
        if not profile.comic_to_fluff_bucket and not profile.skip_stage3:
            self._log_f.write(f"Comic Destination:      {comic_dir}\n")
        if not (profile.use_truefluff and profile.skip_stage3):
            self._log_f.write(f"Fluff Destination:      {fluff_dir}\n")
        self._log_f.write(f"Total Files Scanned:    {total_scanned:,}\n\n")

    def record(self, verdict: TriageVerdict, md5: str = "") -> None:
        """Updates counters and streams one verdict line to disk."""
        rel = _safe_rel_path(verdict.file_path, self.base_dir)
        bucket = ""
        if verdict.category == "KEEP":
            if verdict.stage.startswith("Stage 1"):
                self.kept_s1 += 1
            elif verdict.stage.startswith("Stage 2"):
                self.kept_s2 += 1
            else:
                self.kept_s3 += 1
        elif verdict.category == "COMIC":
            self.comics += 1
            if self.profile.bucket_rejects:
                bucket = _resolve_bucket(verdict)
        elif verdict.category == "TRUEFLUFF":
            bucket = _resolve_bucket(verdict)
            self.truefluff_buckets[bucket] += 1
        else:
            bucket = _resolve_bucket(verdict)
            self.fluff_buckets[bucket] += 1

        top_sig = ", ".join(f"{k}={v:.2f}" for k, v in list(verdict.siglip_scores.items())[:3])
        top_eva = ", ".join(f"{k}={v:.2f}" for k, v in list(verdict.raw_gen_tags.items())[:6])
        sig_part = f" | SigLIP: [{top_sig}]" if top_sig else ""
        eva_part = f" | EVA02: [{top_eva}]" if top_eva else ""
        bucket_part = f"/{bucket}" if (bucket and self.profile.bucket_rejects) else ""

        self._log_f.write(
            f"[{verdict.category}{bucket_part}] {rel} | {verdict.stage} | "
            f"{verdict.reason}{sig_part}{eva_part}\n"
        )

        if verdict.existing_shimmie_id is not None and verdict.category in {
            "TRUEFLUFF",
            "FLUFF",
            "COMIC",
        }:
            if verdict.category == "TRUEFLUFF":
                self.existing_truefluff += 1
            elif verdict.category == "COMIC":
                self.existing_comic += 1
            else:
                self.existing_fluff += 1
            if self._existing_f is None:
                self.existing_log_path.parent.mkdir(parents=True, exist_ok=True)
                self._existing_f = self.existing_log_path.open("w", encoding="utf-8")
                mode_str = "DRY RUN" if self.dry_run else "LIVE RUN"
                self._existing_f.write(
                    f"=== EXISTING SHIMMIE2 POSTS FLAGGED BY TRIAGE (profile={self.profile.name}, {mode_str}) ===\n"
                )
                self._existing_f.write(f"Source Directory: {self.base_dir}\n\n")
            self._existing_f.write(
                f"[{verdict.category}{bucket_part}] ID: {verdict.existing_shimmie_id} | "
                f"Hash: {md5} | {rel} | {verdict.stage} | {verdict.reason}{sig_part}{eva_part}\n"
            )

        self._written_since_flush += 1
        if self._written_since_flush >= 1000:
            self._log_f.flush()
            if self._existing_f is not None:
                self._existing_f.flush()
            self._written_since_flush = 0

    def close_and_write_summary(self) -> None:
        """Flushes streaming logs and writes the summary and bucket breakdown."""
        truefluff_total = sum(self.truefluff_buckets.values())
        fluff_total = sum(self.fluff_buckets.values())

        summary_lines = [
            f"=== TRIAGE SUMMARY (profile={self.profile.name}) ===",
            f"Source Directory:       {self.base_dir}",
        ]
        if self.profile.use_truefluff and self.truefluff_dir is not None:
            summary_lines.append(f"TrueFluff Destination:  {self.truefluff_dir}")
        if not self.profile.comic_to_fluff_bucket and not self.profile.skip_stage3:
            summary_lines.append(f"Comic Destination:      {self.comic_dir}")
        if not (self.profile.use_truefluff and self.profile.skip_stage3) or fluff_total:
            summary_lines.append(f"Fluff Destination:      {self.fluff_dir}")
        summary_lines.append(f"Total Files Scanned:    {self.total_scanned:,}")
        if not self.profile.skip_stage1 or self.kept_s1:
            summary_lines.append(f"Kept (Stage 1 MD5):     {self.kept_s1:,}")
        if self.profile.skip_stage3 or self.kept_s2:
            summary_lines.append(f"Kept (Stage 2 Pass):    {self.kept_s2:,}")
        if not self.profile.skip_stage3 or self.kept_s3:
            summary_lines.append(f"Kept (Stage 3 Art):     {self.kept_s3:,}")
        if not self.profile.comic_to_fluff_bucket and (not self.profile.skip_stage3 or self.comics):
            summary_lines.append(
                f"Routed to Comic:        {self.comics:,} ({self.existing_comic:,} already in Shimmie2)"
            )
        if self.profile.use_truefluff or truefluff_total:
            summary_lines.append(
                f"Routed to TrueFluff:    {truefluff_total:,} ({self.existing_truefluff:,} already in Shimmie2)"
            )
        if not (self.profile.use_truefluff and self.profile.skip_stage3) or fluff_total:
            summary_lines.append(
                f"Routed to Fluff:        {fluff_total:,} ({self.existing_fluff:,} already in Shimmie2)"
            )
        summary_lines.append("")
        if self.truefluff_buckets:
            summary_lines.append(f"=== TRUEFLUFF BUCKETS ({truefluff_total:,} files) ===")
            for b_name, cnt in self.truefluff_buckets.most_common():
                summary_lines.append(f"  {b_name:<34s} : {cnt:,}")
            summary_lines.append("")
        if self.fluff_buckets:
            label = "FLUFF BUCKETS" if self.profile.bucket_rejects else "FLUFF REASONS"
            summary_lines.append(f"=== {label} ({fluff_total:,} files) ===")
            for b_name, cnt in self.fluff_buckets.most_common():
                summary_lines.append(f"  {b_name:<34s} : {cnt:,}")
            summary_lines.append("")

        summary_text = "\n".join(summary_lines)
        self._log_f.write("\n" + summary_text)
        self._log_f.close()
        if self._existing_f is not None:
            self._existing_f.close()

        self.summary_path.parent.mkdir(parents=True, exist_ok=True)
        self.summary_path.write_text(summary_text, encoding="utf-8")

        print(f"\n[INFO] Streaming report written to {self.log_path.resolve()}")
        print(f"[INFO] Summary written to          {self.summary_path.resolve()}")
        if self.existing_truefluff or self.existing_fluff or self.existing_comic:
            print(f"[INFO] Existing DB fluff log:      {self.existing_log_path.resolve()}")


def run_triage(args) -> None:
    """Main CLI entry point for triage."""
    base_dir = Path(args.path).resolve()
    if not base_dir.is_dir():
        print(f"[ERROR] Target directory not found: {base_dir}")
        return

    if getattr(args, "truefluff", False):
        raw_profile_name = "truefluff"
    elif getattr(args, "fluffy", False):
        raw_profile_name = "loose"
    else:
        raw_profile_name = getattr(args, "profile", "strict")
    try:
        profile = resolve_triage_profile(
            str(raw_profile_name or "strict"),
            getattr(args, "toml_profiles", None),
            bucket_override=getattr(args, "bucket_rejects", None),
            dedup_override=getattr(args, "dedup_downscales", None),
        )
    except ValueError as exc:
        print(f"[ERROR] {exc}")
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
    truefluff_dir = (
        Path(args.truefluff_dir).resolve()
        if getattr(args, "truefluff_dir", None)
        else base_dir.with_name(f"{base_dir.name}-truefluff")
    )

    if getattr(args, "mine_reso_fluff", False):
        _run_mine_reso_fluff(
            base_dir, fluff_dir, comic_dir, args.threads, truefluff_dir=truefluff_dir
        )
        return

    is_full_reset = bool(getattr(args, "full_reset", False))
    is_full_retriage = bool(getattr(args, "full_retriage", False))
    is_soft_reset = bool(getattr(args, "reset", False))
    is_fast_retriage = bool(getattr(args, "retriage", False))

    if is_full_reset or is_full_retriage:
        print("[*] Full reset: restoring moved files and deleting '# Verdict:' sidecars...")
        restored, removed_txt = _reset_triage_state(
            base_dir,
            fluff_dir,
            comic_dir,
            delete_triage_sidecars=True,
            truefluff_dir=truefluff_dir,
        )
        print(
            f"  -> Restored {restored:,} moved files and removed {removed_txt:,} triage (# Verdict:) sidecars.\n"
        )
        if is_full_reset:
            return
    elif is_soft_reset or is_fast_retriage:
        print("[*] Soft reset: restoring moved files while retaining '# Verdict:' sidecars...")
        restored, _ = _reset_triage_state(
            base_dir,
            fluff_dir,
            comic_dir,
            delete_triage_sidecars=False,
            truefluff_dir=truefluff_dir,
        )
        print(f"  -> Restored {restored:,} moved files (triage sidecars retained).\n")
        if is_soft_reset:
            return

    thumb_only_paths = _load_thumbnail_only_paths(base_dir)
    protect_thumbs = bool(getattr(args, "protect_thumbs", False))
    protected_thumbs = thumb_only_paths if protect_thumbs else set()
    allow_s3a_shortcircuit = not bool(getattr(args, "no_stage3a_shortcircuit", False))
    hard_fluff_category = "TRUEFLUFF" if profile.use_truefluff else "FLUFF"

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
        truefluff_dir=truefluff_dir,
        threads=args.threads,
    )
    if not candidates:
        print("[✓] No untagged candidate media files found to triage.")
        return

    def _is_multi(path: Path) -> bool:
        return path.with_suffix("") in multi_stems

    bucket_suffix = "/<bucket>/..." if profile.bucket_rejects else ""
    print(f"=== Content Identification & Triage (profile: {profile.name}) ===")
    print(f"📁  Source Path:      {base_dir}")
    if profile.use_truefluff:
        print(f"🔥  TrueFluff Root:   {truefluff_dir}{bucket_suffix}")
    if not profile.comic_to_fluff_bucket and not profile.skip_stage3:
        print(f"📚  Comic Side-Dir:   {comic_dir}{bucket_suffix}")
    if not (profile.use_truefluff and profile.skip_stage3):
        print(f"🗑️  Fluff Side-Dir:   {fluff_dir}{bucket_suffix}")
    skipped_stages = [
        lbl
        for lbl, flag in (
            ("Stage 1 (MD5)", profile.skip_stage1),
            ("Stage 2 (Deterministic)", profile.skip_stage2),
            ("Stage 3 (GPU AI)", profile.skip_stage3),
        )
        if flag
    ]
    if skipped_stages:
        print(f"⏭️  Skipped Stages:   {', '.join(skipped_stages)}")
    if not profile.write_keep_sidecars or not profile.write_reject_sidecars:
        print(
            f"📝  Sidecars:         keep={profile.write_keep_sidecars}, "
            f"reject={profile.write_reject_sidecars}"
        )
    if is_fast_retriage:
        print("⚡  Mode:             Fast Retriage (re-evaluating cached sidecar scores)")
    if not allow_s3a_shortcircuit and not profile.skip_stage3:
        print(
            "🔬  Stage 3A:         Short-circuit disabled (full EVA02 tagging on all Stage 3 files)"
        )
    if thumb_only_paths:
        if protect_thumbs:
            print(
                f"🛡️  Thumb-Only Mode:  PROTECT ({len(thumb_only_paths):,} thumbnail_only preview(s))"
            )
        else:
            dest_lbl = "-truefluff" if profile.use_truefluff else "-fluff"
            print(
                f"🗑️  Thumb-Only Mode:  {hard_fluff_category} ({len(thumb_only_paths):,} thumbnail_only preview(s) -> {dest_lbl})"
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

    marked_dirs: set[Path] = set()
    existing_md5_by_path: dict[Path, str] = {}
    existing_shimmie_by_path: dict[Path, int] = {}
    cached_reused = 0

    logger = _StreamingTriageLogger(
        base_dir,
        fluff_dir,
        comic_dir,
        truefluff_dir if profile.use_truefluff else None,
        profile,
        len(candidates),
        args.dry_run,
    )

    def _emit(verdict: TriageVerdict) -> None:
        _annotate_existing_verdict(verdict, existing_shimmie_by_path.get(verdict.file_path))
        if not args.dry_run:
            _route_file_and_sidecar(
                verdict,
                base_dir,
                fluff_dir,
                comic_dir,
                truefluff_dir=truefluff_dir if profile.use_truefluff else None,
                bucket_rejects=profile.bucket_rejects,
                marked_dirs=marked_dirs,
                has_sibling=_is_multi(verdict.file_path),
                profile_name=profile.name,
                write_keep_sidecars=profile.write_keep_sidecars,
                write_reject_sidecars=profile.write_reject_sidecars,
            )
        logger.record(verdict, md5=existing_md5_by_path.get(verdict.file_path, ""))

    try:
        # --- Stage 1: Fast Bulk MD5-Only Lookup (Zero Image Decoding) ---
        if ignore_existing or profile.skip_stage1:
            why_s1 = (
                "--ignore-existing"
                if ignore_existing
                else f"profile '{profile.name}' (skip_stage1=true)"
            )
            print(
                f"[Stage 1/3] Skipped ({why_s1}): all {len(candidates):,} files advancing to Stage 2."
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
                existing_id = existing_shimmie_ids.get(md5_low)
                if existing_id is not None:
                    existing_shimmie_by_path[f_path] = existing_id
                    existing_md5_by_path[f_path] = md5_low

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
                    if not args.dry_run:
                        _route_file_and_sidecar(
                            v_s1,
                            base_dir,
                            fluff_dir,
                            comic_dir,
                            truefluff_dir=truefluff_dir if profile.use_truefluff else None,
                            bucket_rejects=profile.bucket_rejects,
                            marked_dirs=marked_dirs,
                            has_sibling=_is_multi(f_path),
                            profile_name=profile.name,
                            write_keep_sidecars=profile.write_keep_sidecars,
                            write_reject_sidecars=profile.write_reject_sidecars,
                        )
                    logger.record(v_s1, md5=md5_low)
                else:
                    if existing_id is not None:
                        untrusted_existing_cnt += 1
                    stage2_candidates.append(f_path)

            print(
                f"  -> Stage 1 complete: {logger.kept_s1:,} trusted MD5s kept in-place, "
                f"{len(stage2_candidates):,} advancing to Stage 2 "
                f"({untrusted_existing_cnt:,} sparse/untrusted existing Shimmie2 posts included)."
            )

        # --- Stage 2: Single-Open Header Geometry, Fixed Resolution & Camera EXIF ---
        stage3_candidates: list[Path] = []
        if stage2_candidates and profile.skip_stage2 and not is_fast_retriage:
            print(
                f"\n[Stage 2/3] Skipped by profile '{profile.name}' (skip_stage2=true): "
                f"{len(stage2_candidates):,} file(s) advancing."
            )
            stage3_candidates = list(stage2_candidates)
        elif stage2_candidates:
            thumb_fluffed = 0
            if (
                not profile.skip_stage2
                and profile.check_thumb_only
                and thumb_only_paths
                and not protect_thumbs
            ):
                remaining_s2: list[Path] = []
                for f_path in stage2_candidates:
                    if os.path.abspath(f_path) in thumb_only_paths:
                        cached = (
                            _parse_triage_sidecar(f_path, has_sibling=_is_multi(f_path))
                            if is_fast_retriage
                            else None
                        )
                        _emit(
                            TriageVerdict(
                                f_path,
                                hard_fluff_category,
                                "Stage 2 (Thumbnail)",
                                "thumbnail_only_preview",
                                cached.siglip_scores if cached else {},
                                cached.raw_char_tags if cached else {},
                                cached.raw_gen_tags if cached else {},
                                cached.raw_ratings if cached else {},
                                cached.import_tags if cached else [],
                            )
                        )
                        thumb_fluffed += 1
                    else:
                        remaining_s2.append(f_path)
                stage2_candidates = remaining_s2
                if thumb_fluffed:
                    dest_lbl = "-truefluff" if profile.use_truefluff else "-fluff"
                    print(
                        f"\n[Stage 2/3] Routed {thumb_fluffed:,} thumbnail_only preview(s) to {dest_lbl} "
                        "(pass --protect-thumbs to keep them)."
                    )

            downscale_map: dict[Path, tuple[tuple[int, int], Path, tuple[int, int], int]] = {}
            if not profile.skip_stage2 and profile.dedup_downscales and stage2_candidates:
                print("\n[Stage 2/3] Hashing images for downscaled duplicate detection...")
                master_pool = [
                    f
                    for f in candidates
                    if f.suffix.lower() in IMAGE_EXTS
                    and (
                        protect_thumbs
                        or not profile.check_thumb_only
                        or os.path.abspath(f) not in thumb_only_paths
                    )
                ]
                downscale_map = _find_downscaled_duplicates(master_pool, args.threads)

            run_header_checks = not profile.skip_stage2 and any(
                (
                    profile.check_corrupt,
                    profile.check_reso_fluff and bool(reso_fluff),
                    profile.check_thumb_fluff and bool(thumb_fluff),
                    profile.check_min_long_side and min_long_side > 0,
                    profile.check_min_size and args.min_size > 0,
                    profile.check_aspect_ratio,
                    profile.check_exif,
                )
            )

            if stage2_candidates:
                if run_header_checks:
                    print("\n[Stage 2/3] Running single-open Stage 2 checks...")

                def _s2_worker(f: Path):
                    if run_header_checks:
                        s2_verdict, ar = _evaluate_stage2_file(
                            f,
                            args.min_size,
                            args.max_ratio,
                            reso_fluff,
                            thumb_fluff=thumb_fluff,
                            min_long_side=min_long_side,
                            reso_protect=reso_protect,
                            check_corrupt=profile.check_corrupt,
                            check_reso_fluff=profile.check_reso_fluff,
                            check_thumb_fluff=profile.check_thumb_fluff,
                            check_min_long_side=profile.check_min_long_side,
                            check_min_size=profile.check_min_size,
                            check_aspect_ratio=profile.check_aspect_ratio,
                            check_exif=profile.check_exif,
                        )
                    else:
                        s2_verdict, ar = None, 1.0
                    cached_sidecar = (
                        _parse_triage_sidecar(f, has_sibling=_is_multi(f))
                        if is_fast_retriage
                        else None
                    )
                    return f, s2_verdict, ar, cached_sidecar

                with ThreadPoolExecutor(max_workers=args.threads) as pool:
                    s2_iter = pool.map(_s2_worker, stage2_candidates, chunksize=64)
                    for f_path, verdict, aspect_ratio, cached in tqdm.tqdm(
                        s2_iter, total=len(stage2_candidates), desc="Pre-filtering", leave=False
                    ):
                        is_protected = os.path.abspath(f_path) in protected_thumbs

                        if verdict is not None and (
                            verdict.reason == "corrupt_or_unreadable"
                            or verdict.stage in {"Stage 2 (Resolution)", "Stage 2 (EXIF)"}
                            or not is_protected
                        ):
                            verdict.category = hard_fluff_category
                            if cached is not None:
                                verdict.siglip_scores = cached.siglip_scores
                                verdict.raw_char_tags = cached.raw_char_tags
                                verdict.raw_gen_tags = cached.raw_gen_tags
                                verdict.raw_ratings = cached.raw_ratings
                                verdict.import_tags = cached.import_tags
                            _emit(verdict)
                            continue

                        if hit := downscale_map.get(f_path):
                            (sw, sh), master_p, (lw, lh), dist = hit
                            _emit(
                                TriageVerdict(
                                    f_path,
                                    hard_fluff_category,
                                    "Stage 2 (Downscale)",
                                    f"downscaled_duplicate ({sw}x{sh} < {lw}x{lh}, dhash={dist}, master={master_p.name})",
                                    cached.siglip_scores if cached else {},
                                    cached.raw_char_tags if cached else {},
                                    cached.raw_gen_tags if cached else {},
                                    cached.raw_ratings if cached else {},
                                    cached.import_tags if cached else [],
                                )
                            )
                            continue

                        # Fast retriage: re-evaluate cached SigLIP + EVA02 sidecar scores on CPU
                        if not profile.skip_stage3 and cached is not None and cached.siglip_scores:
                            has_eva = bool(
                                cached.raw_gen_tags or cached.raw_char_tags or cached.raw_ratings
                            )
                            if has_eva:
                                sorted_sig = dict(
                                    sorted(
                                        cached.siglip_scores.items(),
                                        key=lambda kv: kv[1],
                                        reverse=True,
                                    )
                                )
                                cached_v = _classify_stage3b_verdict(
                                    f_path,
                                    sorted_sig,
                                    cached.raw_char_tags,
                                    cached.raw_gen_tags,
                                    cached.raw_ratings,
                                    cached.import_tags,
                                    args.gen_threshold,
                                    aspect_ratio=aspect_ratio,
                                    profile=profile,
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
                                _emit(cached_v)
                                cached_reused += 1
                                continue

                            fluff_v, _ = _check_stage3a_siglip_fluff(
                                f_path,
                                [cached.siglip_scores],
                                profile=profile,
                                allow_shortcircuit=allow_s3a_shortcircuit,
                            )
                            if fluff_v is not None and not is_protected:
                                _emit(fluff_v)
                                cached_reused += 1
                                continue

                        stage3_candidates.append(f_path)

            s2_rejected = thumb_fluffed + (
                len(stage2_candidates) - len(stage3_candidates) - cached_reused
            )
            dest_lbl = "-truefluff" if profile.use_truefluff else "fluff"
            if profile.skip_stage3:
                print(
                    f"  -> Stage 2 complete: {s2_rejected:,} routed to {dest_lbl}, "
                    f"{len(stage3_candidates):,} surviving file(s) kept in-place (skip_stage3=true)."
                )
            else:
                print(
                    f"  -> Stage 2 complete: {s2_rejected:,} routed to {dest_lbl}, "
                    f"{cached_reused:,} re-evaluated from cached sidecars, "
                    f"{len(stage3_candidates):,} advancing to GPU Stage 3."
                )

        # --- Stage 3: Cascaded SigLIP (3A) -> EVA02 (3B) ---
        if stage3_candidates and profile.skip_stage3:
            for f_path in stage3_candidates:
                _emit(
                    TriageVerdict(
                        f_path,
                        "KEEP",
                        "Stage 2 (Pass)",
                        "passed_stage2 (skip_stage3=true)",
                    )
                )
        elif stage3_candidates:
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
                            _emit(
                                TriageVerdict(
                                    f_path,
                                    hard_fluff_category,
                                    "Stage 3 (Decode)",
                                    "unreadable_media",
                                )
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
                        fluff_verdict, sorted_siglip = _check_stage3a_siglip_fluff(
                            f_path,
                            f_siglip,
                            profile=profile,
                            allow_shortcircuit=allow_s3a_shortcircuit,
                        )
                        if (
                            fluff_verdict is not None
                            and os.path.abspath(f_path) not in protected_thumbs
                        ):
                            _emit(fluff_verdict)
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
                            profile=profile,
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
                        _emit(verdict)
    finally:
        logger.close_and_write_summary()

    tf_cnt = sum(logger.truefluff_buckets.values())
    fl_cnt = sum(logger.fluff_buckets.values())
    action_word = "Classified" if args.dry_run else "Routed"
    existing_total = logger.existing_truefluff + logger.existing_fluff
    existing_note = f" ({existing_total:,} already in Shimmie2)" if existing_total else ""

    total_kept = logger.kept_s1 + logger.kept_s2 + logger.kept_s3
    if profile.skip_stage3 and profile.use_truefluff:
        print(
            f"\n[✓] Triage complete (profile={profile.name}, {action_word}): "
            f"Kept {total_kept:,} in-place | "
            f"TrueFluff: {tf_cnt:,} ({len(logger.truefluff_buckets)} buckets){existing_note}"
        )
        if logger.truefluff_buckets:
            top_tf = ", ".join(f"{k}={v:,}" for k, v in logger.truefluff_buckets.most_common(8))
            print(f"    Top TrueFluff: {top_tf}")
    elif profile.use_truefluff:
        print(
            f"\n[✓] Triage complete (profile={profile.name}, {action_word}): "
            f"Kept {total_kept:,} ({logger.kept_s1:,} MD5 + {logger.kept_s2 + logger.kept_s3:,} Art) | "
            f"TrueFluff: {tf_cnt:,} ({len(logger.truefluff_buckets)} buckets) | "
            f"Fluff: {fl_cnt:,} ({len(logger.fluff_buckets)} buckets){existing_note}"
        )
        if logger.truefluff_buckets:
            top_tf = ", ".join(f"{k}={v:,}" for k, v in logger.truefluff_buckets.most_common(8))
            print(f"    Top TrueFluff: {top_tf}")
        if logger.fluff_buckets:
            top_fl = ", ".join(f"{k}={v:,}" for k, v in logger.fluff_buckets.most_common(12))
            print(f"    Top Fluff:     {top_fl}")
    else:
        print(
            f"\n[✓] Triage complete (profile={profile.name}, {action_word}): "
            f"Kept {total_kept:,} ({logger.kept_s1:,} MD5 + {logger.kept_s2 + logger.kept_s3:,} Art) | "
            f"Comics: {logger.comics:,} | Fluff: {fl_cnt:,}{existing_note}"
        )
