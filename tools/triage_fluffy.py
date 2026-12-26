"""Loose multi-bucket content triage: routes deterministic rejects to <dir>-truefluff/<bucket>/
and looser AI/tag rejects to <dir>-fluff/<bucket>/ while retaining original subpath structure.
"""

import os
import re
import shutil
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from typing import TextIO

import numpy as np
import tqdm
from PIL import Image

from functions.ai_tagger import prep_tagger_pad_uint8, resolve_torch_device
from functions.common import (
    CACHE_PATH,
    IMAGE_EXTS,
    VIDEO_EXTS,
    abs_no_follow,
    sort_paths_by_disk_order,
)
from functions.db_cache import get_shimmie_db_credentials, load_rating_weights
from functions.tags_curation import load_tag_groups_metadata
from tools.triage import (
    COMIC_BLOCKER_TAGS,
    COMIC_DANBOORU_TAGS,
    CORE_SUBJECT_TAGS,
    SIGLIP_COMIC_PROMPTS,
    SIGLIP_FLUFF_PROMPTS,
    SIGLIP_KEEP_PROMPTS,
    TEXT_LANG_TAGS,
    VISIBLE_FACE_ANCHOR_TAGS,
    DualTriageEngine,
    TriageVerdict,
    _build_import_tags_and_raw_maps,
    _decode_and_prep_siglip,
    _evaluate_stage2_file,
    _find_downscaled_duplicates,
    _get_cached_tagged_hashes,
    _get_shimmie_stage1_info,
    _has_same_stem_media_sibling,
    _is_triage_sidecar,
    _load_thumbnail_only_paths,
    _parse_reso_list,
    _parse_thumb_fluff,
    _parse_triage_sidecar,
    _run_mine_reso_fluff,
    _safe_rel_path,
    _shield_import_tags,
    _write_unified_sidecar,
)

LAYOUT_MARKER = ".triage_fluffy_layout"
_BUCKET_CLEAN_RE = re.compile(r"[^a-z0-9_-]+")

# ==========================================
# Loosened Tag Tables (tag -> confidence floor)
# ==========================================
FLUFFY_REAL_HARD_FLOORS: dict[str, float] = {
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

FLUFFY_REAL_OBJECT_FLOORS: dict[str, float] = {
    "plush_toy": 0.35,
    "doll": 0.35,
    "keychain": 0.35,
    "sticker": 0.35,
}

FLUFFY_MEME_PARODY_FLOORS: dict[str, float] = {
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

FLUFFY_UI_FLOORS: dict[str, float] = {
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

FLUFFY_SOFT_UI_TAGS = {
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

FLUFFY_DRAFT_FLOORS: dict[str, float] = {
    "sketch": 0.45,
    "unfinished": 0.45,
    "wip": 0.55,
    "lineart": 0.60,
    "monochrome": 0.65,
    "greyscale": 0.65,
}

FLUFFY_CROP_TAG_FLOORS: dict[str, float] = {
    "eyes_only": 0.35,
    "cropped": 0.45,
    "cropped_torso": 0.45,
    "cropped_head": 0.45,
    "cropped_legs": 0.50,
    "cropped_arms": 0.50,
    "cropped_shoulders": 0.50,
}

SIGLIP_REALISM_KEYS = {"irl_photo", "doll_or_figurine", "merch_on_desk"}


def _sanitize_bucket_name(raw: str) -> str:
    """Normalizes a reason prefix or Danbooru tag (e.g. 'photo_(medium)') into a safe folder name."""
    cleaned = raw.strip().lower().replace("(", "").replace(")", "")
    cleaned = _BUCKET_CLEAN_RE.sub("_", cleaned).strip("_")
    return cleaned or "other"


def _resolve_bucket(verdict: TriageVerdict) -> str:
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


def _annotate_fluffy_verdict(verdict: TriageVerdict, existing_id: int | None) -> TriageVerdict:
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


def _check_fluffy_stage3a_siglip(
    src_path: Path,
    siglip_frames: list[dict[str, float]],
    *,
    allow_shortcircuit: bool = True,
) -> tuple[TriageVerdict | None, dict[str, float]]:
    """Computes averaged SigLIP scores and optionally short-circuits decisive Stage 3A fluff."""
    avg_siglip = {
        k: sum(f[k] for f in siglip_frames) / len(siglip_frames) for k in siglip_frames[0]
    }
    sorted_siglip = dict(sorted(avg_siglip.items(), key=lambda kv: kv[1], reverse=True))
    if not allow_shortcircuit:
        return None, sorted_siglip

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

    is_realism_hit = best_fluff_key in SIGLIP_REALISM_KEYS
    triggered = (
        (fluff_sum >= 0.78 and best_fluff_val >= 0.65) if is_realism_hit else (fluff_sum >= 0.58)
    )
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


def _classify_fluffy_stage3b(
    src_path: Path,
    sorted_siglip: dict[str, float],
    raw_chars: dict[str, float],
    raw_gens: dict[str, float],
    raw_ratings: dict[str, float],
    import_tags: list[str],
    gen_threshold: float,
    aspect_ratio: float = 1.0,
) -> TriageVerdict:
    """Applies loosened EVA02 + SigLIP rules returning KEEP or bucketed FLUFF verdicts."""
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
    max_text_lang = max((raw_gens.get(t, 0.0) for t in TEXT_LANG_TAGS), default=0.0)

    def _fluff(stage: str, reason: str) -> TriageVerdict:
        return TriageVerdict(
            src_path,
            "FLUFF",
            stage,
            reason,
            sorted_siglip,
            raw_chars,
            raw_gens,
            raw_ratings,
            import_tags,
        )

    # 1. Reference Sheet Protection (tighter guard so price sheets / IRL photos don't hide behind it)
    is_ref_sheet = (
        raw_gens.get("reference_sheet", 0.0) >= 0.35
        or sorted_siglip.get("reference_sheet", 0.0) >= 0.35
    )
    has_ref_disqualifier = (
        promo_score >= 0.20
        or fluff_sum >= 0.45
        or _best_tag_hit(raw_gens, FLUFFY_REAL_HARD_FLOORS) is not None
    )
    if is_ref_sheet and not has_ref_disqualifier:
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

    # 2. Comic / 4koma / Manga -> <dir>-fluff/comic/
    danbooru_comic_conf = max((raw_gens.get(t, 0.0) for t in COMIC_DANBOORU_TAGS), default=0.0)
    comic_blocker_conf = max((raw_gens.get(t, 0.0) for t in COMIC_BLOCKER_TAGS), default=0.0)
    has_dialogue = (
        raw_gens.get("speech_bubble", 0.0) >= 0.22 or raw_gens.get("thought_bubble", 0.0) >= 0.22
    )
    has_comic_layout = (
        raw_gens.get("multiple_views", 0.0) >= 0.22
        or raw_gens.get("monochrome", 0.0) >= 0.30
        or raw_gens.get("greyscale", 0.0) >= 0.30
    )
    if comic_blocker_conf < 0.25 and (
        danbooru_comic_conf >= 0.24
        or (best_comic_val >= 0.28 and best_comic_val >= best_keep_val * 0.55)
        or (has_dialogue and (danbooru_comic_conf >= 0.12 or has_comic_layout))
    ):
        return _fluff(
            "Stage 3B (Comic)",
            f"comic (eva_comic={danbooru_comic_conf:.2f}, siglip_comic={best_comic_val:.2f})",
        )

    # 3. Realism, Photos, Cosplay, Merch & Figures (loosened aggressively)
    if hit := _best_tag_hit(raw_gens, FLUFFY_REAL_HARD_FLOORS):
        tag, conf = hit
        return _fluff("Stage 3B (Realism)", f"{tag} ({tag}={conf:.2f}, irl={irl_score:.2f})")

    if realistic_conf >= 0.32 or (
        realistic_conf >= 0.20
        and (
            max_real_siglip >= 0.18
            or photo_bg_conf >= 0.18
            or raw_gens.get("photo_(medium)", 0.0) >= 0.08
            or raw_gens.get("cosplay", 0.0) >= 0.12
        )
    ):
        return _fluff(
            "Stage 3B (Realism)",
            f"realistic (realistic={realistic_conf:.2f}, irl={irl_score:.2f}, photo_bg={photo_bg_conf:.2f})",
        )

    if photo_bg_conf >= 0.45 or (
        photo_bg_conf >= 0.30
        and (max_real_siglip >= 0.15 or realistic_conf >= 0.15 or keep_sum < 0.55)
    ):
        return _fluff(
            "Stage 3B (Realism)",
            f"photo_background (photo_background={photo_bg_conf:.2f}, subj={subject_conf:.2f}, irl={irl_score:.2f})",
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
    if cosplay_conf >= 0.25 and has_real_context:
        return _fluff(
            "Stage 3B (Realism)",
            f"cosplay (cosplay={cosplay_conf:.2f}, irl={irl_score:.2f}, realistic={realistic_conf:.2f})",
        )

    if has_real_context:
        obj_hits = [
            (t, raw_gens[t]) for t in FLUFFY_REAL_OBJECT_FLOORS if raw_gens.get(t, 0.0) >= 0.20
        ]
        if obj_hits:
            obj_tag, obj_conf = max(obj_hits, key=lambda kv: kv[1])
            return _fluff(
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
    has_photo_signal = (
        raw_gens.get("photo_(medium)", 0.0) >= 0.10
        or raw_gens.get("real_life", 0.0) >= 0.10
        or raw_gens.get("cosplay", 0.0) >= 0.18
        or realistic_conf >= 0.22
        or raw_gens.get("photorealistic", 0.0) >= 0.15
    )
    if (
        not is_censored_cg
        and fig_conf >= 0.22
        and (fig_conf >= 0.50 or has_photo_signal or max_real_siglip >= 0.20)
    ):
        return _fluff(
            "Stage 3B (Realism)",
            f"figure (figure={fig_conf:.2f}, doll={doll_score:.2f}, irl={irl_score:.2f})",
        )

    # 4. Memes, Parodies, Fake Screenshots & Edits
    if hit := _best_tag_hit(raw_gens, FLUFFY_MEME_PARODY_FLOORS):
        tag, conf = hit
        return _fluff("Stage 3B (Meme/Parody)", f"{tag} ({tag}={conf:.2f})")

    # 5. UI, Screenshots & Soft UI Fluff
    if hit := _best_tag_hit(raw_gens, FLUFFY_UI_FLOORS):
        tag, conf = hit
        return _fluff("Stage 3B (UI)", f"{tag} ({tag}={conf:.2f})")

    soft_ui_floor = 0.50 if keep_sum >= 0.85 else 0.35
    soft_ui_hits = [
        (t, raw_gens[t]) for t in FLUFFY_SOFT_UI_TAGS if raw_gens.get(t, 0.0) >= soft_ui_floor
    ]
    if soft_ui_hits:
        tag, conf = max(soft_ui_hits, key=lambda kv: kv[1])
        return _fluff("Stage 3B (SoftUI)", f"{tag} ({tag}={conf:.2f})")

    # 6. Schedule/Promo Banners & Text-Heavy Images
    if promo_score >= 0.08 and max_text_lang >= 0.45:
        return _fluff(
            "Stage 3B (Schedule/Promo)",
            f"schedule_or_promo_banner (promo={promo_score:.2f}, text={max_text_lang:.2f})",
        )

    comm_req = raw_gens.get("commentary_request", 0.0)
    trans_req = raw_gens.get("translation_request", 0.0)
    if (
        (
            max_text_lang >= 0.55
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
        or (max_text_lang >= 0.80 and confident_gen_count < 14)
        or comm_req >= 0.35
        or trans_req >= 0.40
    ):
        return _fluff(
            "Stage 3B (Text)",
            f"text_heavy (text={max_text_lang:.2f}, text_focus={raw_gens.get('text_focus', 0.0):.2f}, tags={confident_gen_count})",
        )

    # 7. Sketches, WIPs, Lineart & Monochrome
    if hit := _best_tag_hit(raw_gens, FLUFFY_DRAFT_FLOORS):
        tag, conf = hit
        return _fluff("Stage 3B (Draft)", f"{tag} ({tag}={conf:.2f})")

    # 8. Crops, Banners, Roster Grids, Diagrams & Silhouettes
    head_out_conf = raw_gens.get("head_out_of_frame", 0.0)
    if (not has_face_anchor and head_out_conf >= 0.40) or head_out_conf >= 0.65:
        return _fluff(
            "Stage 3B (Crop)",
            f"disembodied_crop (head_out_of_frame={head_out_conf:.2f}, face_anchor={has_face_anchor})",
        )

    if hit := _best_tag_hit(raw_gens, FLUFFY_CROP_TAG_FLOORS):
        tag, conf = hit
        return _fluff("Stage 3B (Crop)", f"{tag} ({tag}={conf:.2f})")

    body_framing_conf = max(
        raw_gens.get("upper_body", 0.0),
        raw_gens.get("full_body", 0.0),
        raw_gens.get("cowboy_shot", 0.0),
        raw_gens.get("lower_body", 0.0),
    )

    if raw_gens.get("checkered_background", 0.0) >= 0.45 and (
        raw_gens.get("portrait", 0.0) >= 0.35 or body_framing_conf < 0.25
    ):
        return _fluff(
            "Stage 3B (Crop)",
            f"png_grid_head_crop (checkered_bg={raw_gens.get('checkered_background', 0.0):.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
        )

    if aspect_ratio >= 1.60 and raw_gens.get("portrait", 0.0) >= 0.40 and body_framing_conf < 0.25:
        return _fluff(
            "Stage 3B (Crop)",
            f"wide_header_face_crop (w/h={aspect_ratio:.2f}, portrait={raw_gens.get('portrait', 0.0):.2f})",
        )

    if (
        (raw_gens.get("close-up", 0.0) >= 0.55 or raw_gens.get("portrait", 0.0) >= 0.60)
        and body_framing_conf < 0.20
        and (
            aspect_ratio >= 1.50
            or aspect_ratio <= 0.55
            or raw_gens.get("simple_background", 0.0) >= 0.55
            or raw_gens.get("out_of_frame", 0.0) >= 0.35
        )
    ):
        return _fluff(
            "Stage 3B (Crop)",
            f"closeup_crop (close-up={raw_gens.get('close-up', 0.0):.2f}, portrait={raw_gens.get('portrait', 0.0):.2f}, w/h={aspect_ratio:.2f})",
        )

    if (
        (raw_gens.get("6+girls", 0.0) >= 0.40 and raw_gens.get("6+boys", 0.0) >= 0.40)
        or (
            raw_gens.get("4girls", 0.0) >= 0.70
            and raw_gens.get("character_name", 0.0) >= 0.25
            and raw_gens.get("upper_body", 0.0) < 0.35
        )
        or (
            raw_gens.get("multiple_views", 0.0) >= 0.55
            and raw_gens.get("character_name", 0.0) >= 0.30
        )
    ):
        return _fluff(
            "Stage 3B (RosterGrid)",
            f"character_roster_or_icon_grid (4girls={raw_gens.get('4girls', 0.0):.2f}, 6+girls={raw_gens.get('6+girls', 0.0):.2f})",
        )

    if (
        raw_gens.get("arrow_(symbol)", 0.0) >= 0.35
        and raw_gens.get("simple_background", 0.0) >= 0.30
    ):
        return _fluff(
            "Stage 3B (Diagram)",
            f"diagram_or_comparison_arrows (arrow={raw_gens.get('arrow_(symbol)', 0.0):.2f})",
        )

    if raw_gens.get("silhouette", 0.0) >= 0.50 and (
        raw_gens.get("simple_background", 0.0) >= 0.40 or raw_gens.get("blank_eyes", 0.0) >= 0.25
    ):
        return _fluff(
            "Stage 3B (Silhouette)",
            f"silhouette_doodle (silhouette={raw_gens.get('silhouette', 0.0):.2f}, blank_eyes={raw_gens.get('blank_eyes', 0.0):.2f})",
        )

    # 9. SigLIP Combined Fluff vs Keep Balance (includes irl_photo, doll_or_figurine, merch_on_desk)
    has_stylized_art_signal = (
        has_face_anchor
        or raw_gens.get("chromatic_aberration", 0.0) >= 0.20
        or raw_gens.get("anime_coloring", 0.0) >= 0.25
        or raw_gens.get("flat_color", 0.0) >= 0.30
    )
    is_strong_cg_override = best_fluff_key == "irl_photo" and (
        is_bar_censored
        or (
            best_fluff_val < 0.55
            and not has_photo_signal
            and photo_bg_conf < 0.25
            and subject_conf >= 0.88
            and confident_gen_count >= 12
            and has_stylized_art_signal
        )
    )
    siglip_fluff_triggered = (
        fluff_sum >= keep_sum * 0.55 or best_fluff_val >= best_keep_val * 0.75 or fluff_sum >= 0.38
    )
    if siglip_fluff_triggered and not is_strong_cg_override:
        return _fluff(
            "Stage 3B (SigLIP)",
            f"{best_fluff_key} ({best_fluff_key}={best_fluff_val:.2f}, fluff_sum={fluff_sum:.2f} vs keep_sum={keep_sum:.2f})",
        )

    # 10. Subject & Feature Density Gate
    no_humans_conf = raw_gens.get("no_humans", 0.0)
    if (
        no_humans_conf >= 0.25
        and raw_gens.get("furry", 0.0) < 0.35
        and raw_gens.get("pokemon_(creature)", 0.0) < 0.35
        and raw_gens.get("digimon_(creature)", 0.0) < 0.35
    ):
        return _fluff(
            "Stage 3B (Density)",
            f"no_humans (no_humans={no_humans_conf:.2f}, subj={subject_conf:.2f}, tags={confident_gen_count})",
        )

    if confident_gen_count < 8 or subject_conf < 0.55 or keep_sum < 0.30:
        return _fluff(
            "Stage 3B (Density)",
            f"weak_booru_subject (subj={subject_conf:.2f}, tags={confident_gen_count}, keep_sum={keep_sum:.2f})",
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


def _reset_fluffy_state(
    base_dir: Path,
    fluff_dir: Path,
    truefluff_dir: Path,
    delete_triage_sidecars: bool = True,
) -> tuple[int, int]:
    """Streaming os.scandir restore from bucketed -truefluff/-fluff (or legacy -fluff/-comic) back to base_dir."""
    allowed_exts = IMAGE_EXTS | VIDEO_EXTS
    restored_files = 0
    restored_dirs = 0
    removed_sidecars = 0

    def _move_fast(src: str, dst: str) -> None:
        try:
            os.replace(src, dst)
        except OSError:
            shutil.move(src, dst)

    legacy_comic_dir = base_dir.with_name(f"{base_dir.name}-comic")
    side_dirs = [truefluff_dir, fluff_dir]
    if legacy_comic_dir not in {base_dir, truefluff_dir, fluff_dir} and legacy_comic_dir.is_dir():
        side_dirs.append(legacy_comic_dir)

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
            if not side_dir.is_dir():
                continue

            is_bucketed = (side_dir / LAYOUT_MARKER).is_file() or side_dir == truefluff_dir
            for meta_name in (
                LAYOUT_MARKER,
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


def _collect_fluffy_candidates(
    target_dir: Path,
    allowed_exts: set[str],
    fluff_dir: Path,
    truefluff_dir: Path,
    threads: int,
    *,
    include_triage_sidecars: bool = False,
) -> tuple[list[Path], set[Path]]:
    """Single-pass os.scandir candidate collector with parallel '# Verdict:' checks and progress bars."""
    if not target_dir or not target_dir.is_dir():
        return [], set()

    res_fluff = fluff_dir.resolve()
    res_truefluff = truefluff_dir.resolve()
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
                            if p_abs.is_relative_to(res_fluff) or p_abs.is_relative_to(
                                res_truefluff
                            ):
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

        with ThreadPoolExecutor(max_workers=threads) as pool:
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


def _ensure_layout_marker(side_dir: Path, marked_dirs: set[Path]) -> None:
    """Writes .triage_fluffy_layout once inside a bucketed output root."""
    if side_dir in marked_dirs:
        return
    side_dir.mkdir(parents=True, exist_ok=True)
    marker = side_dir / LAYOUT_MARKER
    if not marker.exists():
        marker.write_text("bucketed_v1\n", encoding="utf-8")
    marked_dirs.add(side_dir)


def _route_fluffy_file_and_sidecar(
    verdict: TriageVerdict,
    base_dir: Path,
    fluff_dir: Path,
    truefluff_dir: Path,
    marked_dirs: set[Path],
    *,
    has_sibling: bool = False,
) -> str:
    """Moves TRUEFLUFF/FLUFF files to <side_dir>/<bucket>/<rel_path> and writes the unified sidecar."""
    src_path = verdict.file_path
    if not (src_path.exists() or src_path.is_symlink()):
        return ""

    if verdict.category == "KEEP":
        _write_unified_sidecar(src_path, verdict, use_full_name=has_sibling)
        return ""

    bucket = _resolve_bucket(verdict)
    dest_root = truefluff_dir if verdict.category == "TRUEFLUFF" else fluff_dir
    _ensure_layout_marker(dest_root, marked_dirs)

    rel_path = _safe_rel_path(src_path, base_dir)
    dst_path = dest_root / bucket / rel_path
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
    return bucket


class _StreamingFluffyLogger:
    """Streams triage verdicts and existing-DB hits directly to disk for O(1) RAM on multi-million runs."""

    def __init__(
        self,
        base_dir: Path,
        fluff_dir: Path,
        truefluff_dir: Path,
        total_scanned: int,
        dry_run: bool,
    ) -> None:
        self.base_dir = base_dir
        self.fluff_dir = fluff_dir
        self.truefluff_dir = truefluff_dir
        self.total_scanned = total_scanned
        self.dry_run = dry_run

        self.log_path = (
            (base_dir / "triage_fluffy_dry_run.log") if dry_run else (fluff_dir / "triage.log")
        )
        self.summary_path = (
            (base_dir / "triage_fluffy_summary_dry_run.log")
            if dry_run
            else (fluff_dir / "triage_summary.log")
        )
        self.existing_log_path = (
            (base_dir / "existing_fluff_dry_run.log")
            if dry_run
            else (fluff_dir / "existing_fluff.log")
        )

        self.kept_s1 = 0
        self.kept_s3 = 0
        self.truefluff_buckets: Counter[str] = Counter()
        self.fluff_buckets: Counter[str] = Counter()
        self.existing_truefluff = 0
        self.existing_fluff = 0

        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_f: TextIO = self.log_path.open("w", encoding="utf-8")
        self._existing_f: TextIO | None = None
        self._written_since_flush = 0

        mode_str = "DRY RUN (No files moved or sidecars written)" if dry_run else "LIVE RUN"
        self._log_f.write(f"=== SHIMMIE2 TRIAGE-FLUFFY STREAMING REPORT ({mode_str}) ===\n")
        self._log_f.write(f"Source Directory:       {base_dir}\n")
        self._log_f.write(f"TrueFluff Destination:  {truefluff_dir}\n")
        self._log_f.write(f"Fluff Destination:      {fluff_dir}\n")
        self._log_f.write(f"Total Files Scanned:    {total_scanned:,}\n\n")

    def record(self, verdict: TriageVerdict, md5: str = "") -> None:
        """Updates counters and streams one verdict line to disk."""
        rel = _safe_rel_path(verdict.file_path, self.base_dir)
        bucket = ""
        if verdict.category == "KEEP":
            if verdict.stage.startswith("Stage 1"):
                self.kept_s1 += 1
            else:
                self.kept_s3 += 1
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
        bucket_part = f"/{bucket}" if bucket else ""

        self._log_f.write(
            f"[{verdict.category}{bucket_part}] {rel} | {verdict.stage} | "
            f"{verdict.reason}{sig_part}{eva_part}\n"
        )

        if verdict.existing_shimmie_id is not None and verdict.category in {"TRUEFLUFF", "FLUFF"}:
            if verdict.category == "TRUEFLUFF":
                self.existing_truefluff += 1
            else:
                self.existing_fluff += 1
            if self._existing_f is None:
                self.existing_log_path.parent.mkdir(parents=True, exist_ok=True)
                self._existing_f = self.existing_log_path.open("w", encoding="utf-8")
                mode_str = "DRY RUN" if self.dry_run else "LIVE RUN"
                self._existing_f.write(
                    f"=== EXISTING SHIMMIE2 POSTS FLAGGED BY TRIAGE-FLUFFY ({mode_str}) ===\n"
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
        """Flushes streaming logs and writes the bucket breakdown summary."""
        truefluff_total = sum(self.truefluff_buckets.values())
        fluff_total = sum(self.fluff_buckets.values())

        summary_lines = [
            "=== TRIAGE-FLUFFY SUMMARY ===",
            f"Source Directory:       {self.base_dir}",
            f"TrueFluff Destination:  {self.truefluff_dir}",
            f"Fluff Destination:      {self.fluff_dir}",
            f"Total Files Scanned:    {self.total_scanned:,}",
            f"Kept (Stage 1 MD5):     {self.kept_s1:,}",
            f"Kept (Stage 3 Art):     {self.kept_s3:,}",
            f"Routed to TrueFluff:    {truefluff_total:,} ({self.existing_truefluff:,} already in Shimmie2)",
            f"Routed to Fluff:        {fluff_total:,} ({self.existing_fluff:,} already in Shimmie2)",
            "",
        ]
        if self.truefluff_buckets:
            summary_lines.append(f"=== TRUEFLUFF BUCKETS ({truefluff_total:,} files) ===")
            for b_name, cnt in self.truefluff_buckets.most_common():
                summary_lines.append(f"  {b_name:<34s} : {cnt:,}")
            summary_lines.append("")
        if self.fluff_buckets:
            summary_lines.append(f"=== FLUFF BUCKETS ({fluff_total:,} files) ===")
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
        print(f"[INFO] Bucket summary written to   {self.summary_path.resolve()}")
        if self.existing_truefluff or self.existing_fluff:
            print(f"[INFO] Existing DB fluff log:      {self.existing_log_path.resolve()}")


def run_triage_fluffy(args) -> None:
    """Main CLI entry point for triage-fluffy."""
    base_dir = Path(args.path).resolve()
    if not base_dir.is_dir():
        print(f"[ERROR] Target directory not found: {base_dir}")
        return

    fluff_dir = (
        Path(args.fluff_dir).resolve()
        if getattr(args, "fluff_dir", None)
        else base_dir.with_name(f"{base_dir.name}-fluff")
    )
    truefluff_dir = (
        Path(args.truefluff_dir).resolve()
        if getattr(args, "truefluff_dir", None)
        else base_dir.with_name(f"{base_dir.name}-truefluff")
    )

    if getattr(args, "mine_reso_fluff", False):
        _run_mine_reso_fluff(base_dir, fluff_dir, truefluff_dir, args.threads)
        return

    is_full_reset = bool(getattr(args, "full_reset", False))
    is_full_retriage = bool(getattr(args, "full_retriage", False))
    is_soft_reset = bool(getattr(args, "reset", False))
    is_fast_retriage = bool(getattr(args, "retriage", False))

    if is_full_reset or is_full_retriage:
        print("[*] Full reset: restoring bucketed files and deleting '# Verdict:' sidecars...")
        restored, removed_txt = _reset_fluffy_state(
            base_dir, fluff_dir, truefluff_dir, delete_triage_sidecars=True
        )
        print(
            f"  -> Restored {restored:,} moved files and removed {removed_txt:,} triage (# Verdict:) sidecars.\n"
        )
        if is_full_reset:
            return
    elif is_soft_reset or is_fast_retriage:
        print("[*] Soft reset: restoring bucketed files while retaining '# Verdict:' sidecars...")
        restored, _ = _reset_fluffy_state(
            base_dir, fluff_dir, truefluff_dir, delete_triage_sidecars=False
        )
        print(f"  -> Restored {restored:,} moved files (triage sidecars retained).\n")
        if is_soft_reset:
            return

    thumb_only_paths = _load_thumbnail_only_paths(base_dir)
    protect_thumbs = bool(getattr(args, "protect_thumbs", False))
    protected_thumbs = thumb_only_paths if protect_thumbs else set()
    allow_s3a_shortcircuit = not bool(getattr(args, "no_stage3a_shortcircuit", False))

    reso_fluff = _parse_reso_list(getattr(args, "reso_fluff", ""))
    reso_protect = _parse_reso_list(getattr(args, "reso_protect", ""))
    thumb_fluff = _parse_thumb_fluff(getattr(args, "thumb_fluff", ""))
    min_long_side = max(0, int(getattr(args, "min_long_side", 0) or 0))

    candidates, multi_stems = _collect_fluffy_candidates(
        base_dir,
        IMAGE_EXTS | VIDEO_EXTS,
        fluff_dir,
        truefluff_dir,
        args.threads,
        include_triage_sidecars=is_fast_retriage,
    )
    if not candidates:
        print("[✓] No untagged candidate media files found to triage.")
        return

    def _is_multi(path: Path) -> bool:
        return path.with_suffix("") in multi_stems

    print("=== Loose Multi-Bucket Content Triage (triage-fluffy) ===")
    print(f"📁  Source Path:       {base_dir}")
    print(f"🔥  TrueFluff Root:    {truefluff_dir}/<bucket>/...")
    print(f"🗑️  Fluff Root:        {fluff_dir}/<bucket>/...")
    if is_fast_retriage:
        print("⚡  Mode:              Fast Retriage (re-evaluating cached sidecar scores)")
    if not allow_s3a_shortcircuit:
        print(
            "🔬  Stage 3A:          Short-circuit disabled (full EVA02 tagging on all Stage 3 files)"
        )
    if thumb_only_paths:
        if protect_thumbs:
            print(
                f"🛡️  Thumb-Only Mode:   PROTECT ({len(thumb_only_paths):,} thumbnail_only preview(s))"
            )
        else:
            print(
                f"🔥  Thumb-Only Mode:   TRUEFLUFF ({len(thumb_only_paths):,} thumbnail_only preview(s))"
            )
    if reso_fluff:
        print(f"📐  Reso Fluff:        {', '.join(f'{w}x{h}' for w, h in sorted(reso_fluff))}")
    if reso_protect:
        print(
            f"🛡️  Reso Protect:      {', '.join(f'{w}x{h}' for w, h in sorted(reso_protect))} (exact)"
        )
    if thumb_fluff:
        print(
            f"📐  Thumb Fluff:       {', '.join(f'{px}px' for px in sorted(thumb_fluff))} (longest side)"
        )
    if min_long_side:
        print(f"📐  Min Long Side:     {min_long_side}px (images)")
    ignore_existing = bool(getattr(args, "ignore_existing", False))
    if ignore_existing:
        print(
            "⚠️  Stage 1 Bypass:    Enabled (--ignore-existing: ignoring Postgres & posts_cache.db)"
        )
    print(f"🔍  Candidates:        {len(candidates):,} files")
    print(f"🧵  Worker Threads:    {args.threads}")
    print(f"🧪  Dry Run:           {args.dry_run}\n")

    from functions.common import compute_md5

    marked_dirs: set[Path] = set()
    existing_md5_by_path: dict[Path, str] = {}
    existing_shimmie_by_path: dict[Path, int] = {}
    cached_reused = 0

    logger = _StreamingFluffyLogger(
        base_dir, fluff_dir, truefluff_dir, len(candidates), args.dry_run
    )

    def _emit(verdict: TriageVerdict) -> None:
        _annotate_fluffy_verdict(verdict, existing_shimmie_by_path.get(verdict.file_path))
        if not args.dry_run:
            _route_fluffy_file_and_sidecar(
                verdict,
                base_dir,
                fluff_dir,
                truefluff_dir,
                marked_dirs,
                has_sibling=_is_multi(verdict.file_path),
            )
        logger.record(verdict, md5=existing_md5_by_path.get(verdict.file_path, ""))

    try:
        # --- Stage 1: Fast Bulk MD5-Only Lookup ---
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
                        _route_fluffy_file_and_sidecar(
                            v_s1,
                            base_dir,
                            fluff_dir,
                            truefluff_dir,
                            marked_dirs,
                            has_sibling=_is_multi(f_path),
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

        # --- Stage 2: Deterministic Hard TrueFluff Checks ---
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
                        _emit(
                            TriageVerdict(
                                f_path,
                                "TRUEFLUFF",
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
                    print(
                        f"\n[Stage 2/3] Routed {thumb_fluffed:,} thumbnail_only preview(s) to "
                        "-truefluff/thumbnail_only_preview (pass --protect-thumbs to keep them)."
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

                def _s2_worker(f: Path):
                    s2_verdict, ar = _evaluate_stage2_file(
                        f,
                        args.min_size,
                        args.max_ratio,
                        reso_fluff,
                        thumb_fluff=thumb_fluff,
                        min_long_side=min_long_side,
                        reso_protect=reso_protect,
                    )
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
                            verdict.category = "TRUEFLUFF"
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
                                    "TRUEFLUFF",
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
                        if cached is not None and cached.siglip_scores:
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
                                cached_v = _classify_fluffy_stage3b(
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
                                _emit(cached_v)
                                cached_reused += 1
                                continue

                            fluff_v, _ = _check_fluffy_stage3a_siglip(
                                f_path,
                                [cached.siglip_scores],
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
            print(
                f"  -> Stage 2 complete: {s2_rejected:,} routed to -truefluff, "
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
                            _emit(
                                TriageVerdict(
                                    f_path, "TRUEFLUFF", "Stage 3 (Decode)", "unreadable_media"
                                )
                            )
                            continue
                        i_start = len(siglip_flat_arrays)
                        siglip_flat_arrays.extend(sig_arrays)
                        valid_decoded.append((f_path, pil_frames, i_start, len(siglip_flat_arrays)))

                    if not siglip_flat_arrays:
                        continue

                    siglip_out_list = engine.infer_siglip(siglip_flat_arrays, args.batch)
                    eva_survivors: list[tuple[Path, list[Image.Image], dict[str, float]]] = []

                    for f_path, pil_frames, i_start, i_end in valid_decoded:
                        f_siglip = siglip_out_list[i_start:i_end]
                        fluff_verdict, sorted_siglip = _check_fluffy_stage3a_siglip(
                            f_path, f_siglip, allow_shortcircuit=allow_s3a_shortcircuit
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
                        verdict = _classify_fluffy_stage3b(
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
                        _emit(verdict)
    finally:
        logger.close_and_write_summary()

    tf_cnt = sum(logger.truefluff_buckets.values())
    fl_cnt = sum(logger.fluff_buckets.values())
    action_word = "Classified" if args.dry_run else "Routed"
    existing_total = logger.existing_truefluff + logger.existing_fluff
    existing_note = f" ({existing_total:,} already in Shimmie2)" if existing_total else ""

    print(
        f"\n[✓] triage-fluffy complete ({action_word}): "
        f"Kept {logger.kept_s1 + logger.kept_s3:,} ({logger.kept_s1:,} MD5 + {logger.kept_s3:,} AI) | "
        f"TrueFluff: {tf_cnt:,} ({len(logger.truefluff_buckets)} buckets) | "
        f"Fluff: {fl_cnt:,} ({len(logger.fluff_buckets)} buckets){existing_note}"
    )

    if logger.truefluff_buckets:
        top_tf = ", ".join(f"{k}={v:,}" for k, v in logger.truefluff_buckets.most_common(8))
        print(f"    Top TrueFluff: {top_tf}")
    if logger.fluff_buckets:
        top_fl = ", ".join(f"{k}={v:,}" for k, v in logger.fluff_buckets.most_common(12))
        print(f"    Top Fluff:     {top_fl}")
