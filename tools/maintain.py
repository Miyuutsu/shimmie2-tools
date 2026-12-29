"""Unified live-database maintenance orchestrator for Shimmie2."""

import time
from types import SimpleNamespace

CANONICAL_STEPS = (
    "artists",
    "characters",
    "booru",
    "curate",
    "dedup",
    "repair",
    "pools",
)

STEP_GROUPS: dict[str, tuple[str, ...]] = {
    "dicts": ("artists", "characters", "booru"),
    "all": CANONICAL_STEPS,
}

DEFAULT_MAINTAIN_STEPS = "dicts,curate"


def _expand_step_tokens(raw: str) -> tuple[list[str], list[str]]:
    """Parses comma-separated step names/groups, returning (expanded_steps, invalid_tokens)."""
    expanded: list[str] = []
    invalid: list[str] = []
    for raw_tok in (raw or "").split(","):
        tok = raw_tok.strip().lower()
        if not tok:
            continue
        if tok in STEP_GROUPS:
            expanded.extend(STEP_GROUPS[tok])
        elif tok in CANONICAL_STEPS:
            expanded.append(tok)
        else:
            invalid.append(tok)
    return expanded, invalid


def _resolve_steps(raw_steps: str, raw_skip: str = "") -> tuple[list[str], list[str]]:
    """Resolves requested steps and --skip exclusions into canonical dependency order."""
    requested, bad_req = _expand_step_tokens(raw_steps or DEFAULT_MAINTAIN_STEPS)
    skipped, bad_skip = _expand_step_tokens(raw_skip or "")
    invalid = bad_req + bad_skip
    if invalid:
        return [], invalid

    wanted = set(requested) - set(skipped)
    ordered = [s for s in CANONICAL_STEPS if s in wanted]
    return ordered, []


def _build_step_args(
    sub_defaults: dict[str, dict[str, object]],
    cmd_name: str,
    **overrides: object,
) -> SimpleNamespace:
    """Builds a subcommand Namespace from resolved argparse + TOML defaults plus explicit overrides."""
    merged = dict(sub_defaults.get(cmd_name, {}))
    for key, val in overrides.items():
        if val is not None:
            merged[key] = val
    return SimpleNamespace(**merged)


def _format_elapsed(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f}s"
    mins, secs = divmod(int(seconds), 60)
    if mins < 60:
        return f"{mins}m {secs:02d}s"
    hrs, mins = divmod(mins, 60)
    return f"{hrs}h {mins:02d}m {secs:02d}s"


def run_maintain(args) -> None:
    """Main CLI entry point for maintain."""
    raw_steps = str(getattr(args, "steps", "") or DEFAULT_MAINTAIN_STEPS)
    raw_skip = str(getattr(args, "skip", "") or "")
    steps, invalid = _resolve_steps(raw_steps, raw_skip)
    if invalid:
        valid_list = ", ".join((*CANONICAL_STEPS, *STEP_GROUPS))
        print(f"[ERROR] Unknown maintain step(s): {', '.join(invalid)}. Valid: {valid_list}")
        return
    if not steps:
        print("[!] No maintenance steps selected after applying --skip.")
        return

    spath = getattr(args, "spath", None)
    if not spath:
        print(
            "[ERROR] --spath is required for maintain "
            "(or set spath under [defaults] in shimmie_tools.toml)."
        )
        return

    dry_run = bool(getattr(args, "dry_run", False))
    user = getattr(args, "user", None)
    threads = getattr(args, "threads", None)
    sub_defaults: dict[str, dict[str, object]] = getattr(args, "_subcommand_defaults", None) or {}
    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"

    print(f"=== Shimmie2 Unified Maintenance ({mode_lbl}) ===")
    print(f"Steps ({len(steps)}): {' -> '.join(steps)}")
    if (
        dry_run
        and any(s in steps for s in ("artists", "characters", "booru"))
        and any(s in steps for s in ("curate", "dedup", "repair", "pools"))
    ):
        print(
            "[INFO] Dry-run note: downstream steps preview against current on-disk dictionaries "
            "(not dry-run CSVs)."
        )

    total_start = time.monotonic()
    timings: list[tuple[str, float]] = []

    for idx, step in enumerate(steps, 1):
        print(f"\n{'=' * 72}")
        print(f"[{idx}/{len(steps)}] Step: {step.upper()} ({mode_lbl})")
        print(f"{'=' * 72}")
        t0 = time.monotonic()

        if step == "artists":
            from tools import mine_artists

            step_args = _build_step_args(
                sub_defaults,
                "mine-artists",
                spath=spath,
                dry_run=dry_run,
                danbooru_api=True,
                api_lookup_unresolved=getattr(args, "api_lookup_unresolved", None),
                junk_artists=getattr(args, "junk_artists", None),
            )
            mine_artists.run_mine_artists(step_args)

        elif step == "characters":
            from tools import mine_characters

            inc_series = getattr(args, "include_series_implications", None)
            step_args = _build_step_args(
                sub_defaults,
                "mine-characters",
                spath=spath,
                dry_run=dry_run,
                include_series_implications=True if inc_series is None else inc_series,
            )
            mine_characters.run_mine_characters(step_args)

        elif step == "booru":
            from tools import sync_booru

            hydrate = getattr(args, "hydrate_posts", None)
            step_args = _build_step_args(
                sub_defaults,
                "sync-booru",
                spath=spath,
                dry_run=dry_run,
                validate_tags=True,
                hydrate_posts=hydrate,
                only_tagme=True if hydrate else None,
            )
            sync_booru.run_sync_booru(step_args)

        elif step == "curate":
            from tools import curate_db

            step_args = _build_step_args(
                sub_defaults,
                "curate-db",
                spath=spath,
                user=user,
                dry_run=dry_run,
                rewrites_only=bool(getattr(args, "rewrites_only", False)),
            )
            curate_db.curate_existing_tags(step_args)

        elif step == "dedup":
            from tools import dedup_db

            inc_same_res = getattr(args, "include_same_res", None)
            merge_master = getattr(args, "merge_to_master", None)
            step_args = _build_step_args(
                sub_defaults,
                "dedup-db",
                spath=spath,
                user=user,
                threads=threads,
                dry_run=dry_run,
                include_same_res=True if inc_same_res is None else inc_same_res,
                global_scan=getattr(args, "global_scan", None),
                skip_index=True if getattr(args, "skip_index", False) else None,
                merge_to_master=True if merge_master is None else merge_master,
                purge=True if getattr(args, "purge", False) else None,
            )
            dedup_db.run_dedup_db(step_args)

        elif step == "repair":
            from tools import repair_db

            repair_steps = str(getattr(args, "repair_steps", "") or "counts,prune-caches").strip()
            step_args = _build_step_args(
                sub_defaults,
                "repair-db",
                spath=spath,
                user=user,
                dry_run=dry_run,
                steps=repair_steps,
            )
            repair_db.run_repair_db(step_args)

        elif step == "pools":
            from tools import sync_pools

            raw_pool_tags = getattr(args, "pool_tags", None)
            default_tag = str(sub_defaults.get("sync-pools", {}).get("tag") or "paid_reward")
            pool_tags = (
                [t.strip() for t in str(raw_pool_tags).split(",") if t.strip()]
                if raw_pool_tags
                else [default_tag]
            )
            prune_empty = getattr(args, "prune_empty", None)
            want_prune = True if prune_empty is None else bool(prune_empty)
            replace_pools = getattr(args, "replace_pools", None)
            from_sources = bool(getattr(args, "from_sources", False))

            if from_sources:
                step_args = _build_step_args(
                    sub_defaults,
                    "sync-pools",
                    spath=spath,
                    user=user,
                    dry_run=dry_run,
                    from_sources=True,
                    prune_empty=want_prune,
                )
                sync_pools.run_sync_pools(step_args)
            else:
                for p_idx, p_tag in enumerate(pool_tags):
                    is_last = p_idx == len(pool_tags) - 1
                    if len(pool_tags) > 1:
                        print(f"\n--- Pool bucket {p_idx + 1}/{len(pool_tags)}: '{p_tag}' ---")
                    step_args = _build_step_args(
                        sub_defaults,
                        "sync-pools",
                        spath=spath,
                        user=user,
                        dry_run=dry_run,
                        tag=p_tag,
                        replace=replace_pools,
                        prune_empty=want_prune if is_last else False,
                    )
                    sync_pools.run_sync_pools(step_args)

        timings.append((step, time.monotonic() - t0))

    total_elapsed = time.monotonic() - total_start
    print(f"\n{'=' * 72}")
    print(f"[✓] maintain complete ({mode_lbl}) in {_format_elapsed(total_elapsed)}:")
    for step_name, dur in timings:
        print(f"    - {step_name:<12} {_format_elapsed(dur)}")
