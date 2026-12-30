"""Unified profile-driven live-database maintenance orchestrator for Shimmie2."""

import time
from types import SimpleNamespace
from typing import Any

CANONICAL_STEPS = (
    "artists",
    "characters",
    "booru",
    "curate",
    "dedup",
    "repair",
    "pools",
)

STEP_TO_CMD: dict[str, str] = {
    "artists": "mine-artists",
    "characters": "mine-characters",
    "booru": "sync-booru",
    "curate": "curate-db",
    "dedup": "dedup-db",
    "repair": "repair-db",
    "pools": "sync-pools",
}

STEP_EXTRA_KEYS: dict[str, set[str]] = {
    "pools": {"tags"},
}

# Minimal sane base defaults applied only when not explicitly set in [tool] or [maintain.*] TOML
STEP_BASE_DEFAULTS: dict[str, dict[str, Any]] = {
    "artists": {"danbooru_api": True},
    "characters": {"include_series_implications": True},
    "booru": {"validate_tags": True},
    "curate": {},
    "dedup": {"include_same_res": True, "merge_to_master": True},
    "repair": {"steps": "counts,prune-caches"},
    "pools": {"prune_empty": True},
}

BUILTIN_PROFILES: dict[str, dict[str, Any]] = {
    "quick": {
        "steps": ["artists", "curate", "repair"],
        "curate": {"rewrites_only": True},
    },
    "dicts": {
        "steps": ["artists", "characters", "booru", "curate"],
        "curate": {"rewrites_only": False},
    },
    "dedup": {
        "steps": ["dedup", "repair"],
    },
    "full": {
        "steps": list(CANONICAL_STEPS),
        "curate": {"rewrites_only": False},
    },
}

SECRET_KEYS = frozenset({"danbooru_key", "gelbooru_api_key", "sankaku_token", "password"})
HIDDEN_PLAN_KEYS = frozenset({"spath", "user", "dry_run"})


def _norm_key(key: str) -> str:
    return str(key).strip().lower().replace("-", "_")


def _parse_step_list(raw: Any) -> tuple[list[str], list[str]]:
    """Parses a list or comma-separated string of step names into (valid_steps, invalid_tokens)."""
    if raw is None:
        return [], []
    if isinstance(raw, (list, tuple)):
        tokens = [str(x).strip().lower() for x in raw if str(x).strip()]
    else:
        tokens = [t.strip().lower() for t in str(raw).split(",") if t.strip()]

    valid: list[str] = []
    invalid: list[str] = []
    for tok in tokens:
        if tok == "all":
            valid.extend(CANONICAL_STEPS)
        elif tok == "dicts":
            valid.extend(("artists", "characters", "booru"))
        elif tok in CANONICAL_STEPS:
            valid.append(tok)
        else:
            invalid.append(tok)
    return valid, invalid


def _normalize_toml_profiles(raw_profiles: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(raw_profiles, dict):
        return {}
    return {str(k).strip().lower(): v for k, v in raw_profiles.items() if isinstance(v, dict)}


def _resolve_profile_spec(
    profile_name: str,
    toml_profiles: dict[str, dict[str, Any]],
) -> tuple[list[str], dict[str, dict[str, Any]], str | None]:
    """Resolves a built-in or TOML profile (walking extends chains) into (steps, step_overrides, err)."""
    key = profile_name.strip().lower() or "quick"
    if key not in BUILTIN_PROFILES and key not in toml_profiles:
        avail = sorted(set(BUILTIN_PROFILES) | set(toml_profiles))
        return [], {}, f"Unknown maintain profile '{profile_name}'. Available: {', '.join(avail)}"

    toml_chain: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    curr = key
    builtin_base: str | None = None

    while curr and curr not in seen:
        seen.add(curr)
        if curr in toml_profiles:
            layer = toml_profiles[curr]
            toml_chain.append((curr, layer))
            parent = str(layer.get("extends") or "").strip().lower()
            if parent:
                curr = parent
            elif curr in BUILTIN_PROFILES:
                builtin_base = curr
                break
            else:
                break
        elif curr in BUILTIN_PROFILES:
            builtin_base = curr
            break
        else:
            return [], {}, f"Profile '{key}' extends unknown profile '{curr}'."

    steps: list[str] = []
    step_overrides: dict[str, dict[str, Any]] = {s: {} for s in CANONICAL_STEPS}

    if builtin_base:
        base = BUILTIN_PROFILES[builtin_base]
        steps = list(base["steps"])
        for step in CANONICAL_STEPS:
            if isinstance(base.get(step), dict):
                step_overrides[step].update({_norm_key(k): v for k, v in base[step].items()})

    for _, layer in reversed(toml_chain):
        if "steps" in layer:
            parsed, bad = _parse_step_list(layer["steps"])
            if bad:
                return [], {}, f"Unknown step(s) in profile '{key}': {', '.join(bad)}"
            steps = parsed
        for step in CANONICAL_STEPS:
            sub = layer.get(step)
            if isinstance(sub, dict):
                step_overrides[step].update({_norm_key(k): v for k, v in sub.items()})

    ordered_steps = [s for s in CANONICAL_STEPS if s in set(steps)]
    return ordered_steps, step_overrides, None


def _extract_toml_section(config_data: dict[str, dict[str, Any]], cmd_name: str) -> dict[str, Any]:
    """Extracts explicit [defaults] + [<cmd_name>] keys from shimmie_tools.toml."""
    out: dict[str, Any] = {}
    for section in (
        config_data.get("defaults", {}),
        config_data.get(cmd_name, {}),
        config_data.get(cmd_name.replace("-", "_"), {}),
    ):
        if not isinstance(section, dict):
            continue
        for k, v in section.items():
            nk = _norm_key(k)
            if nk != "profiles" and not isinstance(v, dict):
                out[nk] = v
    return out


def _resolve_step_namespace(
    step: str,
    *,
    argparse_defaults: dict[str, dict[str, Any]],
    config_data: dict[str, dict[str, Any]],
    profile_overrides: dict[str, dict[str, Any]],
    spath: str | None,
    user: str | None,
    dry_run: bool,
) -> tuple[SimpleNamespace, dict[str, Any], list[str]]:
    """Merges step options across argparse -> base -> [tool] -> [maintain.*] -> CLI."""
    cmd_name = STEP_TO_CMD[step]
    raw_defaults = dict(argparse_defaults.get(cmd_name, {}))
    valid_keys = set(raw_defaults) | STEP_EXTRA_KEYS.get(step, set())
    warnings: list[str] = []

    merged = dict(raw_defaults)

    # Layer 2: minimal built-in step defaults
    for k, v in STEP_BASE_DEFAULTS.get(step, {}).items():
        if k in valid_keys:
            merged[k] = v

    # Layer 3: user's [defaults] + [<subcommand>] TOML settings
    for k, v in _extract_toml_section(config_data, cmd_name).items():
        if k in valid_keys:
            merged[k] = v

    # Layer 4A: optional [maintain.<step>] global step overrides
    maintain_sec = config_data.get("maintain", {})
    if isinstance(maintain_sec, dict) and isinstance(maintain_sec.get(step), dict):
        for raw_k, v in maintain_sec[step].items():
            nk = _norm_key(raw_k)
            if nk in valid_keys:
                merged[nk] = v
            else:
                warnings.append(f"Unknown option '{raw_k}' in [maintain.{step}] (ignored).")

    # Layer 4B: profile-specific overrides ([maintain.profiles.<name>.<step>] or built-in profile)
    for raw_k, v in profile_overrides.get(step, {}).items():
        nk = _norm_key(raw_k)
        if nk in valid_keys:
            merged[nk] = v
        else:
            warnings.append(f"Unknown option '{raw_k}' for step '{step}' (ignored).")

    # Layer 5: CLI overrides
    if spath:
        merged["spath"] = spath
    if user is not None and "user" in valid_keys:
        merged["user"] = user
    if "dry_run" in valid_keys:
        merged["dry_run"] = dry_run

    # Concise diff vs raw argparse defaults for --plan display
    diff: dict[str, Any] = {}
    for k, v in merged.items():
        if k in HIDDEN_PLAN_KEYS:
            continue
        if k not in raw_defaults or raw_defaults[k] != v:
            diff[k] = "***" if (k in SECRET_KEYS and v) else v

    return SimpleNamespace(**merged), diff, warnings


def _format_plan_value(val: Any) -> str:
    if isinstance(val, str):
        return f"'{val}'"
    return repr(val)


def _print_plan(
    active_profile: str,
    steps: list[str],
    resolved_steps: list[tuple[str, SimpleNamespace, dict[str, Any]]],
    toml_profiles: dict[str, dict[str, Any]],
    dry_run: bool,
) -> None:
    """Prints available profiles and the exact resolved execution plan without touching the DB."""
    print("=== Available Maintain Profiles ===")
    all_names = list(BUILTIN_PROFILES) + sorted(
        k for k in toml_profiles if k not in BUILTIN_PROFILES
    )
    for name in all_names:
        p_steps, _, p_err = _resolve_profile_spec(name, toml_profiles)
        marker = "*" if name == active_profile else " "
        origin = (
            "built-in+toml"
            if (name in BUILTIN_PROFILES and name in toml_profiles)
            else ("built-in" if name in BUILTIN_PROFILES else "toml")
        )
        desc = " -> ".join(p_steps) if not p_err else f"ERROR: {p_err}"
        print(f"  {marker} {name:<14} ({origin:<13}) : {desc}")

    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"
    print(f"\n=== Resolved Execution Plan: profile='{active_profile}' ({mode_lbl}) ===")
    if not steps:
        print("  (no steps selected)")
        return
    for idx, (step, _, diff) in enumerate(resolved_steps, 1):
        cmd_name = STEP_TO_CMD[step]
        opts_str = ", ".join(f"{k}={_format_plan_value(v)}" for k, v in sorted(diff.items()))
        opts_part = f" ({opts_str})" if opts_str else " (defaults)"
        print(f"  {idx}. {step:<10} -> {cmd_name:<15}{opts_part}")


def _format_elapsed(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f}s"
    mins, secs = divmod(int(seconds), 60)
    if mins < 60:
        return f"{mins}m {secs:02d}s"
    hrs, mins = divmod(mins, 60)
    return f"{hrs}h {mins:02d}m {secs:02d}s"


def _run_pools_step(step_args: SimpleNamespace) -> None:
    """Runs sync-pools for either --from-sources or one/more timeline bucket tags."""
    from tools import sync_pools

    if getattr(step_args, "from_sources", False):
        sync_pools.run_sync_pools(step_args)
        return

    raw_tags = getattr(step_args, "tags", None)
    if isinstance(raw_tags, (list, tuple)):
        pool_tags = [str(t).strip() for t in raw_tags if str(t).strip()]
    elif isinstance(raw_tags, str) and raw_tags.strip():
        pool_tags = [t.strip() for t in raw_tags.split(",") if t.strip()]
    else:
        pool_tags = [str(getattr(step_args, "tag", "paid_reward") or "paid_reward").strip()]

    want_prune = bool(getattr(step_args, "prune_empty", True))
    base_dict = vars(step_args).copy()
    base_dict.pop("tags", None)

    for idx, p_tag in enumerate(pool_tags):
        is_last = idx == len(pool_tags) - 1
        if len(pool_tags) > 1:
            print(f"\n--- Pool bucket {idx + 1}/{len(pool_tags)}: '{p_tag}' ---")
        run_dict = dict(base_dict)
        run_dict["tag"] = p_tag
        run_dict["prune_empty"] = want_prune if is_last else False
        sync_pools.run_sync_pools(SimpleNamespace(**run_dict))


def run_maintain(args) -> None:
    """Main CLI entry point for maintain."""
    config_data: dict[str, dict[str, Any]] = getattr(args, "_toml_config", None) or {}
    argparse_defaults: dict[str, dict[str, Any]] = getattr(args, "_argparse_defaults", None) or {}
    maintain_sec = config_data.get("maintain", {})
    toml_profiles = _normalize_toml_profiles(
        maintain_sec.get("profiles") if isinstance(maintain_sec, dict) else None
    )

    profile_name = str(getattr(args, "profile", "quick") or "quick").strip().lower()
    steps, profile_overrides, err = _resolve_profile_spec(profile_name, toml_profiles)
    if err:
        print(f"[ERROR] {err}")
        return

    raw_steps = str(getattr(args, "steps", "") or "").strip()
    if raw_steps:
        parsed_steps, bad_req = _parse_step_list(raw_steps)
        if bad_req:
            valid_list = ", ".join((*CANONICAL_STEPS, "dicts", "all"))
            print(f"[ERROR] Unknown --steps value(s): {', '.join(bad_req)}. Valid: {valid_list}")
            return
        steps = [s for s in CANONICAL_STEPS if s in set(parsed_steps)]

    raw_skip = str(getattr(args, "skip", "") or "").strip()
    if raw_skip:
        skipped, bad_skip = _parse_step_list(raw_skip)
        if bad_skip:
            valid_list = ", ".join((*CANONICAL_STEPS, "dicts", "all"))
            print(f"[ERROR] Unknown --skip value(s): {', '.join(bad_skip)}. Valid: {valid_list}")
            return
        steps = [s for s in steps if s not in set(skipped)]

    dry_run = bool(getattr(args, "dry_run", False))
    spath = getattr(args, "spath", None)
    user = getattr(args, "user", None)
    plan_only = bool(getattr(args, "plan", False))

    resolved_steps: list[tuple[str, SimpleNamespace, dict[str, Any]]] = []
    all_warnings: list[str] = []
    for step in steps:
        ns, diff, warns = _resolve_step_namespace(
            step,
            argparse_defaults=argparse_defaults,
            config_data=config_data,
            profile_overrides=profile_overrides,
            spath=spath,
            user=user,
            dry_run=dry_run,
        )
        resolved_steps.append((step, ns, diff))
        all_warnings.extend(warns)

    for w in all_warnings:
        print(f"[WARNING] {w}")

    if plan_only:
        _print_plan(profile_name, steps, resolved_steps, toml_profiles, dry_run)
        return

    if not steps:
        print("[!] No maintenance steps selected after applying --skip.")
        return

    if not spath:
        print(
            "[ERROR] --spath is required for maintain "
            "(or set spath under [defaults] in shimmie_tools.toml)."
        )
        return

    mode_lbl = "DRY RUN" if dry_run else "LIVE APPLY"
    print(f"=== Shimmie2 Maintenance: profile='{profile_name}' ({mode_lbl}) ===")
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

    for idx, (step, step_args, diff) in enumerate(resolved_steps, 1):
        cmd_name = STEP_TO_CMD[step]
        opts_str = ", ".join(f"{k}={_format_plan_value(v)}" for k, v in sorted(diff.items()))
        print(f"\n{'=' * 72}")
        print(f"[{idx}/{len(steps)}] {step.upper()} -> {cmd_name} ({mode_lbl})")
        if opts_str:
            print(f"    Options: {opts_str}")
        print(f"{'=' * 72}")
        t0 = time.monotonic()

        if step == "artists":
            from tools import mine_artists

            mine_artists.run_mine_artists(step_args)
        elif step == "characters":
            from tools import mine_characters

            mine_characters.run_mine_characters(step_args)
        elif step == "booru":
            from tools import sync_booru

            sync_booru.run_sync_booru(step_args)
        elif step == "curate":
            from tools import curate_db

            curate_db.curate_existing_tags(step_args)
        elif step == "dedup":
            from tools import dedup_db

            dedup_db.run_dedup_db(step_args)
        elif step == "repair":
            from tools import repair_db

            repair_db.run_repair_db(step_args)
        elif step == "pools":
            _run_pools_step(step_args)

        timings.append((step, time.monotonic() - t0))

    total_elapsed = time.monotonic() - total_start
    print(f"\n{'=' * 72}")
    print(f"[✓] maintain complete ({mode_lbl}) in {_format_elapsed(total_elapsed)}:")
    for step_name, dur in timings:
        print(f"    - {step_name:<12} {_format_elapsed(dur)}")
