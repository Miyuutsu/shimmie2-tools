# Shimmie2 Toolsuite Cheat Sheet

Running `./shimmie_tool.py` automatically enters `./venv` (or creates it with `uv`).
- Full flag reference: `./shimmie_tool.py --help-all`
- Persistent defaults: copy `shimmie_tools.toml.example` -> `shimmie_tools.toml` (CLI flags always override)
- Default log & review CSV output directory: `./logs/` (override via `--log-dir` or `[defaults] log_dir`)
- Shell tab-completion: `eval "$(./shimmie_tool.py --completion zsh)"` (or `bash`)

---

## 1. Command Map (27 Commands)

### Import & Export Pipeline (Disk <-> Shimmie2)
| Command | Purpose |
| :--- | :--- |
| `prep-paid` | Symlinks source files read-only into a staging batch, indexes timestamps (`timeline_index.db`), emits `cleanup_staged.sh`, and stamps surviving sidecars (`--stamp-sidecars`). |
| `triage` | GPU/CPU pre-import filter that sorts staging files into keep, `<dir>-comic`, and `<dir>-fluff` with cached `# Verdict:` sidecars. |
| `make-csv` | Curates tags/ratings, checks `blacklist.txt`, and imports directly into Shimmie2 (`--direct-import`) or writes CSVs. |
| `sync-pools` | Creates/updates chronological per-artist Pools (`timeline_index.db`), builds multi-page Pixiv pools (`--from-sources`), and deletes empty pools (`--prune-empty`). |
| `cleanup-paid` | Moves MD5-verified originals from source directories to `<source>-reviewed` (`dry-run`, `apply`, `undo`, `prune-db`); usually invoked via `$BATCH/cleanup_staged.sh`. |
| `export-posts` | Exports filtered posts from `data/images` (`symlink`/`hardlink`/`copy`) with curated `.txt` sidecars, resolution/rating/tag/artist filters, and `--max-per-artist` caps. |

### Live DB Maintenance & Health
| Command | Purpose |
| :--- | :--- |
| `status` | Fast read-only health dashboard: Postgres counts, active `triage:*` queues, SQLite cache coverage/stale rows, DB sizes, and unpruned staging batches. |
| `triage-db` | Non-destructively scans Shimmie2 thumbnails (conservative DB-safe rules by default), tags `triage:fluff`, and caches GPU scores in `triage_db_state.db`. |
| `dedup-db` | Pure-CPU perceptual duplicate detector (64-bit dHash + RGB MAE/block verifier + censor guard) for downscales and same-res re-encodes (`--include-same-res`); migrates metadata/pools with `--merge-to-master`. |
| `curate-db` | Retroactively applies `tagmap.db`, `artists.db`, `characters.db`, and rating/source rules with integer fast-skip, `--rewrites-only`, `--dry-run`, and `tag_histories`/`source_histories` logging. |
| `purge` | Permanently deletes posts matching `blacklist.txt` or inline `--tag` rules (optional `--ignore-whitelist`). |
| `update-tags` | Refreshes sparse posts from `posts_cache.db` (`--from-cache`) or audits mistags / fills `character:tagme` on CPU from `triage_db_state.db` (`--from-triage-cache`). |
| `repair-db` | Modular repairs: `pixiv-sources`, `sparse-ratings`, `counts`, `lint-tags` (`--lint-trust-earliest`), `prune-caches`, `staging-state`, `posts-cache`. |
| `regen-thumbs` | Rebuilds unreadable (`triage:unreadable_thumb`), 0-byte, or missing (`--scan-missing`) WebP thumbnails from `data/images` and clears repaired flags. |
| `verify-disk` | Reconciles `data/images` and `data/thumbs` against PostgreSQL (missing, 0-byte, and verified 32-hex orphan cleanup via `--delete-orphans`). |

### Dictionaries, Maps & One-Off Utilities
| Command | Purpose |
| :--- | :--- |
| `mine-artists` | Mines `alias -> canonical` artist mappings into `database/artists.db` from Postgres URLs, co-occurrence, `wiki_pages`, and Danbooru API (`--danbooru-api`). |
| `mine-characters` | Syncs Danbooru character/series aliases and `series -> series` implications (`--include-series-implications`) into `tagmap.db` & `characters.db`. |
| `sync-booru` | Batch-validates unknown unprefixed DB tags (`--validate-tags`) into `artists.db`/`characters.db`/`tagmap.db` and hydrates booru posts into `posts_cache.db` (`--hydrate-posts`) across Danbooru/Gelbooru/Yande.re/Konachan (+ optional Sankaku). |
| `add-rule` | Adds a single artist alias (`artists.db`) or tag mapping (`tagmap.db`) with validation, chain flattening, and optional live `--apply`. |
| `fix-map` | Repairs `tagmap.db` / CSV maps (`--strip-drops`, breaks 2-cycles & alias-implication loops, flattens chains) and `--revert`s poisoned DB tags via `tag_histories`. |
| `tag-dump` | Dumps low-frequency Postgres tags (`<= --min`) to CSV/`tagmap.db`, auto-marking rare ones `_DROP_`. |
| `generate-db-map` | Diffs a bad import tag (`--target-tag`) against a clean tag (`--reference-tag`) to build tag mappings. |
| `update-ratings` | Recalculates post ratings from tag weights (`-s` safe max, `-q` questionable max). |
| `csv2sqlite` | Converts a CSV into a SQLite `.db` table. |
| `auto-tag` | Standalone GPU sidecar generator (rarely needed; `triage` writes sidecars directly). |
| `import-csv` | Standalone importer for pre-built CSVs (rarely needed; `make-csv --direct-import` skips CSVs). |
| `audit-ratings` | Standalone GPU `tagai:*` injector (largely superseded by `update-tags --from-triage-cache --fill-tagai`). |

---

## 2. State Databases (`database/`)

**Shareable reference dictionaries:**
- `artists.db` — Canonical artist alias map (`mine-artists`, `add-rule`, `curate-db`, `make-csv`).
- `characters.db` — `character -> series` lookup map (`mine-characters`, `curate-db`, `make-csv`).
- `tagmap.db` — Curated tag-rewrite and series-implication rules (`fix-map`, `mine-characters`, `add-rule`, `curate-db`, `make-csv`).
- `tag_rating_dominant.db` — Per-tag rating weights (`make-csv`, `update-ratings`, `repair-db`).

**Private / local board state (keep out of public repos):**
- `posts_cache.db` — Local booru metadata cache (`make-csv --update-cache`, `sync-booru --hydrate-posts`, `triage` Stage 1 MD5 check, `update-tags --from-cache`).
- `triage_db_state.db` — Compressed GPU EVA02/SigLIP scores (`triage_scores`) and checkpoints (`triaged_posts`).
- `dhash_index.db` — 64-bit thumbnail dHashes (`image_dhashes`) and matched duplicate pairs (`downscale_pairs`).
- `timeline_index.db` — Chronological per-artist timestamps indexed by `prep-paid` for `sync-pools`.
- `staging_state.db` — Local staging file paths and completed artist units (`prep-paid`, `triage`, `cleanup-paid`).
- `danbooru_wiki_cache.db` — Cached Danbooru/booru API aliases, tag categories, and post-hydration status for `mine-artists`, `mine-characters`, & `sync-booru` (auto-regenerable).

---

## 3. Pipeline A: Importing New Media (Disk -> Shimmie2)

*(Assumes `spath` and tuned thresholds are set in `shimmie_tools.toml`; add `--spath "$SHIMMIE"` otherwise.)*

```bash
BATCH="/path/to/staging/batch_01"
```

### Step 1: Stage a Batch Read-Only (`prep-paid`)
```bash
# Paid archives (Fanbox / Fantia / Patreon — defaults to paid_reward)
./shimmie_tool.py prep-paid \
  --path "/path/to/media/fanbox" \
  --out "$BATCH" --max-files 50000 --xattr

# Twitter / Pixiv / Skeb (set --platform and --pretags to define the pool bucket)
./shimmie_tool.py prep-paid \
  --path "/path/to/media/twitter" \
  --out "/path/to/staging/twitter_01" \
  --platform twitter --pretags "twitter" --max-files 50000 --xattr
```

### Step 2: Triage Staging Dir (`triage`)
```bash
# Initial GPU + CPU pass (pulls tuned reso_fluff / min_long_side / xattr from shimmie_tools.toml)
./shimmie_tool.py triage --path "$BATCH"

# Fast CPU retriage after rule edits (reuses cached # Verdict: sidecar scores)
./shimmie_tool.py triage --path "$BATCH" --xattr-read --retriage
```
Review `<BATCH>-fluff` and `<BATCH>-comic`, moving back anything you want to keep.

### Step 3: Stamp Artist, Source & Pretags onto Surviving Sidecars
```bash
./shimmie_tool.py prep-paid --stamp-sidecars --out "$BATCH"
```

### Step 4: Direct Import & Update Cache (`make-csv`)
```bash
./shimmie_tool.py make-csv --path "$BATCH"
```

### Step 5: Sync Chronological Pools (`sync-pools`)
```bash
./shimmie_tool.py sync-pools --dry-run
./shimmie_tool.py sync-pools

# Other buckets or multi-page Pixiv sets:
./shimmie_tool.py sync-pools --tag twitter
./shimmie_tool.py sync-pools --from-sources --dry-run
```

### Step 6: Move Verified Originals to `<source>-reviewed`
```bash
"$BATCH/cleanup_staged.sh" dry-run  --spath "/path/to/shimmie2"
"$BATCH/cleanup_staged.sh" apply    --spath "/path/to/shimmie2"
# "$BATCH/cleanup_staged.sh" undo   # rollback if needed
"$BATCH/cleanup_staged.sh" prune-db # run ONLY after apply succeeds
```

---

## 4. Pipeline B: Live Database Maintenance

Run in this order so split aliases unify before `dedup-db`, and duplicates are purged before `update-tags`.

### Step 1: Health Check & Quick Repairs
```bash
./shimmie_tool.py status
./shimmie_tool.py regen-thumbs --scan-missing --dry-run
./shimmie_tool.py verify-disk --dry-run
```

### Step 2: Unify Artists, Characters & Series (`mine-*` -> `curate-db`)
```bash
./shimmie_tool.py mine-artists --danbooru-api --dry-run
./shimmie_tool.py mine-artists --danbooru-api

./shimmie_tool.py mine-characters --include-series-implications --dry-run
./shimmie_tool.py mine-characters --include-series-implications

./shimmie_tool.py sync-booru --validate-tags --dry-run
./shimmie_tool.py sync-booru --validate-tags

# --rewrites-only applies aliases/drops in seconds; run full curate-db (no flag) to propagate additive character->series / series->series implications
./shimmie_tool.py curate-db --rewrites-only --dry-run
./shimmie_tool.py curate-db --rewrites-only
./shimmie_tool.py curate-db --dry-run
./shimmie_tool.py curate-db
```

### Step 3: Live Thumbnail Triage (`triage-db`)
```bash
./shimmie_tool.py triage-db
./shimmie_tool.py triage-db --unflag-tag "artist:example,pixel_art"
./shimmie_tool.py purge --tag triage:fluff --dry-run
./shimmie_tool.py purge --tag triage:fluff
```

### Step 4: Downscale & Same-Res Dedup (`dedup-db` -> `purge` -> `repair-db`)
Defaults are tuned for high-precision purges (`--max-hamming 1 --max-mae 1.5 --max-block-diff 2.0`, RGB pixel verification + censor-conflict guard enabled):
```bash
# Index any new thumbnails + dry-run match/verify
./shimmie_tool.py dedup-db --include-same-res --dry-run

# Tag triage:downscale & migrate tags/source/rating/pools onto masters
./shimmie_tool.py dedup-db --include-same-res --skip-index --merge-to-master

# Purge triage:downscale (ignoring #//whitelist:) without editing blacklist.txt
./shimmie_tool.py purge --tag triage:downscale --ignore-whitelist --dry-run
./shimmie_tool.py purge --tag triage:downscale --ignore-whitelist

# Sync counts & prune/VACUUM dead rows from triage_db_state.db and dhash_index.db
./shimmie_tool.py repair-db --steps counts,prune-caches
./shimmie_tool.py sync-pools --prune-empty
```

**Quick `logs/dedup_db_dry_run.log` spot-check one-liners:**
```bash
# Worst localized edits / censor bars (block=) on [SAME_RES] pairs (field 6)
grep '^\[SAME_RES\]' logs/dedup_db_dry_run.log | sort -t'=' -k6,6gr | head -n 25

# Worst localized edits (block=) on [DOWNSCALE] pairs at dhash=1
grep '^\[DOWNSCALE\]' logs/dedup_db_dry_run.log | grep 'dhash=1' | sort -t'=' -k6,6gr | head -n 25

# Worst global RGB shifts (mae=, field 5)
grep '^\[DOWNSCALE\]' logs/dedup_db_dry_run.log | sort -t'=' -k5,5gr | head -n 20
```

### Step 5: Pure-CPU Mistag Audit & Tag Fill (`update-tags`)
```bash
./shimmie_tool.py sync-booru --hydrate-posts --only-tagme --post-limit 0 --api-delay 0.3
./shimmie_tool.py update-tags --from-triage-cache --flag-mistagged --fill-characters --dry-run
./shimmie_tool.py update-tags --from-cache --only-tagme --dry-run
```

---

## 5. Quick One-Off Utilities

```bash
# Add a single artist alias or tagmap rule and apply live immediately
./shimmie_tool.py add-rule old_artist new_artist --artist --apply
./shimmie_tool.py add-rule old_tag new_tag --apply

# Clean tagmap.db (strip _DROP_ bloat, break cycles/loops, flatten chains; creates .bak)
./shimmie_tool.py fix-map --strip-drops

# Audit tag contradictions (add --lint-trust-earliest for one-time earliest-history censor resolution)
./shimmie_tool.py repair-db --steps lint-tags --dry-run

# Export a filtered training/browsing set with clean .txt sidecars
./shimmie_tool.py export-posts --out /tmp/dataset \
  --tags "solo,highres" --exclude-tags "comic,monochrome" \
  --min-long-side 1024 --max-per-artist 25 --shuffle --dry-run
```

---

## 6. Rules & Gotchas

- **Use `purge --tag` for maintenance sweeps:** Keep `blacklist.txt` strictly for permanent content rules; pass `--tag triage:downscale --ignore-whitelist` for maintenance purges so `#//whitelist:` doesn't accidentally spare duplicates.
- **`--clear-tags` vs. `--clear-cache`:** On both `triage-db` and `dedup-db`, `--clear-tags` strips `triage:*` tags from Postgres while **preserving** the expensive SQLite caches (`triage_scores` and `image_dhashes`). Only add `--clear-cache` to force a full recompute.
- **Staging `triage` reset ladder:** `--reset` restores files while keeping `# Verdict:` sidecars; `--retriage` restores and re-evaluates on CPU; `--full-reset` / `--full-retriage` wipe sidecars and force fresh GPU inference.
- **`--xattr` vs. `--xattr-read`:** `--xattr` reads and caches hashes in filesystem xattrs (writes auto-disabled during `--dry-run`); `--xattr-read` only reads existing xattrs without writing.
- **`sync-booru` credentials & resume:** Danbooru lookups work anonymously; Gelbooru requires `GELBOORU_USER_ID` / `GELBOORU_API_KEY` (or `[sync-booru]` in `shimmie_tools.toml`). Stage B commits every `--chunk-size` posts (default `100`) and logs hits/misses in `booru_post_hydrations`, so `Ctrl+C` is safe and re-runs resume automatically (use `--min-id` to scope recent imports).
