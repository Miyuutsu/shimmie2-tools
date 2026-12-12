# Shimmie2 Master Toolsuite

A modular Python CLI suite (`shimmie_tool.py`) for staging, AI-triaging, deduplicating, curating, importing, exporting, and maintaining large multi-terabyte media collections in [Shimmie2](https://github.com/shish/shimmie2) (PostgreSQL).

---

## ✨ Commands (27 Subcommands)

Run `./shimmie_tool.py --help-all` for full options on every subcommand. Persistent defaults can be configured in `shimmie_tools.toml` (see `shimmie_tools.toml.example`).

### Paid Content & Staging Pipeline
- **`prep-paid`**: Streams read-only paid archive directories (Fanbox, Fantia, Patreon, Kemono/Pawchive, gallery-dl), resolves thumbnail fallbacks with archive/manifest safeguards, indexes chronological metadata into `timeline_index.db`, tracks resume checkpoints in `staging_state.db`, emits `cleanup_staged.sh`, and stamps surviving sidecars (`--stamp-sidecars`).
- **`triage`**: 3-stage content classifier (`KEEP`, `-comic`, `-fluff`) combining bulk MD5 lookup, single-open resolution/EXIF/downscale-duplicate pre-filtering (`--dedup-downscales`, `--reso-fluff`, `--reso-protect`, `--min-long-side`), and cascaded in-process GPU inference (`SigLIP-B-16-256` -> SmilingWolf v3 taggers) with reusable `# Verdict:` diagnostic sidecars (`--reset`, `--retriage`, `--full-reset`, `--full-retriage`).
- **`sync-pools`**: Builds and chronologically orders per-artist Shimmie2 Pools from `timeline_index.db`, builds multi-page Pixiv source pools (`--from-sources`), prunes empty pools (`--prune-empty`), and skips unchanged pools.
- **`cleanup-paid`**: Safely moves MD5-verified originals from the source drive into a same-drive `<source>-reviewed` folder with a crash-safe `undo_manifest.jsonl` (`dry-run`, `apply`, `undo`), and trims completed batch rows from `staging_state.db` (`prune-db`) while preserving `completed_units`.

### Import, Export & Tagging
- **`make-csv`**: Curates tags, resolves canonical source URLs, calculates ratings, filters against `blacklist.txt`, updates `posts_cache.db`, and either writes chunked import CSVs or imports straight into Shimmie2 (`--direct-import`).
- **`import-csv`**: Natively imports Shimmie2 `import*.csv` files into PostgreSQL and `data/images`/`data/thumbs`, merging tags/sources/ratings onto existing MD5s.
- **`export-posts`**: Exports filtered posts straight from `data/images` (via `symlink`, `hardlink`, or `copy`) with curated `.txt` sidecars, resolution/rating/tag/artist filters, `--max-per-artist` caps, and `flat` or `by-artist` layouts.
- **`auto-tag`**: Generates missing `.txt` sidecars for images and videos using in-process SmilingWolf v3 GPU inference, automatically shielding already-known MD5s with `tagai:`.
- **`audit-ratings`**: Streams untagged static Shimmie2 thumbnails from PostgreSQL and injects `tagai:*` shadow tags in-process while logging confidences to `ai_quarantine_cache.db`.

### Live Database Maintenance & Health
- **`status`**: Fast, read-only health dashboard summarizing PostgreSQL post/tag/pool counts, active `triage:*` queues, SQLite cache coverage vs. stale rows, local DB sizes, and unpruned staging batches.
- **`triage-db`**: Non-destructively triages existing Shimmie2 thumbnails with conservative DB-safe rules, tags `triage:fluff` / `triage:comic`, supports `--unflag-tag` / `--retriage`, and caches compressed GPU scores in `triage_db_state.db`.
- **`dedup-db`**: Pure-CPU perceptual deduplicator (64-bit dHash + RGB pixel MAE/block verifier + censor-conflict guard) for downscales and exact same-resolution re-encodes (`--include-same-res`), migrating metadata and pool memberships onto masters (`--merge-to-master`).
- **`curate-db`**: Retroactively applies `tagmap.db`, `artists.db`, `characters.db`, `tag_groups.json` parent expansion, CDN URL normalization, and rating upgrades with an integer fast-path skip index, `--rewrites-only` mode, `--dry-run` reporting, and `tag_histories` / `source_histories` audit logging.
- **`update-tags`**: Refreshes sparse/tagme posts from `posts_cache.db` (`--from-cache`) or runs pure-CPU mistag auditing (`--flag-mistagged`), character filling (`--fill-characters`), and `tagai:*` injection (`--fill-tagai`) from `triage_db_state.db` (`--from-triage-cache`).
- **`purge`**: Permanently deletes posts matching `blacklist.txt` or inline `--tag` rules (with optional `--ignore-whitelist`) from PostgreSQL and disk while syncing tag and pool counts.
- **`repair-db`**: Modular database repair suite (`pixiv-sources`, `sparse-ratings`, `counts`, `lint-tags` with optional `--lint-trust-earliest`, `prune-caches`, `staging-state`, `posts-cache`).
- **`regen-thumbs`**: Atomically rebuilds unreadable (`triage:unreadable_thumb`), 0-byte, or missing (`--scan-missing`) WebP thumbnails directly from `data/images` and clears repaired flags.
- **`verify-disk`**: Reconciles `data/images` and `data/thumbs` against PostgreSQL to report missing/0-byte files and safely unlink verified 32-hex orphan files (`--delete-orphans`).
- **`update-ratings`**: Recalculates existing Shimmie2 post ratings from `tag_rating_dominant.db`.

### Dictionaries & Mapping Utilities
- **`mine-artists`**: Mines `alias -> canonical` artist mappings into `database/artists.db` from PostgreSQL URLs, co-occurrence, `wiki_pages`, Danbooru dumps, and the Danbooru API (`--danbooru-api`, cached in `danbooru_wiki_cache.db`).
- **`mine-characters`**: Syncs Danbooru character/series aliases and `series -> series` implications (`--include-series-implications`) into `database/tagmap.db` and `database/characters.db`.
- **`sync-booru`**: Two-stage upstream booru synchronizer across Danbooru, Gelbooru, Yande.re, Konachan, and opt-in Sankaku—batch-validating unknown unprefixed DB tags into `artists.db` / `characters.db` / `tagmap.db` (`--validate-tags`, with Danbooru General/Meta homonym vetoes) and hydrating missing/tagme booru posts into `posts_cache.db` in resumable chunks (`--hydrate-posts`).
- **`add-rule`**: One-off CLI editor to add a single artist alias (`artists.db`) or tag rule (`tagmap.db`) with safety checks, chain flattening, and optional immediate `--apply`.
- **`fix-map`**: Audits and repairs `tagmap.db` or CSV maps—stripping `_DROP_` bloat (`--strip-drops`), breaking 2-cycles and alias-implication loops, flattening multi-hop chains, and optionally reverting poisoned DB tags via `tag_histories` (`--revert`).
- **`generate-db-map`**: Mines 1:1 synonym mappings and prefix rescues by diffing a target batch tag against a reference tag in PostgreSQL.
- **`tag-dump`**: Dumps low-frequency PostgreSQL tags to CSV or `tagmap.db` alongside a namespace and booru impact `.log`.
- **`csv2sqlite`**: Converts generic CSV files (or tagmap CSVs) into SQLite tables.

---

## 🧠 Requirements

- **Python 3.10+** (`uv` recommended — `shimmie_tool.py` auto-bootstraps `./venv` via `uv` if missing)
- **OS**: Linux (filesystem `user.shimmie.*` xattr caching works on ext4, btrfs, xfs, etc.)
- **Database**: Shimmie2 backed by PostgreSQL
- **GPU**: CUDA-capable GPU recommended for `triage`, `triage-db`, `auto-tag`, and `audit-ratings` (falls back to CPU)
- **System Libraries & Optional CLI Fallbacks**:
  - `libvips` (required by `pyvips` for fast WebP thumbnails and Danbooru pixel hashing)
  - `7z` / `7zz` (optional: peeks inside `.7z`/`.rar`/`.cbr` archives during `prep-paid`)
  - `magick` (ImageMagick) and `ffmpeg` / `ffprobe` (optional last-resort fallbacks if `pyvips`/PyAV fail on an odd file)

---

## 💿 Installation & Configuration

```bash
git clone [https://github.com/Miyuutsu/shimmie2-tools.git](https://github.com/Miyuutsu/shimmie2-tools.git)
cd shimmie2-tools
uv venv venv
source venv/bin/activate
uv pip install -r requirements.txt
cp shimmie_tools.toml.example shimmie_tools.toml
cp database/tagmap_example.db database/tagmap.db
```

Edit `shimmie_tools.toml` (gitignored) to set persistent defaults such as `spath`, `threads`, `log_dir`, and per-command thresholds. Any CLI flag overrides the config file, and you can swap configs with `--config /path/to/file.toml` or `SHIMMIE_CONFIG`.

*(GPU setup: install the PyTorch wheel matching your hardware — NVIDIA CUDA, AMD ROCm on Linux via PyTorch's ROCm index, or `torch-directml` on Windows. `shimmie_tool.py` auto-detects CUDA/ROCm, Intel XPU, Apple MPS, DirectML, and CPU, and supports `SHIMMIE_DEVICE=cpu|cuda|dml` and `SHIMMIE_DTYPE=fp32|bf16|fp16` overrides.)*

### Optional Shell Tab-Completion

```bash
# Zsh (add to ~/.zshrc)
eval "$(./shimmie_tool.py --completion zsh)"

# Bash (add to ~/.bashrc)
eval "$(./shimmie_tool.py --completion bash)"
```

---

## 🚀 Common Workflows

*(Examples below assume `spath` and tuned thresholds are configured in `shimmie_tools.toml`; otherwise pass `--spath /path/to/shimmie2` explicitly.)*

### 1. Paid Archive Pipeline (`prep-paid` -> `triage` -> `make-csv` -> `sync-pools` -> `cleanup-paid`)

Pass `--xattr` (read/write) or `--xattr-read` (read-only) to cache validated MD5, SHA-256, dHash, media metadata, and Danbooru pixel hashes in filesystem extended attributes (`user.shimmie.*`), eliminating repeat HDD reads across runs.

```bash
# 1. Stage up to 50k files (stops cleanly at an artist boundary)
./shimmie_tool.py prep-paid \
  --path "/path/to/pawchive/fanbox" \
  --out "/path/to/staging/fanbox_01" \
  --max-files 50000 --xattr

# 2. Triage banners, fluff, comics, and downscaled duplicates + generate AI sidecars
./shimmie_tool.py triage --path "/path/to/staging/fanbox_01"

# 3. Stamp paid_reward, artist:<name>, and source:<url> onto surviving sidecars
./shimmie_tool.py prep-paid --stamp-sidecars --out "/path/to/staging/fanbox_01"

# 4. Import directly into Shimmie2 (sorted sequentially for HDD throughput)
./shimmie_tool.py make-csv --path "/path/to/staging/fanbox_01"

# 5. Build/update chronological per-artist Pools and prune any empty pools
./shimmie_tool.py sync-pools --dry-run
./shimmie_tool.py sync-pools

# 6. Safely move MD5-verified originals to <source>-reviewed (preview -> apply -> prune DB)
"/path/to/staging/fanbox_01/cleanup_staged.sh" dry-run  --spath "/path/to/shimmie2"
"/path/to/staging/fanbox_01/cleanup_staged.sh" apply    --spath "/path/to/shimmie2"
"/path/to/staging/fanbox_01/cleanup_staged.sh" prune-db
```

### 2. Live Board Maintenance & Deduplication

```bash
# Board & cache health overview
./shimmie_tool.py status

# Sync Danbooru artist & character/series aliases, then fast-curate rewritten tags
./shimmie_tool.py mine-artists --danbooru-api
./shimmie_tool.py mine-characters --include-series-implications
# Fast pass for rewritten/aliased tags, or full pass to also propagate new character->series / series->series implications
./shimmie_tool.py curate-db --rewrites-only --dry-run
./shimmie_tool.py curate-db --rewrites-only
# ./shimmie_tool.py curate-db --dry-run   # full pass for additive implications

# Sync Danbooru/Gelbooru artist, character & series metadata, then fast-curate rewritten tags
./shimmie_tool.py mine-artists --danbooru-api
./shimmie_tool.py mine-characters --include-series-implications
./shimmie_tool.py sync-booru --validate-tags --dry-run
./shimmie_tool.py sync-booru --validate-tags
./shimmie_tool.py curate-db --rewrites-only --dry-run
./shimmie_tool.py curate-db --rewrites-only

# Hydrate tagme/uncached booru posts into posts_cache.db (checkpointed), then apply to Postgres
./shimmie_tool.py sync-booru --hydrate-posts --only-tagme --post-limit 0 --api-delay 0.3
./shimmie_tool.py update-tags --from-cache --only-tagme --dry-run
./shimmie_tool.py update-tags --from-cache --only-tagme

# Detect & merge downscales + same-res re-encodes, then purge and prune caches
./shimmie_tool.py dedup-db --include-same-res --dry-run
./shimmie_tool.py dedup-db --include-same-res --skip-index --merge-to-master
./shimmie_tool.py purge --tag triage:downscale --ignore-whitelist --dry-run
./shimmie_tool.py purge --tag triage:downscale --ignore-whitelist
./shimmie_tool.py repair-db --steps counts,prune-caches

# Rebuild missing/unreadable thumbnails & verify disk integrity
./shimmie_tool.py regen-thumbs --scan-missing --dry-run
./shimmie_tool.py verify-disk --dry-run
```

### 3. Filtered Dataset / Post Export

```bash
./shimmie_tool.py export-posts \
  --out "/path/to/export" \
  --tags "solo,highres" --exclude-tags "comic,monochrome" \
  --min-long-side 1024 --max-per-artist 25 \
  --strip-namespaces --replace-underscores --dry-run
```

---

## 🔗 Folder Structure

```text
shimmie2-tools/
├── database/                      # Reference dictionaries (shareable) & private local state DBs
│   ├── artists.db                 # [Shareable] Artist alias -> canonical artist map
│   ├── characters.db              # [Shareable] Character -> series map
│   ├── tag_rating_dominant.db     # [Shareable] Tag rating weights
│   ├── tagmap.db                  # [Shareable] Dynamic sidecar -> canonical tag mappings
│   ├── posts_cache.db             # [Local] Booru/post metadata cache (external download + local updates)
│   ├── danbooru_wiki_cache.db     # [Local] Cached Danbooru/booru API aliases, tag categories & hydration log (auto-created) Danbooru API alias/implication responses (auto-created)
│   ├── dhash_index.db             # [Private] Perceptual thumbnail dHashes & pairs (auto-created)
│   ├── triage_db_state.db         # [Private] Cached GPU triage scores & checkpoints (auto-created)
│   ├── timeline_index.db          # [Private] Chronological paid-media index for sync-pools (auto-created)
│   ├── staging_state.db           # [Private] Local staging/resume/cleanup paths (auto-created)
│   └── ai_quarantine_cache.db     # [Private] Raw AI confidence log from audit-ratings (auto-created)
├── logs/                          # Default output directory for board logs & review CSVs (gitignored)
├── functions/                     # Core shared libraries
│   ├── ai_tagger.py               # In-process SmilingWolf v3 GPU tagger & frame aggregator
│   ├── common.py                  # Paths, log routing, xattr cache, hashing, disk sorting, blacklist parser
│   ├── db_cache.py                # Postgres & SQLite helpers, tagmap.db & dictionary loaders
│   ├── media.py                   # PyVips, Pillow, PyAV, ImageMagick & FFmpeg utilities
│   ├── source_resolver.py         # Canonical URL resolver & structured prefix normalization
│   ├── tags_curation.py           # Tag expansion, enrichment, parent expansion & ratings
│   └── tags_mining.py             # Jaccard co-occurrence tag equivalency miner
├── tools/                         # CLI command handlers (one module per subcommand)
│   ├── add_rule.py                ├── ai_auditor.py            ├── auto_tagger.py
│   ├── cleanup_paid.py            ├── csv2sqlite.py            ├── csv_builder.py
│   ├── curate_db.py               ├── dedup_db.py              ├── export_posts.py
│   ├── fix_map.py                 ├── generate_db_map.py       ├── importer.py
│   ├── mine_artists.py            ├── mine_characters.py       ├── prep_paid.py
│   ├── purge.py                   ├── regen_thumbs.py          ├── repair_db.py
│   ├── status.py                  ├── sync_booru.py            ├── sync_pools.py
│   ├── tag_dump.py                ├── triage.py                ├── triage_db.py
│   ├── update_ratings.py          ├── update_tags.py           └── verify_disk.py
├── shimmie_tools.toml.example     # Sample config file (copy to gitignored shimmie_tools.toml)
├── tag_groups.json                # Danbooru tag hierarchy for parent expansion & curation
├── pyproject.toml                 # Project metadata & Ruff configuration
├── requirements.txt               # Python dependencies
└── shimmie_tool.py                # Master CLI entry point
```

---

## 🗄️ Database Files

Pre-built reference database files are available on Google Drive (base `posts_cache.db` snapshot from **April 19, 2025**, using the Danbooru API and the [nyanko7/danbooru2023 `posts.json` dump](https://huggingface.co/datasets/nyanko7/danbooru2023/blob/main/metadata/posts.json)):

- `posts_cache.db` (~4.1 GB base snapshot)
- Reference dictionaries (`artists.db`, `characters.db`, `tag_rating_dominant.db`, `tagmap.db`)

Place downloaded `.db` files directly into `database/`:

🔗 **[Download Database files on Google Drive](https://drive.google.com/drive/folders/106pn_tpW4QgpPj-kwHC4x6cvdiqw5MaH?usp=drive_link)**

---

## 📜 License

This project is licensed under the **GNU General Public License v3.0**. See the `LICENSE` file for details.

---

## 💖 Credits

- **[Danbooru](https://danbooru.donmai.us/)** — for their rich metadata, API, and tag taxonomy
- **[Shimmie2](https://github.com/shish/shimmie2)** — for the core imageboard framework
- **[SmilingWolf](https://huggingface.co/SmilingWolf)** & **[OpenCLIP / timm](https://github.com/mlfoundations/open_clip)** — for the WD v3 tagging models and SigLIP zero-shot classification
- **[SD-Tag-Editor](https://github.com/derrian-distro/SD-Tag-Editor)** — for the original `tag_groups.json` hierarchy
- **[Babyforce](https://github.com/Babyforce)** — for the original `tag_rating_dominant.db`
- **[ChatGPT](https://chatgpt.com) & Gemini** — for keeping the code clean and the refactoring heavily caffeinated
- All contributors and users 💜
