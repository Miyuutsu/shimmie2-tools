# Shimmie2 Toolsuite Cheat Sheet

Running `./shimmie_tool.py` automatically enters `./venv` (or creates it with `uv`).
- Full flag reference: `./shimmie_tool.py --help-all`
- Shell tab-completion: `eval "$(./shimmie_tool.py --completion zsh)"` (or `bash`)

---

## 1. Command Map (20 Commands)

### Import Pipeline (Files on Disk -> Shimmie2)
| Command | Purpose |
| :--- | :--- |
| `prep-paid` | Symlinks source files read-only into a staging batch, indexes timestamps (`timeline_index.db`), emits `cleanup_staged.sh`, and stamps surviving sidecars (`--stamp-sidecars`). |
| `triage` | GPU/CPU pre-import filter that sorts staging files into keep, `<dir>-comic`, and `<dir>-fluff` with cached `# Verdict:` sidecars. |
| `make-csv` | Curates tags/ratings, checks `blacklist.txt`, and imports directly into Shimmie2 (`--direct-import`) or writes CSVs. |
| `sync-pools` | Creates/updates chronological per-artist Shimmie2 Pools from `timeline_index.db`. |
| `cleanup-paid` | Moves MD5-verified originals from source directories to `<source>-reviewed` (`dry-run`, `apply`, `undo`, `prune-db`); usually invoked via `$BATCH/cleanup_staged.sh`. |

### Live DB Maintenance (Existing Shimmie2 Posts)
| Command | Purpose |
| :--- | :--- |
| `triage-db` | Non-destructively scans Shimmie2 thumbnails (conservative DB-safe rules by default), tags `triage:fluff`, and caches GPU scores in `triage_db_state.db`. |
| `mine-artists` | Mines `alias -> canonical` artist mappings into `database/artists.db` from Postgres URLs, `tag_histories`, `wiki_pages`, and Danbooru API. |
| `curate-db` | Retroactively applies `tagmap.db`, `artists.db`, and rating/source rules across live PostgreSQL posts. |
| `dedup-db` | Pure-CPU downscale detector (64-bit dHash + RGB pixel MAE/block verifier + censor-conflict guard) that tags `triage:downscale` and migrates metadata to masters. |
| `purge` | Permanently deletes posts matching `blacklist.txt` while respecting `#//whitelist:` preservation tags. |
| `update-tags` | Refreshes sparse posts from `posts_cache.db` (`--from-cache`) or audits mistags / fills `character:tagme` purely on CPU from `triage_db_state.db` (`--from-triage-cache`). |

### Map, Rating & One-Off Utilities
| Command | Purpose |
| :--- | :--- |
| `tag-dump` | Dumps low-frequency Postgres tags (`<= --min`) to CSV/`tagmap.db`, auto-marking rare ones `_DROP_`. |
| `generate-db-map` | Diffs a bad import tag (`--target-tag`) against a clean tag (`--reference-tag`) to build tag mappings. |
| `fix-map` | Repairs `tagmap.db` / CSV maps and can `--revert` poisoned DB tags via `tag_histories`. |
| `update-ratings` | Recalculates post ratings from tag weights (`-s` safe max, `-q` questionable max). |
| `csv2sqlite` | Converts a CSV into a SQLite `.db` table. |
| `auto-tag` | Standalone GPU sidecar generator (rarely needed; `triage` writes sidecars directly). |
| `import-csv` | Standalone importer for pre-built CSVs (rarely needed; `make-csv --direct-import` skips CSVs). |
| `audit-ratings` | Standalone GPU `tagai:*` injector (largely superseded by `update-tags --from-triage-cache --fill-tagai`). |
| `repair-db` | One-off repairs for fabricated Pixiv sources, false sparse ratings, drifted tag counts, and SQLite state. |

---

## 2. State Databases (`database/`)

- `tagmap.db` / `artists.db` — Curated tag-rewrite and canonical artist-alias rules (`make-csv`, `curate-db`, `update-tags`, `mine-artists`).
- `posts_cache.db` — Local booru metadata cache (`make-csv --update-cache`, `triage` Stage 1 MD5 check, `update-tags --from-cache`).
- `staging_state.db` — Tracks staged files and completed artist folders (`prep-paid`, `triage`, `cleanup-paid`).
- `timeline_index.db` — Chronological per-artist timestamps indexed by `prep-paid` for `sync-pools`.
- `triage_db_state.db` — Compressed GPU EVA02/SigLIP scores (`triage_scores`) and checkpoints (`triaged_posts`) for `triage-db` and `update-tags --from-triage-cache`.
- `dhash_index.db` — 64-bit thumbnail dHashes (`image_dhashes`) and matched pairs (`downscale_pairs`) for `dedup-db`.
- `danbooru_wiki_cache.db` — Cached Danbooru `/tag_aliases.json` and `/artists.json` responses for `mine-artists`.

---

## 3. Pipeline A: Importing New Media (Disk -> Shimmie2)

```bash
SHIMMIE="/path/to/shimmie2"
BATCH="/path/to/staging/batch_01"
```

### Step 1: Stage a Batch Read-Only (`prep-paid`)
```bash
# Paid archives (Fanbox / Fantia / Patreon — platform & dates auto-detected, defaults to paid_reward)
./shimmie_tool.py prep-paid \
  --path "/path/to/media/fanbox" \
  --out "$BATCH" --max-files 50000 --xattr

# Re-slice a specific 50k offset explicitly:
./shimmie_tool.py prep-paid \
  --path "/path/to/media/fanbox" \
  --out "$BATCH" --start-files 100001 --max-files 50000 --xattr

# Twitter / Pixiv / Skeb (set --platform and --pretags to define the pool bucket)
./shimmie_tool.py prep-paid \
  --path "/path/to/media/twitter" \
  --out "/path/to/staging/twitter_01" \
  --platform twitter --pretags "twitter" --max-files 50000 --xattr
```

### Step 2: Triage Staging Dir (`triage`)
```bash
# Initial GPU + CPU pass
./shimmie_tool.py triage \
  --path "$BATCH" --spath "$SHIMMIE" --threads 8 \
  --dedup-downscales --min-long-side 801 \
  --reso-fluff "1024x536,1200x630" \
  --reso-protect "800x600" --xattr

# Fast CPU retriage after rule edits (reuses cached # Verdict: sidecar scores)
./shimmie_tool.py triage \
  --path "$BATCH" --spath "$SHIMMIE" --threads 8 \
  --dedup-downscales --min-long-side 801 \
  --reso-fluff "1024x536,1200x630" \
  --reso-protect "800x600" --xattr-read --retriage
```
Review `<BATCH>-fluff` and `<BATCH>-comic`, moving back anything you want to keep.

### Step 3: Stamp Artist, Source & Pretags onto Surviving Sidecars
```bash
./shimmie_tool.py prep-paid --stamp-sidecars --out "$BATCH"
# Optional extra tag without re-staging:
# ./shimmie_tool.py prep-paid --stamp-sidecars --out "$BATCH" --pretags "twitter"
```

### Step 4: Direct Import & Update Cache (`make-csv`)
```bash
./shimmie_tool.py make-csv \
  --path "$BATCH" --spath "$SHIMMIE" \
  --threads 4 --batch 100 --direct-import --update-cache --xattr
```

### Step 5: Sync Chronological Pools (`sync-pools`)
```bash
# Paid Rewards ("{artist} - Paid Rewards" — default)
./shimmie_tool.py sync-pools --spath "$SHIMMIE" --dry-run
./shimmie_tool.py sync-pools --spath "$SHIMMIE"

# Other buckets:
./shimmie_tool.py sync-pools --spath "$SHIMMIE" --tag twitter
./shimmie_tool.py sync-pools --spath "$SHIMMIE" --tag pixiv
./shimmie_tool.py sync-pools --spath "$SHIMMIE" --tag skeb --title-template "{artist} - Skeb Commissions"
```

### Step 6: Move Verified Originals to `<source>-reviewed`
```bash
"$BATCH/cleanup_staged.sh" dry-run  --spath "$SHIMMIE"
"$BATCH/cleanup_staged.sh" apply    --spath "$SHIMMIE"
# "$BATCH/cleanup_staged.sh" undo   # rollback if needed
"$BATCH/cleanup_staged.sh" prune-db # run ONLY after apply succeeds
```

---

## 4. Pipeline B: Live Database Maintenance

Run in this order so split artist aliases unify before `dedup-db`, and downscales are purged before `update-tags`.

```bash
SHIMMIE="/path/to/shimmie2"
```

### Step 1: Live Thumbnail Triage (`triage-db`)
```bash
# Incremental scan (conservative DB-safe profile by default; caches GPU scores)
./shimmie_tool.py triage-db --spath "$SHIMMIE" --threads 8 --granular-tags

# Protect false-positive tags before purging (also updates triage_db_state.db)
./shimmie_tool.py triage-db --spath "$SHIMMIE" --unflag-tag "artist:example,pixel_art" --dry-run
./shimmie_tool.py triage-db --spath "$SHIMMIE" --unflag-tag "artist:example,pixel_art"

# CPU-only re-evaluation after editing rules in tools/triage.py
./shimmie_tool.py triage-db --spath "$SHIMMIE" --retriage
```
Review `triage:fluff` in Shimmie2, add `triage:fluff` to your purge blacklist file (e.g., `blacklist.txt` or a one-off `triage_purge.txt`), and run `purge`. To strip leftover `triage:fluff*` tags on whitelisted survivors without wiping `triage:unreadable_thumb` or `triaged_posts`:
```sql
BEGIN;
DELETE FROM image_tags it USING tags t WHERE it.tag_id = t.id AND t.tag LIKE 'triage:fluff%';
DELETE FROM tags WHERE tag LIKE 'triage:fluff%';
COMMIT;
```

### Step 2: Unify Artist Aliases & Curate DB (`mine-artists` -> `curate-db`)
```bash
./shimmie_tool.py mine-artists --spath "$SHIMMIE" --danbooru-api --dry-run
./shimmie_tool.py mine-artists --spath "$SHIMMIE" --danbooru-api
./shimmie_tool.py curate-db    --spath "$SHIMMIE"
```
*(Optional: add `--api-lookup-unresolved --api-min-posts 10 --api-limit 500` to query Danbooru `/artists.json` for remaining unresolved handles.)*

### Step 3: Downscale Dedup, Merge & Purge (`dedup-db` -> `purge`)
Defaults are tuned for high-precision purges (`--max-hamming 1 --max-mae 1.5 --max-block-diff 2.0`, with RGB pixel verification and censor-conflict guarding enabled):
```bash
# Index new thumbnails + dry-run match/verify
./shimmie_tool.py dedup-db --spath "$SHIMMIE" --threads 8 --dry-run

# Apply triage:downscale & migrate metadata onto masters (skips Pass 1 hashing)
./shimmie_tool.py dedup-db --spath "$SHIMMIE" --skip-index --threads 8 --merge-to-master

# Purge triage:downscale (once added to blacklist.txt), then clear tags on whitelisted survivors
./shimmie_tool.py purge    --spath "$SHIMMIE" --blacklist blacklist.txt --dry-run
./shimmie_tool.py purge    --spath "$SHIMMIE" --blacklist blacklist.txt
./shimmie_tool.py dedup-db --spath "$SHIMMIE" --clear-tags
```

**Quick `dedup_db_dry_run.log` spot-check one-liners:**
```bash
# Worst global RGB shifts (mae)
grep '^\[DOWNSCALE\]' dedup_db_dry_run.log | sort -t= -k5 -rn | head -n 20

# Worst localized edits / censor bars (block) at dhash=1
grep '^\[DOWNSCALE\]' dedup_db_dry_run.log | grep 'dhash=1' | sort -t= -k6 -rn | head -n 20

# High-res small_id (>= 1800px long side)
awk '/^\[DOWNSCALE\]/ && match($0, /\(([0-9]+)x([0-9]+)\) ->/, m) {
    if ((m[1]+0 > m[2]+0 ? m[1]+0 : m[2]+0) >= 1800) print
}' dedup_db_dry_run.log | shuf -n 20
```

### Step 4: Pure-CPU Mistag Audit & Tag Fill (`update-tags`)
```bash
# Flag EVA02 contradictions (triage:mistagged) & fill character:tagme from triage_db_state.db
./shimmie_tool.py update-tags --spath "$SHIMMIE" \
  --from-triage-cache --flag-mistagged --fill-characters --dry-run

# Refresh sparse/tagme posts from posts_cache.db
./shimmie_tool.py update-tags --spath "$SHIMMIE" \
  --from-cache --only-tagme --dry-run
```
Spot-check `update_tags_dry_run.log`, then drop `--dry-run` to apply.

---

## 5. Rules & Gotchas

- **`blacklist.txt` safety:** If `triage:fluff` or `triage:downscale` is listed in `blacklist.txt`, **always** review/unflag false positives *before* running a live `purge`. Whitelisted posts spared by `#//whitelist:` keep their `triage:*` tag until cleared.
- **`--clear-tags` vs. `--clear-cache`:** On both `triage-db` and `dedup-db`, `--clear-tags` strips `triage:*` tags from Postgres while **preserving** the expensive SQLite caches (`triage_scores` and `image_dhashes`). Only add `--clear-cache` to force a full recompute from scratch.
- **Staging `triage` reset ladder:** `--reset` restores files while keeping `# Verdict:` sidecars; `--retriage` restores and re-evaluates on CPU; `--full-reset` / `--full-retriage` wipe sidecars and force fresh GPU inference.
- **`--xattr` vs. `--xattr-read`:** `--xattr` reads and caches MD5/SHA-256 in filesystem xattrs (writes auto-disabled during `--dry-run`); `--xattr-read` only reads existing xattrs without writing.