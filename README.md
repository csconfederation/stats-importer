# stats-importer

## Usage

First place demo files to be processed in a directory

Fill out `.env` from `.example.env` and run

`stats-importer --directory /path/to/demo/directory`

or if building/running with cargo

`cargo run --release -- --directory /path/to/demo/directory`

`.env` needs `STATS_API_TOKEN` (the value CSC-Stats holds): Stats refuses imports without it.

Note: CSC-Stats will need to have read access to this directory

use `--season` and `--tier` flags when importing demos that do not have data in CSC-Core.

### Other Info

- Demos can be re-imported even if they exist in the stats DB.

- `--help` exists

## Cleanup

Demos that were imported successfully will be moved into the `_completed` folder in the directory provided.
Demos that were skipped/errored will be placed in `_skipped`, to reprocess just move them back into the root directory provided.

## Historical backfill

The `backfill` command works through one Core season at a time: it skips explicit
forfeits and legacy 1-0/0-1 forfeits, downloads each match's public Backblaze
archive (or its exact legacy CSC DigitalOcean/CSC CDN location), validates it
with `7z` (after unpacking the zstd layer of a `.tar.zst`), recursively discovers demos (including old `demo/` and `demos/`
layouts), and posts each one to `/api/add-match` with `createOnly: false`.
CSC-Stats parses the demo, then deletes and recreates the match in one
transaction, so a parser failure never destroys data and reruns are safe.

Pass `--full-reparse` (regulation and playoff matches) or `--combines` (Combine
and FA Colo). Without `--confirm-season` nothing is written: the run downloads
and discovers demos and records `full_reparse_planned` ledger events.
Each import sends Core's completion date, falling back to the scheduled date, and
overwrites the stored match date.

Historical BO3 map suffixes are preserved when usable. A stale embedded match
ID is replaced with the authoritative Core ID only when it does not identify a
different Core match in that season. A fully unnamed, complete BO3 archive can
fall back to Core's distinct played-map order; partial or mixed-naming archives
cannot use that fallback, though their demos that Core's map names identify
still import. The original archive path, identity source, and any
displaced ID are retained in the ledger. An archive containing fewer demos than
Core's played-map count is recorded as `partial_archive`, but each independently
attributable demo is still imported.

Before a BO3 import, `backfill` and `--directory` list the match's Stats rows via
`STATS_API_URL/graphql`. If any `{id}_n` row names no real Core map, holds a
different map than Core's map `n + 1` (a legacy positional id, even at the key
being written), or has a zero-padded suffix (`_01`), the match stops as
`legacy_rekey_required` until that row is rekeyed. `--directory` also stops if
a row already sits at the key it writes and Core's map has no `map_name` to
confirm it. A demo that resolves to a map Core has no row for (a filename digit
or `stats_demos` index past Core's maps) fails as `ambiguous_map`.

Prerequisites:

- `7z`, `timeout`, `nice`, and `ionice` on the runner host.
- A release build: `cargo build --release`.
- `STATS_API_TOKEN`, `STATS_API_URL` and `DATABASE_URL` (Core) set.
- A host `--workspace` mounted into CSC-Stats at `--api-path-root` (or the
  `STATS_REPAIR_API_PATH_ROOT` environment variable).
- A verified database backup before any write.
- A fresh core-identity mirror in CSC-Stats: add-match returns 503 if it's stale
  by more than 26h, and a season-length run would waste its downloads.

Dry-run a season in low-priority mode:

```bash
scripts/run-backfill-nice.sh \
  --season 19 --full-reparse \
  --workspace /home/csc-core/core-docker/demos/round-repair-work \
  --api-path-root /demos/round-repair-work
```

Write it by adding `--confirm-season 19`. To pilot one match and keep its files,
add `--match-id 7000 --keep-successful`; `--keep-all` also keeps failed attempts.

Every status transition is appended and fsynced to a JSONL ledger under the
workspace. Completed matches resume without replay. Extracted demos are deleted
with their archive when that match finishes, and the whole per-attempt workspace
is also deleted after a failure. `--keep-successful` retains completed matches;
`--keep-all` retains completed and failed attempts. Peak working disk is
therefore bounded to one compressed match archive plus that archive's extracted
contents and the small ledger, subject to the configured size limits when
neither retention flag is used. Retained workspaces accumulate and must be
capacity-planned separately. A process
kill during the final ledger append discards only the incomplete trailing record
on resume; newline-terminated/interior corruption still fails closed.
The Core-match loop is
strictly sequential, with no task spawning or buffered concurrency, and the
runner pauses five seconds between matches by default.

## BO3 archives

For season-20+ BO3s, `--full-reparse` prefers
`matches_demoprocessingstatus.s3_keys` (the canonical per-map upload order)
over the legacy `matches_matches.demo_url` column, which only ever points at
map 1's archive. Each key is downloaded and extracted as its own archive; the
key's position in the array — not any digit embedded in its filename, which
is known to repeat across different maps in some matches — is the map
order. The resulting `statsMatchId` uses that zero-based array position
(`{coreMatchId}_0`, `_1`, ...), matching CSC-Stats' own per-map numbering
convention as observed on live-ingested historical matches; it is not Core's
1-based `matches_matchstats.map_number`.

Before downloading anything, `s3_keys` is validated against Core's scored
maps (`matches_matchstats` rows with a real result, excluding the
unplayed-placeholder row a BO3 gets for a map it never reached) on both
count and order — each key must contain its position's map name. In
practice `s3_keys` is not reliably a *complete* per-map array: most
season-19 BO3s have a `DemoProcessingStatus` row whose `s3_keys` holds just
one key (a single per-map upload alongside the real bundled archive at
`demo_url`) even though multiple maps were played, and a handful of
season-20 matches have a corrupt count (a duplicate upload from a mid-match
restart) or order (same count, keys out of sequence). A validation failure
logs a clear `s3_keys_mismatch` ledger event and falls back to the legacy
single-`demo_url` path for that match — the same path used for BO1s and for
matches with no `s3_keys` row at all — rather than guessing or regressing a
match that already reparses correctly today.

`--bo3-only` restricts the season to `is_bo3 = true` matches. It composes with
`--match-id` and `--full-reparse`, but not with `--combines`:

```bash
scripts/run-backfill-nice.sh \
  --season 20 --full-reparse --bo3-only \
  --workspace /home/csc-core/core-docker/demos/round-repair-work \
  --api-path-root /demos/round-repair-work
```

## Combine reparse

`--combines` reparses a season's Combine and FA Colo matches
(`match_type` `COMBINE`/`FA_COLO`) instead of regulation matches, the same way as
`--full-reparse`. They are always a single map. It sends `matchType: "Combine"` or
`matchType: "FAColo"` from `match_type` and the bare Core `id` as the
Stats match id, as single-file imports do. `--match-id` takes the Core id.
Demos archived before the merge carry the legacy id as `mid{N}`; that counts as
the match's own id, not a displaced one.

Single-file imports look the filename's `mid{N}` up in `matches_matches` by
`id` or `legacy_combine_id` and send the row's `id` as the Stats key (`{id}`;
BO3 maps `{id}_{n-1}`), so a legacy `mid{L}` Combine file posts its Core id. A pre-merge Combine filename can
carry a legacy id that equals a regulation id; `--combine` and `--league` pick
the row explicitly. Without an override, an exact persisted `demo_url` basename
wins; otherwise combine/FA Colo filename markers break ties, with league
remaining the safe default. A legacy-id-only hit needs one of those markers or
`--combine`.

Season scoping uses `season_id`. Combine and FA Colo are tierless (#705): the
importer sends no `tier` for them, even if the Core row still has one.
Regulation and playoff matches keep the home team's tier.

`--combines` can't be combined with `--full-reparse` or `--bo3-only`. It uses
distinct `combines-full-reparse`/`combines-full-reparse-dry-run` mode strings,
so a combine run keeps its own ledger file. A ledger marks a match done
by its Core id, not its Stats key, so a ledger from before the bare-id change
still skips the Combines it completed. Start a fresh ledger to reparse them.

```bash
scripts/run-backfill-nice.sh \
  --season 20 --combines \
  --workspace /home/csc-core/core-docker/demos/round-repair-work \
  --api-path-root /demos/round-repair-work
```
