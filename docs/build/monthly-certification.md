# Certifying a model for the month

This is the operator's runbook for getting one model from "trained" to "live" before a
rebalance. It was written after the 2026-11 certification, which hit five separate faults in a
row and took two days. Each step below says what to run, what a good result looks like, and what
to do when it is not. Run the steps in order and do not skip the checks: every fault in the
table at the end would have been caught by one of them.

Two things are not the operator's to improvise. A model that fails its gates is not promoted
unless the operator decides to waive it, and nothing here changes the trial counting rules.

## What a month needs

| Stage | Where it runs | Rough time | Output |
| --- | --- | --- | --- |
| Lake healthy and synced | server, then workstation | minutes | `lake/` on the workstation matches the server |
| Panel rebuilt | workstation, research container | tens of minutes | `research/panel.parquet` |
| `certify` | workstation, research container | about 11 hours | `research/certifications/<model id>/` |
| Import and promote | `make promote`, which runs over SSH | minutes | model live on the server |

Start `certify` early. The backtest stage is nearly all of the 11 hours, and the rebalance claims
its job at 23:00 UTC on the last day of the month, so a certification started on the last day is
too late. Plan to begin at least two days before the deadline, which leaves room for one failed
run to be diagnosed and repeated.

Run `certify` somewhere that survives a closed terminal, such as `tmux`. A run that dies in
hour ten starts again from the stage caches, but only for stages that finished.

## Before anything: the checkout and the image

1. Be on `main`, with a clean tree, at the commit you intend to certify with.

   ```sh
   git switch main && git pull --ff-only && git status --short
   ```

   `make research` builds the research image with the checkout's commit as `AGB_VERSION`. That
   commit keys the certification cache and is written into every trial and artifact. A dirty tree
   is marked `-dirty`, and `certify` refuses to run under the default `dev` version. Never certify
   from a dirty tree or a feature branch.

2. Check the server runs a release that contains the pipeline fixes you rely on. If `main` has
   moved since the last deploy, deploy first. Deploying and promoting are the operator's own
   steps, never an agent's.

   ```sh
   make deploy
   ```

3. Check the server has disk. The root disk has been the tight one, at about 80% used with 5 GB
   free on 2026-11-28, while `/mnt/data` has terabytes. A bulk landing writes its work files
   under the container, so check before a backfill.

   ```sh
   ssh casaos.local "df -h / /mnt/data"
   ```

## Step 1: check the lake on the server

The lake is the vendor's data, one Parquet file per session, and it feeds both the panel and the
backtest. Check it before spending hours on a run.

```sh
ssh casaos.local "cd /mnt/data/AppData/agb-trader && ./agb-stack exec pipeline python -m agb.lake 'SELECT max(date), count(*) FROM sep'"
ssh casaos.local "cd /mnt/data/AppData/agb-trader && ./agb-stack exec pipeline python -m agb.lake 'SELECT max(date), count(*) FROM sfp'"
ssh casaos.local "cd /mnt/data/AppData/agb-trader && ./agb-stack exec pipeline python -m agb.lake --check"
```

A good result:

- `sep` and `sfp` both end at the latest session, and both hold the same number of sessions (7271
  from 1998-01-02 to 2026-11-27 on 2026-11-28).
- `sfp` holds SPY. Without it the excess-over-SPY gates are undefined and `certify` fails
  with "no SPY". If `sfp` is empty or missing, go to "When the lake needs a backfill".
- `--check` lists no ticker on two price bases and exits 0.

### When the lake needs a backfill

Backfill only when the lake is wrong: a new dataset such as SFP, a ticker basis problem from
`--check`, or a large gap. A routine month needs none, because the daily `data_pull` keeps the
lake current.

A backfill rewrites history, so pulls must not run at the same time, and the lake digest changes,
which restarts the trial count (see "Trial counting"). Land only the datasets that need it:

```sh
ssh casaos.local "cd /mnt/data/AppData/agb-trader && ./agb-stack run --rm pipeline python -m agb.services.pipeline backfill --only sf1 tickers sfp"
```

`--only` takes any of `sep`, `sf1`, `tickers` and `sfp`, and lands all four when it is left
out. Partitions already in place and unchanged are left alone, so a backfill that died part way
is finished by running it again with `--only` naming the datasets that did not land.

Three known behaviours of a backfill:

- **SF1 is split into quarters** before landing, because splitting a full year at once ran the
  container out of memory under its 1 GB DuckDB cap. This is automatic.
- **A download that ends early is fetched again**, up to three times. The vendor's stream has
  no length to check against, so a cut-short file starts like a zip and only the missing zip
  directory at the end shows it. If all three attempts end short the backfill fails with
  "returned N bytes that are not a whole zip". Run it again; the vendor's side is usually
  transient.
- **Never print `SHARADAR_API_KEY`** when diagnosing a vendor error. Read the key into the
  process from the environment and print only status and byte counts.

A backfill is done when it exits 0 and the Step 1 checks pass.

## Step 2: sync the lake to the workstation

`make research` syncs for you, but a standalone sync lets you check the result first. The sync
only pulls and never deletes.

```sh
make sync-lake
```

A good result is `to-chk=0/N` at the end with N close to the server's file count (32901 on
2026-11-28). Then confirm the workstation sees SPY and the same latest session:

```sh
.venv/bin/python -I -c "
import duckdb
c = duckdb.connect()
print(c.execute(\"select max(date), count(distinct date) from read_parquet('lake/sfp/*/*.parquet', hive_partitioning=1) where ticker='SPY'\").fetchall())
print(c.execute(\"select max(date), count(distinct date) from read_parquet('lake/sep/*/*.parquet', hive_partitioning=1)\").fetchall())
"
```

## Step 3: rebuild the panel

Rebuild the panel every month, and always after any backfill or bulk landing.

```sh
make research CMD="panel"
```

A good result prints `panel: N rows, M months, 1998-03-31 to YYYY-MM-DD, saved to /research/panel.parquet`.
The last month should be the most recent month whose exit session the lake holds.

The panel ranks tickers by name, and the backtest later looks those names up in the lake. A
panel built before a landing can hold names the vendor has since renamed. On 2026-11-28 the vendor
reassigned `ANSS` and the bulk SEP landing moved Ansys's 1998 to 2025 history to `ANSS1`; the old
panel still ranked `ANSS`, and `certify` died at its first month with:

```text
certify: 2003-10-31: ['ANSS'] selected from below the 50 names fed per month; the ranking's top is unusually untradeable
```

That message means the panel and the lake disagree on names. Rebuilding the panel is the fix. Check
before you certify that every panel ticker has price bars; the answer must be 0:

```sh
.venv/bin/python -I -c "
import duckdb
c = duckdb.connect()
print(c.execute(\"select count(distinct ticker) from 'research/panel.parquet' where ticker not in (select distinct ticker from read_parquet('lake/sep/*/*.parquet', hive_partitioning=1))\").fetchall())
"
```

If it is not 0, do not certify. Rebuild the panel from a freshly synced lake and recheck. If it is still
not 0, stop and diagnose; the message above will otherwise cost 30 minutes to 11 hours to reach.

## Step 4: certify

Pick the model id first. It is the artifact's name and is never reused, including after a failed
run, so a repeat needs a new id such as `lgbm-2026-11b`. Then:

```sh
make research CMD="certify --model-id lgbm-2026-11"
```

`--model-id` is required. A positional id fails at once with "the following arguments are
required: --model-id". Run `make research CMD="certify --help"` to see the options. Leave
`--size`, `--hold-through`, the groups and the embargo at their defaults unless you mean to
change the strategy, because each distinct configuration counts as a trial.

`certify` runs three stages: cross-validation, the backtest, and the gates. A good run ends with
a `certification PASSED` or `certification FAILED` line and the manifest. Either one is a
completed run; a failed one still wrote the artifact. Anything else, an exception or `make: ***
Error 1` with no verdict, is a fault. Capture the last lines and go to the table at the end.

Results are cached by commit and configuration, so rerunning an unchanged configuration is
cheap, but it is not a new attempt and gives the same answer.

### Reading the verdict

| Gate | Passes when | What a miss means |
| --- | --- | --- |
| `dsr` | at least 0.90 | the edge is not distinguishable from luck given the number of trials |
| `dsr_2x` | at least 0.90 | the same, with costs doubled |
| `sharpe_net` | above 0 | the model does not beat SPY after modelled costs |
| `start_date` | above 0 on every start date | the edge depends on when the test begins |
| `gross_sharpe` | at most 2.0 | too good to be true; look for leakage |
| `pbo` | at most 0.5 | overfitting across candidates; undefined with one candidate |

On 2026-11-29 `lgbm-2026-11b` had `sharpe_net` 0.28 and a passing `start_date`, but `dsr` 0.47
and `dsr_2x` 0.24, because the edge after 2012 was close to zero. That is a model that is too weak, not a
fault in the process.

### Trial counting

Every distinct configuration run against a panel is a trial, and `dsr` deflates the Sharpe ratio
by the number of them. Two consequences:

- Rerunning with a tweak to chase a pass makes the next pass harder, not easier. Do not tune
  against the gates.
- A change of lake digest, which any backfill or a new dataset causes, changes the panel's
  identity, and the count starts again. That is why landing SPY reset the 2026-11 count.

## Step 5: decide, then promote

If the verdict is `PASSED`, promote:

```sh
make promote MODEL=lgbm-2026-11
```

`make promote` ships the artifact, imports its certification and promotes it, in order, over
SSH, skipping steps already done. The writes only happen on `casaos.local`; `make research` and
`make agb` cannot do them. To see where a model stands without changing anything:

```sh
make promote MODEL=lgbm-2026-11 CMD=check
```

If the verdict is `FAILED`, the default is to leave the live model in place. The server refuses
a failed manifest unless it is deliberately waived for paper, and `lgbm-2026-10` is live on a
waiver, not a pass. Waiving puts a model that failed its gates into the account and is a decision
for the operator, not a step of this runbook. On 2026-11-29 the decision for `lgbm-2026-11b` was
to keep `lgbm-2026-10` for December.

Before promoting anything, also settle any open halt or turnover question for the month's basket.
A promoted model changes the ranking, and a change of ranker can turn the whole book over, which
the basket's turnover check halts. See [the 2026-11 turnover halt](turnover-halt.md).

Promote before 23:00 UTC on the last day of the month, when the rebalance claims its job. A
promote after that applies to the following month.

## The faults of 2026-11, and how each shows

| Symptom | Cause | Fix | Prevented by |
| --- | --- | --- | --- |
| `certify` fails: excess over SPY undefined, no SPY | The lake had no SPY | SPY now lands from Sharadar SFP, `lake/sfp/`; run `backfill --only sfp` if the dataset is empty | Step 1 `sfp` check |
| SF1 backfill killed by the kernel, container out of memory | Splitting the full SF1 export by year under a 1 GB cap | SF1 now splits by quarter | Step 1 disk and `--only` retry |
| `sf1: the export is not a readable zip: File is not a zip file` | The download was cut short but still began with the zip signature | The download is checked for its zip directory and fetched again, up to three times | The retry in `Sharadar.bulk` |
| `certify: error: the following arguments are required: --model-id` | The id was given as a positional argument | `certify --model-id <id>` | Step 4 |
| `certify: <month>: ['<ticker>'] selected from below the 50 names fed per month` | The panel was built before a landing renamed tickers | Rebuild the panel | Step 3 check |
| A model's trial count reset to 0 | The lake digest changed after a landing | None; expected. Do not compare counts across a landing | Trial counting |

## Standing rules

- Certify only from a clean `main` at a committed revision.
- One model id, one attempt. Never reuse an id.
- Do not tune a configuration against the gates.
- Never run a backfill while pulls run, and never print the vendor key.
- Imports and promotes happen only on the server, by `make promote`, by the operator.
