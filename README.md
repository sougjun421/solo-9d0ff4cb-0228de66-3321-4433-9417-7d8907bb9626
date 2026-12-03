# Asset Lock Service

A single-instance FastAPI service that hands out exclusive write locks for
texture files to render workstations, keeps files and lock state on a local
volume, and survives service restarts without losing a workstation's lock.

The motivating scenario: a workstation has claimed a texture and is mid-edit
when the asset service restarts. After the restart the workstation must be able
to take its lock back with the credential it already holds, within a
configurable window; after that window the orphaned lock is released so nobody
is blocked forever.

## Run it

```bash
docker compose up --build
```

The API listens on <http://localhost:8000>; interactive docs are at
`/docs`. Data lives on the named volume `asset-data`, so `docker compose down`
(without `-v`) followed by `up` is a real restart with state intact.

Configuration (environment variables):

| Variable | Default | Meaning |
| --- | --- | --- |
| `ASSET_DATA_DIR` | `/data` in the image | Volume directory for files and lock state |
| `ASSET_RECLAIM_WINDOW_SECONDS` | `300` | How long a restart-orphaned lock stays reserved for its original holder |
| `ASSET_SWEEP_INTERVAL_SECONDS` | `2` | How often expired locks are released |
| `ASSET_MAX_UPLOAD_BYTES` | `1073741824` | Per-upload size limit |
| `ASSET_ENFORCE_SINGLETON` | `1` | Refuse to start if another instance owns the volume |

## Try it

```bash
BASE=http://localhost:8000

# 1. Claim an exclusive write lock. The credential is returned once.
curl -s -X POST $BASE/assets/wood-floor/lock \
  -H 'content-type: application/json' -d '{"holder":"ws-01"}'

# 2. Replace the file while holding the lock.
curl -s -X PUT $BASE/assets/wood-floor/content \
  -H 'X-Lock-Holder: ws-01' \
  -H "X-Lock-Credential: $CRED" \
  --data-binary @wood-floor.png

# 3. Download always returns the last complete commit.
curl -s $BASE/assets/wood-floor/content -o wood-floor.png

# 4. Hand the lock back explicitly.
curl -s -X DELETE $BASE/assets/wood-floor/lock \
  -H 'content-type: application/json' \
  -d "{\"holder\":\"ws-01\",\"credential\":\"$CRED\"}"

# Restart the service, then the same workstation reclaims within the window:
curl -s -X POST $BASE/assets/wood-floor/lock \
  -H 'content-type: application/json' \
  -d "{\"holder\":\"ws-01\",\"credential\":\"$CRED\"}"
# -> reclaimed:true and a NEW credential; the old one no longer works.
```

Other endpoints: `GET /assets` (lock and commit state per asset),
`GET /healthz`, and `POST /admin/sweep` (force an expired-lock sweep).

### Error codes

| HTTP | `code` | When |
| --- | --- | --- |
| 409 | `conflict` | Lock is held, the lock was not a restart orphan, the reclaim window lapsed, the holder mismatched, or an older grant/generation was presented |
| 409 | `stale_credential` | Upload/release/commit presented a credential from an older grant |
| 404 | `not_found` | No committed file yet |
| 413 | `payload_too_large` | Body exceeds `ASSET_MAX_UPLOAD_BYTES` |
| 400 | `invalid_request` | Missing or malformed request fields |

## Semantics

* **Exclusive locks.** One lock record per asset, stored on the volume. Claim,
  commit, release and sweep all take a per-asset `flock`, so concurrent HTTP
  requests serialise their read-modify-write.
* **Uploads are commits.** The body is streamed to a temp file; the final move
  into `blobs/<asset>/<generation>.blob` happens with `os.replace` only after
  the lock is re-checked. A download always reads the blob named by the last
  recorded commit, so it never sees a partial or uncommitted file.
* **Restart reclaim.** At boot, every lock still on disk gets
  `reclaim_deadline = now + reclaim window` (or its earlier existing deadline,
  so repeated restarts do not extend it). Until that deadline the asset is
  reserved for the original holder: other holders get 409, and the original
  holder can present its old credential to exchange it for a fresh one. After
  the deadline the periodic sweep (or the next claim) releases the lock and
  any workstation may claim normally. Unlocked files are unaffected.
* **Reclaim invalidates the old credential.** Every grant has a new random
  credential. An upload started under an old grant is re-checked at commit time
  and is rejected with `stale_credential`, so an upload that finished after a
  handover cannot overwrite the file. This holds whether the handover came from
  a reclaim, an explicit release, or an expiry sweep.
* **Single instance.** An exclusive `flock` on `<data>/service.pid` makes a
  second process on the same volume fail at startup rather than corrupt state.
* **Commits are immutable per generation.** Older blobs are kept so a download
  that began before a newer commit can finish; the commit record only ever
  points at the newest complete one.

## Test

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q          # 13 tests, including a live-uvicorn race test
python scripts/demo.py       # narrated restart / expiry / handover walkthrough
```

`scripts/demo.py` starts real uvicorn processes and kills them with SIGKILL to
reproduce a crash restart, then prints PASS/FAIL for each acceptance point.

The suite covers the round trip, missing/wrong credentials, live-lock
contention, release, restart reclaim, wrong-holder reclaim, reclaim expiry
with the sweep, restamping of the deadline across restarts, unlocked files
after a restart, singleton enforcement, and a live-uvicorn test where an upload
body is in flight while the lock is released and re-claimed (the late upload
must get 409 and the file must keep its previous content).

## Layout

```
app/config.py    settings from environment
app/store.py     durable lock/commit state, per-asset guards, staging, sweep
app/main.py      FastAPI routes and lifespan (boot sweep + periodic sweeper)
app/errors.py    error types mapped to HTTP status/codes
app/schemas.py   request/response models
tests/           pytest suite, including the live-server race test
scripts/demo.py  narrated end-to-end demonstration (SIGKILL restarts)
```

## Known limitations / follow-ups

* Staged uploads and the periodic sweeper run in the single uvicorn worker; the
  design assumes one process (enforced by the singleton lock). Running multiple
  workers would need the sweeper moved out of each worker.
* There is no authentication of workstation identity beyond possession of the
  credential; anyone who can reach the API and knows the asset id can attempt a
  claim, and rate limiting / TLS are deployment concerns left out of this scope.
* Old generation blobs are never garbage-collected; a retention policy is a
  natural follow-up if storage growth matters.
* The reclaim window is stamped relative to service boot, not to the moment the
  old process died, so a long outage consumes part of the window only from the
  next boot onward; downtime itself does not shorten the window.
