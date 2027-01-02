#!/usr/bin/env python3
"""Vast.ai watchdog (OPTIONAL, PROVIDER-SPECIFIC example).

The generic/recommended resilience layer is provider-agnostic SkyPilot managed jobs
(see ../miner.sky.yaml + ../README.md). This is a self-contained convenience for
operators who specifically use vast.ai and want a zero-infra alternative to SkyPilot.

Keep N labeled vast.ai GPU miners alive; re-rent any that drop.

Ephemeral cloud-rental GPUs are cattle, not pets: hosts go offline and instances get
reclaimed. This runs periodically (GitHub Actions cron) and RECONCILES the desired
number of healthy instances carrying a label:

  * counts running/loading instances (loading = still booting, don't double-rent),
  * destroys clearly-dead ones (offline/exited) so they stop billing,
  * rents the offer with the most hashes per dollar, up to the desired count,
  * pings a dead-man's-switch so the operator is alerted if the WATCHDOG itself stops.

Stateless + idempotent: safe to run every N minutes. It only ever acts on instances
carrying FLEET_LABEL, so it never touches unrelated rentals.

The miner container is self-contained and stateless (its node re-syncs from built-in
seeds on boot), so "recovery" is simply "rent an equivalent box and run the image" —
no checkpoint/restore needed.

Config (env; all optional except the API key, set on the vastai CLI beforehand):
  FLEET_LABEL          instance label to manage           (default nexus-miner)
  FLEET_DESIRED        how many healthy instances to hold  (default 1)
  FLEET_IMAGE          miner image                         (default ghcr.io/0xlattice/lattice-miner-gpu:main)
  FLEET_ONSTART        onstart command                     (default /usr/local/bin/gpu-entrypoint)
  FLEET_RECIPIENTS     REQUIRED to rent: the image's RECIPIENTS, <chain path>=<address>[,...]
  FLEET_HOSTED_CHAINS  the image's HOSTED_CHAINS, space-separated (default empty: Nexus only)
  FLEET_DISK           disk GB                             (default 32)
  FLEET_QUERY          vastai offer search query           (default: any reliable single
                                                            CUDA>=12.6 GPU)
  FLEET_MAX_DPH        do not rent above this $/hr          (default: no limit)
  FLEET_MIN_VALUE      do not rent below this many estimated GH/s per $/hr, so
                       a fleet grows only on offers as good as those it has
                       (default: no floor)
  FLEET_HEARTBEAT_URL  dead-man's-switch ping (e.g. healthchecks.io)  (default none)
  FLEET_DRY_RUN        1: say what would be destroyed and rented, with each
                       instance's bring-up and last log lines; change nothing
  FLEET_REPLACE        instance ids to destroy and rent again, as if dead: to move a
                       box to a new image, which a running box never pulls
                       (default none; ids without FLEET_LABEL are never touched)
  FLEET_UPDATE         instance ids to start again where they are, with the image and settings
                       of now: the box stays rented at its price, and nothing else is rented.
                       What its container held is made again (default none; ids without
                       FLEET_LABEL are never touched)
  FLEET_SELL           the image's SELL: flags of `hearth sell`, to sell hosting on the
                       Hearth market beside the miner           (default empty: sell nothing)
  FLEET_SELLER_KEYS    REQUIRED with FLEET_SELL: a private key (64 hex digits) for each
                       box of FLEET_DESIRED. A box labelled <FLEET_LABEL>-s2 sells with
                       the second; the box rented in its place takes that label and key,
                       so no offer is left with nobody behind it
  FLEET_TUNNELS        each seller's own address: a line "<https url> <Cloudflare tunnel
                       token>" for each of FLEET_SELLER_KEYS, in order (default: a quick
                       tunnel each, which Cloudflare limits per internet address)
  VASTAI_BIN           vastai CLI path                     (default vastai)
"""
import datetime
import json
import os
import re
import shlex
import subprocess
import sys
import urllib.request

VAST = os.environ.get("VASTAI_BIN", "vastai")
LABEL = os.environ.get("FLEET_LABEL", "nexus-miner")
DESIRED = int(os.environ.get("FLEET_DESIRED", "1"))
IMAGE = os.environ.get("FLEET_IMAGE", "ghcr.io/0xlattice/lattice-miner-gpu:main")
ONSTART = os.environ.get("FLEET_ONSTART", "/usr/local/bin/gpu-entrypoint")
DISK = os.environ.get("FLEET_DISK", "32")
RECIPIENTS = os.environ.get("FLEET_RECIPIENTS", "").strip()
REPLACE = set(os.environ.get("FLEET_REPLACE", "").replace(",", " ").split())
UPDATE = set(os.environ.get("FLEET_UPDATE", "").replace(",", " ").split())
SELL = os.environ.get("FLEET_SELL", "").strip()
SELLER_KEYS = os.environ.get("FLEET_SELLER_KEYS", "").split()
TUNNELS = [line.split() for line in os.environ.get("FLEET_TUNNELS", "").splitlines() if line.strip()]
HOSTED_CHAINS = os.environ.get("FLEET_HOSTED_CHAINS", "").strip()
# GPU-model-AGNOSTIC by design: the miner runs on any CUDA GPU, so any model
# qualifies. cuda_vers>=12.6 = the host driver can run the image's
# CUDA 12.6 kernels; a modest inet floor avoids a box that takes forever to pull the
# image. rent_replacement() picks the most hashes per dollar. Narrow it (e.g. a
# specific gpu_name, more VRAM) via the FLEET_QUERY env var if you ever want to.
_DEFAULT_QUERY = (
    "rentable=true verified=true num_gpus=1 cuda_vers>=12.6 "
    f"disk_space>={DISK} reliability>0.98 inet_down>=100"
)
# `or`, not a get() default: GitHub Actions exports `FLEET_QUERY: ${{ vars.X }}` as an
# empty string when the repo var is unset, so os.environ.get("FLEET_QUERY", default)
# would return "" (the key exists) — silently dropping every safety constraint and
# letting the watchdog rent unverified / low-CUDA boxes. Treat empty as unset.
QUERY = os.environ.get("FLEET_QUERY") or _DEFAULT_QUERY
MAX_DPH = float(os.environ.get("FLEET_MAX_DPH") or "inf")
MIN_VALUE = float(os.environ.get("FLEET_MIN_VALUE") or "0")
DRY_RUN = os.environ.get("FLEET_DRY_RUN", "") in ("1", "true")
HEARTBEAT_URL = os.environ.get("FLEET_HEARTBEAT_URL", "").strip()

RUNNING = {"running"}
# Destruction is an ALLOWLIST, not a denylist: only tear down instances in a KNOWN
# terminal state. Everything else — running, still-booting, or a status string we don't
# recognize — is left alone and counts toward capacity. This is deliberate: classifying
# "anything not explicitly healthy" as dead would destroy a healthy/booting box (or one
# reporting a transient/unknown status like a Docker restart or an empty status right
# after create) and rent a paid replacement — the exact runaway spend this guards against.
# A genuinely-missing box surfaces as a heartbeat gap, not as churn. Extend TERMINAL only
# with statuses confirmed terminal against `vastai show instances --raw`.
TERMINAL = {"exited", "offline", "inactive", "error"}
# Vast reports a box `offline` when it loses touch with the host, which also
# happens to a box that is mining (its logs still arrive, its GPU figures go
# stale). Such a box is dead only once its log has been silent this long.
SILENT = 15 * 60
# A box that has not started this long after it was rented never will: Vast
# has been seen to leave one `loading` with no container and its intended
# state `stopped`, for hours, while it still counted toward the fleet.
STUCK = 60 * 60


def vast(args, answer=None):
    """Run a vastai CLI command, returning (stdout, ok). Fails safe on any launch error.
    `answer` is typed at any question it asks."""
    try:
        r = subprocess.run([VAST, *args], input=answer, capture_output=True, text=True,
                           timeout=120)
    except (OSError, subprocess.SubprocessError) as e:
        print(f"  ! could not run vastai {' '.join(args[:2])}: {type(e).__name__}")
        return "", False
    if r.returncode != 0:
        print(f"  ! vastai {' '.join(args[:2])} exit={r.returncode}: {r.stderr.strip()[:200]}")
    return r.stdout, r.returncode == 0


def still_logging(inst):
    """Whether the box wrote a timestamped log line in the last SILENT seconds."""
    out, ok = vast(["logs", str(inst["id"]), "--tail", "200"])
    if not ok:
        return False
    stamps = re.findall(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)", out, re.M)
    if not stamps:
        return False
    last = datetime.datetime.strptime(stamps[-1], "%Y-%m-%dT%H:%M:%SZ")
    last = last.replace(tzinfo=datetime.timezone.utc)
    return (datetime.datetime.now(datetime.timezone.utc) - last).total_seconds() < SILENT


def is_dead(inst):
    status = status_of(inst)
    if status == "loading" or (status != "running" and inst.get("intended_status") == "stopped"):
        age = datetime.datetime.now(datetime.timezone.utc).timestamp() - (inst.get("start_date") or 1e18)
        if age > STUCK:
            print(f"  instance {inst['id']} has not started {age / 3600:.1f} h after renting: dead")
            return True
        return False
    if status not in TERMINAL:
        return False
    if status == "offline" and still_logging(inst):
        print(f"  instance {inst['id']} reports offline but is still logging: kept")
        return False
    return True


def seller_of(inst):
    """Which of SELLER_KEYS (from 1) the box sells with, by its label; None when none."""
    m = re.fullmatch(re.escape(LABEL) + r"-s([1-9]\d*)", inst.get("label") or "")
    return int(m[1]) if m else None


def ours(inst):
    return inst.get("label") == LABEL or seller_of(inst) is not None


def fleet_instances():
    out, ok = vast(["show", "instances", "--raw"])
    if not ok:
        return None  # None = API failure: do NOTHING this cycle (fail safe, don't churn)
    try:
        allinst = json.loads(out)
    except json.JSONDecodeError:
        print("  ! could not parse instances JSON")
        return None
    return [i for i in allinst if ours(i)]


def status_of(inst):
    return (inst.get("actual_status") or inst.get("cur_state") or "unknown").lower()


def hash_rate(offer):
    """Estimated SHA-256 GH/s. Offers list only float speed (total_flops, in TFLOPS),
    and integer speed per flop depends on the architecture (compute_cap), so ranking
    by flops picks the wrong card. Ratios from hashcat mode 1400: GTX 1080 Ti 4.3 GH/s,
    RTX 2080 5.5, RTX 3080 7.2, RTX 4090 22."""
    cap = offer.get("compute_cap") or 0
    per_tflop = 0.38 if cap < 700 else 0.5 if cap < 800 else 0.25
    return (offer.get("total_flops") or 0) * per_tflop


def matching_offers(exclude=()):
    """The offers a box may be rented from, or None when they cannot be read."""
    out, ok = vast(["search", "offers", QUERY, "-o", "dph+", "--limit", "1000", "--raw"])
    if not ok:
        return None
    try:
        return [o for o in json.loads(out)
                if o.get("id") is not None
                and 0 < (o.get("dph_total") or 0) <= MAX_DPH
                and hash_rate(o) / o["dph_total"] >= MIN_VALUE
                and o["id"] not in exclude]
    except json.JSONDecodeError:
        print("  ! could not parse offers JSON")
        return None


def box_env(seller=None):
    """What a box is told at its start. `seller` is which of SELLER_KEYS it sells hosting with."""
    env = {"RECIPIENTS": RECIPIENTS, "HOSTED_CHAINS": HOSTED_CHAINS}
    if seller:
        env |= {"SELL": SELL, "SELLER_KEY": SELLER_KEYS[seller - 1]}
        if TUNNELS:
            env["PUBLIC_URL"], env["TUNNEL_TOKEN"] = TUNNELS[seller - 1]
    return env


def update(inst):
    """Start a box again where it is, with the image and settings of now. Returns whether it was."""
    seller = seller_of(inst)
    if not RECIPIENTS or (seller and not (SELL and seller <= len(SELLER_KEYS))):
        print(f"  ! instance {inst['id']} not updated: its settings are not all given")
        return False
    print(f"  updating instance {inst['id']} where it is" + (f", seller {seller}" if seller else ""))
    if DRY_RUN:
        print("  -> dry run: not updated")
        return True
    out, ok = vast(["update", "instance", str(inst["id"]), "--image", IMAGE,
                    "--env", json.dumps(box_env(seller)), "--onstart", ONSTART])
    # The answer holds the box's settings, its keys among them: never print it.
    # The CLI exits 0 also when nothing was updated.
    done = ok and f"Instance {inst['id']} updated successfully" in out
    # Only written down so far (seen 2027-01-02): the box goes on as it was until
    # its container is made again, which keeps its place on the GPU.
    if done:
        out, ok = vast(["recycle", "instance", str(inst["id"])])
        done = ok and f"Recycling instance {inst['id']}" in out
    print("  -> updated, starting again" if done else "  ! not updated")
    return done


def rent_replacement(exclude=(), seller=None):
    """Rent the matching offer with the most hashes per dollar, not in `exclude`. Returns the offer id on
    success, else None. `exclude` lets a multi-rent cycle skip offers it already took,
    so renting need>1 doesn't retarget the same single best offer every time. `seller`
    is which of SELLER_KEYS it sells hosting with; None sells none."""
    if not RECIPIENTS:
        # The entrypoint exits without it, leaving a billed box that never mines.
        print("  ! FLEET_RECIPIENTS is not set: not renting")
        return None
    offers = matching_offers(exclude)
    if offers is None:
        return None
    if not offers:
        print(f"  no offer matching query (price limit ${MAX_DPH}/hr, "
              f"at least {MIN_VALUE:g} est. GH/s per $/hr)")
        return None
    o = max(offers, key=lambda o: hash_rate(o) / o["dph_total"])
    print(f"  renting offer {o['id']} ({o.get('gpu_name')}, est. {hash_rate(o):.1f} GH/s, {hash_rate(o) / o['dph_total']:.0f} per $/hr) @ ${o['dph_total']:.4f}/hr {o.get('geolocation','')}")
    if DRY_RUN:
        print("  -> dry run: not rented")
        return o["id"]
    env = box_env(seller)
    out, ok = vast([
        "create", "instance", str(o["id"]),
        "--image", IMAGE, "--disk", DISK,
        # Quoted after the name: the CLI's own parser takes a quote before it as part of the name.
        "--env", " ".join(f"-e {k}={shlex.quote(v)}" for k, v in env.items()),
        "--onstart-cmd", ONSTART, "--label", f"{LABEL}-s{seller}" if seller else LABEL, "--raw",
    ])
    # Vast's answer names the new box (`new_contract`) and carries that box's
    # own API key: never print it. A box is made when a contract is named,
    # even when `success` says false (seen 2026-12-22).
    try:
        answer = json.loads(out) if ok else {}
    except json.JSONDecodeError:
        answer = {}
    contract = answer.get("new_contract") if isinstance(answer, dict) else None
    if contract:
        print(f"  -> rented: instance {contract}" + (f", seller {seller}" if seller else ""))
        return o["id"]
    why = {k: answer.get(k) for k in ("error", "msg") if isinstance(answer, dict) and answer.get(k)}
    print(f"  -> rent failed: {why or 'no instance named in the answer'}")
    return None


def ping_heartbeat():
    if not HEARTBEAT_URL:
        return
    try:
        urllib.request.urlopen(HEARTBEAT_URL, timeout=10)
        print("  heartbeat pinged")
    except Exception as e:  # noqa: BLE001 - heartbeat is best-effort
        print(f"  ! heartbeat ping failed: {e}")


def main():
    # GitHub hides a secret in its logs whole, or line by line: hide each key.
    for k in SELLER_KEYS + [t[-1] for t in TUNNELS]:
        if os.environ.get("GITHUB_ACTIONS"):
            print(f"::add-mask::{k}")
    if SELL and not (len(set(SELLER_KEYS)) == len(SELLER_KEYS) >= DESIRED
                     and all(re.fullmatch(r"[0-9a-f]{64}", k) for k in SELLER_KEYS)):
        print(f"FLEET_SELL needs FLEET_SELLER_KEYS: {DESIRED} different private keys, 64 hex digits each")
        return 1
    # Two boxes on one tunnel would each get half of the other's visitors.
    if SELL and TUNNELS and not (len(TUNNELS) == len(SELLER_KEYS)
                                 and all(len(t) == 2 and t[0].startswith("https://") for t in TUNNELS)
                                 and all(len({t[i] for t in TUNNELS}) == len(TUNNELS) for i in (0, 1))):
        print("FLEET_TUNNELS needs a line for each of FLEET_SELLER_KEYS: a different https address and tunnel token")
        return 1
    inst = fleet_instances()
    if inst is None:
        print("vast API unavailable — skipping this cycle (no changes)")
        # Do NOT ping heartbeat on API failure: a stuck vast API should surface as a
        # missed heartbeat rather than silently look healthy.
        return 0

    unknown = REPLACE - {str(i["id"]) for i in inst}
    if unknown:
        print(f"FLEET_REPLACE names no instance labelled {LABEL}: {' '.join(sorted(unknown))}")
        return 1
    unknown = UPDATE - {str(i["id"]) for i in inst}
    if unknown or UPDATE & REPLACE:
        print(f"FLEET_UPDATE names no instance labelled {LABEL}, or one to replace: {' '.join(sorted(unknown or UPDATE & REPLACE))}")
        return 1
    replaced = [i for i in inst if str(i["id"]) in REPLACE]
    running = [i for i in inst if status_of(i) in RUNNING and i not in replaced]
    dead = [i for i in inst if i not in replaced and is_dead(i)]
    # kept = running + still-booting + any UNKNOWN status: everything we don't destroy,
    # and everything that counts toward capacity (so a slow ~7min image pull, reported
    # as a booting/unknown status, doesn't trigger a duplicate rent next cycle).
    kept = [i for i in inst if i not in replaced and i not in dead]
    if DRY_RUN:
        out, ok = vast(["show", "instances", "--raw"])
        if ok:
            others = [i for i in json.loads(out) if not ours(i)]
            print(f"instances without the label, never touched: {len(others)}")
    print(f"label={LABEL}: running={len(running)} kept(incl. booting)={len(kept)} "
          f"dead={len(dead)} replaced={len(replaced)} desired={DESIRED}")

    if DRY_RUN:
        for i in inst:
            print(f"  instance {i['id']} {i.get('gpu_name')} {i.get('label')} status={status_of(i)} ${i.get('dph_total')}/hr "
                  f"gpu={i.get('gpu_util')}% {i.get('gpu_temp')}C cpu={i.get('cpu_util')}")
            # Its bring-up (the GPU's speed among it), then its last lines.
            out, ok = vast(["logs", str(i["id"]), "--tail", "2000"])
            lines = out.splitlines() if ok else []
            boot = [line for line in lines if line.startswith("mining bring-up:")]
            # The miner's own lines (blocks submitted, refused, failed), which
            # the node's chatter would push out of the last few lines.
            miner = [line for line in lines if line.startswith("lattice-miner: ")]
            hearth = [line for line in lines if line.startswith("hearth: ")]
            last = [line for line in lines[-10:] if line not in miner and line not in hearth]
            for line in boot[:6] + ["…"] + miner[-15:] + ["…"] + hearth[-25:] + ["…"] + last if boot or hearth else lines[-25:]:
                print(f"    | {line}")

    # A list, so that each is tried whatever became of the one before.
    failed = not all([update(i) for i in inst if str(i["id"]) in UPDATE])
    # A box that still mines goes only when another can be rented in its place.
    places = len(matching_offers() or []) if replaced else 0
    for i in dead + replaced:
        why = "replaced" if i in replaced else "dead"
        if i in replaced:
            if places <= 0:
                print(f"  instance {i['id']} is not replaced: no offer to rent in its place")
                kept.append(i)
                continue
            places -= 1
        if DRY_RUN:
            print(f"  dry run: would destroy {why} instance {i['id']} (status={status_of(i)})")
            continue
        print(f"  destroying {why} instance {i['id']} (status={status_of(i)})")
        # The CLI asks to confirm, and exits 0 when the destroy does not happen,
        # printing why instead.
        out, ok = vast(["destroy", "instance", str(i["id"])], answer="y\n")
        if not (ok and f"destroying instance {i['id']}" in out):
            print(f"  ! instance {i['id']} not destroyed: {out.strip()[:300]}")
            failed = True
            if i in replaced:
                kept.append(i)  # still running: no replacement for it

    have = len(kept)
    need = max(0, DESIRED - have)
    rented = 0
    if need:
        print(f"  need {need} more to reach desired={DESIRED}")
        tried = set()
        # The seller keys no box has: two boxes with one would sign over each other.
        free = [n for n in range(1, len(SELLER_KEYS) + 1) if n not in map(seller_of, kept)] if SELL else []
        for n in range(need):
            oid = rent_replacement(exclude=tried, seller=free[n] if SELL else None)
            if oid is None:
                break  # no offer available / create failed — retry next cycle
            tried.add(oid)
            rented += 1
    else:
        print("  fleet at desired capacity")

    # Ping the dead-man's switch only if capacity is met or we made progress toward it.
    # If we needed boxes and rented NONE (no affordable offer / vast rejecting creates),
    # skip the ping so a fleet stuck below desired surfaces as a missed heartbeat rather
    # than silently looking healthy.
    if DRY_RUN:
        return 0
    if failed:
        # A box that would not go is still billing, and one not updated runs as before: fail the run so it shows.
        return 1
    if need == 0 or rented > 0:
        ping_heartbeat()
    else:
        print("  needed capacity but rented none — skipping heartbeat so the shortfall alerts")
    return 0


if __name__ == "__main__":
    sys.exit(main())
