#!/usr/bin/env python3
"""End-to-end check of atomic group reservations.

Manages its own lab (three agents plus a control process) on loopback so the
crash-recovery scenario can kill and restart individual processes. Requires
BALLAST_DSN for the catalog; pool and object names are unique per run, so the
script is safe to repeat against the same database.

Scenarios:
  1. happy path: one batch reserves objects on two pools, then uploads.
  2. replay: the same batch document returns the identical result.
  3. all-or-nothing: one oversized object rejects the batch and leaves no
     placeholder in the catalog or on the nodes.
  4. contention: two batches racing for the same free blocks; exactly the one
     that fits commits, the loser leaves nothing behind.
  5. crash recovery: control killed mid-allocation; the retry settles the
     batch to one unique result and other placeholders keep working.
  6. expiry: an abandoned mid-allocation batch is settled by the sweep once
     its node is reachable again.
"""

import hashlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BLOCK = 4096
CAPACITY = 16 << 20
CAPACITY_BLOCKS = CAPACITY // BLOCK
CHUNK = 1 << 20

RUN = "g%x%x" % (time.time_ns() & 0xFFFFFFFF, os.getpid() & 0xFFFF)
NORTH, SOUTH, EAST = (f"{RUN}-{name}" for name in ("north", "south", "east"))


def blocks_of(size):
    return (size + BLOCK - 1) // BLOCK


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def call(base, path, method="GET", data=None, expected=200, timeout=45):
    body = data if isinstance(data, bytes) else (
        None if data is None else json.dumps(data).encode()
    )
    kind = "application/octet-stream" if isinstance(data, bytes) else "application/json"
    request = urllib.request.Request(
        base + path, data=body, method=method, headers={"Content-Type": kind}
    )
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as err:
        response = err
    with response:
        content = response.read()
        if response.status != expected:
            raise AssertionError((method, path, response.status, expected, content[:1024]))
        if "application/json" in response.headers.get("Content-Type", ""):
            return json.loads(content)
        return content


def wait_http(base, path="/health", timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            return call(base, path, timeout=3)
        except (OSError, AssertionError, TimeoutError):
            time.sleep(0.1)
    raise RuntimeError(f"service did not answer {base}{path}")


class Stack:
    def __init__(self, dsn):
        self.dsn = dsn
        self.dir = tempfile.mkdtemp(prefix="ballast-groups-")
        self.binary = os.path.join(self.dir, "ballast")
        self.procs = {}
        self.control_url = ""
        self.control_port = 0
        self.agent_url = {}
        self.agent_port = {}

    def build(self):
        subprocess.run(
            ["go", "build", "-o", self.binary, "./cmd/poolballast"], cwd=REPO, check=True
        )

    def _start(self, key, args):
        log = open(os.path.join(self.dir, key + ".log"), "ab")
        proc = subprocess.Popen(
            [self.binary] + args, stdout=log, stderr=subprocess.STDOUT,
            env={**os.environ, "BALLAST_DSN": self.dsn},
        )
        self.procs[key] = proc

    def start_agent(self, pool):
        # A restarted agent keeps its port: the catalog registration binds the
        # pool to this endpoint.
        port = self.agent_port.setdefault(pool, free_port())
        self.agent_url[pool] = f"http://127.0.0.1:{port}"
        self._start(f"agent-{pool}", [
            "agent", "-pool", pool, "-listen", f"127.0.0.1:{port}",
            "-volume", os.path.join(self.dir, pool),
            "-capacity", str(CAPACITY), "-block-size", str(BLOCK),
        ])
        wait_http(self.agent_url[pool])

    def stop_agent(self, pool):
        proc = self.procs.pop(f"agent-{pool}")
        proc.kill()
        proc.wait()

    def pause_agent(self, pool):
        os.kill(self.procs[f"agent-{pool}"].pid, signal.SIGSTOP)

    def start_control(self):
        if not self.control_port:
            self.control_port = free_port()
        self.control_url = f"http://127.0.0.1:{self.control_port}"
        self._start("control", ["control", "-listen", f"127.0.0.1:{self.control_port}"])
        wait_http(self.control_url)

    def kill_control(self):
        proc = self.procs.pop("control")
        proc.kill()
        proc.wait()

    def cleanup(self):
        for proc in self.procs.values():
            proc.kill()
        for proc in self.procs.values():
            proc.wait()
        self.procs.clear()
        shutil.rmtree(self.dir, ignore_errors=True)


STACK = None


def c(path, method="GET", data=None, expected=200, timeout=45):
    return call(STACK.control_url, path, method, data, expected, timeout)


def inventory(pool):
    return c(f"/v1/pools/{pool}/inventory")


def free_blocks(pool):
    return inventory(pool)["free_blocks"]


def piece_tokens(pool):
    return {p["token"] for p in inventory(pool)["pieces"]}


def post_group(gid, items, ttl=600, expected=200):
    doc = {
        "group_id": gid, "ttl_seconds": ttl,
        "items": [
            {"object": obj, "pool": pool, "size": size, "expected_generation": gen}
            for obj, pool, size, gen in items
        ],
    }
    return c("/v1/reservation-groups", "POST", doc, expected)


def get_group(gid, expected=200):
    return c(f"/v1/reservation-groups/{gid}", expected=expected)


def get_reservation(rid):
    return c(f"/v1/reservations/{rid}")


def release_reservation(rid):
    return c(f"/v1/reservations/{rid}", "DELETE")


def upload(rid, name, data):
    for off in range(0, len(data), CHUNK):
        part = data[off:off + CHUNK]
        assert c(f"/v1/reservations/{rid}/chunks?offset={off}", "PUT", part)["written"] == off + len(part)
    receipt = c(f"/v1/reservations/{rid}/confirm", "POST")
    assert receipt["digest"] == hashlib.sha256(data).hexdigest()
    obj = c(f"/v1/objects/{name}")
    assert obj["digest"] == receipt["digest"]
    return obj


def scenario_happy(prefix):
    """A batch spanning two pools commits, then accepts uploads per item."""
    data = {
        prefix + "-a1": (NORTH, b"alpha-" * 1400),
        prefix + "-a2": (NORTH, b"beta-" * 2600),
        prefix + "-a3": (SOUTH, b"gamma-" * 700),
    }
    gid = prefix + "-ga"
    doc = [(name, pool, len(payload), 0) for name, (pool, payload) in data.items()]
    before_n, before_s = free_blocks(NORTH), free_blocks(SOUTH)
    view = post_group(gid, doc)
    assert view["status"] == "open", view
    assert [item["request_id"] for item in view["items"]] == [gid + "." + name for name in data]
    tokens = {item["request_id"]: item["token"] for item in view["items"]}
    assert all(item["status"] == "open" for item in view["items"])
    assert all(item["physical"]["token"] == item["token"] for item in view["items"])
    spent_n = sum(blocks_of(len(p)) for pool, p in data.values() if pool == NORTH)
    spent_s = sum(blocks_of(len(p)) for pool, p in data.values() if pool == SOUTH)
    assert free_blocks(NORTH) == before_n - spent_n
    assert free_blocks(SOUTH) == before_s - spent_s

    replay = post_group(gid, doc)
    assert {i["request_id"]: i["token"] for i in replay["items"]} == tokens, "replay must return identical tokens"

    drifted = [(doc[0][0], NORTH, doc[0][2] + BLOCK, 0)] + doc[1:]
    assert post_group(gid, drifted, expected=409)["code"] == "conflict"

    for name, (pool, payload) in data.items():
        upload(gid + "." + name, name, payload)
        assert c(f"/v1/objects/{name}/bytes") == payload
    assert get_group(gid)["status"] == "open"
    return list(data)


def scenario_all_or_nothing(prefix):
    """One item that cannot fit rejects the whole batch on both sides."""
    gid = prefix + "-gb"
    names = [prefix + "-b1", prefix + "-b2"]
    doc = [(names[0], NORTH, BLOCK, 0), (names[1], NORTH, 1 << 30, 0)]
    before_n = free_blocks(NORTH)
    before_promised = c(f"/v1/pools/{NORTH}/audit")["totals"]["blocks_promised"]
    failure = post_group(gid, doc, expected=507)
    assert failure["code"] == "no_space", failure

    recorded = get_group(gid)
    assert recorded["status"] == "rejected" and recorded["failure_code"] == "no_space", recorded
    for name in names:
        assert get_reservation(gid + "." + name)["status"] == "released"
    assert free_blocks(NORTH) == before_n, "rejected group left physical blocks allocated"
    assert c(f"/v1/pools/{NORTH}/audit")["totals"]["blocks_promised"] == before_promised
    queue = c(f"/v1/reservations?pool={NORTH}&status=active&limit=250")
    assert not any(item["request_id"].startswith(gid + ".") for item in queue["items"])

    again = post_group(gid, doc, expected=507)
    assert again["code"] == failure["code"] and again["message"] == failure["message"], \
        "replay must return the recorded rejection"

    # A batch that fits on one pool but not the other leaves neither side occupied.
    gid2 = prefix + "-gb2"
    before_n, before_s = free_blocks(NORTH), free_blocks(SOUTH)
    failure = post_group(gid2, [
        (prefix + "-b3", NORTH, 2 * BLOCK, 0),
        (prefix + "-b4", SOUTH, 1 << 30, 0),
    ], expected=507)
    assert failure["code"] == "no_space"
    assert get_group(gid2)["status"] == "rejected"
    assert free_blocks(NORTH) == before_n and free_blocks(SOUTH) == before_s, \
        "cross-pool rejection left placeholders behind"


def scenario_concurrent_same_group(prefix):
    """Concurrent identical posts of one new batch commit exactly once."""
    gid = prefix + "-gs"
    doc = [(prefix + "-s1", NORTH, BLOCK, 0), (prefix + "-s2", SOUTH, 2 * BLOCK, 0)]
    barrier = threading.Barrier(5)
    outcomes = []
    guard = threading.Lock()

    def attempt():
        barrier.wait()
        view = post_group(gid, doc)
        with guard:
            outcomes.append(view)

    threads = [threading.Thread(target=attempt) for _ in range(4)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()
    assert len(outcomes) == 4 and all(view["status"] == "open" for view in outcomes)
    tokens = [{item["request_id"]: item["token"] for item in view["items"]} for view in outcomes]
    assert all(same == tokens[0] for same in tokens), \
        "all concurrent posts must observe one identical commit"
    for item in outcomes[0]["items"]:
        release_reservation(item["request_id"])


def scenario_contention(prefix):
    """Two batches racing for the same free blocks: only the fitting one commits."""
    keep_data = b"survivor-" * 500
    keep = prefix + "-keep"
    c("/v1/reservations", "POST", {
        "request_id": keep, "object": keep, "pool": EAST, "size": len(keep_data),
        "expected_generation": 0, "ttl_seconds": 900,
    })
    room = CAPACITY_BLOCKS - blocks_of(len(keep_data)) - 6
    filler = prefix + "-fill"
    c("/v1/reservations", "POST", {
        "request_id": filler, "object": filler, "pool": EAST, "size": room * BLOCK,
        "expected_generation": 0, "ttl_seconds": 900,
    })
    assert free_blocks(EAST) == 6

    gid_c, gid_d = prefix + "-gc", prefix + "-gd"
    docs = {
        gid_c: [(prefix + "-c1", EAST, 3 * BLOCK, 0), (prefix + "-c2", EAST, 3 * BLOCK, 0)],
        gid_d: [(prefix + "-d1", EAST, 6 * BLOCK, 0)],
    }
    barrier = threading.Barrier(3)
    outcomes = {}

    def attempt(gid):
        barrier.wait()
        try:
            outcomes[gid] = (200, post_group(gid, docs[gid]))
        except AssertionError as err:
            detail = err.args[0]
            outcomes[gid] = (detail[2], json.loads(detail[4]))

    threads = [threading.Thread(target=attempt, args=(gid,)) for gid in docs]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()

    statuses = sorted(outcomes[gid][0] for gid in docs)
    assert statuses == [200, 507], outcomes
    winner, loser = (gid_c, gid_d) if outcomes[gid_c][0] == 200 else (gid_d, gid_c)
    assert outcomes[winner][1]["status"] == "open"
    assert outcomes[loser][1]["code"] == "no_space"

    assert get_group(winner)["status"] == "open"
    recorded = get_group(loser)
    assert recorded["status"] == "rejected" and recorded["failure_code"] == "no_space"
    assert all(item["status"] == "released" for item in recorded["items"])
    assert free_blocks(EAST) == 0, "winner keeps its blocks, loser left nothing"
    loser_tokens = {item["token"] for item in recorded["items"]}
    assert not (loser_tokens & piece_tokens(EAST)), "loser tokens must not remain on the node"

    again = post_group(loser, docs[loser], expected=507)
    assert again["code"] == "no_space"
    assert post_group(winner, docs[winner])["status"] == "open"

    # The unrelated placeholder created before the race is still usable.
    upload(keep, keep, keep_data)

    for item in get_group(winner)["items"]:
        release_reservation(item["request_id"])
    release_reservation(filler)
    return keep


def scenario_crash(prefix):
    """Control killed mid-allocation: the retry settles one unique result."""
    surv_data = b"steady-" * 600
    surv = prefix + "-surv"
    c("/v1/reservations", "POST", {
        "request_id": surv, "object": surv, "pool": NORTH, "size": len(surv_data),
        "expected_generation": 0, "ttl_seconds": 900,
    })
    gid = prefix + "-ge"
    names = [prefix + "-e1", prefix + "-e2"]
    doc = [(names[0], NORTH, 2 * BLOCK, 0), (names[1], SOUTH, BLOCK, 0)]
    baseline = piece_tokens(NORTH)

    STACK.pause_agent(SOUTH)
    outcome = {}
    barrier = threading.Barrier(2)

    def attempt():
        barrier.wait()
        try:
            outcome["view"] = post_group(gid, doc)
        except Exception as err:  # the control dies under this request
            outcome["error"] = err

    thread = threading.Thread(target=attempt)
    thread.start()
    barrier.wait()
    deadline = time.monotonic() + 20
    new_tokens = set()
    while time.monotonic() < deadline:
        new_tokens = piece_tokens(NORTH) - baseline
        if new_tokens:
            break
        time.sleep(0.05)
    assert len(new_tokens) == 1, "first item must be physically reserved before the crash"
    STACK.kill_control()
    thread.join()
    assert "error" in outcome, "the in-flight request must fail with the control"

    STACK.stop_agent(SOUTH)
    STACK.start_agent(SOUTH)
    STACK.start_control()

    interrupted = get_group(gid)
    assert interrupted["status"] == "allocating", interrupted
    token_e1 = next(item["token"] for item in interrupted["items"] if item["object"] == names[0])
    assert token_e1 in new_tokens, "catalog token must match the physical piece"

    view = post_group(gid, doc)
    assert view["status"] == "open", view
    tokens = {item["object"]: item["token"] for item in view["items"]}
    assert tokens[names[0]] == token_e1, "resume must reuse the interrupted allocation, not duplicate it"
    assert sum(1 for p in inventory(NORTH)["pieces"] if p["token"] == token_e1) == 1

    STACK.kill_control()
    STACK.start_control()
    replay = post_group(gid, doc)
    assert {i["object"]: i["token"] for i in replay["items"]} == tokens, \
        "replay after another crash must return the same result"

    # The placeholder created before the crash is still open and writable.
    upload(surv, surv, surv_data)
    assert not c(f"/v1/pools/{NORTH}/audit")["issues"]

    for item in get_group(gid)["items"]:
        release_reservation(item["request_id"])
    return surv


def scenario_expiry(prefix):
    """An abandoned mid-allocation batch is settled once its node returns."""
    gid = prefix + "-gf"
    names = [prefix + "-f1", prefix + "-f2"]
    doc = [(names[0], NORTH, BLOCK, 0), (names[1], SOUTH, BLOCK, 0)]
    before_n = free_blocks(NORTH)

    STACK.stop_agent(SOUTH)
    failure = post_group(gid, doc, ttl=3, expected=503)
    assert failure["code"] == "unavailable"
    assert free_blocks(NORTH) == before_n - 1, "first item stays reserved while the group is undecided"
    time.sleep(4)

    sweep = c("/v1/sweeps/reservations", "POST")
    assert gid in sweep["group_deferred"], sweep
    assert get_group(gid)["status"] == "allocating", "cannot settle while the node is down"

    STACK.start_agent(SOUTH)
    sweep = c("/v1/sweeps/reservations", "POST")
    assert gid in sweep["groups"], sweep
    recorded = get_group(gid)
    assert recorded["status"] == "rejected" and recorded["failure_code"] == "conflict"
    assert all(item["status"] == "released" for item in recorded["items"])
    assert free_blocks(NORTH) == before_n, "settled group left physical blocks allocated"
    assert post_group(gid, doc, ttl=3, expected=409)["code"] == "conflict", \
        "replay returns the recorded expiry"


def scenario_validation(prefix):
    gid = prefix + "-gv"
    bad = post_group(gid, [(prefix + "-v1", NORTH, BLOCK, 0), (prefix + "-v1", NORTH, BLOCK, 0)],
                     expected=400)
    assert bad["code"] == "invalid"
    assert get_group(prefix + "-missing", expected=404)["code"] == "missing"


def main():
    dsn = os.environ.get("BALLAST_DSN", "")
    if not dsn:
        sys.exit("BALLAST_DSN is required for the group reservation check")
    global STACK
    STACK = Stack(dsn)
    try:
        STACK.build()
        for pool in (NORTH, SOUTH, EAST):
            STACK.start_agent(pool)
        STACK.start_control()
        for pool in (NORTH, SOUTH, EAST):
            c("/v1/pools", "POST", {"name": pool, "endpoint": STACK.agent_url[pool]})

        created = scenario_happy(RUN)
        scenario_all_or_nothing(RUN)
        scenario_concurrent_same_group(RUN)
        keep = scenario_contention(RUN)
        surv = scenario_crash(RUN)
        scenario_expiry(RUN)
        scenario_validation(RUN)

        for name in created + [keep, surv]:
            obj = c(f"/v1/objects/{name}")
            c(f"/v1/objects/{name}?generation={obj['generation']}", "DELETE")
        c("/v1/sweeps/retirements", "POST")
        for pool in (NORTH, SOUTH, EAST):
            assert inventory(pool)["used_blocks"] == 0, f"{pool} not clean at the end"
            assert not c(f"/v1/pools/{pool}/audit")["issues"]
        print("POOLBALLAST_GROUP_RESERVATION_OK", flush=True)
    finally:
        STACK.cleanup()


if __name__ == "__main__":
    main()
