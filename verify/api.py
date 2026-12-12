import hashlib
import json
import os
import time
import urllib.error
import urllib.request

CONTROL = os.getenv("BALLAST_URL", "http://127.0.0.1:8100")
NODES = {
    "north": os.getenv("BALLAST_NORTH_URL", "http://127.0.0.1:8101"),
    "south": os.getenv("BALLAST_SOUTH_URL", "http://127.0.0.1:8102"),
}
BLOCK = 4096
CHUNK = 1 << 20


def call(path, method="GET", data=None, expected=200, base=CONTROL):
    body = data if isinstance(data, bytes) else (
        None if data is None else json.dumps(data).encode()
    )
    kind = "application/octet-stream" if isinstance(data, bytes) else "application/json"
    request = urllib.request.Request(
        base + path, data=body, method=method, headers={"Content-Type": kind}
    )
    try:
        response = urllib.request.urlopen(request, timeout=42)
    except urllib.error.HTTPError as err:
        response = err
    with response:
        content = response.read()
        if response.status != expected:
            raise AssertionError((method, path, response.status, expected, content[:1024]))
        if "application/json" in response.headers.get("Content-Type", ""):
            return json.loads(content)
        return content


def await_http(path, base=CONTROL):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        try:
            return call(path, base=base)
        except (OSError, AssertionError, TimeoutError):
            time.sleep(0.1)
    raise RuntimeError(f"service did not answer {base}{path}")


def reserve(rid, pool, size, obj=None, ttl=300, generation=0, expected=200, retention=None):
    body = {
        "request_id": rid, "object": obj or rid, "pool": pool, "size": size,
        "expected_generation": generation, "ttl_seconds": ttl,
    }
    if retention is not None:
        body["retention_seconds"] = retention
    return call("/v1/reservations", "POST", body, expected)


def append(rid, offset, block, expected=200):
    return call(f"/v1/reservations/{rid}/chunks?offset={offset}", "PUT", block, expected)


def confirm(rid, expected=200):
    return call(f"/v1/reservations/{rid}/confirm", "POST", expected=expected)


def get_obj(name, expected=200):
    return call(f"/v1/objects/{name}", expected=expected)


def put(name, pool, data, rid=None, generation=0, retention=None):
    rid = name if rid is None else rid
    reserve(rid, pool, len(data), name, generation=generation, retention=retention)
    for off in range(0, len(data), CHUNK):
        part = data[off:off + CHUNK]
        assert append(rid, off, part)["written"] == off + len(part)
    receipt = confirm(rid)
    assert receipt["digest"] == hashlib.sha256(data).hexdigest()
    return get_obj(name)


def object_bytes(name, expected=200, generation=None):
    path = f"/v1/objects/{name}/bytes"
    if generation is not None:
        path += f"?generation={generation}"
    return call(path, expected=expected)


def inventory(pool):
    return call(f"/v1/pools/{pool}/inventory")


def report(pool):
    return call(f"/v1/pools/{pool}/audit")


def release(rid):
    return call(f"/v1/reservations/{rid}", "DELETE")


def delete(name):
    obj = get_obj(name)
    return call(f"/v1/objects/{name}?generation={obj['generation']}", "DELETE")


def retire():
    return call("/v1/sweeps/retirements", "POST")


def plan(id, source="north", target="south"):
    return call("/v1/merges", "POST", {"id": id, "source": source, "target": target})


def items(id):
    return call(f"/v1/merges/{id}/items")


def advance(id, expected=200):
    return call(f"/v1/merges/{id}/advance", "POST", expected=expected)


def advance_until(id, state):
    """Advance a merge plan until the current item or plan reaches state."""
    for _ in range(64):
        step = advance(id)
        item = step.get("item")
        if item and item.get("state") == state:
            return step
        if step.get("plan", {}).get("state") == state:
            return step
    raise AssertionError(f"merge {id} did not reach {state}")


def register(endpoints):
    await_http("/health")
    for pool, endpoint in endpoints.items():
        call("/v1/pools", "POST", {"name": pool, "endpoint": endpoint})
