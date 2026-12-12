"""Live-upload handoff during a merge.

A partly written upload on the merge source must continue under its original
request ID on the target. Already-confirmed bytes survive the move and are
never counted twice. If the target cannot fit the upload, the upload keeps
working on the source and its effective location does not change.
"""
import hashlib

from api import (
    BLOCK, CHUNK, NODES, append, call, confirm, delete, get_obj, handoff_sweep,
    inventory, object_bytes, plan, register, report, reserve, retire, handoff_uploads,
)


def _fill(pool, rid, name, blocks):
    data = bytes([0x5a]) * (blocks * BLOCK)
    reserve(rid, pool, len(data), name, ttl=300)
    for off in range(0, len(data), CHUNK):
        append(rid, off, data[off:off + CHUNK])
    confirm(rid)
    return name


def handoff_moves_prefix_and_finishes_on_target(prefix):
    name, rid = prefix + "-obj", prefix + "-req"
    data = bytes(range(256)) * 401  # 102656 bytes, deliberately not block aligned
    reserve(rid, "north", len(data), name, ttl=300)
    head = data[:3 * BLOCK]
    assert append(rid, 0, head)["written"] == len(head)

    plan_id = prefix + "-plan"
    plan(plan_id)
    moved = handoff_uploads(plan_id)
    assert rid in moved["moved"], moved

    view = call(f"/v1/reservations/{rid}")
    assert view["pool"] == "south", view
    assert view["handoff"]["state"] == "committed"
    assert view["physical"]["written"] == len(head)

    # The original request continues on the target from its confirmed prefix.
    offset = len(head)
    for start in range(len(head), len(data), BLOCK):
        part = data[start:start + BLOCK]
        assert append(rid, offset, part)["written"] == offset + len(part)
        offset += len(part)
    # A replay of an already-committed chunk must still match.
    assert append(rid, 0, data[:BLOCK])["written"] == len(data)

    receipt = confirm(rid)
    assert receipt["pool"] == "south"
    assert receipt["digest"] == hashlib.sha256(data).hexdigest()
    assert get_obj(name)["pool"] == "south"
    assert object_bytes(name) == data

    # The source placeholder is gone; the target copy is counted once.
    assert not any(p["token"] == receipt["token"] for p in inventory("north")["pieces"])
    north, south = report("north"), report("south")
    assert north["totals"]["blocks_promised"] == 0, north["totals"]
    assert not north["issues"] and not south["issues"], (north["issues"], south["issues"])

    delete(name)
    retire()


def full_target_leaves_upload_on_source(prefix):
    fill_name = _fill("south", prefix + "-fillreq", prefix + "-fillobj",
                      inventory("south")["free_blocks"])

    name, rid = prefix + "-blocked", prefix + "-blockedreq"
    data = bytes([7]) * (4 * BLOCK)
    reserve(rid, "north", len(data), name, ttl=300)
    head = data[:2 * BLOCK]
    append(rid, 0, head)

    plan_id = prefix + "-blocked-plan"
    plan(plan_id)
    blocked = handoff_uploads(plan_id)
    assert rid in blocked["deferred"], blocked

    # A failed handoff leaves the authoritative location untouched.
    current = call(f"/v1/reservations/{rid}")
    assert current["pool"] == "north", current
    assert current["physical"]["written"] == len(head)
    assert current["handoff"]["state"] == "copying"

    # The upload keeps working on the source and publishes there.
    append(rid, len(head), data[len(head):])
    assert confirm(rid)["pool"] == "north"
    assert object_bytes(name) == data
    # The abandoned destination placeholder was freed, not orphaned.
    assert not report("south")["issues"], report("south")["issues"]

    delete(name)
    delete(fill_name)
    retire()


def interrupted_handoff_resumes_after_space_returns(prefix):
    fill_name = _fill("south", prefix + "-reffill", prefix + "-reffillobj",
                      inventory("south")["free_blocks"])
    name, rid = prefix + "-resume", prefix + "-resumereq"
    data = bytes([9]) * (5 * BLOCK)
    reserve(rid, "north", len(data), name, ttl=300)
    head = data[:2 * BLOCK]
    append(rid, 0, head)

    plan_id = prefix + "-resume-plan"
    plan(plan_id)
    assert rid in handoff_uploads(plan_id)["deferred"]

    delete(fill_name)
    retire()
    assert rid in handoff_sweep()["committed"]

    moved = call(f"/v1/reservations/{rid}")
    assert moved["pool"] == "south" and moved["physical"]["written"] == len(head)
    append(rid, len(head), data[len(head):])
    assert confirm(rid)["digest"] == hashlib.sha256(data).hexdigest()
    assert object_bytes(name) == data
    assert not report("north")["issues"] and not report("south")["issues"]

    delete(name)
    retire()


def confirm_requires_the_handed_off_pool(prefix):
    name, rid = prefix + "-guard", prefix + "-guardreq"
    data = bytes([3]) * (2 * BLOCK)
    reserve(rid, "north", len(data), name, ttl=300)
    append(rid, 0, data)
    # Publishing must not succeed on a pool that does not hold the upload.
    call(f"/v1/reservations/{rid}/confirm?pool=south", "POST", expected=409)
    assert confirm(rid)["pool"] == "north"
    assert object_bytes(name) == data
    delete(name)
    retire()


def handoff(prefix="handoff"):
    handoff_moves_prefix_and_finishes_on_target(prefix)
    full_target_leaves_upload_on_source(prefix)
    interrupted_handoff_resumes_after_space_returns(prefix)
    confirm_requires_the_handed_off_pool(prefix)
    print("POOLBALLAST_HANDOFF_OK", flush=True)


if __name__ == "__main__":
    register(NODES)
    handoff()