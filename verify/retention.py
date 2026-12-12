"""Generation retention scenario for PoolBallast.

Covers the contract that a superseded same-name generation stays readable
through its old identifier for the retention window, that a later merge of the
pool preserves that history while current-generation reads and writes continue,
and that reclamation at the end of the window frees the old extent exactly once
without touching the current generation or reviving the old identifier.
"""

import time

from api import (
    NODES, advance, advance_until, call, delete, get_obj, inventory, object_bytes,
    plan, put, register, reserve, retire, await_http,
)


def retained(prefix="retain"):
    first = b"first generation payload\n" * 300
    second = b"second generation payload\n" * 450
    third = b"third generation payload\n" * 200
    name = prefix + "-obj"
    short = 2

    # Two confirmed writes to the same name; the first generation is superseded.
    one = put(name, "north", first, rid=prefix + "-one", retention=short)
    two = put(name, "north", second, rid=prefix + "-two", generation=one["generation"], retention=short)
    assert two["generation"] == one["generation"] + 1
    assert two["pool"] == "north"

    # Current generation reads normally; the old identifier still resolves.
    assert object_bytes(name) == second
    old = call(f"/v1/objects/{name}?generation={one['generation']}")
    assert old["generation"] == one["generation"] and old["pool"] == "north"
    assert object_bytes(name, generation=one["generation"]) == first

    # Both generations occupy distinct extents in the source pool.
    tokens = {p["token"] for p in inventory("north")["pieces"]}
    assert one["token"] in tokens and two["token"] in tokens

    # Merging the source pool to the target must not disturb the old history.
    move = prefix + "-move"
    plan(move)
    advance_until(move, "switched")
    assert get_obj(name)["pool"] == "south"
    assert object_bytes(name) == second
    assert object_bytes(name, generation=one["generation"]) == first
    advance_until(move, "complete")

    # Sweeping inside the retention window must not release the old extent.
    retire()
    assert object_bytes(name, generation=one["generation"]) == first

    # After the window closes the identifier is gone and cannot fall back to a
    # newer object of the same name.
    time.sleep(short + 1)
    assert call(f"/v1/objects/{name}?generation={one['generation']}", expected=404)["code"] == "missing"
    assert call(f"/v1/objects/{name}/bytes?generation={one['generation']}", expected=404)["code"] == "missing"
    assert object_bytes(name) == second

    # Reclaim once. The current generation survives and stays readable.
    freed = retire()["freed"]
    assert [entry["token"] for entry in freed] == [one["token"]]
    released = call(f"/v1/retirements/{one['token']}")
    assert released["freed_at"] is not None and released["reason"] == "object_replaced"
    assert object_bytes(name) == second

    # A second sweep frees nothing: the physical release happened exactly once.
    assert retire()["freed"] == []
    assert object_bytes(name) == second

    # The dead identifier stays dead even after another overwrite and the new
    # generation's own retention.
    more = put(name, "south", third, rid=prefix + "-three", generation=two["generation"], retention=short)
    assert more["generation"] == two["generation"] + 1
    assert call(f"/v1/objects/{name}?generation={one['generation']}", expected=404)["code"] == "missing"
    assert object_bytes(name, generation=two["generation"]) == second
    assert object_bytes(name) == third

    # Cleanup for the pool accounting checks.
    time.sleep(short + 1)
    delete(name)
    retire()
    assert all(inventory(pool)["used_blocks"] == 0 for pool in NODES)
    print("POOLBALLAST_RETENTION_OK", flush=True)


if __name__ == "__main__":
    for endpoint in NODES.values():
        await_http("/health", endpoint)
    register(NODES)
    retained()
