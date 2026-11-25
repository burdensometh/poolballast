from concurrent.futures import ThreadPoolExecutor

from api import (
    BLOCK, NODES, advance, append, await_http, call, confirm, delete, get_obj,
    inventory, object_bytes, plan, put, register, release, report, reserve, retire,
)


def smoke(prefix="smoke"):
    assert call("/health")["role"] == "control"
    source_data = b"shipment online\n" * 750
    destination_data = b"south origin\n" * 1100
    source_name, dest_name = prefix + "-a", prefix + "-b"
    with ThreadPoolExecutor(max_workers=2) as executor:
        jobs = [
            executor.submit(put, source_name, "north", source_data),
            executor.submit(put, dest_name, "south", destination_data),
        ]
        a, b = [job.result() for job in jobs]
    assert a["pool"] == "north" and b["pool"] == "south"
    pending_name = prefix + "-pending"
    pending = reserve(pending_name, "north", 2 * BLOCK)
    geometry = call("/v1/pools/north/geometry")
    assert geometry["capacity_bytes"] == geometry["file_bytes"]
    queue = call("/v1/reservations?pool=north&status=active&limit=1")
    assert queue["items"][0]["request_id"] == pending_name
    quote = call("/v1/quotes", "POST", {"pools": ["north"], "objects": [{"name": "next", "bytes": BLOCK + 1}]})
    assert quote["pools"][0]["items"][0]["blocks"] == 2
    prefix_bytes = b"w" * BLOCK
    first = append(pending_name, 0, prefix_bytes)
    assert append(pending_name, 0, prefix_bytes) == first
    append(pending_name, 0, b"x" * BLOCK, expected=409)
    confirm(pending_name, expected=409)
    current = report("north")
    assert current["totals"]["blocks_promised"] == 2
    assert current["inventory"]["used_blocks"] == (
        current["totals"]["blocks_promised"] + current["totals"]["blocks_delivered"]
    )
    plan_id = prefix + "-move"
    plan(plan_id)
    copy = advance(plan_id)["item"]
    assert copy["state"] == "copied"
    assert any(p["token"] == copy["target_token"] for p in inventory("south")["pieces"])
    evidence = call(f"/v1/pools/south/evidence/{copy['target_token']}")
    assert evidence["role"] == "merge_destination" and evidence["piece"]["digest"] == a["digest"]
    assert object_bytes(source_name) == source_data
    assert report("south")["totals"]["blocks_in_transit"] > 0
    switched = advance(plan_id)["item"]
    assert switched["state"] == "switched"
    assert get_obj(source_name)["pool"] == "south"
    assert object_bytes(source_name) == source_data
    assert report("north")["totals"]["blocks_retiring"] > 0
    assert advance(plan_id)["item"]["state"] == "done"
    assert advance(plan_id)["plan"]["state"] == "complete"
    summary = call(f"/v1/merges/{plan_id}/overview")
    assert summary["counts"] == [{"state": "done", "count": 1, "bytes": len(source_data)}]
    assert object_bytes(dest_name) == destination_data
    assert call("/v1/pools/south/scrub")["findings"][0]["matched"]
    assert any(p["token"] == pending["token"] for p in inventory("north")["pieces"])
    release(pending_name)
    for name in (source_name, dest_name):
        delete(name)
    retire()
    assert all(inventory(pool)["used_blocks"] == 0 for pool in NODES)
    print("POOLBALLAST_NATIVE_ROUNDTRIP_OK", flush=True)


if __name__ == "__main__":
    for endpoint in NODES.values():
        await_http("/health", endpoint)
    register(NODES)
    smoke()
