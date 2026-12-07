# Copyright (c) PyPTO Contributors.
# This program is free software, you can redistribute it and/or modify it under the terms and conditions of
# CANN Open Software License Agreement Version 2.0 (the "License").
# Please refer to the License for details. You may not use this file except in compliance with the License.
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED,
# INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY, OR FITNESS FOR A PARTICULAR PURPOSE.
# See LICENSE in the root of the software repository for the full text of the License.
# -----------------------------------------------------------------------------------------------------------
"""Render recorded cross-reticle group barriers and their enclosing kernels."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path


def _kernel_intervals(directory: Path):
    kernels = []
    for path in sorted(directory.rglob("chip_swimlane_records.json")):
        capture = json.loads(path.read_text())
        device = json.loads((path.parent / "wse_sram.json").read_text())["device_id"]
        active = {}
        for row in sorted(capture["pe_records"], key=lambda row: row["seq"]):
            lane = (device, row["core_id"], row["pe_id"])
            if row["kind"] == "KERNEL_BEGIN":
                if lane in active:
                    raise ValueError("overlapping recorded kernels")
                active[lane] = row
            elif row["kind"] == "KERNEL_END":
                start = active.pop(lane)
                if start["task_id"] != row["task_id"] or start["block_idx"] != row["block_idx"]:
                    raise ValueError("kernel endpoint mismatch")
                kernels.append((lane, start, row))
        if active:
            raise ValueError("unfinished recorded kernels")
    return kernels


def generate_group_trace(directory: Path) -> dict:
    records = []
    for path in sorted(directory.rglob("wse_groups.jsonl")):
        records.extend(json.loads(line) for line in path.read_text().splitlines() if line.strip())
    if not records:
        raise ValueError("no recorded WSE system-group events")
    if any(row["phase"] == "abort" for row in records):
        raise ValueError("aborted group capture cannot be rendered as successful barriers")
    origin = min(row["monotonic_ns"] for row in records)
    kernels = _kernel_intervals(directory)
    origin = min([origin, *(start["monotonic_ns"] for _, start, _ in kernels)])
    lanes = sorted({(r["device_id"], r["core_id"], r["pe_id"]) for r in records} | {lane for lane, _, _ in kernels})
    tids = {lane: i + 1 for i, lane in enumerate(lanes)}
    events = []
    for lane, tid in tids.items():
        device, core, pe = lane
        events.append({"ph": "M", "name": "process_name", "pid": device + 1, "args": {"name": f"Reticle {device}"}})
        events.append(
            {
                "ph": "M",
                "name": "thread_name",
                "pid": device + 1,
                "tid": tid,
                "args": {"name": f"Core {core} / PE {pe}"},
            }
        )
    for lane, start, end in kernels:
        if lane in tids:
            events.append(
                {
                    "ph": "X",
                    "cat": "kernel",
                    "name": f"Kernel {start['task_id']}",
                    "pid": lane[0] + 1,
                    "tid": tids[lane],
                    "ts": (start["monotonic_ns"] - origin) / 1000,
                    "dur": (end["monotonic_ns"] - start["monotonic_ns"]) / 1000,
                    "args": {"task_id": start["task_id"], "block_idx": start["block_idx"]},
                }
            )
    groups = defaultdict(list)
    for row in records:
        key = tuple(row[k] for k in ("session_id", "run_id", "task_slot", "group_id", "generation", "epoch"))
        groups[key].append(row)
    flow = 0
    for key, rows in groups.items():
        arrivals = {r["rank"]: r for r in rows if r["phase"] == "arrive"}
        releases = {r["rank"]: r for r in rows if r["phase"] == "release"}
        count = rows[0]["member_count"]
        if len(rows) != 2 * count or set(arrivals) != set(range(count)) or releases.keys() != arrivals.keys():
            raise ValueError(f"incomplete or duplicate group barrier {key}")
        last = max(arrivals.values(), key=lambda row: row["monotonic_ns"])
        source = (last["device_id"], last["core_id"], last["pe_id"])
        for rank, arrival in arrivals.items():
            release = releases[rank]
            if release["monotonic_ns"] < last["monotonic_ns"]:
                raise ValueError("member released before every arrival")
            lane = (arrival["device_id"], arrival["core_id"], arrival["pe_id"])
            if lane != (release["device_id"], release["core_id"], release["pe_id"]):
                raise ValueError("group endpoint changed during a barrier")
            args = {k: arrival[k] for k in ("group_id", "generation", "epoch", "rank", "member_count")}
            events.append(
                {
                    "ph": "X",
                    "cat": "group",
                    "name": f"group {key[3]}.sync / epoch {key[-1]}",
                    "pid": lane[0] + 1,
                    "tid": tids[lane],
                    "ts": (arrival["monotonic_ns"] - origin) / 1000,
                    "dur": (release["monotonic_ns"] - arrival["monotonic_ns"]) / 1000,
                    "args": args,
                }
            )
            flow += 1
            for phase, endpoint, stamp in (("s", source, last["monotonic_ns"]), ("f", lane, release["monotonic_ns"])):
                events.append(
                    {
                        "ph": phase,
                        "cat": "flow",
                        "name": "group barrier",
                        "id": flow,
                        "pid": endpoint[0] + 1,
                        "tid": tids[endpoint],
                        "ts": (stamp - origin) / 1000,
                        **({"bp": "e"} if phase == "f" else {}),
                    }
                )
    return {
        "traceEvents": events,
        "displayTimeUnit": "ns",
        "metadata": {
            "timeline_origin_ns": origin,
            "clock": "CLOCK_MONOTONIC",
            "system_group_count": 8,
            "barrier_rounds": len(groups),
            "member_waits": flow,
            "kernel_intervals": len(kernels),
            "timing": "functional simulator Host elapsed time",
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    trace = generate_group_trace(args.directory)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(trace, separators=(",", ":")) + "\n")
    print(json.dumps(trace["metadata"], indent=2))


if __name__ == "__main__":
    main()
