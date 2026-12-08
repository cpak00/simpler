# Copyright (c) PyPTO Contributors.
# This program is free software, you can redistribute it and/or modify it under the terms and conditions of
# CANN Open Software License Agreement Version 2.0 (the "License").
# Please refer to the License for details. You may not use this file except in compliance with the License.
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED,
# INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY, OR FITNESS FOR A PARTICULAR PURPOSE.
# See LICENSE in the root of the software repository for the full text of the License.
# -----------------------------------------------------------------------------------------------------------
"""Disabled LINX gather lanes generate no addresses; repeated active lanes keep traffic counts."""

import json
from array import array
from pathlib import Path

import pytest
from simpler import Worker
from simpler.task_interface import ArgDirection as D
from simpler.task_interface import CallConfig, DataType, TaskArgs, TensorArgType

from tests.st.wse.host_build_graph.scene_helpers import build_callable

pytestmark = [pytest.mark.platforms(["wsesim"]), pytest.mark.runtime("host_build_graph"), pytest.mark.device_count(1)]


def run_case(output, platform="wsesim", device=0):
    kernel = Path(__file__).parent / "kernels"
    signature = [D.IN, D.IN, D.INOUT, D.OUT, D.SCALAR]
    entry = build_callable(platform, kernel, "masked_orch.cpp", signature, [("masked.cpp", signature)])
    worker = Worker(level=2, platform=platform, runtime="host_build_graph", device_id=device)
    try:
        worker.init()
        memory = worker.device_memory()
        indices = memory.get_base_addr(coreid=2) + 64
        mask = memory.get_base_addr(coreid=2) + 96
        remote = memory.get_base_addr(coreid=6) + 128
        observed = memory.get_base_addr(coreid=2) + 256
        output_global = memory.get_base_addr(memory="global") + 512
        worker.copy_to(indices, array("i", [4, 2147483647, -2147483648, 12, 2147483647, -2147483648, 12, 2147483647]))
        worker.copy_to(mask, array("B", [1, 0, 0, 1, 0, 0, 1, 0]))
        worker.copy_to(remote, array("f", [*range(1, 9), *([0] * 8)]))
        args = TaskArgs()
        for address, count, dtype, role in [
            (indices, 8, DataType.INT32, TensorArgType.INPUT),
            (mask, 8, DataType.UINT8, TensorArgType.INPUT),
            (remote, 16, DataType.FLOAT32, TensorArgType.INOUT),
            (observed, 2, DataType.UINT32, TensorArgType.OUTPUT_EXISTING),
        ]:
            args.add_tensor(address.tensor(shapes=(count,), dtype=dtype), role)
        args.add_scalar(output_global.base)
        config = CallConfig()
        config.enable_chip_swimlane = 2
        config.output_prefix = str(output)
        worker.submit(worker.register(entry), args, config).wait(timeout=60)
        for address, expected, code in [
            (output_global, [2, 0, 0, 4, 0, 0, 4, 0], "f"),
            (remote + 32, [0, 2, 0, 4, 0, 0, 0, 0], "f"),
            (observed, [3, 3], "I"),
        ]:
            actual = array(code, [0]) * len(expected)
            worker.copy_from(actual, address)
            assert actual.tolist() == expected
    finally:
        worker.close()


def verify_capture(directory):
    root = json.loads((directory / "memory_accesses.json").read_text())
    assert root["complete"] and root["mode"] == "all"
    events = [e for e in root["accesses"] if e.get("instruction") in ("MGATHER_MASK", "MSCATTER_MASK")]
    assert len(events) == 2
    for event in events:
        assert (event["issuer_core_id"], event["pe_id"]) == (2, 3)
        base = 128 if event["instruction"] == "MGATHER_MASK" else 160
        assert event["ranges"] == [[base + 4, 4], [base + 12, 4]]
        assert event["bytes"] == 8 and event["measured_bytes"] == 12


def test_native_linx_masked_access(tmp_path, st_platform, st_device_ids):
    run_case(tmp_path, st_platform, st_device_ids[0])


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--verify-capture", action="store_true")
    options = parser.parse_args()
    verify_capture(options.output) if options.verify_capture else run_case(options.output)
