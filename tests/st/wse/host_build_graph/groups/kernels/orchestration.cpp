/*
 * Copyright (c) PyPTO Contributors.
 * This program is free software, you can redistribute it and/or modify it under the terms and conditions of
 * CANN Open Software License Agreement Version 2.0 (the "License").
 * Please refer to the License for details. You may not use this file except in compliance with the License.
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED,
 * INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY, OR FITNESS FOR A PARTICULAR PURPOSE.
 * See LICENSE in the root of the software repository for the full text of the License.
 * -----------------------------------------------------------------------------------------------------------
 */
#include "orchestration_api.h"
#include <vector>
extern "C" OrchestrationConfig aicpu_orchestration_config(const ChipTaskArgs &) { return {.expected_arg_count = 5}; }
extern "C" void aicpu_orchestration_entry(const ChipTaskArgs &args) {
    const auto mode = args.scalar<uint32_t>(0);
    const auto device = args.scalar<uint32_t>(1);
    std::vector<wse::GroupMember> members;
    const uint32_t devices = mode == 4 ? 4 : 2;
    for (uint32_t d = 0; d < devices; ++d)
        members.push_back({d, 2, 0});
    if (mode == 13) {
        members.clear();
        for (uint32_t d = 0; d < devices; ++d)
            for (uint32_t pe = 0; pe < 4; ++pe)
                members.push_back({d, 2, pe});
    }
    if (mode == 9)
        members[0].pe_id = 1;
    if (mode == 10)
        members.push_back({3, 2, 0});
    if (mode == 2)
        members.push_back(members.front());
    if (mode == 3 && device == 1)
        std::swap(members[0], members[1]);
    const uint32_t groups = mode == 1 ? 8 : 1;
    for (uint32_t g = 0; g < groups; ++g)
        rt_define_wse_group(g, members);
    if (mode == 5)
        rt_define_wse_group(8, members);
    CoreTaskArgs task;
    task.add_inout(args.tensor(0).ref());
    task.add_output(args.tensor(1).ref());
    task.add_scalar(mode, device, devices, groups);
    WseLaunchSpec launch;
    launch.placement =
        mode == 13 ? std::vector<WseBlockPlacement>{{2, {0, 1, 2, 3}}} : std::vector<WseBlockPlacement>{{2, {0}}};
    for (uint32_t g = 0; g < groups; ++g)
        launch.group_ids.push_back(g);
    rt_submit_wse_task(0, task, launch);
}
