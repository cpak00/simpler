# In-kernel groups and deferred peer SRAM DMA

System groups and local Block groups are implemented for `wsesim` /
`host_build_graph`. **Cross-reticle SRAM DMA is deferred**: `wse/dma.h` still
supports home GM and same-device remote-Core SRAM sources, not peer-reticle SRAM.
Group synchronization does not move payload data or make peer SRAM addressable.

## Eight system IDs and membership

`wse/group.h` defines `WSE_GROUP_COUNT` as **8**. The entire modeled system,
including all four reticles of one L3 Worker, shares IDs **0 through 7**.
They are not eight IDs per device, PE or task. Independent Workers model isolated
systems; concurrent invocations within one Worker contend for the same ID slots.

Orchestration defines an ordered list of `(device_id, core_id, pe_id)` members.
The position determines `Group::rank()`; `size()` counts participating PEs.
Physical device IDs must not be confused with child worker indexes. Declaration
order is preserved even when the Worker's configured device list is reversed.
All selected members must execute the same sequence of barriers.

A `BlockGroup` covers the current Block's selected PEs on one Core and uses no
system ID. Its rank follows the explicit PE list order. Four independent
cross-Core PE lanes consume four system IDs; two such lane families consume all
eight. A barrier containing every selected PE across several Cores can use one ID.
Those semantics are different: independent lanes are never silently merged into
one wider barrier, and there are no hidden extra per-PE system group IDs.

IDs are leased to a collective invocation through physical completion and cleanup.
Only then may an ID be reused with different members. Epochs and repeated handle
initialization do not allocate or free IDs. Invalid IDs and live conflicting
leases fail rather than falling back to another group.

## Orchestration declares and binds groups

Include `orchestration_api.h` and declare membership before submitting the kernel:

```cpp
rt_define_wse_group(0, {{0, 2, 0}, {1, 5, 0}});
const auto device = rt_wse_device_id();
if (device != 0 && device != 1)
    throw std::invalid_argument("unexpected reticle");

CoreTaskArgs task;
task.add_inout(args.tensor(0).ref());
task.add_output(args.tensor(1).ref());
WseLaunchSpec launch;
launch.placement = {{device == 0 ? 2u : 5u, {0}}};
launch.group_ids = {0};
rt_submit_wse_task(0, task, launch);
```

Every participating device's orchestration declares the same complete ordered
membership. The runtime captures definitions and launch bindings by value. It
rejects duplicates, unknown devices, missing PE bindings and conflicting lists.
`rt_wse_device_id()` returns the executing device's physical ID.

For four independent lanes, use four IDs and select all four PEs in the launch:

```cpp
for (uint32_t pe = 0; pe < 4; ++pe) {
    std::vector<wse::GroupMember> members;
    for (uint32_t rank = 0; rank < 64; ++rank)
        members.push_back({rank % 4, rank / 4, pe});
    rt_define_wse_group(pe, members);
}
// Configure per-Core placement and arguments as usual.
launch.thread_num = 4;
launch.group_ids = {0, 1, 2, 3};
```

This preserves the original logical rank order for a round-robin placement across
four reticles. Use the operator's actual mapping rather than copying that formula
when its placement differs.

At L3 submit participating chip calls together through the existing
`submit_next_level_group`. Its provenance supplies one invocation identity to
child prepares. Python does not define member sets or split the original kernel.
Do not put producer-completion edges between members of this same invocation.

## In-core initialization and reusable barriers

The kernel binds the group defined by orchestration:

```cpp
#include <wse/group.h>
#include <wse/pipe_sync.h>

extern "C" void kernel_entry(int64_t *args) {
    auto block = wse::init_block_group(args);
    auto lane = wse::init_group(args, get_pe_id());
    // IDs 0-3 must have been defined and bound for the corresponding PE lanes.
    prepare_local_slice();
    pipe_sync();
    block.sync();
    lane.sync();
    consume_ready_data();
    pipe_sync();
    lane.sync();
    block.sync();
}
```

The math calls are placeholders; the actual single-entry test is in
`tests/st/wse/host_build_graph/groups/kernels/lanes.cpp`. Its quantized workload
substitute is a deterministic integer reduction for checking synchronization.
No kernel return or second launch occurs at any of those barriers.

`init_group(args, id)` is local and idempotent. It verifies the current task's
binding and physical membership without resetting counters. Multiple handles for
the same member share epoch state. `Group` provides `id`, `rank`, `size`, `member`
and `sync`; `BlockGroup` provides `rank`, `size` and `sync`. Handles belong to the
current kernel invocation and must not escape it.

Every `sync()` publishes that member's next epoch, then waits until all members
have reached it. Monotonic epochs permit a fast member to enter the next barrier
while a slow member is leaving the preceding one. Member state is reset only for
a new drained invocation. The backend uses process-shared mutex/condition state
for system barriers and selected-PE local state for Block barriers.

A barrier establishes release/acquire visibility for participating writes. Finish
relevant PTO pipelines before arrival. If readiness depends on an existing DMA,
call `dma_wait` first: `sync()` does not implicitly complete outstanding DMA.
The final barrier protecting a producer buffer must follow all relevant reads.

## Admission, errors and current scope

All participating devices must finish local PE-image admission before any member
launches. The backend carries services in GlobalContext and current task/Block/PE
bindings in LocalContext. It verifies actual placements rather than assuming all
configured Cores execute the same kernel.

Currently one device invocation supports **one system-group-bearing kernel task**
with multiple placed Blocks. Other tasks in that invocation may precede or follow
it and may use local Block barriers. Multiple system-group-bearing tasks and Graph
recording of system groups reject during prepare. This prevents a member waiting
for another invocation queued behind itself. Preserve each original kernel entry;
use a separate grouped submission for a subsequent collective-bearing entry.

A member exception aborts the invocation's groups and wakes peer waiters. A member
returning before a required later barrier is diagnosed when its device retires.
Missing calls, peer disappearance and divergent barrier paths have a bounded
15-second wait with group/run/epoch and missing-endpoint diagnostics. There are no
sleep-based progress assumptions. Process-shared control-mutex owner death is
reported on supported Linux hosts. Incomplete local prepare never publishes ready.

`wse_group_error.txt` records local admission errors when an output prefix is set;
member errors also remain in the original process error output. Group error paths
retain raw synchronization records rather than manufacturing successful releases.

## Observation and deferred DMA

With `CallConfig.output_prefix`, each participating device emits
`wse_groups.jsonl`: real arrive/release/abort events with system session, parent
run/task, group ID, lease generation, barrier epoch, rank and physical endpoint.
Local Block barriers appear as `BLOCK_SYNC_ARRIVE` / `BLOCK_SYNC_RELEASE` in the
ordinary WSE PE records at swimlane level 2 or above.

Render one successful grouped run, including all its device directories:

```sh
python -m simpler_setup.tools.wse.group_trace RUN_DIRECTORY groups.perfetto.json
```

The converter validates that every rank arrived before any rank was released and
that the captured rounds are complete. It renders physical reticle/Core/PE lanes,
actual kernel intervals, barrier waits and flows from the last arrival to released
members. Aborted captures reject successful rendering; inspect their raw records.
All times use the functional simulator's Host monotonic clock, not hardware cycles.

For the current operator migration, retain `block.sync()` and `lane.sync()` inside
the original entries. Use declared shared-GM exchange views and supported local
DMA/TLOAD paths where communication is necessary. This preserves synchronization
placement while acknowledging the current transport boundary. No peer address or
peer SRAM DMA operation is exposed by `Group`.

A future peer SRAM API needs owner-scoped exports, bounded `(device, Core, export,
offset, extent, generation)` references, peer SRAM backing mappings and a typed
DMA source. It must retain the same event-slot lifecycle and source-reuse protocol.
These changes are not implemented by the group feature. See the
[implementation status](groups-and-peer-dma-implementation.md).

## Native LINX execution and local store ordering

WSE kernels use private native LINX tiles. The loader binds the kernel image's
LINX PE index to the physical WSE PE before invoking the entry, including
noncontiguous selections such as PEs 1 and 3. System-group rank and BlockGroup
rank follow their declared member order independently of that physical index.

LINX CPU loads, stores and arithmetic execute inline. `wse/pipe_sync.h` orders
completed stores before scalar consumption or publication with a sequentially
consistent CPU fence. Peer rendezvous and payload lifetime still use the
explicit WSE Group/BlockGroup and DMA wait/release/acknowledgement protocol.

`groups/test_linx_collective.py` checks actual private LINX matrix/vector
operations on four reticles, Cores 2/6 and PEs 1/3, with remapped child indices,
three invocations through the same buffers and empty PE work. A producer
publishes a matrix to home GM; after group readiness its consumer pulls it by
DMA into its own SRAM, consumes it, then acknowledges before reuse.
`memory_access/test_masked_access.py` checks disabled invalid indices and
repeated active gather/scatter lanes: measured traffic preserves repeats while
the unique footprint retains its holes.
