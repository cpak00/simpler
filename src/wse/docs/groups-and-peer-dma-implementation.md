# Group implementation status and deferred DMA work

The implemented contract is [in-kernel groups](groups-and-peer-dma.md).
Cross-reticle SRAM DMA is explicitly deferred. All source changes are confined
to this working checkout; the original `src/simpler` repository is preserved.

## Implemented paths

| Area | Files relative to this checkout | Behavior |
| ---- | ------------------------------- | -------- |
| Public API | `src/wse/platform/include/wse/{group.h,group_types.h}` | Eight system IDs, explicit initialization, rank/member queries, reusable Group and local BlockGroup barriers. |
| Orchestration | `src/wse/runtime/host_build_graph/common/{orchestration_api.h,launch_spec.h}`; `host/{submission.h,submission.cpp}` | Declare ordered physical members, bind group IDs to placed launches, reject invalid definitions and Graph recording. |
| Graph image | `src/wse/runtime/host_build_graph/{runtime/launch.h,host/runtime_maker.cpp}` | Capture group plans/member tables with image-relative offsets and per-Block masks. |
| Device identity | `src/wse/platform/sim/host/host_runner.cpp`; WSE runtime maker | Supply the real physical device ID to orchestration without assuming child index equality. |
| System service | `src/wse/platform/sim/host/group_service.{h,cpp}`; `sram_storage.h` | Map one private system control backing at existing device-group startup; lease eight shared IDs and preserve immutable membership/generation. |
| Admission/lifecycle | `src/wse/platform/sim/host/{device_runner.h,device_runner.cpp,host_runner.h,runtime_api.cpp}` | Reuse existing parent task-group provenance; publish ready after local image admission; wait for all peers before launch; abort and drain before reuse. |
| PE execution | `src/wse/runtime/host_build_graph/{common/global_context.h,common/intrinsic.h,runtime/sram_layout.h,pe/pe_executor.cpp}` | Bind the executing task's group mask and selected-PE BlockGroup; retain barriers within the same entry; fan out failures to waiters. |
| Observation | `src/wse/platform/sim/host/swimlane_records.cpp`; `simpler_setup/tools/wse/{swimlane.py,group_trace.py}` | Actual local/system barrier records and validated multi-reticle Perfetto output. |
| Build/tests | WSE Host CMake; `tests/st/wse/host_build_graph/groups/` | Build the service and exercise native compiled orchestration and in-core kernels. |

No generic Python task-submission interface, A3/A5 runtime, kernel-lib source or
PTO instruction implementation is modified for this feature. WSE user kernels,
Host runtime and PE runtime must be rebuilt together after their context ABI changes.

## Resource and failure behavior

The system control image has exactly eight slot headers and member storage sized
from the actual configured topology. It is simulator control metadata, not an
application GM payload. A slot's owner is the parent Worker incarnation, run and
grouped task; each lease has a monotonically increasing generation. Initialization
of an in-core handle performs no allocation, membership change or counter reset.

Admission compares complete definitions, validates each local member's unique
selected-PE placement and rejects multiple collective-bearing kernel tasks per
device invocation. All requested definitions are checked under the shared control
mutex. Participants publish ready only after local PE-image validation succeeds.
A failed prepare aborts its reserved groups; no PE may consume an unready peer.

Reusable barriers use monotonically increasing per-member arrivals protected by
process-shared synchronization. Local Block barriers use one selected-PE state
per logical Block, including nonconsecutive/reordered PE selections. Their state
and the process-local service ports are not transmitted as pointers across devices.

Waiters are awakened on member exceptions, abandoned preparation and local abort.
A retired device missing a later arrival causes an explicit error. Missing or
failed processes cannot wait forever: the 15-second bound reports missing physical
members. ID release requires physical execution and context cleanup; a failed
lease retains an abort tombstone against late reuse by the same invocation.

The current single-collective-task admission constraint is intentional. It rejects
known calendar serialization rather than silently moving a barrier to a new kernel.
Arbitrary interleaved overlapping collective tasks require additional scheduling
proof and are not claimed by this implementation.

## Closed checks and reproduction

Activate the checkout's own venv and rebuild the WSE package offline using the
available compiler/dependencies:

```sh
. .venv/bin/activate
python -m pip install --no-index --no-deps --no-build-isolation \
  --config-settings=build.targets=build_package_wsesim -e .
python -m pytest tests/st/wse/host_build_graph/groups --platform wsesim \
  --require-pto-isa -q
```

Tests cover two/four reticles, all eight IDs, one group containing all selected
PEs, repeated in-kernel epochs, independent PE lanes combined with local Block
barriers, reversed device ordering and ID reuse across submissions. Negative
checks name duplicate/conflicting membership, an out-of-range ninth ID, missing
PE placement, unknown devices and a real injected member exception. Error checks
retain the actual originating diagnostic rather than accepting any exception.

The integer reduction kernels prove publication and reuse with three or ten
input generations; they do not claim to be full operator migrations. Their actual
kernel/arrival/release records also drive the Perfetto converter's completeness
and ordering checks. Existing calendar, placement and sync-SRAM tests supply
regression coverage. The output bundle records the exact executed checks.

## Deferred work

Peer-reticle SRAM payload mapping and peer DMA remain unimplemented. They require
orchestration-owned read exports, bounded references carrying device/Core/export
identity and lease generation, peer mapping resolution, source-range validation,
DMA descriptor/port changes, source-read lifetime leases, cancellation/drain and
physical source-owner memory capture. Existing DMA is unchanged.

Subsequent independent migrations of WO and window kernels should use this
Group/BlockGroup API while retaining original entry boundaries, barrier positions,
rank order, numeric conversion points and required replicas. Shared GM with
supported local DMA can carry payloads until peer SRAM transport is implemented.
The migration must not claim direct peer SRAM movement or replace the original
collective with final-owner-only reduction.
