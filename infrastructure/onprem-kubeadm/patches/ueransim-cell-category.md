# UERANSIM same-cell category notification (source-only)

## Pin and minimal behavior change

Current approved reconstructed runtime source: UERANSIM v3.2.7 `1d1e154f869260b5e98f6905827b1bd9b8663afc`. The original image reports v3.2.7 but its official build cloned moving master without a source SHA, so exact original-binary source is unknown. This is an explicit reconstructed replacement, not a claim of exact reproduction. The three touched production files and key MM handlers are identical to the earlier v3.2.8 fixture source `ca1a66fffe282767bb08618af9f848e3b68ea47b`; full patch applicability on v3.2.7 passed. Patch hunks/hash are unchanged. Fresh independent v3.2.7 fixture results passed as described below; v3.2.8 results are historical only.

In `src/ue/rrc/idle.cpp`, retain the original physical-ID-change branch, including RLS `ASSIGN_CURRENT_CELL` and NAS `ACTIVE_CELL_CHANGED`. Only a valid same-ID SUITABLE/ACCEPTABLE transition emits the new internal `ACTIVE_CELL_CATEGORY_CHANGED` event. Unchanged classification remains a no-op; cell selection criteria are unchanged.

The dedicated NAS dispatcher branch never calls `handleActiveCellChange`: that original handler can stop T3346 and reset initiated procedures even on the same cell. The new branch accepts only CM-IDLE, non-emergency registration and the four DEREGISTERED/REGISTERED NORMAL/LIMITED substates. It selects the corresponding primary state and lets the existing MM cycle reclassify service. Initiated, attempting, eCall and other substates are untouched. Existing `switchMmState` effects are NOT claimed absent: for example entering DEREGISTERED primary retains upstream RAND/RES and T3516 handling. T3346 remains running; the existing cycle does not queue ordinary registration while it runs. Emergency-registered UEs are excluded because upstream RM transitions have additional equivalent-PLMN effects.

This fixes an omitted notification path without using physical-cell recovery. It does not establish why generation 90 initially selected ACCEPTABLE or prove all multi-UE failures fixed. The previous broader notification patch is superseded and must not be deployed.

Upstream [issue #531](https://github.com/aligungr/UERANSIM/issues/531) reports a similar ACCEPTABLE/LIMITED symptom under many UEs. It is corroboration only, not a reviewed patch. No matching category-notification PR was located during this investigation; no upstream-release-fix claim is made.

## Real source fixture, no runtime service

The patch embeds `tests/cityverse/CMakeLists.txt` and `cell_category_mm.cpp`. Its CMake target links the actual pinned UE and common libraries, not copied or mocked NAS methods. `-fno-access-control` is applied only to the test translation unit for deterministic state setup and observation; production headers and library compile flags are unchanged.

No task threads, RLS/UDP/TUN tasks or worker services are started. The RLS pointer is deliberately null on same-ID test paths: accidentally reassigning the unchanged physical cell would fail the test. The fixture pumps actual NAS event/MM-cycle handlers and stops once registration is queued, before its transmitting cycle.

Sixteen fixture cases cover actual upgrade/downgrade/unchanged RRC events, queued initial registration, running T3346 with the equivalent PLMN both present and absent, all three initiated states with pending/state/timer retention, registered NORMAL/LIMITED with RM retained and no new registration cause, emergency-registered NORMAL/LIMITED, both attempting states, eCall and CM-CONNECTED exclusion. Same-ID RLS reassignment remains a null-pointer tripwire.

## Reproduction and status

Current v3.2.7 independent verification: fresh source/build `/tmp/cityverse-ueransim-v327-fixture.P8o1D7`; source archive SHA256 `3d528e0d1aedd76ea3bb8b072f2c5b94d7b53d494fe2dae8b15deefbea5977d5`. Original compile exit 0/run expected exit 1 (missing category notification); patched compile exit 0/run exit 0, all 16 cases; strace exit 0 with no network/clone calls. Durable report/logs: `.cache/ueransim-v327-fixture-evidence/`; reproduction script `.cache/run-v327-category-fixture.py`. Root independently read the evidence and reran the binary successfully. No original-image exact-source identity or PDU/capacity claim follows from this source test.

Export the exact pinned commit into a fresh temporary directory. Run `git apply --check PATCH`, then apply tests only with `git apply --include=tests/cityverse/CMakeLists.txt --include=tests/cityverse/cell_category_mm.cpp PATCH`.

Configure `cmake -S tests/cityverse -B fixture-build`; build only `cmake --build fixture-build --target cell-category-mm -j 4`. Run `fixture-build/cell-category-mm`: original source should fail missing same-ID NAS notification. Apply the three production files (`src/ue/nts.hpp`, `src/ue/rrc/idle.cpp`, `src/ue/nas/mm/sap.cpp`) from the patch, rebuild the same target and rerun.

The upstream common library requires Linux SCTP headers/libraries even though this fixture does not open an SCTP socket. In the test environment those system packages were absent. Official Ubuntu Noble `libsctp-dev` and `libsctp1`, version `1.0.19+dfsg-2build1`, were downloaded and extracted with `dpkg-deb -x` under the temporary fixture directory only (no system installation). Set `CPLUS_INCLUDE_PATH` to that prefix's `usr/include`, `LIBRARY_PATH` and execution-time `LD_LIBRARY_PATH` to `usr/lib/x86_64-linux-gnu` when reproducing that isolated setup.

Historical v3.2.8 source fixture environment: Linux/WSL with GNU C++ 13.3.0 and CMake, exact-pin export `/tmp/cityverse-ueransim-category.Nd0HfW` (reused build directory; original production files restored before the comparison). Dedicated-event results on that source, NOT the pending v3.2.7 rebuild:

- Original production source with the new fixture: compilation passed; execution exit 1, `same-ID category transition did not notify NAS`.
- Dedicated-event patched compilation and execution passed: all 16 actual RRC/NAS cases. Build session `62016` exited 0; original comparison exited 1 after successful compilation.
- Exact-pin `git apply --check` passed. Patch SHA256: `a029ae14970f8a554cedb430c32897012fdbee8688c28f233730b852eb1515da`.
- `strace -f -e trace=network,clone,clone3` repeated all 16 cases successfully; `/tmp/cityverse-ueransim-category.Nd0HfW/category-event.strace` contains only the exit-0 record, no network/clone calls. Test executable: `fixture-build/cell-category-mm` within the same directory.
- Previous frozen patch and documentation retained at `.cache/ueransim-cell-category.before-category-event.patch` and `.md`. Independent review of this replacement is still required before an image build/deployment decision.

That historical source-fixture run compiled only static libraries and its test executable, not a runtime image. Separate reconstructed-v3.2.7 image packaging is now under `../ueransim-ue-image/` (build-only; see its current status). This deterministic test seeds a valid cell and a category transition; it does not reproduce the initial timing condition that led gen90 to ACCEPTABLE or demonstrate end-to-end PDU success.

## Deployment boundary

Retain the current deployed UERANSIM image and configuration unchanged. Build-only packaging does not wire the patch into the runtime renderer. Any image distribution, zero-UE rollout and 25-UE native/browser re-test need separate authorization. This source fixture is neither a PDU-session test nor proof of 25-UE capacity; no 50-UE test is planned.
