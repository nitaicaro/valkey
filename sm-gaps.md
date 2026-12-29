# Forkless slot migration: open gaps

Branch `forkless-slot-migration`. The SM work is uncommitted on top of PR #5952 and the export-wait fix (PR #6246).

1. **Writes during the snapshot are applied twice.**
   There is no inline replication yet. The forkless path still buffers every write made during the snapshot and sends it after the snapshot, like the fork path does.
   With a scan, a key that the scan has not reached yet is sent with its new value, and then the buffered write replays on top of it. For example, an `INCR` is applied twice.
   ElastiCache's AMZN slot migration avoids this with bgiteration `EVENTUAL` consistency: writes to keys already sent go into the iterator queue as `REPLICATION` items, and writes to keys not reached yet need nothing extra.
   When adding this, revisit sharing one bgiteration loop between `forklessSaveProcessor()` and `forklessSlotSnapshotProcessor()`.
   Today they share only the loop skeleton (read an item, switch on its type); every branch differs (RDB vs AOF format, replica handling, tail, pipe).
   With inlining, SM also handles `REPLICATION` items and needs the cancel-versus-error check, so the shared part grows.
   A shared loop would use callbacks for select DB, write key and write live writes, and would rewrite the existing save loop around them.

2. **No copy-on-write stat for the forkless snapshot.**
   The fork path reports one through `sendChildCowInfo`. The forkless path reports nothing.

3. **Hash field expiry and module AOF callbacks run on the snapshot thread.**
   Not yet checked whether that is safe.

4. **No tests for cancel or target disconnect during a forkless snapshot.**

5. **No 2x2 test matrix.**
   "Slot export snapshot waits for a fork/forkless BGSAVE" covers fork export with fork save, and forkless export with forkless save. The mixed pairs are not covered.

6. **`MODULE LOAD` is not blocked during a forkless SM snapshot.**
   `moduleLoad()` in `src/module.c` refuses only when `isForklessSaveInProgress()` is true.
   A module that has not set `VALKEYMODULE_OPTIONS_HANDLE_FORKLESS` could be loaded while the snapshot thread runs, and its data type would then be serialized on that thread.
   Fix: also check `isForklessSlotSnapshotInProgress()`, with a test.

7. **Open idea, not decided: end the forkless snapshot the same way fork does.**
   Today the forkless snapshot finishes in two places on the main thread, in either order:
   `forklessSlotSnapshotCleanup()` (the iterator is released, and the struct is freed there), and
   `slotMigrationForklessSnapshotDone()` (the pipe drained, which reads the failure flag).
   Because of that, the failure flag `slotSnapshotFailed` has to live outside the struct.
   The fork path has one end point: the child waits on `safe_to_exit_pipe`, the main thread closes
   `slot_migration_child_exit_pipe` at EOF, the child exits, and `checkChildrenDone()` calls
   `backgroundSlotMigrationDoneHandler()`.
   The idea: the forkless thread also waits on the safe-to-exit pipe before `bgIteratorClose()`.
   Then `forklessSlotSnapshotCleanup()` is the single end point (like save's `forklessSaveComplete()`):
   it reads the result from the struct, calls `backgroundSlotMigrationDoneHandler()`, and frees the struct.
   That would remove `slotSnapshotFailed`, `forklessSlotSnapshotFailed()`, `slotMigrationForklessSnapshotDone()`,
   and the forkless special case at EOF in `src/replication.c`.
   Cost: the thread stays alive until the target has read everything, as the fork child does.
   Needs a clearer explanation before deciding.
