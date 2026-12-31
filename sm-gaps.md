# Forkless slot migration: open gaps and decisions

Branch `forkless-slot-migration`. The SM work is uncommitted on top of unstable (which includes PR #5952) and the
three commits of PR #6121 (the export waits for a forkless save). Remote backup:
`fork/forkless-slot-migration-backup-2026-12-31-v2`.

## Open gaps

1. **The inline writes queue has no memory bound** (same as forkless sync).

2. **No copy-on-write stat for the forkless snapshot.**
   The fork path reports one through `sendChildCowInfo`. The forkless path reports nothing.

3. **Hash field expiry and module AOF callbacks run on the snapshot thread.**
   Not yet checked whether that is safe.

4. **No tests for stopping a forkless snapshot.**
   Missing: a forkless snapshot cancelled (`CANCELSLOTMIGRATIONS`, `FLUSHALL`), its target disconnecting, and its
   target disconnecting while a partial write is paused. These are exactly the paths of the graceful termination below.

5. **No 2x2 test matrix.**
   "Slot export snapshot waits for a fork/forkless BGSAVE" covers fork export with fork save, and forkless export with forkless save. The mixed pairs are not covered.

6. **`MODULE LOAD` is not blocked during a forkless SM snapshot.**
   `moduleLoad()` in `src/module.c` refuses only when `isForklessSaveInProgress()` is true.
   A module that has not set `VALKEYMODULE_OPTIONS_HANDLE_FORKLESS` could be loaded while the snapshot thread runs, and its data type would then be serialized on that thread.
   Fix: also check `isForklessSlotSnapshotInProgress()`, with a test.

7. **A stopped forkless snapshot logs "Background SLOT MIGRATION transfer error".**
   It reaches the done handler with exit code 1. A killed fork child logs "terminated by signal". The cleanup could
   pass a cancel differently when `terminated` is set, so it is logged as a cancel.

## For the PR description

- **Mention that fork ASM's abort also changed: it is now a graceful termination.**
  Before: when the target dropped, the pipe reader was removed and the child was killed with SIGUSR1. Bytes left in
  the pipe were never read, and #5808 had to patch the resulting CPU spin by removing the read event.
  Now, for fork and forkless alike: `killSlotMigrationSnapshot()` detaches the snapshot from the target
  (`detachSlotMigrationSnapshotFromTarget()`: clears `slot_migration_pipe_conn`, drops a paused partial write, turns
  pipe reading back on), then signals the child or cancels the iterator. The reader drains and drops the rest of the
  pipe until EOF, and the snapshot ends through the same EOF path as a successful one (exit pipe closed, child exits
  or thread closes the iterator, done handler).
  #2721's rule still holds (nothing is sent to the target after it's gone). #5808's spin can't happen, because the
  reader keeps reading until EOF. #5808's async case is covered: whoever clears `slot_migration_pipe_conn` kills
  (`freeClient()`, or the reader's two error paths when `freeClient()` went async), so no "already killed" flag.
  Behavior change: after any kill (FLUSHALL, VM_RdbLoad, shutdown), the rest of the pipe is dropped instead of being
  forwarded to a still-connected target.

## Design choices

- **Fork and forkless are equal paths behind dispatchers.**
  `slotExportJobBeginSnapshotToTargetSocket()` picks `...ForkSnapshot...` or `...ForklessSnapshot...` by
  `forkless-policy` (module fallback in `forklessSlotSnapshotFallbackReason()`), and holds the shared
  `hasActiveSaveOrChild()` check. `killSlotMigrationSnapshot()` is one function for both. Both starts create their
  pipes with `slotExportJobCreateSnapshotPipes()`.

- **The forkless snapshot ends the same way as the fork snapshot.**
  The thread writes the snapshot, closes the data pipe, and waits on the exit pipe like the fork child. At EOF the
  reader closes the exit pipe (unchanged unstable code). The thread then closes the iterator, and bgiteration calls
  `forklessSlotSnapshotCleanup()` on the main thread, the forkless counterpart of `checkChildrenDone()`: it frees the
  struct and calls `backgroundSlotMigrationDoneHandler()`. Result: `err_code` (thread write errors, `C_OK`/`C_ERR`
  like `forklessSaveInfo`) or bgiteration's `terminated` (any cancel, even after the thread finished) fail the job.

- **Stopping the forkless thread: cancel only, the main thread keeps draining.**
  A thread can't be killed safely, and a pipe has no write timeout. So the kill only terminates the iterator, and the
  main thread keeps reading the pipe until EOF. The thread's current write finishes, the rio abort check
  (`check_abort_between_writes`) stops the next one, and `max_processing_chunk = PROTO_IOBUF_LEN` makes that happen
  within 16 KB even inside a huge value. Rejected: closing the pipes early from the kill (crashed with a paused
  partial write), a custom non-blocking write with poll(), socket pairs with timeouts, pthread_kill.

- **The writer ends its own snapshot stream.**
  The fork child and the forkless thread both call `rioWriteSlotSnapshotEof()` (SELECT back to the client's db, then
  CLUSTER SYNCSLOTS SNAPSHOT-EOF). The ending must be inside the snapshot stream: writes made during the snapshot are
  queued in `job->client`'s output buffer by `clusterFeedSlotExportJobs()`, so a SNAPSHOT-EOF added by the main thread
  (e.g. in the done handler) would land after them. Rejected: a `write_tail` callback and a main-thread-rendered sds
  buffer; both added indirection for the same bytes. `forkless.c` already includes `cluster_migrateslots.h`.
  ElastiCache's AMZN SM thread also sends its own end message.

- **The forkless snapshot writes into the ASM pipe, not straight to the target connection.**
  ElastiCache's AMZN slot migration thread writes straight to the target connection, because there the thread owns
  that connection. OSS ASM sends the fork child's snapshot through a pipe, which the main thread relays to the target,
  because of TLS: the parent has to keep the connection's TLS state. Jacob raised the idea of a second channel in the
  future, but for now ASM works this way. We hook the forkless thread into the same pipe, because it reuses more code
  and keeps fork ASM and forkless ASM from diverging. Writing straight to the connection would probably gain little
  (one less copy, less relay work on the main thread). A benchmark later can show whether it's worth it.

- **Writes during the snapshot are picked by slot, to match fork.**
  Fork's `clusterFeedSlotExportJobs()` forwards a write only if the slot given to `alsoPropagate()` (routed `c->slot`,
  -1 for keyless commands, -1 for the MULTI/EXEC that `propagatePendingCommands()` adds) is in the job's slot ranges.
  The forkless snapshot uses the same rule: `propagateToBgIteration()` passes that slot to
  `bgIteration_handleCommandReplication()`, and a cluster slot iterator skips a command whose slot is not in its slots
  (new `isSlotInScope` callback; the full-scan iterator keeps everything, so forkless sync is unchanged). So both send
  exactly the same commands. Each queued command in a transaction keeps its own slot (`multiCmd.slot`), so a keyless
  command inside a keyed transaction is skipped by both.
  Rejected: filtering on the thread with `doesCommandHaveKeys()` (differs for commands with key specs but no keys at
  run time, and is a second rule to keep in line with fork); skipping slot -1 in `propagateToBgIteration()` for all
  iterators (forkless sync needs keyless writes like FUNCTION LOAD). ElastiCache forwards every REPLICATION item except
  `DURABLESLOT SETSTATE`, which leaked to unrelated targets.

- **The main thread owns the forkless info struct.**
  `currentForklessSlotSnapshot` points to it, like `currentForklessSave` for save, and the cleanup frees it. Save and
  SM keep separate structs and globals: they share only the iterator and an error code.

- **Small reuse:** `startBackgroundThread()` takes the thread routine and its argument, shared by save, sync and SM.
  `getSlotsFromSlotRanges()` turns the job's slot ranges into the exact-size slot array the iterator takes.
