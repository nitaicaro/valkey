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
   Also revisit the snapshot's tail (SELECT + SNAPSHOT-EOF). It is rendered at the forkless start from
   job->client->db->id, the same value the fork child captures at fork time. That is the db the first write queued in
   job->client's output buffer expects: clusterFeedSlotExportJobs() selectDb()s job->client as it queues writes, so
   job->client->db changes during the snapshot, and rendering the tail at the end from it would be wrong. The tail must
   stay inside the snapshot stream (written by the child or thread), not be added by the main thread in the done
   handler, or it would land after the queued writes. With inline writes, clusterFeedSlotExportJobs() should skip
   job->client while the thread owns the writes, so job->client->db stays the start value and the start-time db
   stays correct. If the design still queues writes to job->client during the scan, recheck this.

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

7. **Done (not built or tested yet): the forkless snapshot ends the same way fork does.**
   The forkless thread now waits on the exit pipe like the fork child, and `forklessSlotSnapshotCleanup()` calls `backgroundSlotMigrationDoneHandler()`.
   Removed `slotSnapshotFailed`, `forklessSlotSnapshotFailed()`, `slotMigrationForklessSnapshotDone()` and the forkless branch at EOF in `src/replication.c`.
   Backup of the state before this change: local branch `forkless-slot-migration-before-exit-pipe`.
   Still open: a stopped forkless snapshot logs "Background SLOT MIGRATION transfer error" (exit code 1), while fork logs "terminated by signal".
   Kill (not built or tested yet): the forkless kill is only forklessSlotSnapshotCancel(), like kill(SIGUSR1) for fork.
   The main thread keeps draining the pipe until EOF (when the target is gone, it drops the bytes), so the thread's write
   finishes, the abort check stops it within one PROTO_IOBUF_LEN chunk, and EOF closes the exit pipe as for fork.
   Backup before this: local branch forkless-slot-migration-before-drain-kill.
   Fork now drains the same way when the target is gone: freeClient() no longer removes the pipe reader, and the reader
   reads until EOF instead of returning early. killSlotMigrationSnapshot() now owns the whole stop: it clears
   slot_migration_pipe_conn, drops a paused partial write and turns pipe reading back on, then signals or cancels.
   Callers only call it (freeClient(), or the reader's two error paths when freeClient() went async), so no
   "already killed" flag is needed. Behavior change, fork too: after any kill the rest of the pipe is dropped, not
   forwarded to a still-connected target.
   The forkless cleanup's `terminated` already covers a cancel, so there is no separate `cancelled` flag either.
   This replaces #5808's "remove the read event" patch; #2721's "never touch the target after it's gone" still holds.
   The existing test "Slot migration target disconnect during snapshot does not busy-spin event loop" covers the fork side.

8. **Decided for now: the forkless snapshot writes into the ASM pipe, not straight to the target connection.**
   ElastiCache's AMZN slot migration thread writes straight to the target connection, because there the thread owns that connection.
   OSS ASM sends the fork child's snapshot through a pipe, which the main thread relays to the target. The reason is TLS: the parent has to keep the connection's TLS state.
   Jacob raised the idea of a second channel for this in the future, but for now ASM works this way.
   We hook the forkless thread into the same pipe, because it reuses more code and keeps fork ASM and forkless ASM from diverging.
   Writing straight to the connection would probably gain little: one less copy of the snapshot, and less relay work on the main thread.
   Not now. A benchmark later can show whether it's worth it.

## For the PR description

- **Mention that fork ASM's abort also changed: it is now a graceful termination.**
  Before: when the target dropped, the pipe reader was removed and the child was killed with SIGUSR1. Bytes left in
  the pipe were never read, and #5808 had to patch the resulting CPU spin by removing the read event.
  Now, for fork and forkless alike: killSlotMigrationSnapshot() detaches the snapshot from the target (clears
  slot_migration_pipe_conn, drops a paused partial write, turns pipe reading back on), then signals the child or
  cancels the iterator. The reader drains and drops the rest of the pipe until EOF, and the snapshot ends through the
  same EOF path as a successful one (exit pipe closed, child exits or thread closes the iterator, done handler).
  #2721's rule still holds (nothing is sent to the target after it's gone). #5808's spin can't happen, because the
  reader keeps reading until EOF.
  Behavior change: after any kill (FLUSHALL, VM_RdbLoad, shutdown), the rest of the pipe is dropped instead of being
  forwarded to a still-connected target.

## Design choices

- **The writer ends its own snapshot stream: the fork child and the forkless thread both call `rioWriteSlotSnapshotEof()`.**
  It writes SELECT back to the db the source's client is on, then CLUSTER SYNCSLOTS SNAPSHOT-EOF. The db id comes from
  the start (the fork child sees the fork-time value; the forkless start passes `job->client->db->id`).
  The ending must be inside the snapshot stream: writes made during the snapshot are queued in `job->client`'s output
  buffer by `clusterFeedSlotExportJobs()`, so a SNAPSHOT-EOF added by the main thread (e.g. in the done handler) would
  land after them. The db must be the start value: `clusterFeedSlotExportJobs()` selectDb()s `job->client` as it
  queues writes, so the first queued write expects the start db.
  Rejected: a callback (`write_tail`) and a main-thread-rendered sds buffer; both added indirection for the same bytes.
  `forkless.c` already includes `cluster_migrateslots.h`, so calling the ASM function adds no new dependency.
  ElastiCache's AMZN SM thread also sends its own end message.