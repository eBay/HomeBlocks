# Finishing resync: status and plan

**Measured against:** `dev/v6.x` at 94790bb (after #243), on 2026-12-10. The design is [resync.md](resync.md).
[s7-departures.md](s7-departures.md) audits S7's code against it; its items are cited below as "dep. 1.1" and so on.

This page lists what each resync case still needs, the order to do it in, and the decisions that need an owner.

## Status by case

| Case | Built | Left |
|---|---|---|
| 1. A replica misses a write | Done: the client's Missing map and read routing. | — |
| 2. Healing a lagging replica | Done, and wired in production: watchdog and periodic rounds, async catch-up (#200), bytes served from the journal over HomeStore's data RPC (#237–#239, #241). | Fetched bytes are written unaligned (step 1). Login and background rounds fetch each unresolved slot from every peer (`fetch_from_quorum`): the probe and the one-holder fetch of §4.2 aren't built. |
| 3. A write fails | Resolved at the next login (craft_client #6). | Background rounds still issue Empty verdicts mid-session (dep. 1.1). A Sync's Empty verdict can make a read return an older value than a write that survived it (dep. 1.2, untracked). |
| 4. Login | Done: the fenced poll, the Sync and `InternalLogin` v2, the persisted fence (#227, #228). | No unfenced pre-sync, so a lagging leader catches up inside the fenced window (dep. 2.1). Reads and `keep_alive` aren't held by the poll's fence (dep. 3.11). Any client token takes the volume (dep. 1.4). |
| 5. Login aborted | Done: `LoginAborted` and the new leader's cleanup. | A forwarded `LoginAborted` carries no RAFT term (dep. 3.4; liveness only). |
| 6. Snapshot past retention | Built, off by default: snapshots (#221), compaction following the floor, and the retention cap (#243). | An end-to-end test. The C2 trigger, which needs HomeStore. The HomeStore 8.4 items in step 3. |
| 7. New member joins | Not started: `replace_member` returns `not_supported`, and the listener's member callbacks only log. A member without the volume already gets it from a snapshot (`create_craft_volume_from_snapshot`), with the session's fences and login history. | The membership change, the promotion gate, block_mgr2 and OM driving it, and the UBD swap. |
| 8. Snapshot interrupted | Built in the receiver: it resumes from its region cursor, and starts over on a new snapshot. | An end-to-end test. |
| 9. UBD disappears | Done, on by default: the lease, the stand-in and its healing (#242; `craft_lease_timeout_ms`, 5 minutes), after the client's own logout (#230). | UBD doesn't log in again by itself after `STALE_TERM`. |

Not built for any case: resync metrics and alerts (the counters that exist cover snapshots and partitions; §4.11,
G19), rate limits on catch-up and snapshot traffic (G11, G13), divergence detection (G3), and defaults measured on a
test cluster (G15).

**Done** means all nine cases are on by default in production, each with an end-to-end test; an operator can see lag
and resync progress; and these documents match the code.

## Plan, in order

### 1. Small correctness fixes (HomeBlocks)

- **Align fetched bytes before writing them.** A fetched slot's bytes point into the peer's reply, at any offset. The
  data service wants buffers aligned to `get_align_size()`, which is why HomeStore copies pushed and fetched data
  (`repl_req_ctx::save_pushed_data()`, `save_fetched_data()`). With O_DIRECT on a device that takes only 512-byte
  aligned memory (md RAID), the write fails with `EINVAL` and the slot is never installed: seen with
  `AMemberThatMissedADataWriteIsServedItsBytes` on such a machine. CI's disks take 4-byte alignment.
- **The stale read after a Sync's Empty verdict** (dep. 1.2). Fix it as `finish_tail_truncation()` does for a login:
  when a verdict voids an LBA's newest write, publish the older write that isn't indexed yet. Ticket it, and cite the
  ticket where `test_craft_interleave.cpp` says `SDSTOR-TBD`.
- **Mid-session verdicts** (decision 1).
- **#244** (CI flakes).

### 2. Ship Case 6, the retention cap still off (HomeBlocks)

- **An end-to-end test** (#243 left it as a follow-up): a member silenced past the cap; the leader compacts; nuraft
  sends it a snapshot; it fetches the writes above `W`; its reads open. Then the leader crashing mid-transfer and the
  receiver restarting (Case 8).
- **The listener's other manual snapshot triggers** (a newer snapshot asked for, a pin released, a pin round that
  failed) capture off the commit thread, without the commit-race check the compaction's capture makes (#243's
  limitations). Route them through it.
- **Metrics for the path:** `reclaimed_below`, compactions, snapshot progress, member lag.
- **Then turn on** `craft_snapshot_enabled` (once every member of a group runs a build that installs snapshots) and
  `craft_log_compaction_enabled`. `craft_journal_retention_slots` stays 0 until step 4.

### 3. HomeStore changes (start now: the longest lead)

- **Send a snapshot to a member current on RAFT** (C2, open question 14): re-add it as a fresh learner, or a
  leader-side request to snapshot one peer. `replace_member(C, C)` keeps C's RAFT position, and `ReplicationService`
  has `remove_member` but no plain `add_member`.
- **A `replace_member` completion hook**, so CRAFT can hold the promotion until the new member's `commit_lsn` reaches
  the gate (§4.9).
- **`trigger_snapshot_creation()` counted in the drain** the reaper's `stop()` waits for, as `replace_member()` is. The
  counter isn't public in 8.4.
- **The truncation boundary and the compacted index exposed** on `ReplDev`, and the compacted index that the manual
  compaction records never going back.
- **Bugs found meanwhile:**
  - `JournalVirtualDev::remove_journal_chunks()` calls `DeviceManager::remove_chunk_locked()` without
    `m_vdev_mutex`.
  - `DeviceManager::create_chunk()` keeps the chunk id it took when every device is full.
  - `cp_flush` writes the superblock of a group being destroyed (dep. 1.5; HomeBlocks works around it).

### 4. The C2 trigger, then the cap (HomeBlocks and craft_client, after step 3's first item)

- A member that gets `reclaimed_below` says so in its poll reply: a craft_client wire field, as `client_quiet_ms` is.
- The leader re-adds it as a learner at priority 0. It installs a snapshot and is promoted at the gate.
- Then the retention cap can be set.

### 5. Case 7: replacing a member

- **HomeBlocks:** `replace_member` drives HomeStore's; the listener's member callbacks; priority 0 while behind; the
  promotion gate; the old replica purged.
- **block_mgr2 and OM:** who calls it; a task id with its status; how the new member's BM learns of the volume; the OM
  record.
- **UBD:** craft_client #7 already replaces a member mid-session. ublkpp and ublk_nublox swap it in place and refresh
  the member set when the replace completes.
- **Tests:** an in-process replace under IO, then a system test.

### 6. UBD logs in again on `STALE_TERM` (ublkpp and ublk_nublox, in parallel)

Without it, a lease logout or a takeover ends as a lasting I/O error for the application.

### 7. Before GA

- The §4.11 metrics on the REST endpoint, with alerts on member lag, time since `commit_lsn` last moved, and the
  journal budget (G19).
- Rate limits on catch-up and snapshot traffic (G11, G13).
- A divergence check, at least a byte-for-byte verifier in tests (G3).
- The peer plane's authentication, now that it runs over HomeStore's data RPC (G2).
- Defaults measured on a test cluster (G15).
- SDSTOR-26850, SDSTOR-26851 and SDSTOR-26852 (dep. §4).

### 8. Lower priority

- The unfenced pre-sync (§4.6 phase 1, dep. 2.1).
- The RAFT term on a forwarded `LoginAborted` (dep. 3.4).
- The client-token check, once decided (dep. 1.4).
- Reads and `keep_alive` held by the poll's fence, or a note why not (dep. 3.11).
- A trigger during a round raising its target instead of being skipped (§4.1, dep. 3.5).
- Members reporting the client's commit point to the leader (C4).
- The stand-in raising `all_committed_lsn`. Today the floor waits for the next client, which only delays reclaim
  (§4.8).
- `probe_slots` (§4.2, §4.7).

### 9. Docs

- Fold resync.md's §3 (as built in November) and the departures into the design, and merge #198.
- `api.md`, `rpcs.md` and `subtasks.md` where they contradict the code (dep. §6).
- The protocol changes upstreamed to the wiki (open question 6).

**Critical path:** step 1; then step 2, with step 3 in parallel; then 4; then 5. Step 6 runs alongside on the UBD
side, and step 7 gates GA.

## Decisions needed

1. **Mid-session Empty verdicts** (dep. 1.1). A background round voids only slots at or below the client's commit
   point that most members lack. The client's commit point passes a slot only once a quorum acked it, or once every
   member refused it or never received it. So the slots voided are those the client already resolved as never
   delivered, which rests on `REPLICA_DOWN` meaning "never delivered" (G5), as craft_client #6 restored. Proposed:
   keep them, state the rule in §4.5, and make `request_resolution` return `not_supported`, since craft_client no
   longer calls it. The alternative is fill-only rounds, as §4.5 says, leaving such slots to the next login.
2. **How HomeStore sends a snapshot to a member current on RAFT** (open question 14), with HomeStore's owners.
3. **Case 7's promotion gate:** a HomeStore hook, or a gate on the CRAFT side only.
4. **Rollout:** when snapshots and compaction turn on, the retention cap's size, and who owns the cap (open
   question 7).
5. **Owners:** Case 7 in HomeBlocks and in block_mgr2, and the client-token rule (dep. 1.4).
6. **A multi-node test environment** for the end-to-end and system tests.
