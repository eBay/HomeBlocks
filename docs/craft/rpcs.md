# CRAFT RPCs

12 RPCs total. 7 client↔server (Login, HELO, Write, Read, KeepAlive, Resolve, Logout), 5 server↔server (3 via
RAFT, 2 non-RAFT). RAFT internal RPCs (heartbeat, vote, membership) are not listed here.

> **Commit is not a separate RPC.** The commit watermark rides on `client_hdr.commit_lsn`, piggybacked
> on Write / Read / KeepAlive; KeepAlive is its dedicated carrier (commit + watchdog reset). Readability
> is per-write and does not wait for it (journal-tail overlay reads).

> **Every IO response piggybacks the replica's watermarks.** Write / Read / KeepAlive responses all carry
> the achieved `{commit_lsn, last_append_lsn}`, so any round-trip refreshes that member's entry in the
> client's model (its reclaim floor and Missing-map recovery) — the response-side mirror of the
> `client_hdr` watermarks every IO request carries.

> **Canonical design:** the [**CRAFT Design**](https://github.com/eBay/HomeBlocks/wiki/CRAFT-Design)
> wiki page is the source of truth for the protocol, and
> [**CRAFT on HomeBlocks**](https://github.com/eBay/HomeBlocks/wiki/CRAFT-on-HomeBlocks) for the
> implementation binding; this file is the RPC wire-format reference. The C++ API is in [api.md](api.md).

---

## Common header

On the wire, every client IO after login (Write, Read, KeepAlive, Resolve, Logout) starts with:

```
{ commit_lsn: int64, all_committed_lsn: int64 }
```

The session `term` isn't sent per IO: LOGIN or HELO binds it to the connection, and the replica fences each
IO by that bound term (see RPC Transport). `CraftConnector` stamps the bound term into the C++ `client_hdr`,
so `CraftReplDev` sees:

```
client_hdr: { term: uint64, commit_lsn: int64, all_committed_lsn: int64 }
```

- `term` — the connection's bound session term; a mismatch is rejected with `STALE_TERM` on **every** IO,
  including KeepAlive, so a deposed client cannot even reset the liveness watchdog.
- `commit_lsn` — advance the contiguous commit frontier toward this, best-effort, in dLSN order
  (`-1` = don't advance). This is CRAFT's commit, piggybacked. It is also the client's **resolved
  prefix** (every slot ≤ it is quorum-acked or already `Empty`, so none is still in flight), which is
  why it caps background `SyncRSCommitLSN` rounds (#9).
- `all_committed_lsn` — set-wide min commit_lsn; floors journal reclaim (`-1` = unknown).

**Addressing is byte-based:** `addr` / `len` are byte offset/length, block-aligned to the volume's
`lba_size` (from Login), else `EINVAL`.

---

## Client → Server

### 1. Login (Unicast to leader)

```
Request:  { volume_id: uuid, client_token: uint64 }
Response: { members: [endpoint], dLSN: int64, term: uint64, lba_size: uint32, capacity: uint64,
            max_tx: uint32, leader_hint: id }
```

Client sends to the RAFT leader. A follower does **not** fail the call: it replies with a successful
response carrying `term == 0` and `leader_hint` set to the current leader's id, and the client retries
login there (the design's `ENOTLEADER` redirect, carried as a sentinel rather than as the
`craft_error::NOT_LEADER` error the other RPCs return; see `login` in [api.md](api.md)). Leader runs the
full login orchestration (GetRSCommitLSN → pre-resolution (FetchData / `Empty` verdicts) →
SyncRSCommitLSN RAFT → InternalLogin RAFT) and responds once both entries have applied on the leader.
`volume_id` names the volume to establish the session
on (the design's `login(client_token, vol_id)`): a multi-volume server routes by it, and it is the same
id every follow-on connection presents in HELO (see the wire doc in `craft_client`). `dLSN` is the
starting per-partition LSN. `lba_size` is the volume block size in bytes — the client aligns every
addr/len to it and presents the geometry to the filesystem. `capacity` is the volume size in bytes and
`max_tx` the largest single IO payload, so the device is self-describing over the wire
(CRAFT-on-HomeBlocks wiki); every member must accept an IO of `max_tx` bytes. `client_token` 0 is reserved for
the leader's stand-in (#11): a login with it fails with `invalid_argument`, on a follower too.

HomeBlocks handler: `CraftReplDev::login()`

#### HELO (bind a follow-on connection)

```
Request:  { volume_id: uuid, client_token: uint64, term: uint64 }
Response: { status }
```

Sent on every connection after the one that ran Login (another queue, or a connection to a follower) to
bind it to the existing session; any replica answers. `OK` binds the connection to `term`; otherwise
`WRONG_TOKEN`, `STALE_TERM` or `NOT_LEADER` (craft_client's wire doc). It's an attach, not a re-login: the
replica already knows the session term from the replicated `InternalLogin`, and until it has applied that
entry it rejects HELO at the new term.

HomeBlocks handler: `CraftConnector` (S9)

---

### 2. Write (Broadcast to all replicas)

```
Request:  { hdr: client_hdr, dlsn: int64, addr: uint64, len: uint64, data: bytes }
Response: { status: Status, commit_lsn: int64, last_append_lsn: int64 }
```

Client sends to every replica in the set in parallel at the client-assigned `dlsn`. Each replica
appends the entry to its data journal at slot `dlsn` and ACKs immediately, returning its achieved
`{commit_lsn, last_append_lsn}` (the piggybacked watermarks; see the note at the top). Durable once
quorum ACKs, readable once Appended (served from the journal-tail overlay until applied).

**Empty `data` (length 0) is a zero write** (WRITE_ZEROES / discard-to-zero): the slot is metadata-only,
allocates no blocks, and on apply unmaps its range (`len` is the range). Non-empty `data` is a data
write of exactly `len` bytes. There is **no `all_zeros` flag** — the empty buffer is the signal. Both
take a `dLSN` and merge by highest-`dLSN`-per-LBA. `hdr.commit_lsn` piggybacks a frontier advance.

HomeBlocks handler: `CraftReplDev::write()`

---

### 3. Read (Unicast to chosen replica)

```
Request:  { hdr: client_hdr, read_lsn: int64, addr: uint64, len: uint64 }
Response: { status: Status, commit_lsn: int64, last_append_lsn: int64,
            layout: [{ addr: uint64, len: uint64, hole: bool }], data: bytes }
```

`read_lsn` is the read horizon `H`. The client picks an *eligible* replica (one filled to the login
dLSN `L`, with no Missing slot ≤ `H` overlapping the range). The replica returns the latest version ≤
`H` for `[addr, addr+len)`, from the LBA index if applied or straight from the journal-tail overlay if
only Appended (an **overlay read**; no index write). It **ignores any write above `H` even if it holds
it** (the sub-quorum tail). The read path **never fetches from a peer**; large reads may be split across
replicas.

The response is **sparse**: `layout` marks which byte sub-ranges are **data** vs **holes**
(`hole=true`: never-written, zero-written, or an all-zero region collapsed by a read-time scan — read
as zeros, **not** `Missing`); `data` carries the bytes for the data extents. The client places them
into its caller-owned (iomgr) destination buffer per the layout (holes → zeros). `hdr.commit_lsn`
piggybacks a frontier advance.

HomeBlocks handler: `CraftReplDev::read()`

---

### 4. KeepAlive (Broadcast to all replicas)

```
Request:  { hdr: client_hdr }
Response: { status: Status, commit_lsn: int64, last_append_lsn: int64 }
```

The dedicated commit carrier: advances `commit_lsn` (in-order apply, skipping Empty, reclaiming
superseded blocks) toward `hdr.commit_lsn` **and resets the per-replica client-timeout watchdog** (which
is why it is term-fenced — a stale client must not keep the session alive). The response carries the
**achieved** `{commit_lsn, last_append_lsn}` (best-effort: stalls below the first Missing hole), which
feeds the client's Missing map and the reconfig promotion gate. `hdr.all_committed_lsn` lets the replica
reclaim journal below it. Sent periodically during idle periods and after quorum-acknowledged writes.

HomeBlocks handler: `CraftReplDev::keep_alive()`

---

### 5. Resolve (Broadcast to all replicas; the leader resolves)

```
Request:  { hdr: client_hdr, upto: int64 }
Response: { status: Status, resolved_upto: int64, empty_slots: [int64] }
```

The **client-requested resolution round** (the design's client-request `SyncRSCommitLSN` trigger),
fired after a **failed (sub-quorum) write** instead of waiting for the watchdog / periodic cadence.
The client cannot know who leads mid-session, so it broadcasts the request to every member (at most one
outstanding per member, like its keep_alive drive): the **current leader** resolves every unresolved
slot ≤ `upto` — fetch from any holder, or verdict `Empty` on quorum-lacks evidence, the same
pre-resolution it runs before any `SyncRSCommitLSN` proposal — and proposes the entry carrying the
verdicts; a follower replies `NOT_LEADER` (or forwards to its leader) and MUST NOT resolve anything
itself. The response lists every `Empty` verdict ≤ `resolved_upto` (including earlier rounds', so a
client whose previous reply was lost still learns them); every other formerly-unresolved slot was
filled and is durable — the failed write completed late. A slot verdicted `Empty` is a permanent no-op
hole: a replica **rejects** a late write into it (reconciliation: Empty beats data), so a write the
round voided fails deterministically on its own ack path. Term-fenced. The leader runs one
`SyncRSCommitLSN` round at a time; a Resolve that arrives while another round or a login holds it waits
its turn rather than failing.

HomeBlocks handler: `CraftReplDev::request_resolution()`

---

### 6. Logout (Unicast to leader)

```
Request:  { hdr: client_hdr }
Response: { status: Status }
```

Explicit session teardown. Term-fenced (`hdr.term` must match the session term). The leader commits an
`InternalLogout` RAFT entry (#11); once it commits, subsequent IOs from the old client fail with
`STALE_TERM`. The term is kept. A follower replies `NOT_LEADER`; a leader running a login replies busy.

HomeBlocks handler: `CraftReplDev::logout()`

---

## Server → Server (non-RAFT)

### 7. GetRSCommitLSN (Broadcast, initiated by leader)

```
Request:  { term: uint64, is_login: bool }
Response: { term: uint64, commit_lsn: int64, last_append_lsn: int64, fence_term: uint64, client_quiet_ms: int64 }
```

`fence_term` is the peer's login fence after the poll (a login poll at term N raises it to N, persisted before the
reply). The leader counts a peer toward a login's quorum only if it is fenced at that login's term, and a peer fenced
above it fails the login `STALE_TERM` (another leader's login, unfinished there); a new leader's cleanup reads it to
find unfinished logins.

`client_quiet_ms` is how long ago, in milliseconds, the peer last took a term-valid op (write, read, `keep_alive`,
Resolve, login, logout) from a client; -1 if none since it started, or the peer predates the field (craft_client
0.8.2: a flag and a u32 in bytes that were reserved, so the reply's size and `k_peer_version` are unchanged). A leader
whose lease calls the client quiet asks before it logs the session out: a peer in the session that heard from the
client within the lease keeps it ([api.md](api.md), "Detached operation").

Leader polls peers for their LSN state before a `SyncRSCommitLSN` proposal (login and on timeout).
`is_login=true` makes the peer **quiesce prior-session writes** before reporting `last_append` (the
fencing barrier): they are rejected with `STALE_TERM`, and a write already in flight journals its slot
but is not acked. Watchdog/periodic polls carry `is_login=false` and never quiesce. Only `last_append`
feeds the watermark. Login proposes the max `last_append` over the leader and every member that replied
before the poll timeout (not just the first majority to reply), counting each member once, and fails with
`NO_QUORUM` if those aren't a majority. A watchdog round caps that at the client's piggybacked
`commit_lsn` because nothing is quiesced (see #9). The polled `commit_lsn` is a
contiguity certificate that bounds the leader's hole-resolution window, seeds `all_committed_lsn`, and
carries the reconfig promotion gate.

A login poll's `term` is the new session's term N, above every session, fence and aborted login the leader
knows of. The peer raises its fence to N, persisted before it replies (a restart doesn't lift it), and refuses
writes below N from then on: the old session's, and the new one's too until its `InternalLogin` applies there.
The fence is the request's term, not the peer's own, which may lag behind an `InternalLogin` it hasn't applied
yet. A poll at or below the peer's fence or an aborted term leaves it unchanged: after `LoginAborted` lowered it,
a delayed poll for that login must not raise it again. The fence lifts only through a committed outcome: the
login's `InternalLogin` (the session reaches N), or its `LoginAborted` (lowered back to the session).

The response's `term` is the peer's own session term, counting an `InternalLogin` it has committed but not yet
applied; a responder already past the replaced session T makes the leader abort the login with `STALE_TERM`.
It also reports the peer's fence term: a responder fenced above N (another leader's login, unfinished there)
fails the login with `STALE_TERM`, and the retry goes above that fence. One not fenced at N doesn't count. The leader counts itself locally rather than polling itself, but it quiesces its own
prior-session writes the same way before reading its own LSNs: otherwise an old write acked by the leader and
a member the poll missed could land above the watermark, and `InternalLogin` would truncate it. The leader
identifies each responder by the connection it sent the request on, so the response carries no peer id.

HomeBlocks handler: `CraftReplDev::get_rs_commit_lsn()` / `get_lsns()`
Dispatched by: `CraftConnector` (inter-node channel, non-RAFT)

---

### 8. FetchData (Broadcast from the leader during pre-resolution; unicast from a lagging replica)

```
Request:  { lsns: [int64] }
Response: { slots: [{ lsn: int64, term: uint64, is_empty: bool, all_zeros: bool, lba: uint64, len: uint32,
                      data: bytes }] }
```

Called by the leader during pre-resolution (before proposing a `SyncRSCommitLSN`), and by a replica that is
missing slots while applying one.
**Four-way per slot:** `is_empty=false, all_zeros=false` carries `data`; `all_zeros=true` is a zero write
(no data, applied as a range unmap); `is_empty=true` means the peer **positively** marked that slot
`Empty` (leader-only verdict); a requested `lsn` **omitted** means *not-present-here*. A peer never
returns `is_empty=true` for a slot it merely lacks.

**A slot a login dropped.** `term` is the session term the slot was written at. A peer that missed a login
still holds the old session's slots above that login's `rs_commit_lsn` (#10), so the requester checks each
slot against the logins it has committed: a slot written at term s is dropped if the first login after s has
`rs_commit_lsn` below it. That first login is enough, because committed logins' watermarks never decrease
(a login below a committed `SyncRSCommitLSN`'s or an earlier login's is rejected, #10). Pre-resolution counts
the peer as lacking such a slot, so a slot only stale tails hold resolves `Empty`; catch-up leaves it missing
for a later fetch from a peer holding the live one. Each replica records a login's `(term, rs_commit_lsn)` when
its `InternalLogin` commits, unless it's rejected or isn't newer (#10). A fill journals a
slot at its original term, not the current session's, so a dropped slot can't come back looking current.

HomeBlocks handler: `CraftReplDev::fetch_data()`
Dispatched by: `CraftConnector` (inter-node channel, non-RAFT)

---

## Server → Server (RAFT)

### 9. SyncRSCommitLSN (RAFT proposal, from leader)

```
RAFT entry payload: { version: uint8, rs_commit_lsn: int64, client_token: uint64, term: uint64, empty_slots: [int64] }
                    then, for a login's Sync only (version 2): { login_term: uint64 }
```

`term` is the session the entry was proposed in: the caller's session for a background or Resolve round, the
session being replaced for a login's. A replica rejects a key of another `version` rather than misreading it.

A login's Sync is version 2 and carries `login_term`, the new term of the login that proposed it; any other Sync is
version 1, without it. At commit, a Sync whose `login_term` is at or below `aborted_upto` (a `LoginAborted` for that
login, or a later one, committed ahead of it) is rejected `STALE_TERM`. That's needed because the Sync can be
forwarded or delayed and commit behind its login's abort, which re-admitted the old session: its `Empty` verdicts rest
on the fence the abort lifted and would void writes acked since, and its `term` (the old session's) can't tell.

Proposed by the leader via `CraftReplDev::append()` — triggered by login, the watchdog, the periodic
checkpoint, or the client-requested **Resolve** RPC (#5). **Before proposing**, the leader resolves
every unresolved slot ≤ `rs_commit_lsn`: fetch from any holder, or record an `Empty` verdict on
quorum-lacks evidence (at login, only from members its poll quiesced); it never proposes past an
unresolved slot. On RAFT commit each replica: mark `empty_slots` as permanent no-op holes (discarding
any local data there), fetch the remaining missing
slots from peers, then advance `commit_lsn` to the contiguous prefix bounded by `rs_commit_lsn` --
skipping `Empty` slots but never past an unresolved `Missing` one, and applying each present slot it
steps over to the LBA index, as the client's piggybacked commit does (one advance at a time, so
`commit_lsn` always means "indexed up to here"). A Sync whose watermark is already indexed doesn't wait
for an advance that's running. An advance that stops at a slot it can't read back or index stops there,
since stepping over it would serve wrong data; the replica records the slot and the error, and a login
failing on it names that slot. `client_token` is carried on the
entry but not checked against local state at apply time: `SyncRSCommitLSN` applies before the
`InternalLogin` that would establish it, so an equality-fence here would make login itself unreachable;
ordering plus the term fence on subsequent IO provide exclusivity instead. Replicas never declare
`Empty` unilaterally. This is the primary recovery mechanism — it carries no write data, only the
watermark and verdicts.

A Sync whose `term` a committed `InternalLogin` has since replaced (one ahead of it in the log) is
rejected when it commits: it installs nothing, and its proposer gets `STALE_TERM`. The new session starts
at that login's `rs_commit_lsn`, so an old-session Sync (another leader's round after a leadership change,
or one proposed behind a timed-out login) mustn't settle slots past it. Decided at commit, in log order, so
every replica rejects the same ones.

---

### 10. InternalLogin (RAFT proposal, from leader during login)

```
RAFT entry payload: { version: uint8, client_token: uint64, term: uint64, rs_commit_lsn: int64 }
```

Proposed immediately after the login's `SyncRSCommitLSN` commits. When a newer entry commits, each replica
fences prior-session writes and reads (a replica the login poll missed was never quiesced) and drops its slots
above `rs_commit_lsn`: `last_append_lsn` comes down to it, and the missing and `Empty` marks above it go. This
happens at commit, in log order, so a later `SyncRSCommitLSN` committing before this entry applies (on a
lagging replica) installs on top of the truncated tail rather than being undone by it. Reads are fenced too
because the truncation may drop an LBA's newest version, and the older one isn't readable again until the
apply. A replica that has already indexed past `rs_commit_lsn` can't truncate; it faults, and the proposer
gets `INTERNAL_ERROR`. An old-session write still in flight then lands without an ack: dropped if its slot is
above `rs_commit_lsn`, voided (`EMPTY_SLOT`) if its slot was voted `Empty`, kept otherwise. On apply the
replica waits for those writes to land, frees the dropped slots' blocks, re-publishes any older write the
truncation uncovered, then stores `client_token` and `term`, rejecting any subsequent IO from a different
term. Until a replica has applied the entry, it rejects IO and HELO at the new term, so no new-session write
can land before its truncation.

The truncation is logical: the journal records above `rs_commit_lsn` stay, unread, until a new-session write
to the same dLSN replaces one. A kept record and a dropped one can carry the same term, so recovery (S8) needs
the `(term, rs_commit_lsn)` of every login that took effect: a record written at term s is dead if the first login after s has
`rs_commit_lsn` below it. A voided record is dead too, whatever the logins: a slot a committed
`SyncRSCommitLSN` voted `Empty` keeps its record, but its blocks were freed when it was voided (a held slot's
when the Sync applied, a late write's when it landed), so recovery also needs the committed `Empty`
verdicts. The InternalLogin and `SyncRSCommitLSN` entries are the only durable copy of that history, so S8
must persist it outside the RAFT log before compacting the log, and must not re-commit a dead record's blocks
on replay: they were freed and may have been reused.

Two entries are turned away, each decided in log order so every replica agrees:
- **Not newer.** An entry whose `term` isn't newer than the session's is ignored when it applies, token
  included: a replay, or a second login that proposed the same term after the first one took it. Its
  proposer gets `STALE_TERM`.
- **Below a committed watermark.** A newer entry whose `rs_commit_lsn` is below the watermark of a
  `SyncRSCommitLSN` or an `InternalLogin` committed ahead of it is rejected when it commits: only another
  leader can have moved the watermark (a leadership change mid-login), the session would start below
  committed slots, and logins' watermarks must never decrease (#8 relies on it). It doesn't fence the old
  session it no longer replaces, and its proposer gets `NO_QUORUM`.

An `InternalLogin` whose term a committed `LoginAborted` ended is rejected at commit with `STALE_TERM`: an abort is
final for its term.

---

### 10a. LoginAborted (RAFT proposal, from leader)

```
RAFT entry payload: { version: uint8, client_token: uint64, term: uint64 }
```

Ends a login that won't install its session (resync.md §4.6, "Abort"). Proposed by the login's leader when it
gives up after its poll (no poll quorum, an unresolved slot, a failed Sync or install, its deadline), and by a
newly elected leader that finds a fence above its session (a login another leader left unfinished). When it
commits, in log order, each replica records `term` as aborted (`aborted_upto`, persisted: no login takes it again)
and, if its fence is `term`, lowers the fence back to its session, which re-admits the old session. A newer
login's fence is left alone. An entry committed behind its login's `InternalLogin` (or a newer one) is ignored,
and its proposer gets `STALE_TERM`: RAFT orders the two, and exactly one outcome wins per term.

---

### 11. InternalLogout (RAFT proposal, from leader)

```
RAFT entry payload: { version, client_token, term }   (CraftEntryType::InternalLogout = 8; 4 is reserved for the snapshot retention entries)
```

Records logout or lease expiry: proposed by the leader on an explicit **Logout** (#6), or once the
client has been quiet for `craft_lease_timeout_ms`, at the leader and at every member that answered its poll (#7,
`client_quiet_ms`; [api.md](api.md), "Detached operation"). At commit, in log
order, each replica marks "no active client" and clears
`client_token`, so IO from the old client fails with `STALE_TERM`. The `term` is kept, because terms only increase
(the next login takes a higher one). One for a session a committed login already replaced is rejected
(`STALE_TERM`). A committed logout is what
authorizes the leader to act as the stand-in client for detached recovery: a login with `client_token` 0, once
the session has been quiet for the lease. It yields to the next client's login, which replaces its session.

---

## RPC Transport

**The client plane is decided; the peer plane is not.** These are two different questions and they were
previously answered as one.

- **Client plane** (a CRAFT client ↔ a replica: LOGIN / HELO / WRITE / READ / KEEPALIVE / LOGOUT / RESOLVE).
  Settled by the CRAFT-1 spike: a packed binary wire over TCP/io_uring, specified in
  [craft_client/docs/wire.md](https://github.com/ebay/craft_client) with opcodes **1–14** allocated and a
  reference client + server that pass it end to end. `CraftConnector` terminates *this* wire. The session
  term is bound per connection, not carried in each IO message (CRAFT-on-HomeBlocks wiki, "Topology and
  session"): one connection runs LOGIN, and every other connection, including those to followers, sends
  HELO `{volume_id, client_token, term}` to bind to the session. The replica fences each IO by its
  connection's bound term; the connector stamps that term into `client_hdr.term`.
- **Peer plane** (a replica ↔ a replica). Two calls:
  - `GetRSCommitLSN` (#7): the leader polls the other members before it proposes a `SyncRSCommitLSN` (login
    with `is_login=true`, the watchdog with `is_login=false`).
  - `FetchData` (#8): the leader fetches unresolved slots during pre-resolution, before it proposes; a lagging
    replica fetches its missing slots while applying a `SyncRSCommitLSN`.

  Truncation is **not** a peer call: each replica truncates its own journal when it applies `InternalLogin`
  (#10), and `SyncRSCommitLSN` apply never truncates.

  craft_client allocates both on its wire -- `get_rs_commit_lsn` 17/18 and `fetch_data` 19/20 (15/16 is
  `create_volume`, a bootstrap op) -- and its RAFT reference replica (`src/raft`) uses them through
  `CraftTcpPeer` and `craft_tcp_server`. That op 17/18 carries less than #7: `{term, is_login}` →
  `{commit_lsn, last_append_lsn}`. HomeBlocks has not picked a transport: it can ride that wire or its existing
  inter-node RPC, since these calls are node-to-node. See `craft_client/docs/peer-plane.md` for the interface
  (`craft_peer`). Whatever it ends up being, it **must be timeout-bounded**: the catch-up call site
  (`CraftPeerFetcher::fetch_data`, used by `SyncRSCommitLSN` apply) already carries a `timeout_ms`
  parameter (`peer_fetch_timeout_ms` in `home_blks_config.fbs`, default 5000ms) for the real transport to
  enforce — a peer that misses it is treated as unreachable, same as any other hard failure.

Note the asymmetry this creates, because it is easy to get backwards: HomeBlocks is **both ends** of the peer
plane (it initiates as the leader before proposing and as a replica applying `SyncRSCommitLSN`, *and* serves
peers) but **only the far end** of the client plane (it never
builds a CRAFT client).

Before that lands, the wire is exercised **entirely inside the `craft_client` package**, not here: its
in-memory reference model (`craft::MemCraftReplica`) stands in for a HomeBlocks replica, and its reference
TCP server (`craft::net::craft_tcp_server`) stands in for `CraftConnector` -- so the client, the codec and
the server are all driven end-to-end with no storage engine. `CraftConnector` is the piece that replaces
that reference server: same wire, same handlers, but resolving a `volume_handle` and calling the HomeBlocks
CRAFT free functions ([api.md](api.md)) instead of the reference model.

The model is a stand-in, not a shortcut. It completes every reply on a thread other than the submitter's,
never inline, so the client is exercised against the execution model a real transport imposes: replies
arrive on a foreign thread, out of order, and a write may be acked by a quorum while stragglers are still
in flight.
