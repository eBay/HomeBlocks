/*********************************************************************************
 * Modifications Copyright 2026 eBay Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 *********************************************************************************/
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <boost/uuid/uuid.hpp>
#include <homeblks/home_blocks.hpp>
#include <sisl/fds/buffer.hpp>

// ─── CRAFT RAFT entry types ───────────────────────────────────────────────────
//
// These entry types ride the RAFT log in the CRAFT backend. None carries
// volume write data — write data travels point-to-point via the client broadcast
// and is journalled locally. These entries carry only control-plane metadata:
//
//   SyncRSCommitLSN — advances the replica-set commit watermark and carries
//     the Empty verdicts (slots the leader declared unreachable by quorum), and
//     the session it was proposed in. Proposed by the leader; applied by every
//     replica.
//
//   InternalLogin — establishes a new client session (token + term), starting at
//     the login's watermark rs_commit_lsn. Proposed by the leader as the last step
//     of the login sequence; applied by every replica. All subsequent IO with a
//     mismatched term is rejected STALE_TERM.
//
//   LoginAborted — ends a login that won't install its session: lifts that login's
//     fence (the old session is admitted again) and makes its term final, so a late
//     InternalLogin for it is ignored. Proposed by the login's leader when it gives up,
//     or by a new leader that finds a login unfinished; applied by every replica.
//
//   CreateVolume — the partition's first entry: proposed by the member that formed
//     the RAFT group; every member creates its local volume when it commits.
//     Applied by the volume layer (the partition has no CraftReplDev before it).
//
//   AddExposure, AddEndpoint, RemExposure — the partition's exposure: the client it
//     is exposed to and each member's endpoint for it. Proposed by any member;
//     applied by every replica.
//
//   DeleteVolume — deletes the partition: proposed by whichever member is asked (remove_volume), or by a failed
//     create's rollback; every member leaves the RAFT group as it applies it, and HomeStore's reaper then destroys the
//     group and its replica. Applied by the volume layer.
//
// Wire layout:
//   header blob → CraftEntryHeader  (type, request id)
//   key blob    → SyncRSCommitLSNPayload | InternalLoginPayload | CreateVolumeHeader | LoginAbortedPayload |
//                 AddExposureHeader | AddEndpointHeader | RemExposureHeader | DeleteVolumePayload
//
// Proposed through repl_dev::propose() as one message, the header followed by the key, which every member receives
// as the header with an empty key: split_craft_message() splits it again.
//
// For SyncRSCommitLSN the key blob is variable-length: the fixed
// SyncRSCommitLSNPayload struct is followed immediately by
// payload.num_empty_slots × int64_t (the Empty-verdicted LSNs).
//
// Each key starts with its own version byte, so a key written in another layout is
// rejected rather than misread; the header carries the entry type, whose values
// are fixed (append new types, never reorder them), and the request id. All of these are persisted in the
// RAFT log: a layout change is a format change.
//
// Parsing: the parse_* functions below and is_delete_volume_key, which validate the persisted key before trusting it.

namespace homeblocks {

// RetainFrom takes 4, the value kept for the snapshot retention entries since the exposure entries took 5 to 7 (their
// first draft had RetainFrom 3 and ReleaseRetain 4; LoginAborted took 3). ReleaseRetain comes after the newest type,
// DeleteVolume (9).
// RetainOwner and ReleaseOwner (11, 12) are a receiver's own pin (CraftReplDev::tend_own_pin()).
// CompactThrough, LogCompacted and RetentionCut (13 to 15) are a retention cap round (CraftReplDev::tend_retention()).
ENUM(CraftEntryType, uint8_t, SyncRSCommitLSN = 0, InternalLogin = 1, CreateVolume = 2, LoginAborted = 3,
     RetainFrom = 4, AddExposure = 5, AddEndpoint = 6, RemExposure = 7, InternalLogout = 8, DeleteVolume = 9,
     ReleaseRetain = 10, RetainOwner = 11, ReleaseOwner = 12, CompactThrough = 13, LogCompacted = 14,
     RetentionCut = 15);
static_assert(static_cast< uint8_t >(CraftEntryType::SyncRSCommitLSN) == 0 &&
                  static_cast< uint8_t >(CraftEntryType::InternalLogin) == 1 &&
                  static_cast< uint8_t >(CraftEntryType::CreateVolume) == 2 &&
                  static_cast< uint8_t >(CraftEntryType::LoginAborted) == 3 &&
                  static_cast< uint8_t >(CraftEntryType::RetainFrom) == 4 &&
                  static_cast< uint8_t >(CraftEntryType::AddExposure) == 5 &&
                  static_cast< uint8_t >(CraftEntryType::AddEndpoint) == 6 &&
                  static_cast< uint8_t >(CraftEntryType::RemExposure) == 7 &&
                  static_cast< uint8_t >(CraftEntryType::InternalLogout) == 8 &&
                  static_cast< uint8_t >(CraftEntryType::DeleteVolume) == 9 &&
                  static_cast< uint8_t >(CraftEntryType::ReleaseRetain) == 10 &&
                  static_cast< uint8_t >(CraftEntryType::RetainOwner) == 11 &&
                  static_cast< uint8_t >(CraftEntryType::ReleaseOwner) == 12 &&
                  static_cast< uint8_t >(CraftEntryType::CompactThrough) == 13 &&
                  static_cast< uint8_t >(CraftEntryType::LogCompacted) == 14 &&
                  static_cast< uint8_t >(CraftEntryType::RetentionCut) == 15,
              "CraftEntryType values are persisted in the RAFT log: append new types, never reorder them");

// ─── header blob ─────────────────────────────────────────────────────────────

// request_id is the proposing node's id of the request (ProposalWaiters), 0 for none. A header written before it
// existed holds the type alone. Members of an earlier version can't read this format: a CRAFT group upgrades all its
// members together, and can't downgrade once an entry in this format is in its log.
#pragma pack(push, 1)
struct CraftEntryHeader {
    CraftEntryType type;
    uint64_t request_id{0};
};
#pragma pack(pop)
static_assert(sizeof(CraftEntryHeader) == 1 + sizeof(uint64_t) && offsetof(CraftEntryHeader, type) == 0 &&
                  offsetof(CraftEntryHeader, request_id) == 1,
              "CraftEntryHeader is persisted in the RAFT log: reordering its fields is a format change");

inline std::optional< CraftEntryType > craft_entry_type(sisl::blob const& header) {
    if (header.size() != sizeof(CraftEntryType) && header.size() != sizeof(CraftEntryHeader)) { return std::nullopt; }
    return static_cast< CraftEntryType >(header.cbytes()[0]);
}

inline uint64_t craft_request_id(sisl::blob const& header) {
    if (header.size() != sizeof(CraftEntryHeader)) { return 0; }
    uint64_t id;
    std::memcpy(&id, header.cbytes() + offsetof(CraftEntryHeader, request_id), sizeof(id));
    return id;
}

// The message repl_dev::propose() replicates: the header, then the key.
inline std::vector< uint8_t > make_craft_message(CraftEntryType type, uint64_t request_id, sisl::blob const& key) {
    std::vector< uint8_t > msg(sizeof(CraftEntryHeader) + key.size());
    CraftEntryHeader const hdr{.type = type, .request_id = request_id};
    std::memcpy(msg.data(), &hdr, sizeof(hdr));
    if (key.size() > 0) { std::memcpy(msg.data() + sizeof(hdr), key.cbytes(), key.size()); }
    return msg;
}

// {header, key} of a committed entry. A message from repl_dev::propose() arrives as the header with an empty key; an
// entry with a key of its own, or too short to hold a header, is returned as it came.
inline std::pair< sisl::blob, sisl::blob > split_craft_message(sisl::blob const& header, sisl::blob const& key) {
    if (key.size() > 0 || header.size() < sizeof(CraftEntryHeader)) { return {header, key}; }
    auto const* const bytes = header.cbytes();
    return {sisl::blob{bytes, static_cast< uint32_t >(sizeof(CraftEntryHeader))},
            sisl::blob{bytes + sizeof(CraftEntryHeader),
                       static_cast< uint32_t >(header.size() - sizeof(CraftEntryHeader))}};
}

// ─── key blob: SyncRSCommitLSN ───────────────────────────────────────────────

// Fixed prefix. Immediately followed by num_empty_slots × int64_t. `version` comes first, as in InternalLoginPayload.
// term is the session the entry was proposed in: one that commits behind a newer InternalLogin is rejected.
#pragma pack(push, 1)
// Version 2 adds a trailer after the Empty slots: the login attempt's term (uint64_t), for a login's Sync. It's needed
// because a login's Sync can be forwarded or delayed and commit behind that login's LoginAborted, which re-admitted the
// old session: its Empty verdicts would then void writes acked after the abort, and the session term it also carries
// (the old one's) can't tell.
// The two constants tag the two layouts, not two counters. A Sync that isn't a login's is still written as version 1,
// byte-identical to what a release before 6.0.37 writes, because that release's parser accepts only version 1 at its
// exact size: a member not yet upgraded keeps applying ordinary Syncs during a rolling upgrade, and only a login's Sync
// needs the trailer. Version 1 must be decoded anyway, for the entries already in RAFT logs. The version also says
// whether the trailer is present, so the size check stays exact: a version 2 key carries a nonzero login_term.
struct SyncRSCommitLSNPayload {
    static constexpr uint8_t VERSION{1};
    static constexpr uint8_t VERSION_LOGIN{2};
    uint8_t version;
    int64_t rs_commit_lsn;
    uint64_t client_token;
    uint64_t term;
    uint32_t num_empty_slots;
};

// ─── key blob: InternalLogin ──────────────────────────────────────────────────

// `version` comes first, as in CreateVolumeHeader. rs_commit_lsn is the watermark the login settled, -1 on an empty
// volume.
struct InternalLoginPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint64_t client_token;
    uint64_t term;
    int64_t rs_commit_lsn;
};

// ─── key blob: LoginAborted ───────────────────────────────────────────────────

// `version` comes first, as in InternalLoginPayload. term is the aborted login's (new) session term; client_token is
// the client that asked for it, for the log.
struct LoginAbortedPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint64_t client_token;
    uint64_t term;
};

// ─── key blob: InternalLogout ─────────────────────────────────────────────────

// `version` comes first, as in InternalLoginPayload. term is the session the logout ends, and client_token its client.
// The term is carried, not taken from the member applying it, because a logout proposed in one session can commit
// behind a newer login, and must then be rejected rather than end the newer session.
struct InternalLogoutPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint64_t client_token;
    uint64_t term;
};

// ─── key blob: RetainFrom / ReleaseRetain ─────────────────────────────────────

// RetainFrom pins a snapshot transfer's data watermark on every member's journal (resync.md 4.8): a member that has the
// entry in its log (pre-commit) reclaims nothing above W until the pin is released, expires, or would hold more than
// the member's cap. The transfer is named by its identity {raft_idx (L), digest}. ReleaseRetain removes it. `version`
// comes first, as in InternalLoginPayload.
struct RetainFromPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    int64_t raft_idx; // L
    uint32_t digest;  // the snapshot's tuple digest
    int64_t w;        // W
};
struct ReleaseRetainPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    int64_t raft_idx;
    uint32_t digest;
};
// A member's own pin: nothing above W is reclaimed on any member until its owner releases it or leaves the group, or
// the pin holds more than craft_retain_max_slots journal slots there. The owner is a member id's raw bytes, as
// CreateVolumeHeader holds its members.
struct RetainOwnerPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint8_t owner[16];
    int64_t w;
};
// Ends the owner's pin taken by the RetainOwner at log index `entry`, not one a later RetainOwner took.
struct ReleaseOwnerPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint8_t owner[16];
    int64_t entry;
};
// A retention cap round (CraftReplDev::tend_retention()): every member but the ones behind compacts its RAFT log
// through `through`, the RAFT index of the first Sync at or above `cut`, and says so (LogCompacted); then the cap may
// reclaim up to `cut` (RetentionCut). The proposing leader compacted its own log first. Behind are the members it saw
// below `through`: back, each gets a snapshot, as no log holds what it lacks. Followed by n_behind member ids' raw
// bytes.
struct CompactThroughPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    int64_t through;
    int64_t cut;
    uint16_t n_behind;
};
// `member`'s RAFT log holds nothing at or below the `through` of the round proposed at log index `round`. Its
// commit_lsn then, which the cut doesn't pass.
struct LogCompactedPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint8_t member[16];
    int64_t round;
    int64_t commit_lsn;
};
// The round proposed at log index `round` is complete: the cap may reclaim up to `cut`.
struct RetentionCutPayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    int64_t round;
    int64_t cut;
};

// ─── key blob: CreateVolume ───────────────────────────────────────────────────

// The key blob's fixed-size part, its header: num_members × member uuid follow it, then name_len name bytes. No
// ordinal: that is local to each node. The uuid is raw bytes: a packed field can't bind to uuid's copy operations.
// `version` comes first: an entry written in another layout is rejected rather than misread.
struct CreateVolumeHeader {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint8_t id[sizeof(boost::uuids::uuid)];
    uint64_t size_bytes;
    uint32_t page_size;
    uint16_t num_members;
    uint16_t name_len;
};

// ─── key blob: DeleteVolume ───────────────────────────────────────────────────

// The version alone: the group the entry commits in is the partition it deletes.
struct DeleteVolumePayload {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
};
#pragma pack(pop)
static_assert(sizeof(DeleteVolumePayload) == 1, "DeleteVolumePayload must stay packed");
static_assert(sizeof(boost::uuids::uuid) == 16, "CreateVolumeHeader persists a volume id as 16 raw bytes");
static_assert(sizeof(SyncRSCommitLSNPayload) == 1 + 3 * sizeof(uint64_t) + sizeof(uint32_t),
              "SyncRSCommitLSNPayload must stay packed");
static_assert(sizeof(InternalLoginPayload) == 1 + 3 * sizeof(uint64_t), "InternalLoginPayload must stay packed");
static_assert(sizeof(LoginAbortedPayload) == 1 + 2 * sizeof(uint64_t), "LoginAbortedPayload must stay packed");
static_assert(sizeof(InternalLogoutPayload) == 1 + 2 * sizeof(uint64_t), "InternalLogoutPayload must stay packed");
static_assert(offsetof(InternalLogoutPayload, version) == 0 && offsetof(InternalLogoutPayload, client_token) == 1 &&
                  offsetof(InternalLogoutPayload, term) == 9,
              "InternalLogoutPayload's fields are persisted in this order: reordering them is a format change");

static_assert(sizeof(RetainFromPayload) == 1 + 2 * sizeof(int64_t) + sizeof(uint32_t) &&
                  offsetof(RetainFromPayload, version) == 0 && offsetof(RetainFromPayload, raft_idx) == 1 &&
                  offsetof(RetainFromPayload, digest) == 9 && offsetof(RetainFromPayload, w) == 13,
              "RetainFromPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(ReleaseRetainPayload) == 1 + sizeof(int64_t) + sizeof(uint32_t) &&
                  offsetof(ReleaseRetainPayload, version) == 0 && offsetof(ReleaseRetainPayload, raft_idx) == 1 &&
                  offsetof(ReleaseRetainPayload, digest) == 9,
              "ReleaseRetainPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(RetainOwnerPayload) == 1 + 16 + sizeof(int64_t) && offsetof(RetainOwnerPayload, owner) == 1 &&
                  offsetof(RetainOwnerPayload, w) == 17,
              "RetainOwnerPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(ReleaseOwnerPayload) == 1 + 16 + sizeof(int64_t) && offsetof(ReleaseOwnerPayload, owner) == 1 &&
                  offsetof(ReleaseOwnerPayload, entry) == 17,
              "ReleaseOwnerPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(CompactThroughPayload) == 1 + 2 * sizeof(int64_t) + sizeof(uint16_t) &&
                  offsetof(CompactThroughPayload, through) == 1 && offsetof(CompactThroughPayload, cut) == 9 &&
                  offsetof(CompactThroughPayload, n_behind) == 17,
              "CompactThroughPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(LogCompactedPayload) == 1 + 16 + 2 * sizeof(int64_t) &&
                  offsetof(LogCompactedPayload, member) == 1 && offsetof(LogCompactedPayload, round) == 17 &&
                  offsetof(LogCompactedPayload, commit_lsn) == 25,
              "LogCompactedPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(RetentionCutPayload) == 1 + 2 * sizeof(int64_t) && offsetof(RetentionCutPayload, round) == 1 &&
                  offsetof(RetentionCutPayload, cut) == 9,
              "RetentionCutPayload's fields are persisted in this order: reordering them is a format change");
static_assert(offsetof(LoginAbortedPayload, version) == 0 && offsetof(LoginAbortedPayload, client_token) == 1 &&
                  offsetof(LoginAbortedPayload, term) == 9,
              "LoginAbortedPayload's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(CreateVolumeHeader) ==
                  1 + sizeof(boost::uuids::uuid) + sizeof(uint64_t) + sizeof(uint32_t) + 2 * sizeof(uint16_t),
              "CreateVolumeHeader must stay packed");
// Each field's place too, not just the size: a reorder keeps the size, yet changes what an entry already in the log
// means. Serialization and parsing share these structs, so a round-trip test can't catch it.
static_assert(offsetof(SyncRSCommitLSNPayload, version) == 0 && offsetof(SyncRSCommitLSNPayload, rs_commit_lsn) == 1 &&
                  offsetof(SyncRSCommitLSNPayload, client_token) == 9 && offsetof(SyncRSCommitLSNPayload, term) == 17 &&
                  offsetof(SyncRSCommitLSNPayload, num_empty_slots) == 25,
              "SyncRSCommitLSNPayload's fields are persisted in this order: reordering them is a format change");
static_assert(offsetof(InternalLoginPayload, version) == 0 && offsetof(InternalLoginPayload, client_token) == 1 &&
                  offsetof(InternalLoginPayload, term) == 9 && offsetof(InternalLoginPayload, rs_commit_lsn) == 17,
              "InternalLoginPayload's fields are persisted in this order: reordering them is a format change");
static_assert(offsetof(CreateVolumeHeader, version) == 0 && offsetof(CreateVolumeHeader, id) == 1 &&
                  offsetof(CreateVolumeHeader, size_bytes) == 17 && offsetof(CreateVolumeHeader, page_size) == 25 &&
                  offsetof(CreateVolumeHeader, num_members) == 29 && offsetof(CreateVolumeHeader, name_len) == 31,
              "CreateVolumeHeader's fields are persisted in this order: reordering them is a format change");

// ─── helpers ──────────────────────────────────────────────────────────────────

inline size_t sync_rs_commit_lsn_key_size(size_t num_empty, bool login = false) {
    return sizeof(SyncRSCommitLSNPayload) + num_empty * sizeof(int64_t) + (login ? sizeof(uint64_t) : 0);
}

// Writes the fixed payload followed by a packed int64_t array into buf, and for a login's Sync (login_term != 0) the
// login's term after it. Caller must size buf via sync_rs_commit_lsn_key_size(empty_slots.size(), login_term != 0)
// first.
inline void serialize_sync_rs_commit_lsn(uint8_t* buf, int64_t rs_commit_lsn, uint64_t client_token, uint64_t term,
                                         const std::vector< int64_t >& empty_slots, uint64_t login_term = 0) {
    // Zero the whole fixed prefix first so that any padding, which rides along as part of the persisted/replicated
    // entry, doesn't leak prior buffer contents or make equivalent entries byte-different.
    std::memset(buf, 0, sizeof(SyncRSCommitLSNPayload));

    auto* p = reinterpret_cast< SyncRSCommitLSNPayload* >(buf);
    p->version = login_term != 0 ? SyncRSCommitLSNPayload::VERSION_LOGIN : SyncRSCommitLSNPayload::VERSION;
    p->rs_commit_lsn = rs_commit_lsn;
    p->client_token = client_token;
    p->term = term;
    p->num_empty_slots = static_cast< uint32_t >(empty_slots.size());
    // empty_slots.data() may be null when empty; memcpy(dest, nullptr, 0) is UB regardless of count.
    if (!empty_slots.empty()) { std::memcpy(p + 1, empty_slots.data(), empty_slots.size() * sizeof(int64_t)); }
    if (login_term != 0) {
        std::memcpy(buf + sizeof(SyncRSCommitLSNPayload) + empty_slots.size() * sizeof(int64_t), &login_term,
                    sizeof(login_term));
    }
}

// A parsed SyncRSCommitLSN: the payload's fields, unpacked, and its Empty verdicts.
struct SyncRSCommitLSNEntry {
    int64_t rs_commit_lsn;
    uint64_t client_token;
    uint64_t term;
    std::vector< int64_t > empty_slots;
    uint64_t login_term{0}; // the login attempt's term, for a login's Sync; 0 otherwise
};

// `key` is persisted RAFT log data replayed on apply -- a truncated or corrupt entry must not be trusted, so its
// version and its declared num_empty_slots are validated against key's actual size before anything is read. The
// earlier, unversioned layouts never match in size. Returns std::nullopt if the entry doesn't parse, or if its
// rs_commit_lsn is below -1 (an empty volume's watermark); the apply range-checks the Empty slots against it.
inline std::optional< SyncRSCommitLSNEntry > parse_sync_rs_commit_lsn(sisl::blob const& key) {
    if (key.size() < sizeof(SyncRSCommitLSNPayload)) { return std::nullopt; }
    SyncRSCommitLSNPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    bool const login = p.version == SyncRSCommitLSNPayload::VERSION_LOGIN;
    if ((p.version != SyncRSCommitLSNPayload::VERSION && !login) || p.rs_commit_lsn < -1) { return std::nullopt; }
    // The size needs to match exactly. This restriction can be lifted later
    if (key.size() != sync_rs_commit_lsn_key_size(p.num_empty_slots, login)) { return std::nullopt; }

    // Copied rather than cast: the slots follow an odd-sized prefix, so they aren't int64_t-aligned.
    std::vector< int64_t > empty_slots(p.num_empty_slots);
    if (!empty_slots.empty()) {
        std::memcpy(empty_slots.data(), key.cbytes() + sizeof(p), empty_slots.size() * sizeof(int64_t));
    }
    uint64_t login_term = 0;
    if (login) {
        std::memcpy(&login_term, key.cbytes() + sizeof(p) + empty_slots.size() * sizeof(int64_t), sizeof(login_term));
        if (login_term == 0) { return std::nullopt; } // version 2 is a login's
    }
    return SyncRSCommitLSNEntry{p.rs_commit_lsn, p.client_token, p.term, std::move(empty_slots), login_term};
}

// Writes an InternalLogin key into buf, which must hold sizeof(InternalLoginPayload) bytes.
inline void serialize_internal_login(uint8_t* buf, uint64_t client_token, uint64_t term, int64_t rs_commit_lsn) {
    auto* p = reinterpret_cast< InternalLoginPayload* >(buf);
    p->version = InternalLoginPayload::VERSION;
    p->client_token = client_token;
    p->term = term;
    p->rs_commit_lsn = rs_commit_lsn;
}

// A parsed InternalLogin: the payload's fields, unpacked so callers can bind references to them.
struct InternalLoginEntry {
    uint64_t client_token;
    uint64_t term;
    int64_t rs_commit_lsn;
};

// `key` is persisted RAFT log data replayed on apply, like parse_create_volume's. Returns std::nullopt if its size or
// version is wrong or its rs_commit_lsn is below -1.
inline std::optional< InternalLoginEntry > parse_internal_login(sisl::blob const& key) {
    if (key.size() != sizeof(InternalLoginPayload)) { return std::nullopt; }
    InternalLoginPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != InternalLoginPayload::VERSION || p.rs_commit_lsn < -1) { return std::nullopt; }
    return InternalLoginEntry{p.client_token, p.term, p.rs_commit_lsn};
}

// Writes a LoginAborted key into buf, which must hold sizeof(LoginAbortedPayload) bytes.
inline void serialize_login_aborted(uint8_t* buf, uint64_t client_token, uint64_t term) {
    auto* p = reinterpret_cast< LoginAbortedPayload* >(buf);
    p->version = LoginAbortedPayload::VERSION;
    p->client_token = client_token;
    p->term = term;
}

struct LoginAbortedEntry {
    uint64_t client_token;
    uint64_t term;
};

// `key` is persisted RAFT log data, as for parse_internal_login. Returns std::nullopt if its size or version is wrong,
// or its term is 0 (no login has term 0).
inline std::optional< LoginAbortedEntry > parse_login_aborted(sisl::blob const& key) {
    if (key.size() != sizeof(LoginAbortedPayload)) { return std::nullopt; }
    LoginAbortedPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != LoginAbortedPayload::VERSION || p.term == 0) { return std::nullopt; }
    return LoginAbortedEntry{p.client_token, p.term};
}

inline void serialize_internal_logout(uint8_t* buf, uint64_t client_token, uint64_t term) {
    auto* p = reinterpret_cast< InternalLogoutPayload* >(buf);
    p->version = InternalLogoutPayload::VERSION;
    p->client_token = client_token;
    p->term = term;
}

struct InternalLogoutEntry {
    uint64_t client_token;
    uint64_t term;
};

// `key` is persisted RAFT log data, as for parse_internal_login. Returns std::nullopt if its size or version is wrong,
// or its term is 0 (no session has term 0, so there is nothing to end).
inline std::optional< InternalLogoutEntry > parse_internal_logout(sisl::blob const& key) {
    if (key.size() != sizeof(InternalLogoutPayload)) { return std::nullopt; }
    InternalLogoutPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != InternalLogoutPayload::VERSION || p.term == 0) { return std::nullopt; }
    return InternalLogoutEntry{p.client_token, p.term};
}

// A RetainFrom's / ReleaseRetain's key.
inline std::vector< uint8_t > serialize_retain_from(int64_t raft_idx, uint32_t digest, int64_t w) {
    RetainFromPayload const p{.version = RetainFromPayload::VERSION, .raft_idx = raft_idx, .digest = digest, .w = w};
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}
inline std::vector< uint8_t > serialize_release_retain(int64_t raft_idx, uint32_t digest) {
    ReleaseRetainPayload const p{.version = ReleaseRetainPayload::VERSION, .raft_idx = raft_idx, .digest = digest};
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}

inline std::vector< uint8_t > serialize_retain_owner(boost::uuids::uuid const& owner, int64_t w) {
    RetainOwnerPayload p{.version = RetainOwnerPayload::VERSION, .owner = {}, .w = w};
    std::copy(owner.begin(), owner.end(), p.owner);
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}
inline std::vector< uint8_t > serialize_release_owner(boost::uuids::uuid const& owner, int64_t entry) {
    ReleaseOwnerPayload p{.version = ReleaseOwnerPayload::VERSION, .owner = {}, .entry = entry};
    std::copy(owner.begin(), owner.end(), p.owner);
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}

inline std::vector< uint8_t > serialize_compact_through(int64_t through, int64_t cut,
                                                        std::vector< boost::uuids::uuid > const& behind) {
    CompactThroughPayload const p{.version = CompactThroughPayload::VERSION,
                                  .through = through,
                                  .cut = cut,
                                  .n_behind = static_cast< uint16_t >(behind.size())};
    std::vector< uint8_t > key(sizeof(p) + behind.size() * 16);
    std::memcpy(key.data(), &p, sizeof(p));
    for (size_t i = 0; i < behind.size(); ++i)
        std::copy(behind[i].begin(), behind[i].end(), key.data() + sizeof(p) + i * 16);
    return key;
}
inline std::vector< uint8_t > serialize_log_compacted(boost::uuids::uuid const& member, int64_t round,
                                                      int64_t commit_lsn) {
    LogCompactedPayload p{
        .version = LogCompactedPayload::VERSION, .member = {}, .round = round, .commit_lsn = commit_lsn};
    std::copy(member.begin(), member.end(), p.member);
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}
inline std::vector< uint8_t > serialize_retention_cut(int64_t round, int64_t cut) {
    RetentionCutPayload const p{.version = RetentionCutPayload::VERSION, .round = round, .cut = cut};
    std::vector< uint8_t > key(sizeof(p));
    std::memcpy(key.data(), &p, sizeof(p));
    return key;
}

struct CompactThroughEntry {
    int64_t through;
    int64_t cut;
    std::vector< boost::uuids::uuid > behind;
};
struct LogCompactedEntry {
    boost::uuids::uuid member;
    int64_t round;
    int64_t commit_lsn;
};
struct RetentionCutEntry {
    int64_t round;
    int64_t cut;
};

struct RetainOwnerEntry {
    boost::uuids::uuid owner;
    int64_t w;
};
struct ReleaseOwnerEntry {
    boost::uuids::uuid owner;
    int64_t entry;
};

struct RetainFromEntry {
    int64_t raft_idx;
    uint32_t digest;
    int64_t w;
};
struct ReleaseRetainEntry {
    int64_t raft_idx;
    uint32_t digest;
};

// `key` is persisted RAFT log data, as for parse_internal_login. std::nullopt if its size or version is wrong.
inline std::optional< RetainFromEntry > parse_retain_from(sisl::blob const& key) {
    if (key.size() != sizeof(RetainFromPayload)) { return std::nullopt; }
    RetainFromPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    // W is a valid watermark: the pin is measured from the journal's tail by subtracting it, and INT64_MAX is reserved.
    if (p.version != RetainFromPayload::VERSION || p.w < -1 || p.w == std::numeric_limits< int64_t >::max()) {
        return std::nullopt;
    }
    return RetainFromEntry{p.raft_idx, p.digest, p.w};
}
inline std::optional< ReleaseRetainEntry > parse_release_retain(sisl::blob const& key) {
    if (key.size() != sizeof(ReleaseRetainPayload)) { return std::nullopt; }
    ReleaseRetainPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != ReleaseRetainPayload::VERSION) { return std::nullopt; }
    return ReleaseRetainEntry{p.raft_idx, p.digest};
}

inline std::optional< RetainOwnerEntry > parse_retain_owner(sisl::blob const& key) {
    if (key.size() != sizeof(RetainOwnerPayload)) { return std::nullopt; }
    RetainOwnerPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    // As RetainFrom's W: a watermark, INT64_MAX reserved.
    if (p.version != RetainOwnerPayload::VERSION || p.w < -1 || p.w == std::numeric_limits< int64_t >::max()) {
        return std::nullopt;
    }
    RetainOwnerEntry e{.owner = {}, .w = p.w};
    std::copy(std::begin(p.owner), std::end(p.owner), e.owner.begin());
    if (e.owner.is_nil()) return std::nullopt;
    return e;
}
inline std::optional< ReleaseOwnerEntry > parse_release_owner(sisl::blob const& key) {
    if (key.size() != sizeof(ReleaseOwnerPayload)) { return std::nullopt; }
    ReleaseOwnerPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != ReleaseOwnerPayload::VERSION || p.entry < 1) { return std::nullopt; }
    ReleaseOwnerEntry e{.owner = {}, .entry = p.entry};
    std::copy(std::begin(p.owner), std::end(p.owner), e.owner.begin());
    if (e.owner.is_nil()) return std::nullopt;
    return e;
}

// As parse_retain_owner: persisted RAFT log data, std::nullopt if its size, version or a field is wrong.
inline std::optional< CompactThroughEntry > parse_compact_through(sisl::blob const& key) {
    if (key.size() < sizeof(CompactThroughPayload)) { return std::nullopt; }
    CompactThroughPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != CompactThroughPayload::VERSION || p.through < 1 || p.cut < 0 ||
        key.size() != sizeof(p) + size_t{p.n_behind} * 16) {
        return std::nullopt;
    }
    CompactThroughEntry e{.through = p.through, .cut = p.cut, .behind = {}};
    for (uint16_t i = 0; i < p.n_behind; ++i) {
        boost::uuids::uuid id;
        std::copy_n(key.cbytes() + sizeof(p) + size_t{i} * 16, 16, id.begin());
        if (id.is_nil() || std::ranges::find(e.behind, id) != e.behind.end()) return std::nullopt;
        e.behind.push_back(id);
    }
    return e;
}
inline std::optional< LogCompactedEntry > parse_log_compacted(sisl::blob const& key) {
    if (key.size() != sizeof(LogCompactedPayload)) { return std::nullopt; }
    LogCompactedPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != LogCompactedPayload::VERSION || p.round < 1 || p.commit_lsn < -1) { return std::nullopt; }
    LogCompactedEntry e{.member = {}, .round = p.round, .commit_lsn = p.commit_lsn};
    std::copy(std::begin(p.member), std::end(p.member), e.member.begin());
    if (e.member.is_nil()) return std::nullopt;
    return e;
}
inline std::optional< RetentionCutEntry > parse_retention_cut(sisl::blob const& key) {
    if (key.size() != sizeof(RetentionCutPayload)) { return std::nullopt; }
    RetentionCutPayload p;
    std::memcpy(&p, key.cbytes(), sizeof(p));
    if (p.version != RetentionCutPayload::VERSION || p.round < 1 || p.cut < 0) { return std::nullopt; }
    return RetentionCutEntry{.round = p.round, .cut = p.cut};
}

inline size_t create_volume_key_size(size_t num_members, size_t name_len) {
    return sizeof(CreateVolumeHeader) + num_members * sizeof(boost::uuids::uuid) + name_len;
}

// Writes the replicated part of v into buf: its id, size, page size, members and name. The rest is each node's own (the
// ordinal) or implied (CRAFT). Caller must size buf via create_volume_key_size(v.members.size(), v.name.size()) first,
// and keep both counts within uint16_t and the page size within uint32_t.
inline void serialize_create_volume(uint8_t* buf, volume_info const& v) {
    auto* p = reinterpret_cast< CreateVolumeHeader* >(buf);
    p->version = CreateVolumeHeader::VERSION;
    std::memcpy(p->id, &v.id, sizeof(p->id));
    p->size_bytes = v.size_bytes;
    p->page_size = static_cast< uint32_t >(v.page_size);
    p->num_members = static_cast< uint16_t >(v.members.size());
    p->name_len = static_cast< uint16_t >(v.name.size());
    auto* tail = reinterpret_cast< uint8_t* >(p + 1);
    for (auto const& m : v.members) {
        std::memcpy(tail, &m, sizeof(m));
        tail += sizeof(m);
    }
    if (!v.name.empty()) { std::memcpy(tail, v.name.data(), v.name.size()); }
}

// `key` is persisted RAFT log data replayed on apply: validated against its version and declared counts before anything
// is trusted, like parse_sync_rs_commit_lsn. Returns the CRAFT volume it defines, without an ordinal (each node assigns
// its own), or std::nullopt if the entry doesn't parse.
inline std::optional< volume_info > parse_create_volume(sisl::blob const& key) {
    if (key.size() < sizeof(CreateVolumeHeader)) { return std::nullopt; }
    const auto* p = reinterpret_cast< const CreateVolumeHeader* >(key.cbytes());
    if (p->version != CreateVolumeHeader::VERSION) { return std::nullopt; }
    if (key.size() != create_volume_key_size(p->num_members, p->name_len)) { return std::nullopt; }

    volume_id_t id;
    std::memcpy(&id, p->id, sizeof(p->id));
    const auto* tail = reinterpret_cast< const uint8_t* >(p + 1);
    std::vector< peer_id_t > members(p->num_members);
    for (auto& m : members) {
        std::memcpy(&m, tail, sizeof(m));
        tail += sizeof(m);
    }
    volume_info v{id, p->size_bytes, p->page_size, std::string(reinterpret_cast< const char* >(tail), p->name_len)};
    v.repl_mode = replication_mode::CRAFT;
    v.members = std::move(members);
    return v;
}

// ─── key blobs: the exposure entries ──────────────────────────────────────────

// Each is its fixed header, then the strings its lengths name, in field order. The peer id is raw bytes, as in
// CreateVolumeHeader.
#pragma pack(push, 1)
struct AddExposureHeader {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint16_t name_len;
    uint16_t addr_len;
};

// epoch: the RAFT index of the AddExposure the endpoint answers; one that has been replaced since is ignored.
struct AddEndpointHeader {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint64_t epoch;
    uint8_t member[sizeof(boost::uuids::uuid)];
    uint16_t port;
    uint16_t host_len;
    uint16_t username_len;
    uint16_t password_len;
};

// An empty name conceals the partition from whichever client it is exposed to.
struct RemExposureHeader {
    static constexpr uint8_t VERSION{1};
    uint8_t version;
    uint16_t name_len;
};
#pragma pack(pop)
static_assert(sizeof(AddExposureHeader) == 1 + 2 * sizeof(uint16_t) && offsetof(AddExposureHeader, version) == 0 &&
                  offsetof(AddExposureHeader, name_len) == 1 && offsetof(AddExposureHeader, addr_len) == 3,
              "AddExposureHeader's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(AddEndpointHeader) == 1 + sizeof(uint64_t) + sizeof(boost::uuids::uuid) + 4 * sizeof(uint16_t) &&
                  offsetof(AddEndpointHeader, version) == 0 && offsetof(AddEndpointHeader, epoch) == 1 &&
                  offsetof(AddEndpointHeader, member) == 9 && offsetof(AddEndpointHeader, port) == 25 &&
                  offsetof(AddEndpointHeader, host_len) == 27 && offsetof(AddEndpointHeader, username_len) == 29 &&
                  offsetof(AddEndpointHeader, password_len) == 31,
              "AddEndpointHeader's fields are persisted in this order: reordering them is a format change");
static_assert(sizeof(RemExposureHeader) == 1 + sizeof(uint16_t) && offsetof(RemExposureHeader, version) == 0 &&
                  offsetof(RemExposureHeader, name_len) == 1,
              "RemExposureHeader's fields are persisted in this order: reordering them is a format change");

namespace detail {
template < typename Header >
std::vector< uint8_t > exposure_key(Header const& h, std::initializer_list< std::string_view > strings) {
    size_t len = sizeof(h);
    for (auto const s : strings) {
        len += s.size();
    }
    std::vector< uint8_t > buf(len);
    std::memcpy(buf.data(), &h, sizeof(h));
    auto* tail = buf.data() + sizeof(h);
    for (auto const s : strings) {
        if (!s.empty()) { std::memcpy(tail, s.data(), s.size()); }
        tail += s.size();
    }
    return buf;
}

// The Header at the start of `key` and the strings after it, whose lengths lens(header) gives; `key` must hold exactly
// those bytes.
template < typename Header, typename Lens >
auto parse_exposure_key(sisl::blob const& key, Lens lens)
    -> std::optional< std::pair< Header, std::array< std::string, std::tuple_size_v< decltype(lens(Header{})) > > > > {
    constexpr size_t N = std::tuple_size_v< decltype(lens(Header{})) >;
    if (key.size() < sizeof(Header)) { return std::nullopt; }
    Header h;
    std::memcpy(&h, key.cbytes(), sizeof(h));
    if (h.version != Header::VERSION) { return std::nullopt; }
    auto const sizes = lens(h);
    size_t total = sizeof(h);
    for (auto const len : sizes) {
        total += len;
    }
    if (key.size() != total) { return std::nullopt; }
    std::array< std::string, N > out;
    auto const* tail = reinterpret_cast< char const* >(key.cbytes()) + sizeof(h);
    for (size_t i = 0; i < N; ++i) {
        out[i].assign(tail, sizes[i]);
        tail += sizes[i];
    }
    return std::pair{h, std::move(out)};
}
} // namespace detail

// The serializers take strings within uint16_t: callers validate lengths first (exposure_strings_fit()).
inline bool exposure_strings_fit(std::initializer_list< std::string_view > strings) {
    return std::ranges::all_of(strings, [](auto s) { return s.size() <= UINT16_MAX; });
}

inline std::vector< uint8_t > serialize_add_exposure(exposure_client const& c) {
    AddExposureHeader const h{.version = AddExposureHeader::VERSION,
                              .name_len = static_cast< uint16_t >(c.name.size()),
                              .addr_len = static_cast< uint16_t >(c.addr.size())};
    return detail::exposure_key(h, {c.name, c.addr});
}

// std::nullopt if the key doesn't parse or names no client.
inline std::optional< exposure_client > parse_add_exposure(sisl::blob const& key) {
    auto p = detail::parse_exposure_key< AddExposureHeader >(
        key, [](AddExposureHeader const& h) { return std::array< uint16_t, 2 >{h.name_len, h.addr_len}; });
    if (!p || p->second[0].empty()) { return std::nullopt; }
    return exposure_client{std::move(p->second[0]), std::move(p->second[1])};
}

struct AddEndpointEntry {
    uint64_t epoch;
    peer_id_t member;
    exposure_endpoint endpoint;
};

inline std::vector< uint8_t > serialize_add_endpoint(uint64_t epoch, peer_id_t const& member,
                                                     exposure_endpoint const& ep) {
    AddEndpointHeader h{.version = AddEndpointHeader::VERSION,
                        .epoch = epoch,
                        .member = {},
                        .port = ep.port,
                        .host_len = static_cast< uint16_t >(ep.host.size()),
                        .username_len = static_cast< uint16_t >(ep.username.size()),
                        .password_len = static_cast< uint16_t >(ep.password.size())};
    std::memcpy(h.member, &member, sizeof(h.member));
    return detail::exposure_key(h, {ep.host, ep.username, ep.password});
}

// std::nullopt if the key doesn't parse, its epoch is 0 (no exposure has it) or it names no host.
inline std::optional< AddEndpointEntry > parse_add_endpoint(sisl::blob const& key) {
    auto p = detail::parse_exposure_key< AddEndpointHeader >(key, [](AddEndpointHeader const& h) {
        return std::array< uint16_t, 3 >{h.host_len, h.username_len, h.password_len};
    });
    if (!p || p->first.epoch == 0 || p->second[0].empty()) { return std::nullopt; }
    AddEndpointEntry e{.epoch = p->first.epoch,
                       .member = {},
                       .endpoint = {.host = std::move(p->second[0]),
                                    .port = p->first.port,
                                    .username = std::move(p->second[1]),
                                    .password = std::move(p->second[2])}};
    std::memcpy(&e.member, p->first.member, sizeof(p->first.member));
    return e;
}

inline std::vector< uint8_t > serialize_rem_exposure(std::string_view client_name) {
    RemExposureHeader const h{.version = RemExposureHeader::VERSION,
                              .name_len = static_cast< uint16_t >(client_name.size())};
    return detail::exposure_key(h, {client_name});
}

// The client name, empty for any client; std::nullopt if the key doesn't parse.
inline std::optional< std::string > parse_rem_exposure(sisl::blob const& key) {
    auto p = detail::parse_exposure_key< RemExposureHeader >(
        key, [](RemExposureHeader const& h) { return std::array< uint16_t, 1 >{h.name_len}; });
    if (!p) { return std::nullopt; }
    return std::move(p->second[0]);
}

// `key` is persisted RAFT log data replayed on apply: whether it is a DeleteVolume key of this layout.
inline bool is_delete_volume_key(sisl::blob const& key) {
    return key.size() == sizeof(DeleteVolumePayload) && key.cbytes()[0] == DeleteVolumePayload::VERSION;
}

} // namespace homeblocks
