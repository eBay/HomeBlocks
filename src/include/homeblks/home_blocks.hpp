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

// The complete homeblocks public API, in one header. Consumers include only this file.

#include <compare>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <istream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <boost/uuid/name_generator_sha1.hpp>
#include <boost/uuid/string_generator.hpp>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <fmt/format.h>
#include <iomgr/iomgr_types.hpp>
#include <sisl/async/task.hpp>
#include <sisl/fds/buffer.hpp> // sisl::sg_list
#include <sisl/logging/logging.h>
#include <sisl/utility/enum.hpp>
#include <homestore/error.hpp> // result / async_result / status / ok

#include <craft/types.hpp> // the CRAFT client-facing vocab, used qualified: craft::LoginResult / client_hdr / io_extent / read_result / resolution_result / lsn_pair / craft_error (HomeStore-free)

// Declares the homeblocks logging module so consumers can wire its log level into their own logging init. The
// per-call LOG* shorthand macros are internal (lib/hb_internal.hpp) and intentionally not exposed here.
SISL_LOGGING_DECL(homeblocks)

namespace homeblocks {

using peer_id_t = boost::uuids::uuid;
using volume_id_t = boost::uuids::uuid;

// homeblocks speaks homestore's one error surface:
//   result<T>       == std::expected<T, std::error_condition>   (synchronous)
//   async_result<T> == sisl::async::task<result<T>>             (a coroutine you co_await / sync_get)
//   status / async_status carry no value on success (just ok()/error).
using homestore::async_result;
using homestore::async_status;
using homestore::ok;
using homestore::result;
using homestore::status;

// =============================================== volumes ===============================================

// Opaque volume handle. Produced by home_blocks::create_volume() / get_volume(); never constructed directly.
// All I/O is via the free async_* functions below. A handle is valid until shutdown(): after init_homeblocks() again,
// get_volume() returns the volume's new handle.
class volume;
using volume_handle = std::shared_ptr< volume >;

// homeblocks-specific failures only -- registered as a std::error_condition enum (bottom of this file) so they
// ride result<T> while staying branchable: if (r.error() == volume_error::CRC_MISMATCH) { ... }. Anything with a
// standard equivalent (invalid arg, no space, io error, unsupported op, ...) is returned as
// std::make_error_condition(std::errc::*) directly rather than duplicated here.
ENUM(volume_error, uint16_t, UNKNOWN_VOLUME = 1, CRC_MISMATCH, INDEX_ERROR, INTERNAL_ERROR, OFFLINE, STALE_TERM,
     EMPTY_SLOT, WRONG_TOKEN, INVALID_ENTRY, HORIZON_STALE);

ENUM(volume_state, uint32_t,
     INIT,       // created, not yet online
     ONLINE,     // ready for I/O
     OFFLINE,    // not ready
     DESTROYING, // teardown in progress (also used for destroy crash-recovery)
     DESTROYED,  // fully torn down
     READONLY);

// Selects the replication backend for a volume.
// DISABLED  — existing ReplDev (raid1-style, data through RAFT log).
// CRAFT     — new CraftReplDev (data via client broadcast; RAFT carries only sync-LSN and login entries).
ENUM(replication_mode, uint8_t, DISABLED = 1, CRAFT);

struct volume_info {
    volume_id_t id; // CRAFT: craft_volume_id(name)
    uint64_t size_bytes{0};
    uint64_t page_size{0}; // logical block size for this volume (a per-volume runtime setting)
    // The caller's name for the volume, kept in its superblock. A CRAFT volume's is its partition ID, at most 99
    // bytes, without NUL: its id derives from it.
    std::string name;
    uint64_t ordinal{0}; // internal: chunk-selector ordinal, assigned by homeblocks on create/recover
    replication_mode repl_mode{replication_mode::DISABLED};
    // CRAFT: the partition's replica set, each member given by its svc id (see home_blocks_config::on_svc_id); this
    // node must be one of them. Read only by create_volume, which forms the RAFT group from it and replicates it in the
    // CreateVolume entry. It isn't kept in the superblock, so a volume loaded at a restart has none: from the create
    // on, the membership is the RAFT group's, which a reconfiguration may change, and a retried create must name it.
    std::vector< peer_id_t > members{};

    volume_info() = default;
    volume_info(const volume_info&) = delete;
    volume_info(volume_info&& rhs) noexcept :
            id(rhs.id),
            size_bytes(rhs.size_bytes),
            page_size(rhs.page_size),
            name(std::move(rhs.name)),
            ordinal(rhs.ordinal),
            repl_mode(rhs.repl_mode),
            members(std::move(rhs.members)) {}
    volume_info(volume_id_t id_in, uint64_t size, uint64_t psize, std::string in_name) :
            id(id_in), size_bytes(size), page_size(psize), name(std::move(in_name)) {}
    volume_info(volume_id_t id_in, uint64_t size, uint64_t psize, std::string in_name, uint64_t ord) :
            id(id_in), size_bytes(size), page_size(psize), name(std::move(in_name)), ordinal(ord) {}

    auto operator<=>(volume_info const& rhs) const {
        return boost::uuids::hash_value(id) <=> boost::uuids::hash_value(rhs.id);
    }
    auto operator==(volume_info const& rhs) const { return id == rhs.id; }
    std::string to_string() const {
        std::string member_ids;
        for (auto const& m : members) {
            member_ids += (member_ids.empty() ? "" : ",") + boost::uuids::to_string(m);
        }
        return fmt::format(
            "volume_info: id={} size_bytes={}, page_size={}, name={} ordinal={} repl_mode={} members=[{}]",
            boost::uuids::to_string(id), size_bytes, page_size, name, ordinal, enum_name(repl_mode), member_ids);
    }
};

// CRAFT: the id of the volume `name` names, a name-based uuid (RFC 4122 version 5). A CRAFT volume's name is its
// partition ID (<volume_uuid>_<partition_index>), so every node derives the same id, its RAFT group's, from it. A CRAFT
// create_volume takes no other id.
inline volume_id_t craft_volume_id(std::string_view name) {
    // HomeBlocks' namespace for CRAFT volume names. Never change it: the ids of existing volumes derive from it.
    static auto const ns = boost::uuids::string_generator()("525b868e-3f29-5f58-bf10-14272f83ff7c");
    return boost::uuids::name_generator_sha1{ns}(name.data(), name.size());
}

struct volume_stats {
    volume_id_t id;
    volume_state state;
};

// A RAFT group member's replication progress, as this member sees it.
struct raft_peer_status {
    peer_id_t id;
    uint64_t replication_idx{0}; // the last RAFT index known to be in the member's log
    uint64_t last_resp_us{0};    // time since its last successful response to the leader; 0 for this member
    uint32_t priority{0};        // for leader election
    bool can_vote{true};         // false for a learner, e.g. a replacement member still joining
};

// While the group is being destroyed (stage DESTROYING or DESTROYED) only `stage` is filled: its RAFT server may
// already be freed.
struct raft_group_status {
    std::string stage; // HomeStore's repl_dev stage: INIT, ACTIVE, UNREADY, ...
    peer_id_t leader;  // nil while the group has none
    bool is_leader{false};
    bool ready_for_traffic{false}; // a new leader isn't until it has committed what the previous one appended
    int64_t commit_lsn{-1};
    int64_t last_log_idx{-1};              // on the leader only
    std::vector< peer_id_t > members;      // the group's configuration, learners included
    std::vector< raft_peer_status > peers; // every member on the leader, only this one on a follower
    // On a leader ready for traffic, the RAFT entries the member furthest behind lacks; 0 elsewhere.
    int64_t member_lag{0};
    int64_t log_compacted_through{-1}; // the index this member, leading, last compacted the log through
};

// A CRAFT partition's client session on this replica.
struct craft_session_status {
    uint64_t term{0};             // the session's term: a client op at another term fails STALE_TERM
    uint64_t login_fence_term{0}; // the latest committed login's term, raised at its commit ahead of its apply
    uint64_t client_token{0};     // of the login that opened the session
    uint64_t aborted_upto{0};     // logins at or below this term were aborted
    bool recovering{false};       // rebuilding after a restart: client ops fail OFFLINE until done
    bool faulted{false};          // permanently: every client op fails
};

// A CRAFT partition's journal, in dLSNs.
struct craft_data_status {
    int64_t commit_lsn{-1};         // the committed prefix
    int64_t last_append_lsn{-1};    // the highest appended, committed or not
    int64_t all_committed_lsn{-1};  // the client's minimum commit_lsn over the replica set
    int64_t durable_commit_lsn{-1}; // covered by the last checkpoint
    int64_t sync_watermark{-1};     // the highest Sync applied
    int64_t journal_floor{-1};      // reclaimed: the journal holds nothing at or below it
    int64_t missing_slots{0};       // between commit_lsn and last_append_lsn, for catch-up to fetch
    int64_t catch_up_target{-1};
    // A peer in catch-up's current run had reclaimed the slots below this: those need a snapshot. -1: none had.
    int64_t catch_up_reclaimed_below{-1};
    bool snapshot_installing{false};
    int64_t snapshot_regions_installed{0};
    int64_t snapshot_regions{0};
};

struct craft_status {
    craft_session_status session;
    craft_data_status data;
    // The RAFT index of the last CRAFT entry applied here. CreateVolume and exposure entries, which the volume layer
    // applies, don't move it. Can lead raft_group_status::commit_lsn briefly: HomeStore raises that after the commit
    // callback.
    int64_t applied_raft_idx{-1};
};

struct volume_status {
    volume_id_t id;
    std::string name; // a CRAFT volume's partition ID
    uint64_t size_bytes{0};
    uint64_t page_size{0};
    replication_mode repl_mode{replication_mode::DISABLED};
    volume_state state;
    uint64_t data_used_bytes{0};
    std::optional< raft_group_status > raft; // CRAFT only
    std::optional< craft_status > craft;     // CRAFT only, once its replica is wired
};

// The client a CRAFT partition is exposed to. In NuBlox the name is the client's IP.
struct exposure_client {
    std::string name;
    std::string addr;
    bool operator==(exposure_client const&) const = default;
};

// A member's CRAFT endpoint, and the credential it accepts from the exposed client.
struct exposure_endpoint {
    std::string host;
    uint16_t port{0};
    std::string username;
    std::string password;
    bool operator==(exposure_endpoint const&) const = default;
};

// A CRAFT partition's exposure, as its RAFT group replicated it.
struct exposure_state {
    uint64_t epoch{0}; // the RAFT index of the AddExposure that exposed it to `client`; 0: not exposed
    exposure_client client;
    std::map< peer_id_t, exposure_endpoint > endpoints; // by member
    // The caller's id of each member (set_member_ids()). Kept while the partition isn't exposed; a member's goes when
    // it leaves the group.
    std::map< peer_id_t, std::string > member_ids;
    bool exposed() const { return epoch != 0; }
    bool operator==(exposure_state const&) const = default;
};

// The CRAFT frontend's side of partitions and their exposures. on_volume_created(), on_volume_removed() and
// on_exposure_changed() are called under HomeBlocks' exposure lock, in log order: they change memory only and never
// call into HomeBlocks.
class craft_handler {
public:
    virtual ~craft_handler() = default;
    // This member now has a replica of the partition `name` (also once per replica when the handler is set).
    virtual void on_volume_created(volume_id_t const& id, std::string const& name, volume_handle const& vol) = 0;
    // The partition's group is destroyed on this member, after its exposure is cleared.
    virtual void on_volume_removed(volume_id_t const& id) = 0;
    // The partition's exposure is now `s` (also once per partition with an exposure record when the handler is set, a
    // concealed one as an empty `s`): the partition's auth
    // follows it, and its sessions close when the client changed or the exposure is gone.
    virtual void on_exposure_changed(volume_id_t const& id, exposure_state const& s) = 0;
    // local_endpoint() and mint_credential() may be called from any thread, for several partitions at once.
    // This member's {host, port} for the partition, std::nullopt while its replica can't serve.
    virtual std::optional< std::pair< std::string, uint16_t > > local_endpoint(volume_id_t const& id) = 0;
    // A fresh {username, password}, std::nullopt if none can be made.
    virtual std::optional< std::pair< std::string, std::string > > mint_credential() = 0;
};

// ---- volume_error <-> std::error_condition registration ----
class volume_error_category : public std::error_category {
public:
    const char* name() const noexcept override { return "homeblocks.volume"; }
    std::string message(int ev) const override { return std::string{enum_name(static_cast< volume_error >(ev))}; }
};
inline std::error_category const& volume_error_category_inst() noexcept {
    static volume_error_category inst;
    return inst;
}
inline std::error_condition make_error_condition(volume_error e) noexcept {
    return std::error_condition{static_cast< int >(e), volume_error_category_inst()};
}

// ---- I/O: free functions over a volume_handle ----
//
// `addr` / `len` are RAW BYTE offsets into the volume, not block indices: the block size is a per-volume
// runtime setting, so bytes keep the contract unambiguous and confine the byte<->lba conversion to one place
// inside homeblocks. They must be block-aligned and in range, else the op resolves to std::errc::invalid_argument.
//
// Each returns a lazy coroutine: co_await it (or batch several with sisl::async::when_all) to run it. The
// result is [[nodiscard]] -- dropping the task means the I/O never issues. read/write resolve to the byte count
// transferred or a volume_error; the sg_list's iovecs point at caller-owned buffers that must outlive the await
// (the descriptor itself is copied into the coroutine frame), and its total length is the transfer size.
[[nodiscard]] [[deprecated("legacy block op; use the CRAFT async_read/async_write overloads below (see docs/craft)")]]
async_result< size_t > async_read(volume_handle const& vol, uint64_t addr, sisl::sg_list sgs);
[[nodiscard]] [[deprecated("legacy block op; use the CRAFT async_read/async_write overloads below (see docs/craft)")]]
async_result< size_t > async_write(volume_handle const& vol, uint64_t addr, sisl::sg_list sgs);
[[nodiscard]] [[deprecated("legacy block op; use CRAFT async_write with empty data (see docs/craft)")]]
async_status async_unmap(volume_handle const& vol, uint64_t addr, uint64_t len);

// ---- CRAFT data plane: free functions over a volume_handle (one handle == one replica device) ----
//
// The calls a CRAFT client issues against ONE replica. The client owns the CRAFT work: it assigns a
// per-partition dLSN to each write, broadcasts async_write to every member itself, tallies quorum,
// and routes async_read (carrying the horizon `read_lsn` = H) to one eligible member. The handle
// comes from create_volume (production, once a homestore CRAFT backend is wired). Like the legacy API
// above these are byte-based (addr/len are absolute bytes, block-aligned to lba_size), but they carry the
// session `term` and client-assigned `dLSN` / `read_lsn` that CRAFT defines. Errors ride
// craft::craft_error (e.g. STALE_TERM, NOT_LEADER). See docs/craft/api.md and the CRAFT-Design wiki.
// Note: login() returns a craft::LoginResult redirect (term==0) on NOT_LEADER, not a craft::craft_error.

// Establishes the session; returns members, starting dLSN, term and the volume geometry. The new term is above every
// session, fence and aborted login (the latest committed login's + 1 unless one was aborted); dLSN is the last durable
// dLSN (the client's next write takes dLSN + 1); members are the RAFT voters' ids with an empty addr, for the caller
// to fill in. A follower returns a redirect craft::LoginResult (term==0, leader_hint set) -- not an error -- so the
// client can retry the right replica. Other failures are returned as errors, and the client retries: NO_QUORUM,
// STALE_TERM, OFFLINE before the group is ready for traffic, device_or_resource_busy while another login runs there
// (the leader's stand-in's included), timed_out past craft_login_timeout_ms. A login that fails after fencing the
// members ends with LoginAborted, which re-admits the old session. client_token 0 is the leader's stand-in's (see
// logout()), and a client's login with it is invalid_argument. See docs/craft/api.md for where this still differs from
// docs/craft/resync.md §4.6 (HomeBlocks #198).
[[nodiscard]] async_result< craft::LoginResult > login(volume_handle const& vol, uint64_t client_token);

// Explicit session teardown. Term-fenced; the leader commits an InternalLogout, which marks "no active client" on every
// replica and clears the client token, so later IO from the old client fails with STALE_TERM. The term is kept, because
// terms only increase: the next login takes a higher one. NOT_LEADER on a follower; device_or_resource_busy while a
// login runs on the leader (retry). With craft_lease_timeout_ms set (5 minutes by default; 0 turns it off), the leader
// also logs out a client that neither it nor any member answering its poll has heard from for that long, and stands in
// for a session logged out for that long: a login with no client (token 0), which converges every member as a client's
// login does, until a client logs in again (docs/craft/api.md, "Detached operation").
[[nodiscard]] async_status logout(volume_handle const& vol, craft::client_hdr hdr);

// Append one client-assigned write at slot `dlsn`. `addr`/`len` are BYTE offset/length and must be
// aligned to the volume's lba_size (from craft::LoginResult) and within the volume, else
// std::errc::invalid_argument. `data` is a caller-owned (iomgr) buffer: pass empty `data` (size==0) for a
// WRITE_ZEROES/unmap over [addr, addr+len) (metadata-only; no block allocation); pass non-empty `data` of
// exactly `len` bytes for a data write.
// The write kind is determined by data.empty() -- no separate flag. Not applied to the index directly;
// `hdr.commit_lsn` rides along and advances the frontier best-effort in dLSN order (CRAFT's piggybacked
// commit). STALE_TERM if hdr.term != session term.
// The ack returns the replica's achieved {commit_lsn, last_append_lsn}: every CRAFT IO response piggybacks
// the watermarks, so any round-trip refreshes the client's per-member model without a keep_alive.
[[nodiscard]] async_result< craft::lsn_pair > async_write(volume_handle const& vol, craft::client_hdr hdr, int64_t dlsn,
                                                          uint64_t addr, uint64_t len, sisl::sg_list data);

// Read the latest version <= `read_lsn` (horizon H) for [addr, addr+len) (BYTE offset/length, aligned to
// lba_size). Fills the caller-owned `dest` buffer in place -- data sub-ranges get their bytes, holes get
// zeros -- and returns craft::read_result: the sparse layout (which byte sub-ranges were data vs holes; the
// thin/hole info) PLUS the replica's piggybacked {commit_lsn, last_append_lsn}, snapshotted atomically with
// the read. Served from the index or the journal-tail overlay; never fetches from a peer. Advances the
// frontier to hdr.commit_lsn (piggybacked commit) BEFORE resolving read_lsn, so a request whose own
// piggyback (or a concurrent write/keep_alive) pushes commit_lsn past read_lsn is unanswerable -- the
// pre-read_lsn version is gone from the index by construction (apply is a blind overwrite past
// commit_lsn) and is not reconstructible from anything this replica still holds. Returns
// volume_error::HORIZON_STALE in that case rather than silently serving a too-new version.
// std::errc::invalid_argument if addr/len are misaligned or reach past the end of the volume.
[[nodiscard]] async_result< craft::read_result > async_read(volume_handle const& vol, craft::client_hdr hdr,
                                                            int64_t read_lsn, uint64_t addr, uint64_t len,
                                                            sisl::sg_list dest);

// The client-requested resolution round (the design's client-request SyncRSCommitLSN trigger): resolve
// every unresolved slot <= `upto` NOW -- fetch each from a holder, or verdict it Empty on quorum-lacks
// evidence -- instead of waiting for the watchdog / periodic cadence. The round is LEADER work, but the
// client cannot know who leads mid-session (it learned a leader at login; leadership may have moved), so it
// BROADCASTS this to every member with at most one outstanding per member: whichever member is the current
// leader runs the round, and a follower returns craft_error::NOT_LEADER (a server may instead forward to
// its leader). Returns the Empty verdicts <= upto; every other formerly-unresolved slot was filled from a
// holder and is durable (the failed write completed late). A replica REJECTS a late write into an
// Empty-verdicted slot (reconciliation: Empty beats data), so a voided write fails deterministically on its
// own ack path. Term-fenced (STALE_TERM).
[[nodiscard]] async_result< craft::resolution_result > request_resolution(volume_handle const& vol,
                                                                          craft::client_hdr hdr, int64_t upto);

// Advance the frontier toward hdr.commit_lsn (best-effort; stalls below the first hole) and reset the
// client-liveness watchdog (hence it is term-fenced). hdr.all_committed_lsn floors journal reclaim.
// Returns the achieved {commit_lsn, last_append_lsn}. The dedicated commit carrier; write/read piggyback
// it too, so there is no standalone commit() verb.
[[nodiscard]] async_result< craft::lsn_pair > keep_alive(volume_handle const& vol, craft::client_hdr hdr);
// The client swapped this replica in for another at dLSN J (craft_client replace_member()): a replica that joined
// empty (Case 7) holds no slot at or below J until it fetched them, and is no evidence of any until then.
[[nodiscard]] async_status swap_point(volume_handle const& vol, craft::client_hdr hdr, int64_t j);

// ============================================= home_blocks =============================================

struct home_blocks_stats {
    uint64_t total_capacity_bytes{0};
    uint64_t used_capacity_bytes{0};
    std::string to_string() const {
        return fmt::format("total_capacity_bytes={}, used_capacity_bytes={}", total_capacity_bytes,
                           used_capacity_bytes);
    }
};

ENUM(dev_type, uint8_t, AUTO_DETECT = 1, HDD, NVME, UNSUPPORTED);

struct device_info {
    std::filesystem::path path;
    dev_type type{dev_type::AUTO_DETECT};

    device_info() = default;
    explicit device_info(std::string name, dev_type t = dev_type::AUTO_DETECT) :
            path{std::filesystem::canonical(name)}, type{t} {}
    bool operator==(device_info const& rhs) const { return path == rhs.path && type == rhs.type; }
    friend std::istream& operator>>(std::istream& input, device_info& di) {
        std::string i_path, i_type;
        std::getline(input, i_path, ':');
        std::getline(input, i_type);
        di.path = std::filesystem::canonical(i_path);
        if (i_type == "HDD") {
            di.type = dev_type::HDD;
        } else if (i_type == "NVME") {
            di.type = dev_type::NVME;
        } else {
            di.type = dev_type::AUTO_DETECT;
        }
        return input;
    }
};

// All configuration for bringing up a homeblocks instance. Passed by value to init_homeblocks(); designated
// initializers + defaults keep the trivial case a one-liner (mirrors homestore's hs_input_params{...}).
struct home_blocks_config {
    std::vector< device_info > devices; // backing devices (required)
    uint32_t threads{2};                // iomgr reactor count
    uint64_t app_mem_size_mb{1024};     // memory budget (caches, etc.)

    // Cold-boot identity fetch. homeblocks invokes this exactly once -- and only when homestore comes up with no
    // persisted svc id -- then sync_gets the returned coroutine OFF-reactor (init is a cold, non-reactor path).
    // Resolve your (possibly rotated) OM client INSIDE the closure so the call uses the live one. The
    // result<peer_id_t> may carry an error (e.g. OM unreachable), which fails init_homeblocks. Empty -> a random
    // svc id is generated on first boot.
    std::function< async_result< peer_id_t >() > on_svc_id{};

    // Replication backend of every volume. DISABLED: legacy single-node volumes. CRAFT: every volume is a CRAFT
    // partition replicated by its own RAFT group, and repl_svc_port and lookup_peer are required.
    replication_mode repl_mode{replication_mode::DISABLED};
    uint16_t repl_svc_port{0}; // CRAFT: this node's RAFT port
    // CRAFT: resolves a member's RAFT {host, port}. Called off-reactor whenever the RAFT layer (re)connects to that
    // member, so it may block (e.g. an RPC to the OM). Return an empty host if the member is unknown.
    std::function< std::pair< std::string, uint16_t >(peer_id_t const&) > lookup_peer{};
};

// Opaque handle to a running homeblocks instance. Obtained only from init_homeblocks().
class home_blocks {
public:
    virtual ~home_blocks() = default;

    // --- instance ---
    virtual peer_id_t our_uuid() const = 0;
    virtual home_blocks_stats get_stats() const = 0;
    virtual iomgr::drive_type data_drive_type() const = 0;
    virtual uint64_t max_vol_io_size() const = 0;
    virtual void shutdown() = 0;

    // --- volume control plane ---
    // create_volume hands back the new volume; the handle is frequently discarded (get_volume retrieves it
    // later, e.g. to bring a volume online on restart). The task is [[nodiscard]] regardless -- you must
    // co_await / sync_get it or no work happens.
    [[nodiscard]] virtual async_result< volume_handle > create_volume(volume_info info) = 0;
    // A CRAFT volume (a partition) is deleted through its RAFT group, from any member, best effort: answers once the
    // delete committed (this member leads, and has left the group), or once the leader accepted it (forwarded: a leader
    // that fails before committing loses it), and every member's replica goes a minute later. What a delete leaves,
    // failed or lost, is the reconcile's: partition_ids(), then purge_volume() of each partition OM no longer assigns
    // to the node. volume_error::UNKNOWN_VOLUME if the partition is unknown here, or already deleted here (also by a
    // delete that beat this one). craft_error::NOT_LEADER while its group has no leader (just formed, or just
    // restarted), and volume_error::OFFLINE while it isn't active yet: resend. std::errc::timed_out when it got no
    // answer within craft_raft_propose_timeout_ms, or a shutdown ended the wait: it may still commit, and resending is
    // safe.
    [[nodiscard]] virtual async_status remove_volume(volume_id_t const& id) = 0;

    // get_volume returns a ready-to-use handle for an existing (created or recovered) volume, or
    // volume_error::UNKNOWN_VOLUME.
    [[nodiscard]] virtual result< volume_handle > get_volume(volume_id_t const& id) const = 0;
    [[nodiscard]] virtual result< volume_stats > get_stats(volume_id_t id) const = 0;
    // volume_error::UNKNOWN_VOLUME also for a volume being destroyed; std::errc::operation_not_supported once shutdown
    // starts; std::errc::io_error if HomeStore threw.
    [[nodiscard]] virtual result< volume_status > get_status(volume_id_t id) const = 0;
    virtual std::vector< volume_id_t > volume_ids() const = 0;
    // CRAFT: every partition this node holds, its RAFT groups without a replica here included (one whose local create
    // failed, say), but those whose delete or purge already applied here (one still in flight is listed): what to
    // compare with the partitions OM lists for this node. std::errc::operation_not_supported when not in CRAFT mode,
    // and while shutting down, when the list couldn't be whole: never a partial list, which would show partitions as
    // lost.
    [[nodiscard]] virtual result< std::vector< volume_id_t > > partition_ids() const = 0;
    // CRAFT: drops this node's copy of a partition, here only: it leaves the partition's RAFT group, and its replica
    // goes as the group is reaped. For a partition this node should no longer hold (its other members deleted it, or a
    // partition move took it away, while this node was down): it needs neither a quorum nor a leader. On a partition
    // that is still alive, it takes this member out of the group for good: the group goes on one member short, and a
    // partition whose other members are gone is lost. Act only on an answer you trust.
    // Idempotent: a partition already leaving answers OK. volume_error::UNKNOWN_VOLUME if this node holds neither the
    // group nor a replica.
    [[nodiscard]] virtual async_status purge_volume(volume_id_t id) = 0;

    // CRAFT partition move (Case 7): replaces member `out` of volume `id`'s RAFT group with `in`. Ask any member but
    // `out`, and ask again until it answers OK: each call takes the group's leadership and does the next step, adding
    // `in`, then, once `in` has caught up on the RAFT log, removing `out` (best effort: HomeStore retries a failed
    // removal, and OK doesn't wait for it). Resending the same move is safe, on any member. `in` gets the partition
    // from a snapshot or the log, and its data from its peers; it doesn't count as holding or lacking any slot until it
    // holds every slot up to the client's swap point (CraftReplDev::pending_joiner()).
    // A non-empty `in_member_id` is `in`'s id (set_member_ids()), named once `in` is in the group and before OK.
    //  - OK: done; `in` votes, and `out` is removed or being removed.
    //  - std::errc::operation_in_progress: a step is done or under way; ask again.
    //  - craft::craft_error::NOT_LEADER: this member couldn't take the group's leadership; ask another one.
    //  - craft::craft_error::NO_QUORUM: too few members other than `out` and `in` are up to start the move (answered
    //    only before anything changed).
    //  - craft::craft_error::INTERNAL: a step failed (HomeStore couldn't add `in`, say); a move that couldn't add `in`
    //    is rolled back as far as it can be (`out` a voter again; no member is removed). Ask again. One whose `in`
    //    joined despite the failure answers operation_in_progress instead, and goes on.
    //  - std::errc::device_or_resource_busy: another move of this partition is running.
    //  - std::errc::invalid_argument: `out` isn't a member, `in` already is, `out` == `in`, this member is `out`, or
    //    `in_member_id` is over UINT16_MAX bytes.
    //  - volume_error::UNKNOWN_VOLUME: this node holds no member of the partition.
    [[nodiscard]] virtual async_status replace_member(volume_id_t const& id, peer_id_t const& out, peer_id_t const& in,
                                                      std::string in_member_id = {}) = 0;

    // CRAFT exposures, replicated by each partition's RAFT group: any member with a replica of the partition can be
    // asked.
    //
    // Exposes the partition to `client` and returns its exposure once applied on this member: the endpoints published
    // so far, which may not be every member's yet. Another client exposed meanwhile fails it with
    // device_or_resource_busy, a conceal meanwhile with operation_canceled. Both calls fail with UNKNOWN_VOLUME
    // without a replica here, OFFLINE until the replica's CRAFT device is attached, and operation_not_supported
    // outside CRAFT mode, in restricted mode or during shutdown.
    [[nodiscard]] virtual async_result< exposure_state > expose_volume(volume_id_t id, exposure_client client) = 0;
    // Conceals the partition from `client_name`, or from any client if empty; returns once applied on this member.
    // device_or_resource_busy if another client is exposed.
    [[nodiscard]] virtual async_status conceal_volume(volume_id_t id, std::string client_name) = 0;
    // Records the caller's id of each member in `ids`, replicated with the partition's exposure (exposure_state::
    // member_ids); returns once applied on this member, or at once if they are recorded already. A member may be named
    // before it joins the group. Fails with
    // invalid_argument for no ids, an empty id, one over UINT16_MAX bytes, or more than fit one RAFT entry, and as
    // expose_volume() otherwise.
    [[nodiscard]] virtual async_status set_member_ids(volume_id_t id, std::map< peer_id_t, std::string > ids) = 0;
    // The partition's exposure on this member; std::nullopt if it has no CRAFT group here, or its log is still
    // replaying.
    virtual std::optional< exposure_state > get_exposure(volume_id_t const& id) const = 0;
    // Sets the frontend's handler: on_volume_created() for every replica, on_exposure_changed() for every partition
    // with an exposure, then this member's endpoint is published wherever it is due.
    virtual void set_craft_handler(std::shared_ptr< craft_handler > handler) = 0;
    // This member's replica of the partition can serve now, or its address changed: publishes its endpoint if due.
    virtual void reconcile_exposure(volume_id_t const& id) = 0;
};

// Bring up homeblocks. Operational failures (device open, format, on_svc_id RPC) -> result error; precondition
// bugs (e.g. no devices) assert. The returned handle owns the instance; drop it (or call shutdown()) to stop.
[[nodiscard]] result< std::shared_ptr< home_blocks > > init_homeblocks(home_blocks_config cfg);

} // namespace homeblocks

template <>
struct std::is_error_condition_enum< homeblocks::volume_error > : std::true_type {};
