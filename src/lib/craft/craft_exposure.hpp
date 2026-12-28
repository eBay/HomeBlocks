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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <boost/uuid/uuid_hash.hpp>

#include "hb_internal.hpp"
#include "craft_raft_entries.hpp"

namespace homeblocks {

// The meta blk record holding a CRAFT group's exposure: this header, then the image encode_exposure_state() makes,
// image_len bytes. One per group, written as each exposure entry applies, removed with the group.
#pragma pack(push, 1)
struct craft_exposure_sb_t {
    static constexpr uint64_t k_magic = 0x53505845'54465243ull; // "CRFTEXPS" little-endian
    static constexpr uint32_t k_version = 1;

    uint64_t magic{k_magic};
    uint32_t version{k_version};
    volume_id_t group_id{};
    uint32_t image_len{0};
};
#pragma pack(pop)
inline const std::string craft_exposure_meta_name{"CraftExposure"};

// decode returns std::nullopt for anything malformed: another version, a length that disagrees with the counts, an
// unexposed state holding a client or endpoints, an exposed one without a client name, an endpoint without a host, or
// an empty member id.
std::vector< uint8_t > encode_exposure_state(exposure_state const& s);
std::optional< exposure_state > decode_exposure_state(uint8_t const* buf, size_t len);

// The meta blk record of the CRAFT groups this node left (its replica destroyed: removed by a move, or deleted):
// this header, then `count` group ids. A replica of one of them made again (a move back) is a joiner, though the
// group's CreateVolume may list this node: the replica is new and empty (Case 7, CraftReplDev::pending_joiner()). One
// record per node, rewritten as it changes.
#pragma pack(push, 1)
struct craft_left_sb_t {
    static constexpr uint64_t k_magic = 0x5446454c'54465243ull; // "CRFTLEFT" little-endian
    static constexpr uint32_t k_version = 1;

    uint64_t magic{k_magic};
    uint32_t version{k_version};
    uint32_t count{0};
};
#pragma pack(pop)
inline const std::string craft_left_meta_name{"CraftLeftGroups"};

struct RemExposureEntry {
    std::string client_name; // empty: any client
};
struct SetMemberIdsEntry {
    std::vector< std::pair< peer_id_t, std::string > > ids; // distinct members
};
// AddExposure, AddEndpoint, RemExposure, SetMemberIds.
using ExposureEntry = std::variant< exposure_client, AddEndpointEntry, RemExposureEntry, SetMemberIdsEntry >;

inline bool is_exposure_entry(std::optional< CraftEntryType > type) {
    return type == CraftEntryType::AddExposure || type == CraftEntryType::AddEndpoint ||
        type == CraftEntryType::RemExposure || type == CraftEntryType::SetMemberIds;
}

// std::nullopt if `type` isn't an exposure entry or `key` doesn't parse as one.
std::optional< ExposureEntry > parse_exposure_entry(CraftEntryType type, sisl::blob const& key);

struct ExposureApplied {
    bool changed{false};   // the state differs: persist it and tell the handler
    bool reconcile{false}; // an AddExposure for the client now exposed: this member's endpoint may be due
};

// Applies the entry at RAFT index `lsn` to `s`. A client other than the exposed one, by name or address, takes the
// partition over with no endpoints; an AddEndpoint counts only for the current exposure. The member ids outlive
// exposures. Applying the log again from
// any earlier entry ends in the same state.
ExposureApplied apply_exposure_entry(exposure_state& s, int64_t lsn, ExposureEntry const& e);

using credential_fn = std::function< std::optional< std::pair< std::string, std::string > >() >;

// The endpoint member `me` should publish for `s`, or std::nullopt if none is due: the partition isn't exposed, the
// member's replica can't serve (`local` empty), its endpoint is in `s` at that address already, or no credential can be
// made. A member already in `s` keeps its credential when its address moves.
std::optional< exposure_endpoint > endpoint_to_publish(exposure_state const& s, peer_id_t const& me,
                                                       std::optional< std::pair< std::string, uint16_t > > const& local,
                                                       credential_fn const& mint);

// Runs a partition's reconcile at most once at a time: a trigger while it runs makes it run once more after, however
// many triggers came.
class ExposureReconciler {
public:
    using run_fn = std::function< sisl::async::task< void >(volume_id_t) >;
    explicit ExposureReconciler(run_fn run) : run_{std::move(run)} {}

    // True if no run of `id` was in progress: the caller starts run_once(id).
    bool trigger(volume_id_t const& id);
    // Runs `id` once. True if a trigger came during the run: `id` stays in progress and the caller starts run_once(id)
    // again. A run resumes on whichever thread completed what it awaited, so the caller starts each run afresh.
    sisl::async::task< bool > run_once(volume_id_t id);

private:
    run_fn run_;
    std::mutex mu_;
    std::unordered_map< volume_id_t, bool > rerun_; // the runs in progress: whether a trigger came since each started
};

} // namespace homeblocks
