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
#include <optional>
#include <string>
#include <variant>
#include <vector>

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
// members out of order.
std::vector< uint8_t > encode_exposure_state(exposure_state const& s);
std::optional< exposure_state > decode_exposure_state(uint8_t const* buf, size_t len);

struct RemExposureEntry {
    std::string client_name; // empty: any client
};
// AddExposure, AddEndpoint, RemExposure.
using ExposureEntry = std::variant< exposure_client, AddEndpointEntry, RemExposureEntry >;

inline bool is_exposure_entry(std::optional< CraftEntryType > type) {
    return type == CraftEntryType::AddExposure || type == CraftEntryType::AddEndpoint ||
        type == CraftEntryType::RemExposure;
}

// std::nullopt if `type` isn't an exposure entry or `key` doesn't parse as one.
std::optional< ExposureEntry > parse_exposure_entry(CraftEntryType type, sisl::blob const& key);

struct ExposureApplied {
    bool changed{false};   // the state differs: persist it and tell the handler
    bool reconcile{false}; // an AddExposure for the client now exposed: this member's endpoint may be due
};

// Applies the entry at RAFT index `lsn` to `s`. A client other than the exposed one, by name or address, takes the
// partition over with no endpoints; an AddEndpoint counts only for the current exposure. Applying the log again from any
// earlier entry ends in the same state.
ExposureApplied apply_exposure_entry(exposure_state& s, int64_t lsn, ExposureEntry const& e);

} // namespace homeblocks
