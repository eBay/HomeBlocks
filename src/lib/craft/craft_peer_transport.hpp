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

#include <span>
#include <string_view>
#include <vector>

#include "craft_repl_dev.hpp"

namespace homeblocks {

// One RAFT group's request/reply channel between its members, carrying craft_client's peer-plane payloads.
class CraftGroupRpc {
public:
    virtual ~CraftGroupRpc() = default;
    // The group's members other than this one.
    virtual std::vector< craft::peer_id_t > others() const = 0;
    // The reply's payload, or an error if `to` didn't answer or refused.
    virtual async_result< std::vector< uint8_t > > call(craft::peer_id_t to, std::string_view verb,
                                                        std::vector< uint8_t > request) = 0;
};

// The channel over HomeStore's data RPC between the members of `rd`'s group; my_id is this member.
unique< CraftGroupRpc > make_homestore_group_rpc(shared< homestore::repl_dev > rd, craft::peer_id_t my_id);

// The peer fetcher of `partition`'s replica, over its group's `rpc`. Only GetRSCommitLSN goes over the wire; the slot
// fetches and the single-peer poll return not_supported.
unique< CraftPeerFetcher > make_craft_peer_fetcher(unique< CraftGroupRpc > rpc, volume_id_t partition);

// Answers a peer's encoded GetRSCommitLSN request for `vol`'s replica here, refused as any CRAFT op is while the
// replica can't serve.
async_result< std::vector< uint8_t > > serve_peer_poll(volume_handle const& vol, std::span< uint8_t const > request);

// Answers a peer's encoded GetRSCommitLSN request from `dev`, the replica of `partition` here.
async_result< std::vector< uint8_t > > serve_get_rs_commit_lsn(CraftReplDev& dev, volume_id_t const& partition,
                                                               std::span< uint8_t const > request);

} // namespace homeblocks
