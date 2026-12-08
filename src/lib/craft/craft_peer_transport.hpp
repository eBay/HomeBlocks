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

#include <functional>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <craft/peer.hpp>
#include <craft/wire.hpp>

#include "craft_repl_dev.hpp"

namespace homeblocks {

// One RAFT group's request/reply channel between its members, carrying craft_client's peer-plane payloads.
class CraftGroupRpc {
public:
    virtual ~CraftGroupRpc() = default;
    // The group's members other than this one.
    virtual std::vector< craft::peer_id_t > others() const = 0;
    // The group's RAFT leader, nil if none is known (or it is this member). A single-member fetch asks it first: it
    // holds every non-Empty slot at or below any watermark it proposed (docs/craft/resync.md §4.2).
    virtual craft::peer_id_t leader() const { return {}; }
    // The reply's payload, or an error if `to` didn't answer or refused.
    virtual async_result< std::vector< uint8_t > > call(craft::peer_id_t to, std::string_view verb,
                                                        std::vector< uint8_t > request) = 0;
};

// The channel over HomeStore's data RPC between the members of `rd`'s group; my_id is this member.
unique< CraftGroupRpc > make_homestore_group_rpc(shared< homestore::repl_dev > rd, craft::peer_id_t my_id);

// The RAFT term a member's peer request carries (CraftReplDev::peer_request_raft_term()), asked at each request with
// whether it is a leader-only one (a poll, a quorum fetch) or not (a range fetch: catch-up).
using raft_term_fn = std::function< uint64_t(bool leader_op) >;

// The most slot data one fetch reply carries, whatever the requester asks for: a reply is one data-RPC message, which
// must stay well inside the channel's message limit.
inline constexpr uint64_t k_peer_fetch_max_bytes = 1024 * 1024;
// The most slots one fetch reply carries, below the wire's k_fetch_max_slots. The responder reads its slots one at a
// time, and each read can complete inline (the HomeStore journal reads synchronously), so a reply's slots nest on the
// serving thread's stack; this bounds that depth. The requester continues at `next`.
inline constexpr size_t k_peer_fetch_max_slots = 256;

// The peer fetcher of `partition`'s replica, over its group's `rpc`. lba_size is the volume's block size: the wire
// counts blocks where JournalSlot counts bytes. Each request carries `leader_term()` as its leader_raft_term (0
// without one).
unique< CraftPeerFetcher > make_craft_peer_fetcher(unique< CraftGroupRpc > rpc, volume_id_t partition,
                                                   uint32_t lba_size, raft_term_fn leader_term = {});

// Why `dev`, the replica of `partition` here, refuses a peer's request with context `ctx`, logged as `what`; nullopt
// if it may answer: another partition's request is invalid_argument, and one from a deposed leader STALE_TERM
// (CraftReplDev::refuse_raft_term()).
std::optional< std::error_condition > refuse_peer_request(CraftReplDev const& dev, volume_id_t const& partition,
                                                          craft::peer_ctx const& ctx, std::string_view what);

// Answers a peer's encoded GetRSCommitLSN request for `vol`'s replica here, refused as any CRAFT op is while the
// replica can't serve.
async_result< std::vector< uint8_t > > serve_peer_poll(volume_handle const& vol, std::span< uint8_t const > request);

// Answers a peer's encoded GetRSCommitLSN request from `dev`, the replica of `partition` here.
async_result< std::vector< uint8_t > > serve_get_rs_commit_lsn(CraftReplDev& dev, volume_id_t const& partition,
                                                               std::span< uint8_t const > request);

// An encoded FetchData reply. The payload is blobs(), in order; it borrows the slots' bytes, so it is valid while
// this object lives.
struct PeerFetchReply {
    craft::fetch_result result;
    craft::peer::fetch_data_rsp_encoded encoded;
    sisl::io_blob_list_t blobs() const { return encoded.blobs(); }
};

// Answers a peer's encoded FetchData request for `vol`'s replica here, refused as any CRAFT op is while the replica
// can't serve.
async_result< shared< PeerFetchReply > > serve_peer_fetch(volume_handle const& vol, std::span< uint8_t const > request);

// Answers a peer's encoded FetchData request from `dev`, the replica of `partition` here: as many of the requested
// slots as fit in one reply (k_peer_fetch_max_bytes of data, k_peer_fetch_max_slots slots), with `next` where
// the requester continues.
async_result< shared< PeerFetchReply > > serve_fetch_data(CraftReplDev& dev, volume_id_t const& partition,
                                                          std::span< uint8_t const > request);

} // namespace homeblocks
