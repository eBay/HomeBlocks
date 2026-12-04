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
#include "craft_peer_transport.hpp"

#include <optional>
#include <craft/peer.hpp>
#include <sisl/async/when_all.hpp>

namespace homeblocks {

namespace {

std::error_condition not_supported() { return std::make_error_condition(std::errc::not_supported); }

class GroupPeerFetcher final : public CraftPeerFetcher {
public:
    GroupPeerFetcher(unique< CraftGroupRpc > rpc, volume_id_t partition) :
            rpc_{std::move(rpc)}, partition_{partition} {}

    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t, bool) override {
        co_return std::unexpected(not_supported());
    }
    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >&, uint32_t) override {
        co_return std::unexpected(not_supported());
    }
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t >, uint32_t) override {
        co_return std::unexpected(not_supported());
    }
    async_result< FetchRangeResult > fetch_range(std::vector< LsnRange >, uint64_t, uint32_t) override {
        co_return std::unexpected(not_supported());
    }

    // Every poll waits for every member: each call ends at the transport's own deadline.
    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t term, bool is_login,
                                                                      uint32_t) override {
        co_return co_await poll(term, is_login);
    }
    async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns(uint64_t term, uint32_t) override {
        co_return co_await poll(term, /*is_login=*/false);
    }

private:
    async_result< std::vector< QuorumLsnResponse > > poll(uint64_t term, bool is_login) {
        // leader_raft_term stays 0: homestore::repl_dev has no term accessor, so responders don't check it.
        auto const request =
            craft::peer::encode_get_rs_commit_lsn_req(craft::peer_ctx{.partition_id = partition_, .session_term = term},
                                                      is_login);
        std::vector< sisl::async::task< std::optional< QuorumLsnResponse > > > calls;
        for (auto const& member : rpc_->others())
            calls.push_back(poll_one(member, request));
        std::vector< QuorumLsnResponse > out;
        for (auto& reply : co_await sisl::async::when_all(std::move(calls)))
            if (reply) out.push_back(std::move(*reply));
        co_return out;
    }

    sisl::async::task< std::optional< QuorumLsnResponse > > poll_one(craft::peer_id_t member,
                                                                     std::vector< uint8_t > request) {
        auto const rsp = co_await rpc_->call(member, craft::peer::k_get_rs_commit_lsn, std::move(request));
        if (!rsp) {
            LOGW("peer poll: member {} didn't answer: {}", boost::uuids::to_string(member), rsp.error().message());
            co_return std::nullopt;
        }
        auto const r = craft::peer::decode_get_rs_commit_lsn_rsp(*rsp);
        if (!r) {
            LOGW("peer poll: member {} sent an undecodable reply ({})", boost::uuids::to_string(member),
                 static_cast< int >(r.error()));
            co_return std::nullopt;
        }
        co_return QuorumLsnResponse{.member = member,
                                    .reply = {.lsns = r->lsns, .term = r->session_term, .fence_term = r->fence_term}};
    }

    unique< CraftGroupRpc > rpc_;
    volume_id_t partition_;
};

} // namespace

unique< CraftPeerFetcher > make_craft_peer_fetcher(unique< CraftGroupRpc > rpc, volume_id_t partition) {
    return std::make_unique< GroupPeerFetcher >(std::move(rpc), partition);
}

async_result< std::vector< uint8_t > > serve_get_rs_commit_lsn(CraftReplDev& dev, volume_id_t const& partition,
                                                                 std::span< uint8_t const > request) {
    auto const req = craft::peer::decode_get_rs_commit_lsn_req(request);
    if (!req) {
        LOGW("peer poll refused: undecodable request ({})", static_cast< int >(req.error()));
        co_return std::unexpected(std::make_error_condition(std::errc::bad_message));
    }
    if (req->ctx.partition_id != partition) {
        LOGW("peer poll refused: it is for partition {}, not {}", boost::uuids::to_string(req->ctx.partition_id),
             boost::uuids::to_string(partition));
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    auto const r = co_await dev.get_rs_commit_lsn(req->ctx.session_term, req->is_login);
    if (!r) co_return std::unexpected(r.error());
    co_return craft::peer::encode_get_rs_commit_lsn_rsp(craft::poll_reply{.lsns = r->lsns,
                                                                          .session_term = r->term,
                                                                          .fence_term = r->fence_term,
                                                                          .journal_floor = dev.reclaimed_upto()});
}

} // namespace homeblocks
