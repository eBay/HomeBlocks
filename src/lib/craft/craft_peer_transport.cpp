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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <limits>
#include <mutex>
#include <optional>
#include <craft/peer.hpp>
#include <iomgr/iomgr.hpp>
#include <sisl/async/when_all.hpp>

namespace homeblocks {

namespace {

// Logged once per process: during a rollout every poll from an older member has no term.
std::atomic_flag unfenced_poll_warned = ATOMIC_FLAG_INIT;

// Resumes the awaiting coroutine on a worker reactor, posted only once it has suspended (the worker may resume it
// before await_suspend returns, so nothing here is touched after the post). False if no worker took it (shutdown).
struct resume_on_a_worker {
    bool await_ready() const { return iomanager.am_i_worker_reactor(); }
    bool await_suspend(std::coroutine_handle<> h) const {
        return iomanager.run_on_forget(iomgr::reactor_regex::random_worker, [h] { h.resume(); }) != 0;
    }
    bool await_resume() const { return iomanager.am_i_worker_reactor(); }
};

class HomeStoreGroupRpc final : public CraftGroupRpc {
public:
    HomeStoreGroupRpc(shared< homestore::repl_dev > rd, craft::peer_id_t my_id) : rd_{std::move(rd)}, my_id_{my_id} {}

    std::vector< craft::peer_id_t > others() const override {
        if (is_going_away(*rd_)) return {};
        auto ids = rd_->get_replication_quorum();
        std::erase(ids, my_id_);
        return ids;
    }

    craft::peer_id_t leader() const override {
        if (is_going_away(*rd_)) return {};
        auto const id = rd_->get_leader_id();
        return id == my_id_ ? craft::peer_id_t{} : id;
    }

    async_result< std::vector< uint8_t > > call(craft::peer_id_t to, std::string_view verb,
                                                std::vector< uint8_t > request) override {
        auto rsp = co_await rd_->data_request_bidirectional(
            to, std::string{verb},
            sisl::io_blob_list_t{sisl::io_blob{request.data(), static_cast< uint32_t >(request.size()), false}});
        result< std::vector< uint8_t > > out = std::unexpected(std::error_condition{});
        if (rsp) {
            auto const blob = rsp->response_blob();
            out = std::vector< uint8_t >(blob.cbytes(), blob.cbytes() + blob.size());
        } else {
            out = std::unexpected(rsp.error());
        }
        // A reply resumes on HomeStore's data-client thread, which every group's data RPCs share.
        if (!co_await resume_on_a_worker{})
            co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
        co_return out;
    }

private:
    shared< homestore::repl_dev > rd_;
    craft::peer_id_t my_id_;
};

using Clock = std::chrono::steady_clock;

// A call's deadline, timeout_ms from its start (none for 0). A call that continues over several replies stops once it
// has passed, as a transport must fail a call that misses its deadline (CraftPeerFetcher).
class Deadline {
public:
    explicit Deadline(uint32_t timeout_ms) {
        if (timeout_ms > 0) at_ = Clock::now() + std::chrono::milliseconds{timeout_ms};
    }
    bool passed() const { return at_ && Clock::now() >= *at_; }

private:
    std::optional< Clock::time_point > at_;
};

std::error_condition bad_message() { return std::make_error_condition(std::errc::bad_message); }

// The requested dLSNs as ascending, inclusive ranges. A negative dLSN is never held, so it is left out.
std::vector< craft::lsn_range > ranges_of(std::vector< int64_t > lsns) {
    std::sort(lsns.begin(), lsns.end());
    lsns.erase(std::unique(lsns.begin(), lsns.end()), lsns.end());
    std::vector< craft::lsn_range > out;
    for (auto const l : lsns) {
        if (l < 0) continue;
        if (!out.empty() && out.back().hi + 1 == l)
            out.back().hi = l;
        else
            out.push_back({l, l});
    }
    return out;
}

// A slot here, as the wire carries it: blocks instead of bytes. Nullopt if it isn't whole blocks, which no journalled
// slot can be. The slot's bytes are referenced, kept alive through owned_data (copied if the slot has no owner).
std::optional< craft::JournalSlot > to_wire(JournalSlot const& s, uint32_t lba_size) {
    if (s.lba_off_bytes % lba_size != 0 || s.len_bytes % lba_size != 0) return std::nullopt;
    craft::JournalSlot w{.lsn = s.lsn,
                         .term = s.term,
                         .is_empty = s.is_empty,
                         .all_zeros = s.all_zeros,
                         .lba = s.lba_off_bytes / lba_size,
                         .len = s.len_bytes / lba_size};
    if (s.is_empty || s.all_zeros) return w;
    w.csums.assign(s.csums.begin(), s.csums.end());
    w.owned_data = s.owned_data;
    if (!w.owned_data && s.data.size > 0) {
        w.owned_data = std::make_shared< std::vector< uint8_t > >();
        w.owned_data->reserve(s.data.size);
        for (auto const& iov : s.data.iovs) {
            auto const* p = static_cast< uint8_t const* >(iov.iov_base);
            w.owned_data->insert(w.owned_data->end(), p, p + iov.iov_len);
        }
        w.data =
            sisl::sg_list{.size = w.owned_data->size(), .iovs = {iovec{w.owned_data->data(), w.owned_data->size()}}};
    } else {
        w.data = s.data;
    }
    return w;
}

// A slot from a peer's reply, in this member's units. Its bytes stay in the reply, which owned_data keeps alive.
// Nullopt if its position or length doesn't fit in bytes here.
std::optional< JournalSlot > from_wire(craft::JournalSlot const& w, uint32_t lba_size,
                                       std::shared_ptr< std::vector< uint8_t > > const& reply) {
    if (w.lba > std::numeric_limits< lba_t >::max() / lba_size) return std::nullopt;
    if (uint64_t{w.len} * lba_size > std::numeric_limits< lba_count_t >::max()) return std::nullopt;
    JournalSlot s{.lsn = w.lsn,
                  .term = w.term,
                  .is_empty = w.is_empty,
                  .all_zeros = w.all_zeros,
                  .lba_off_bytes = w.lba * lba_size,
                  .len_bytes = static_cast< lba_count_t >(w.len * lba_size)};
    if (w.is_empty || w.all_zeros) return s;
    s.csums.assign(w.csums.begin(), w.csums.end());
    s.data = w.data;
    if (s.data.size > 0) s.owned_data = reply;
    return s;
}

class GroupPeerFetcher final : public CraftPeerFetcher {
public:
    GroupPeerFetcher(unique< CraftGroupRpc > rpc, volume_id_t partition, uint32_t lba_size, raft_term_fn leader_term) :
            rpc_{std::move(rpc)}, partition_{partition}, lba_size_{lba_size}, leader_term_{std::move(leader_term)} {}

    // The first member that answers, the leader first.
    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t term, bool is_login) override {
        auto const request = poll_request(term, is_login);
        for (auto const& member : leader_first()) {
            auto reply = co_await poll_one(member, request);
            if (reply) co_return reply->reply;
        }
        co_return std::unexpected(std::make_error_condition(std::errc::host_unreachable));
    }

    // Every requested slot one member holds, the leader asked first, then each other member until one answers in full.
    // In a fixed order: it gathers a member's whole answer, so it needs no rotation, and leaves the per-pass rotation
    // to fetch_range, whose pass a call here would otherwise move to another donor partway through.
    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >& lsns,
                                                          uint32_t timeout_ms) override {
        auto const ranges = ranges_of(lsns);
        Deadline const deadline{timeout_ms};
        std::error_condition last = std::make_error_condition(std::errc::host_unreachable);
        for (auto const& member : leader_first()) {
            auto r = co_await fetch_every(member, ranges, deadline, /*leader_op=*/false);
            if (r) co_return std::move(*r);
            last = r.error();
        }
        co_return std::unexpected(last);
    }

    // Each other member's slots, in full, from every member that answers; one that doesn't, or that reclaimed part of
    // the request, is left out.
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t > lsns,
                                                                        uint32_t timeout_ms) override {
        auto const ranges = ranges_of(std::move(lsns));
        Deadline const deadline{timeout_ms};
        std::vector< sisl::async::task< std::optional< QuorumSlotResponse > > > calls;
        for (auto const& member : rpc_->others())
            calls.push_back(fetch_member(member, ranges, deadline));
        std::vector< QuorumSlotResponse > out;
        for (auto& reply : co_await sisl::async::when_all(std::move(calls)))
            if (reply) out.push_back(std::move(*reply));
        co_return out;
    }

    // One reply, the leader asked first. The caller follows `next`, and a later pass asks again for what stays
    // missing, so a member that holds none of the request doesn't end the call: the next member is asked. Otherwise a
    // member lacking the slots, asked first on every pass, would leave them missing for good. Nor does one that
    // reclaimed them: each member reclaims on its own (the retention cap), and the caller takes a reclaimed range as
    // needing a snapshot, not a fetch, though another member may still hold it. Only if no member has any of it is the
    // first reply that names a reclaim returned, or else the first empty one. A reply with slots names no reclaim.
    async_result< FetchRangeResult > fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                 uint32_t timeout_ms) override {
        // One request carries at most k_fetch_max_ranges ranges. The rest of a longer request is the continuation:
        // a reply that covers what was sent ends at the first range not sent.
        auto const sent = std::min(ranges.size(), size_t{craft::wire::k_fetch_max_ranges});
        std::vector< craft::lsn_range > asked;
        asked.reserve(sent);
        for (size_t i = 0; i < sent; ++i)
            asked.push_back({ranges[i].first, ranges[i].second});
        int64_t const unsent = sent < ranges.size() ? ranges[sent].first : -1;
        if (asked.empty()) co_return FetchRangeResult{};
        Deadline const deadline{timeout_ms};
        std::error_condition last = std::make_error_condition(std::errc::host_unreachable);
        std::optional< FetchRangeResult > empty;
        for (auto const& member : donors(asked.front().lo)) {
            if (deadline.passed()) break;
            auto r = co_await fetch_once(member, asked, max_bytes, deadline, /*leader_op=*/false);
            if (!r) {
                last = r.error();
                continue;
            }
            if (r->next < 0) r->next = unsent;
            if (r->slots.empty()) {
                if (!empty || (empty->reclaimed_below < 0 && r->reclaimed_below >= 0)) empty = std::move(*r);
                continue;
            }
            // Slots with a reclaim below them: the slots are taken, and the reclaim isn't reported yet. The holes below
            // it read as "not held here", so a later pass asks for them alone, of every member, and learns of the
            // reclaim only if none holds them.
            r->reclaimed_below = -1;
            co_return std::move(*r);
        }
        if (empty) co_return std::move(*empty);
        if (deadline.passed()) co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
        co_return std::unexpected(last);
    }

    // Every poll waits for every member: each call ends at the transport's own deadline.
    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t term, bool is_login, uint32_t) override {
        co_return co_await poll(term, is_login);
    }

    async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns(uint64_t term, uint32_t) override {
        co_return co_await poll(term, /*is_login=*/false);
    }

    async_result< std::vector< QuorumLsnResponse > > poll_every_member_lsns_as_follower(uint64_t term,
                                                                                        uint32_t) override {
        co_return co_await poll(term, /*is_login=*/false, /*leader_op=*/false);
    }

private:
    craft::peer_ctx ctx(bool leader_op, uint64_t session_term = 0) const {
        // The RAFT term this member leads at, or led at for a leader-only request (CraftReplDev::
        // peer_request_raft_term()): a responder that has committed an entry of a later term refuses the request, as
        // its sender was deposed.
        return craft::peer_ctx{.partition_id = partition_,
                               .leader_raft_term = leader_term_ ? leader_term_(leader_op) : 0,
                               .session_term = session_term};
    }

    std::vector< uint8_t > poll_request(uint64_t term, bool is_login, bool leader_op = true) const {
        return craft::peer::encode_get_rs_commit_lsn_req(ctx(leader_op, term), is_login);
    }

    // The other members, the RAFT leader first: it holds every non-Empty slot at or below any watermark it proposed.
    std::vector< craft::peer_id_t > leader_first() const { return leader_first(rpc_->leader()).first; }
    // The same, with whether `leader` was found among them (and so put first). The leader is read once by the caller:
    // read again, an election in between would leave the old one in the rest.
    std::pair< std::vector< craft::peer_id_t >, bool > leader_first(craft::peer_id_t const& leader) const {
        auto members = rpc_->others();
        auto const it = std::find(members.begin(), members.end(), leader);
        bool const found = it != members.end();
        if (found) std::rotate(members.begin(), it, it + 1);
        return {std::move(members), found};
    }

    // The donors of a slot fetch: the RAFT leader first, then the others in an order that rotates once per pass. A
    // caller may discard what a donor sends (catch-up drops the slots a login dropped, from a donor that missed the
    // login) and ask again on a later pass; with a fixed order the same donor would answer every pass, and those slots
    // would stay missing although another donor holds them. A request starting above the previous one continues a
    // pass and keeps the order, so all of one pass's pages come from the same donors; one starting at or below it is a
    // new pass (or a retry) and moves to the next donor. Rotating per call instead could fall back into the same
    // order on every pass, its pages alternating between donors.
    std::vector< craft::peer_id_t > donors(int64_t start) {
        auto [members, led] = leader_first(rpc_->leader());
        auto const first = members.begin() + (led ? 1 : 0);
        size_t turn;
        {
            std::lock_guard lk{donors_mu_};
            if (start <= last_start_) ++rotation_;
            last_start_ = start;
            turn = rotation_;
        }
        if (auto const n = members.end() - first; n > 1)
            std::rotate(first, first + static_cast< std::ptrdiff_t >(turn % static_cast< size_t >(n)), members.end());
        return members;
    }

    async_result< std::vector< QuorumLsnResponse > > poll(uint64_t term, bool is_login, bool leader_op = true) {
        auto const request = poll_request(term, is_login, leader_op);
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
                                    .reply = {.lsns = r->lsns,
                                              .term = r->session_term,
                                              .fence_term = r->fence_term,
                                              .client_quiet_ms = r->client_quiet_ms,
                                              .snapshot_receiving = r->snapshot_receiving}};
    }

    // One FetchData round trip to `member` for `asked` (at most k_fetch_max_ranges ranges). A reply that doesn't
    // decode, breaks the continuation contract, carries a sentinel other than -1 or a retention floor above the
    // request, or holds a slot that doesn't fit here is refused whole: its omissions read as "not held", so none of it
    // can be trusted. So is one that arrives after `deadline`: the group RPC takes no timeout of its own, so a call
    // can overrun the deadline by the transport's, but its reply isn't used. `session_term`, if given, gets the CRAFT
    // session the responder answered in.
    async_result< FetchRangeResult > fetch_once(craft::peer_id_t member, std::vector< craft::lsn_range > const& asked,
                                                uint64_t max_bytes, Deadline const& deadline, bool leader_op,
                                                uint64_t* session_term = nullptr) {
        auto const who = boost::uuids::to_string(member);
        auto rsp = co_await rpc_->call(member, craft::peer::k_fetch_data,
                                       craft::peer::encode_fetch_data_req(ctx(leader_op), asked, max_bytes));
        if (!rsp) {
            LOGW("peer fetch: member {} didn't answer: {}", who, rsp.error().message());
            co_return std::unexpected(rsp.error());
        }
        if (deadline.passed()) {
            LOGW("peer fetch: member {} answered after the deadline -- not using its reply", who);
            co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
        }
        auto const reply = std::make_shared< std::vector< uint8_t > >(std::move(*rsp));
        auto const decoded = craft::peer::decode_fetch_data_rsp(
            sisl::io_blob{reply->data(), static_cast< uint32_t >(reply->size()), false});
        if (!decoded) {
            LOGW("peer fetch: member {} sent an undecodable reply ({})", who, static_cast< int >(decoded.error()));
            co_return std::unexpected(bad_message());
        }
        if (decoded->next < -1 || decoded->reclaimed_below < -1 ||
            (decoded->reclaimed_below >= 0 && decoded->reclaimed_below - 1 > asked.back().hi) ||
            !craft::peer::valid_continuation(asked, *decoded)) {
            LOGW("peer fetch: member {} sent slots outside the request or an invalid continuation (next={}, "
                 "reclaimed_below={})",
                 who, decoded->next, decoded->reclaimed_below);
            co_return std::unexpected(bad_message());
        }
        FetchRangeResult out{.slots = {}, .next = decoded->next, .reclaimed_below = decoded->reclaimed_below};
        out.slots.reserve(decoded->slots.size());
        for (auto const& w : decoded->slots) {
            auto slot = from_wire(w, lba_size_, reply);
            if (!slot) {
                LOGW("peer fetch: member {} sent lsn={} at lba={} len={} blocks, which don't fit here", who, w.lsn,
                     w.lba, w.len);
                co_return std::unexpected(bad_message());
            }
            // Bytes that don't match their checksums: refused like any reply that breaks the contract, so a range
            // fetch asks the next member rather than handing catch-up bytes it would refuse on every pass, from the
            // same donor (the leader is asked first every time).
            if (!carries_payload(*slot, lba_size_)) {
                LOGW("peer fetch: member {} sent lsn={} with bytes that don't match its checksums", who, w.lsn);
                co_return std::unexpected(bad_message());
            }
            out.slots.push_back(std::move(*slot));
        }
        if (session_term) *session_term = decoded->session_term;
        co_return out;
    }

    // Every slot `member` holds in `ranges`, following its continuations. A member that reclaimed part of the request
    // fails the call, as CraftReplDev::fetch_data() does: its omissions there aren't "not held", and a caller counting
    // members that lack a slot must not count it. So does one whose CRAFT session changes between replies, as
    // craft::peer::fetch_all() does: a login there between pages can drop slots, so the replies before it and after it
    // don't make one answer, and an omission in either isn't "not held".
    async_result< std::vector< JournalSlot > > fetch_every(craft::peer_id_t member,
                                                           std::vector< craft::lsn_range > const& ranges,
                                                           Deadline const& deadline, bool leader_op) {
        std::vector< JournalSlot > out;
        size_t next_range = 0;
        std::vector< craft::lsn_range > batch;
        std::optional< uint64_t > session;
        while (true) {
            if (batch.empty()) {
                if (next_range == ranges.size()) break;
                auto const end = std::min(ranges.size(), next_range + size_t{craft::wire::k_fetch_max_ranges});
                batch.assign(ranges.begin() + static_cast< std::ptrdiff_t >(next_range),
                             ranges.begin() + static_cast< std::ptrdiff_t >(end));
                next_range = end;
            }
            if (deadline.passed()) co_return std::unexpected(std::make_error_condition(std::errc::timed_out));
            uint64_t term = 0;
            auto r = co_await fetch_once(member, batch, 0, deadline, leader_op, &term);
            if (!r) co_return std::unexpected(r.error());
            if (session && *session != term) {
                LOGW("peer fetch: member {} moved from session {} to {} between replies -- not counting its reply",
                     boost::uuids::to_string(member), *session, term);
                co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
            }
            session = term;
            if (r->reclaimed_below >= 0) {
                LOGW("peer fetch: member {} reclaimed below {} -- not counting its reply",
                     boost::uuids::to_string(member), r->reclaimed_below);
                co_return std::unexpected(std::make_error_condition(std::errc::result_out_of_range));
            }
            for (auto& slot : r->slots)
                out.push_back(std::move(slot));
            batch = r->next < 0 ? std::vector< craft::lsn_range >{} : craft::peer::ranges_from(batch, r->next);
        }
        co_return out;
    }

    sisl::async::task< std::optional< QuorumSlotResponse > >
    fetch_member(craft::peer_id_t member, std::vector< craft::lsn_range > ranges, Deadline deadline) {
        auto r = co_await fetch_every(member, ranges, deadline, /*leader_op=*/true);
        if (!r) co_return std::nullopt;
        co_return QuorumSlotResponse{.member = member, .slots = std::move(*r)};
    }

    unique< CraftGroupRpc > rpc_;
    volume_id_t partition_;
    uint32_t lba_size_;
    raft_term_fn leader_term_;
    std::mutex donors_mu_;
    int64_t last_start_{std::numeric_limits< int64_t >::min()}; // the previous fetch's first dLSN
    size_t rotation_{0};
};

} // namespace

unique< CraftGroupRpc > make_homestore_group_rpc(shared< homestore::repl_dev > rd, craft::peer_id_t my_id) {
    return std::make_unique< HomeStoreGroupRpc >(std::move(rd), my_id);
}

unique< CraftPeerFetcher > make_craft_peer_fetcher(unique< CraftGroupRpc > rpc, volume_id_t partition,
                                                   uint32_t lba_size, raft_term_fn leader_term) {
    return std::make_unique< GroupPeerFetcher >(std::move(rpc), partition, lba_size, std::move(leader_term));
}

std::optional< std::error_condition > refuse_peer_request(CraftReplDev const& dev, volume_id_t const& partition,
                                                          craft::peer_ctx const& ctx, std::string_view what) {
    if (ctx.partition_id != partition) {
        LOGW("{} refused: it is for partition {}, not {}", what, boost::uuids::to_string(ctx.partition_id),
             boost::uuids::to_string(partition));
        return std::make_error_condition(std::errc::invalid_argument);
    }
    return dev.refuse_raft_term(ctx.leader_raft_term);
}

async_result< std::vector< uint8_t > > serve_get_rs_commit_lsn(CraftReplDev& dev, volume_id_t const& partition,
                                                               std::span< uint8_t const > request) {
    auto const req = craft::peer::decode_get_rs_commit_lsn_req(request);
    if (!req) {
        LOGW("peer poll refused: undecodable request ({})", static_cast< int >(req.error()));
        co_return std::unexpected(std::make_error_condition(std::errc::bad_message));
    }
    if (auto const refused = refuse_peer_request(dev, partition, req->ctx, "peer poll"))
        co_return std::unexpected(*refused);
    // Only a leader polls, so a poll without a RAFT term is from a member that predates the fence (or a leader not yet
    // ready for traffic). Answered during the rollout, as before the fence; once every member sends one, it can be
    // refused.
    if (req->ctx.leader_raft_term == 0 && !unfenced_poll_warned.test_and_set())
        LOGW("peer poll without a RAFT term answered unfenced (a member from before the fence, or a leader not ready)");
    auto const r = co_await dev.get_rs_commit_lsn(req->ctx.session_term, req->is_login, req->ctx.leader_raft_term);
    if (!r) co_return std::unexpected(r.error());
    co_return craft::peer::encode_get_rs_commit_lsn_rsp(craft::poll_reply{.lsns = r->lsns,
                                                                          .session_term = r->term,
                                                                          .fence_term = r->fence_term,
                                                                          .journal_floor = dev.reclaimed_upto(),
                                                                          .snapshot_receiving = r->snapshot_receiving,
                                                                          .client_quiet_ms = r->client_quiet_ms});
}

async_result< shared< PeerFetchReply > > serve_fetch_data(CraftReplDev& dev, volume_id_t const& partition,
                                                          std::span< uint8_t const > request) {
    auto const req = craft::peer::decode_fetch_data_req(request);
    if (!req) {
        LOGW("peer fetch refused: undecodable request ({})", static_cast< int >(req.error()));
        co_return std::unexpected(std::make_error_condition(std::errc::bad_message));
    }
    if (auto const refused = refuse_peer_request(dev, partition, req->ctx, "peer fetch"))
        co_return std::unexpected(*refused);
    std::vector< LsnRange > ranges;
    ranges.reserve(req->ranges.size());
    for (auto const& r : req->ranges)
        ranges.emplace_back(r.lo, r.hi);
    uint64_t const max_bytes =
        req->max_bytes == 0 ? k_peer_fetch_max_bytes : std::min(req->max_bytes, k_peer_fetch_max_bytes);
    // The scan reads its slots one at a time, so a login committing partway through could drop slots after some were
    // read: the reply would mix two sessions under one term. Its session is read before the scan and checked after;
    // a reply that spans a change is refused, and the requester asks again. It is the committed session, not the
    // applied one: a login truncates the tail at its commit, before term() moves at its apply.
    auto const session = dev.committed_term();
    auto r = co_await dev.fetch_range(std::move(ranges), max_bytes, k_peer_fetch_max_slots);
    if (!r) co_return std::unexpected(r.error());
    if (auto const now = dev.committed_term(); now != session) {
        LOGW("peer fetch refused: the session moved from {} to {} during the scan", session, now);
        co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
    }
    // And the RAFT-term fence: an entry of a later term committed during the scan (a Sync, a RetainFrom: the session
    // stays) deposed the requester, whose evidence mustn't count.
    if (auto const refused = dev.refuse_raft_term(req->ctx.leader_raft_term)) co_return std::unexpected(*refused);

    auto reply = std::make_shared< PeerFetchReply >();
    reply->result.next = r->next;
    reply->result.reclaimed_below = r->reclaimed_below;
    reply->result.session_term = session;
    reply->result.slots.reserve(r->slots.size());
    for (auto const& s : r->slots) {
        // A data slot is served only with its bytes. One without them is a slot whose blocks may belong to another
        // slot by now (CraftReplDev::payload_servable_locked(): journalled before its blocks were held, or no longer
        // servable during its read): the reply ends before it, and the requester continues there. Omitting it instead
        // would read as "not held here", which a leader may count toward an Empty verdict.
        if (!s.is_empty && !s.all_zeros && s.data.size != s.len_bytes) {
            if (reply->result.slots.empty()) {
                LOGD("peer fetch: lsn={} has no payload to serve -- refusing the request", s.lsn);
                co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
            }
            reply->result.next = s.lsn;
            break;
        }
        auto w = to_wire(s, dev.lba_size());
        if (!w) {
            LOGE("peer fetch: lsn={} at {} bytes, {} long, isn't whole blocks of {} -- refusing the request", s.lsn,
                 s.lba_off_bytes, s.len_bytes, dev.lba_size());
            co_return std::unexpected(make_error_condition(volume_error::INTERNAL_ERROR));
        }
        reply->result.slots.push_back(std::move(*w));
    }
    reply->encoded = craft::peer::encode_fetch_data_rsp(reply->result);
    co_return reply;
}

} // namespace homeblocks
