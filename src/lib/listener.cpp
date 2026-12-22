
/*********************************************************************************
 * Modifications Copyright 2017-2019 eBay Inc.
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
#include "listener.hpp"

#include <algorithm>
#include <cstring>
#include <optional>
#include <thread>

#include <homestore/replication_service.hpp>
#include <libnuraft/buffer.hxx>
#include <libnuraft/snapshot.hxx>
#include <nuraft_mesg/nuraft_mesg.hpp>

#include "craft/craft_raft_entries.hpp"
#include "craft/craft_repl_dev.hpp"
#include "craft/craft_snapshot.hpp"
#include "craft/craft_snapshot_reader.hpp"
#include "home_blks_config.hpp"
#include "coro_helpers.hpp"
#include <homestore/checkpoint/cp_mgr.hpp>

namespace homeblocks {

void HBListener::on_commit(int64_t lsn, sisl::blob const& header, sisl::blob const& key,
                           std::vector< homestore::multi_blk_id > const& blkids,
                           cintrusive< homestore::repl_req_ctx >& ctx) {
    // on_commit called whenever journal has flushed log entries. header contains the msg type and volume
    // id, key contains the list of checksum, list of old blkids for write case. blkid's are the new blkid's
    // where data is written.
    const MsgHeader* msg_header = reinterpret_cast< const MsgHeader* >(header.cbytes());
    switch (msg_header->msg_type) {
    case MsgType::WRITE:
        hb_->on_write(lsn, header, key, blkids, ctx);
        break;

    case MsgType::READ:
        break;
    case MsgType::UNMAP:
        break;
    }
}

bool HBListener::on_pre_commit(int64_t lsn, const sisl::blob& header, const sisl::blob& key,
                               cintrusive< homestore::repl_req_ctx >& ctx) {
    return true;
}

void HBListener::on_error(homestore::ReplServiceError error, const sisl::blob& header, const sisl::blob& key,
                          cintrusive< homestore::repl_req_ctx >& ctx) {}

homestore::result< homestore::blk_alloc_hints >
HBListener::get_blk_alloc_hints(sisl::blob const& header, uint32_t data_size,
                                cintrusive< homestore::repl_req_ctx >& hs_ctx) {
    return homestore::blk_alloc_hints();
}

void HBListener::on_destroy(const homestore::group_id_t& group_id) {}

static bool is_create_volume(sisl::blob const& header) {
    return craft_entry_type(header) == CraftEntryType::CreateVolume;
}

static bool is_delete_volume(sisl::blob const& header) {
    return craft_entry_type(header) == CraftEntryType::DeleteVolume;
}

// HomeStore calls it on every member as the entry is appended, ahead of its commit, and again for each entry its log
// replay replays: those are skipped, the volume's create having run then.
bool CraftGroupListener::on_pre_commit(int64_t lsn, sisl::blob const& msg_header, sisl::blob const& msg_key,
                                       cintrusive< homestore::repl_req_ctx >& hs_ctx) {
    auto const [header, key] = split_craft_message(msg_header, msg_key);
    if (is_create_volume(header) && !replaying_.load()) hb_->warn_if_create_wont_fit(lsn, key);
    // A RetainFrom pins its W as soon as the entry is in this member's log (resync.md 4.8), not at its commit: the
    // leader knows a member holds the pin once that member's replicated index passes the entry.
    // A device being reattached takes it as it's published.
    if (craft_entry_type(header) == CraftEntryType::RetainFrom) {
        auto const r = parse_retain_from(key);
        if (auto const vol = hb_->get_volume(group_id_); r && vol)
            (*vol)->pin_craft_retain(r->raft_idx, r->digest, r->w, lsn);
        // The leader's round waits for the sources to replicate this index, not for the entry's commit. Only an entry
        // this member proposed is its round's: one another leader proposed for the same snapshot is that leader's
        // generation of the pin, which a stale round here must not take for its own (adopt_pins()).
        bool const proposed_here = hs_ctx && hs_ctx->rkey().server_id == nuraft_mesg::to_server_id(hb_->our_uuid());
        if (r && !replaying_.load() && proposed_here) {
            std::lock_guard lk{pins_->mu};
            if (auto it = pins_->rounds.find({r->raft_idx, r->digest}); it != pins_->rounds.end())
                it->second->entry_idx.store(lsn);
        }
    }
    // A round's ReleaseRetain is in this member's log: a RetainFrom this leader proposes from now on follows it, so a
    // transfer of the same snapshot may start a round of its own. Only once every release the round proposed is in the
    // log or can't be any more (releases_in_flight): one appended after a new round's RetainFrom would drop its pin.
    if (craft_entry_type(header) == CraftEntryType::ReleaseRetain && !replaying_.load()) {
        if (auto const r = parse_release_retain(key)) {
            std::lock_guard lk{pins_->mu};
            if (auto it = pins_->rounds.find({r->raft_idx, r->digest});
                it != pins_->rounds.end() && it->second->st.load() == pin_round::state::releasing) {
                auto& n = it->second->releases_in_flight;
                if (n.load() > 0) n.fetch_sub(1);
                if (n.load() == 0) pins_->rounds.erase(it);
            }
        }
    }
    return true;
}

// A release whose proposal ended with its outcome unknown keeps its round registered (run_pin_round()): a new
// leadership ends it, its entry in this log by now if it was ever appended, so ahead of any RetainFrom this leadership
// proposes.
// Not a round whose release isn't proposed yet or is still in flight: it could append in this leadership, after a
// replacement round's RetainFrom, and drop that round's pin. Its proposal's end or its entry ends it.
void CraftGroupListener::on_become_leader(homestore::group_id_t const&) {
    {
        std::lock_guard lk{pins_->mu};
        std::erase_if(pins_->rounds, [](auto const& e) {
            return e.second->st.load() == pin_round::state::releasing && e.second->release_unknown.load();
        });
    }
    hb_->on_craft_group_leader(group_id_);
}

// Only a published device has anything to roll back or fail: committed entries are all it is ever handed.
shared< CraftReplDev > CraftGroupListener::craft_device() const {
    if (auto vol = hb_->get_volume(group_id_)) { return (*vol)->craft_dev_ref(); }
    return nullptr;
}

intrusive< homestore::repl_req_ctx >
CraftGroupListener::take_request(sisl::blob const& header, cintrusive< homestore::repl_req_ctx >& hs_ctx) const {
    if (!hs_ctx || hs_ctx->rkey().server_id != nuraft_mesg::to_server_id(hb_->our_uuid())) { return nullptr; }
    return proposal_waiters().take(group_id_, craft_request_id(header));
}

// HomeStore's ctx is never the proposer's: the entry's request id names it.
void CraftGroupListener::on_commit(int64_t lsn, sisl::blob const& msg_header, sisl::blob const& msg_key,
                                   std::vector< homestore::multi_blk_id > const& blkids,
                                   cintrusive< homestore::repl_req_ctx >& hs_ctx) {
    auto const [header, key] = split_craft_message(msg_header, msg_key);
    auto const ctx = take_request(header, hs_ctx);
    // Every committed entry raises the peer-plane fence, not only those the device applies: a successor's first
    // commits may be exposure changes, and its term must fence the deposed leader's polls and fetches from then on.
    auto const note_term = [this, t = hs_ctx ? hs_ctx->term() : uint64_t{0}] {
        if (t == 0) return;
        if (auto vol = hb_->get_volume(group_id_)) (*vol)->note_craft_raft_term(t);
    };
    note_term();
    if (is_create_volume(header)) {
        hb_->on_create_volume_commit(lsn, key, ctx, replaying_.load());
        // The replica it created (synchronously) starts at this entry's term, not at 0, which every responder accepts:
        // a leader deposed before the group commits another entry is fenced too.
        note_term();
    } else if (auto const type = craft_entry_type(header); is_exposure_entry(type)) {
        hb_->on_craft_exposure_commit(group_id_, lsn, *type, key, ctx, replaying_.load());
    } else if (is_delete_volume(header)) {
        hb_->on_delete_volume_commit(group_id_, lsn, key);
    } else if (auto vol = hb_->get_volume(group_id_);
               !vol || !(*vol)->deliver_craft_entry(lsn, hs_ctx ? hs_ctx->term() : 0, header, key, blkids, ctx)) {
        // No replica here, and none coming (its local create failed, or it is being destroyed): reported once.
        if (!entries_dropped_logged_.test_and_set()) {
            LOGW("group={} lsn={}: no CRAFT replica on this node, the group's committed entries are dropped",
                 boost::uuids::to_string(group_id_), lsn);
        }
    }
}

void CraftGroupListener::on_rollback(int64_t lsn, sisl::blob const& msg_header, sisl::blob const& msg_key,
                                     cintrusive< homestore::repl_req_ctx >& hs_ctx) {
    auto const [header, key] = split_craft_message(msg_header, msg_key);
    if (is_create_volume(header)) {
        create_volume_ctx::complete(take_request(header, hs_ctx), std::unexpected(std::errc::operation_canceled));
    } else if (is_delete_volume(header)) {
        // Nothing waits on a DeleteVolume's apply: its proposer has propose()'s answer.
    } else if (is_exposure_entry(craft_entry_type(header))) {
        complete_proposal(take_request(header, hs_ctx), std::unexpected(std::errc::operation_canceled));
    } else if (auto const dev = craft_device()) {
        dev->raft_listener().on_rollback(lsn, header, key, take_request(header, hs_ctx));
    } else if (craft_entry_type(header) == CraftEntryType::RetainFrom) {
        // Taken at pre-commit for a device not yet published: dropped before it is.
        if (auto const r = parse_retain_from(key)) {
            if (auto const vol = hb_->get_volume(group_id_)) (*vol)->unpin_craft_retain(r->raft_idx, r->digest, lsn);
        }
    }
}

void CraftGroupListener::on_destroy(homestore::group_id_t const& group_id) {
    // The group's snapshot work ends first: no callback is admitted from now on, and those running finish (each is
    // bounded: a receive waits at most for the install's drain and the device's publication). Removed after that, and
    // under the receive lock the restart's completion takes, the records can't be saved again by this group.
    life_.leave(std::chrono::seconds{10}, [&group_id](uint64_t left) {
        LOGW("group={}: teardown waits for {} snapshot callback(s) to end", boost::uuids::to_string(group_id), left);
    });
    {
        HomeBlocksImpl::craft_receive_lock const receiving{*hb_, group_id};
        hb_->remove_craft_snapshot(group_id);
        hb_->remove_craft_snapshot_receive(group_id);
    }
    // Only recorded here, because HomeStore calls this first in RaftReplDev::permanent_destroy(), before it destroys
    // the group's superblock. Removing the volume now would force a checkpoint whose flush writes that superblock while
    // it's being freed (HomeStore's cp_flush doesn't skip a group being destroyed). The removal starts once HomeStore
    // has dropped the group (HomeBlocksImpl::on_craft_group_left()). Recorded before the exposure's removal tells the
    // frontend the replica is gone, so the replica is never announced to it again.
    hb_->note_craft_group_destroyed(group_id);
    // This node is out of the group: a replica of it made here again is a joiner (Case 7, a move back).
    hb_->note_craft_group_left_here(group_id);
    hb_->remove_craft_exposure(group_id);
}

static void log_member_change(homestore::group_id_t const& group_id, char const* event, std::string const& task_id,
                              homestore::replica_member_info const& out, homestore::replica_member_info const& in) {
    LOGI("group={}: {} (task {}, out={}, in={})", boost::uuids::to_string(group_id), event, task_id,
         boost::uuids::to_string(out.id), boost::uuids::to_string(in.id));
}

// Case 7: HomeStore runs the move (HomeBlocksImpl::replace_member()). The member joining gets its replica from a
// snapshot or the log and is a joiner until it catches up (CraftReplDev::pending_joiner()); the member leaving is
// destroyed by HomeStore once the move completes.
void CraftGroupListener::on_start_replace_member(std::string const& task_id,
                                                 homestore::replica_member_info const& member_out,
                                                 homestore::replica_member_info const& member_in,
                                                 homestore::trace_id_t) {
    log_member_change(group_id_, "replace member started", task_id, member_out, member_in);
    // Nothing to note: HomeStore keeps the move's task, persisted on every member as its START commits, until the move
    // completes or is cleaned, and a pin round holds while its joiner is outside the configuration
    // (task_joiner_outside()).
}

// The member that left no longer serves the partition: its endpoint goes, so an expose answers the member that took
// its place instead (once that one publishes its own).
void CraftGroupListener::on_complete_replace_member(std::string const& task_id,
                                                    homestore::replica_member_info const& member_out,
                                                    homestore::replica_member_info const& member_in,
                                                    homestore::trace_id_t) {
    log_member_change(group_id_, "replace member completed", task_id, member_out, member_in);
    hb_->drop_craft_endpoint(group_id_, member_out.id);
    if (auto const dev = craft_device()) dev->forget_joining(member_in.id);
}

void CraftGroupListener::on_clean_replace_member_task(std::string const& task_id,
                                                      homestore::replica_member_info const& member_out,
                                                      homestore::replica_member_info const& member_in,
                                                      homestore::trace_id_t) {
    log_member_change(group_id_, "replace member task cleaned", task_id, member_out, member_in);
    // A move rolled back, or one completed and now cleaned: its joiner is in the configuration, or never will be.
    if (auto const dev = craft_device()) dev->forget_joining(member_in.id);
}

void CraftGroupListener::on_remove_member(homestore::replica_id_t const& member, homestore::trace_id_t) {
    LOGI("group={}: member {} removed", boost::uuids::to_string(group_id_), boost::uuids::to_string(member));
    hb_->drop_craft_endpoint(group_id_, member);
}

// ─── snapshots (docs/craft/resync.md 4.9) ───────────────────────────────────

namespace {
constexpr uint64_t k_mib = 1024ull * 1024ull;
constexpr homestore::csum_t k_craft_crc16_seed = 0x8005; // CraftReplDev's checksums (craft_repl_dev.cpp)

// One transfer, held in nuraft's user_ctx from its first object until free_user_snp_ctx.
struct snapshot_transfer {
    int64_t lsn;
    uint32_t digest;    // with lsn, the transfer identity its RetainFrom pin is keyed by
    shared< void > pin; // the RetainFrom round (CraftGroupListener::pin_round), shared with its thread
    unique< craft_snapshot::snapshot_source > source; // declared before the reader, which reads through it
    craft_snapshot::snapshot_reader reader;
};

// Asks HomeStore for a snapshot at the last commit, from a thread other than nuraft's commit thread: a snapshot read, a
// pin round, or a pin release. HomeStore takes it on this thread, while nuraft may commit past it, so create_snapshot()
// reads its CRAFT state only if nothing committed meanwhile, as for compact_craft_logs()' snapshot. Without that state
// its record holds none, and nuraft's first read of it asks for a newer one (read_snapshot_obj()).
void take_snapshot_off_commit(homestore::repl_dev& rd) {
    HomeBlocksImpl::manual_craft_snapshot snap;
    struct mark {
        explicit mark(HomeBlocksImpl::manual_craft_snapshot* s) { HomeBlocksImpl::t_manual_craft_snapshot = s; }
        ~mark() { HomeBlocksImpl::t_manual_craft_snapshot = nullptr; } // a throw leaves no dangling mark either
        mark(mark const&) = delete;
        mark& operator=(mark const&) = delete;
    } const marked{&snap};
    rd.trigger_snapshot_creation(rd.get_last_commit_lsn(), false /* wait_for_commit */);
}
} // namespace

int CraftGroupListener::refuse_snapshot(int64_t lsn, char const* why) {
    COUNTER_INCREMENT(hb_->metrics(), craft_snapshot_transfers_refused, 1);
    // nuraft asks again at every heartbeat: logged once.
    if (!snapshot_refusal_logged_.test_and_set()) {
        LOGE("group={}: can't serve the RAFT snapshot up to lsn {}: {}; nuraft asks again later",
             boost::uuids::to_string(group_id_), lsn, why);
    }
    return -1;
}

uint64_t snapshot_raft_term(homestore::snapshot_context& context) {
    try {
        auto const blob = context.serialize();
        auto buf = nuraft::buffer::alloc(blob.size());
        buf->put_raw(blob.cbytes(), blob.size());
        buf->pos(0);
        auto const snp = nuraft::snapshot::deserialize(*buf);
        return snp ? snp->get_last_log_term() : 0;
    } catch (std::exception const& e) {
        LOGW("the RAFT snapshot's context doesn't parse: {}", e.what());
        return 0;
    }
}

// A snapshot installed here covers entries this member never committed: their RAFT term raises the peer-plane fence as
// committing them would have, before the install completes and the replica answers peers again.
void CraftGroupListener::note_snapshot_raft_term(homestore::snapshot_context& context) {
    if (auto vol = hb_->get_volume(group_id_)) (*vol)->note_craft_raft_term(snapshot_raft_term(context));
}

std::vector< uint8_t > CraftGroupListener::capture_snapshot_meta(int64_t lsn) {
    auto const dev = craft_device();
    auto const vol = hb_->get_volume(group_id_);
    if (!dev || !vol) { return {}; } // no replica here: nothing this member could serve
    // A faulted replica rejects the entries committed since its fault: its control state isn't L's.
    if (dev->is_faulted()) {
        LOGW("group={}: snapshot at raft lsn {}: the replica is faulted, nothing captured",
             boost::uuids::to_string(group_id_), lsn);
        return {};
    }
    // Nor does a replica still installing a received snapshot (a restarted one can lead behind its barrier): its
    // control state is the pre-install one while its regions are partly replaced. The record then holds no tuple,
    // and a later snapshot, taken once the install completes, is served instead.
    if (dev->snapshot_installing()) {
        LOGW("group={}: snapshot at raft lsn {}: the replica is still installing a snapshot, nothing captured",
             boost::uuids::to_string(group_id_), lsn);
        return {};
    }
    auto const& info = *(*vol)->info();
    auto const lba_size = dev->lba_size();
    craft_snapshot::snapshot_meta meta{.raft_idx = lsn, .tuple = dev->capture_snapshot_tuple(), .lba_size = lba_size};
    meta.digest = craft_snapshot::tuple_digest(meta.tuple);
    meta.total_lbas = info.size_bytes / lba_size;
    // A region must fit in k_max_batch batches of at least one LBA... and of batch_mb at most.
    auto const batch_bytes = std::clamp< uint64_t >(uint64_t{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)} * k_mib,
                                                    lba_size, craft_snapshot::k_max_batch_bytes);
    auto region_lbas =
        std::max< uint64_t >(uint64_t{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)} * k_mib / lba_size, 1);
    region_lbas = std::min< uint64_t >(region_lbas, (batch_bytes / lba_size) * (craft_snapshot::k_max_batch - 1));
    meta.region_lbas = region_lbas;
    meta.region_count = craft_snapshot::region_count(meta.total_lbas, region_lbas);
    // The trailer's ID is region_count + 1, so that region must be encodable (decode_meta refuses the meta otherwise).
    if (meta.region_count >= craft_snapshot::k_max_region) {
        LOGE("group={}: snapshot at raft lsn {}: {} regions leave no ID for the trailer; it won't be served",
             boost::uuids::to_string(group_id_), lsn, meta.region_count);
        return {};
    }
    // The members come from the RAFT group's configuration, because a volume loaded at recovery doesn't restore them
    // (volume.cpp builds its info from the superblock): a receiver without a replica would refuse an empty list.
    volume_info def{info.id, info.size_bytes, info.page_size, info.name};
    def.repl_mode = info.repl_mode;
    if (auto const rd = device(); rd && !is_going_away(*rd)) { def.members = rd->get_replication_quorum(); }
    if (def.members.empty()) {
        LOGE("group={}: snapshot at raft lsn {}: no members known; it won't be served",
             boost::uuids::to_string(group_id_), lsn);
        return {};
    }
    meta.volume_def.resize(create_volume_key_size(def.members.size(), def.name.size()));
    serialize_create_volume(meta.volume_def.data(), def);
    LOGI("group={}: snapshot at raft lsn {}: W={} S={} term={} empties={} logins={} regions={}",
         boost::uuids::to_string(group_id_), lsn, meta.tuple.data_watermark, meta.tuple.sync_watermark,
         meta.tuple.session_term, meta.tuple.empty_lsns.size(), meta.tuple.logins.size(), meta.region_count);
    return craft_snapshot::encode(meta);
}

homestore::async_status CraftGroupListener::create_snapshot(std::shared_ptr< homestore::snapshot_context > context) {
    auto const lsn = context->get_lsn();
    auto* const manual = HomeBlocksImpl::t_manual_craft_snapshot; // read before any suspension: set on this thread
    auto const life = life_.enter();
    if (!life) co_return homestore::ok(); // the group is leaving: its record is being removed
    std::lock_guard lk{snapshot_mu_};
    if (auto const last = last_snapshot_locked(); last && lsn <= last->get_lsn()) { co_return homestore::ok(); }
    if (manual) manual->attempted = true;
    // Captured now, while the local state is L's: nuraft is still on L's commit (see capture_snapshot_tuple()).
    std::vector< uint8_t > meta;
    if (!manual) {
        meta = capture_snapshot_meta(lsn);
    } else {
        // A trigger off nuraft's commit thread: compact_craft_logs()', or take_snapshot_off_commit(). If committing
        // went on as the state was read, nothing is captured, and this snapshot isn't served. HomeStore compacts the
        // log on it all the same; the compaction is tried again later, and nuraft's first read of it asks for a newer
        // one.
        if (auto const dev = craft_device()) meta = capture_snapshot_meta_off_commit(*dev, lsn);
        if (meta.empty()) {
            LOGW("group={}: snapshot at raft lsn {}, taken off the commit thread: nothing captured (committing went on "
                 "as it was taken, or no replica state to take)",
                 boost::uuids::to_string(group_id_), lsn);
        }
    }
    // Durable before nuraft compacts the log on it.
    hb_->save_craft_snapshot(group_id_, *context, meta);
    last_snapshot_ = std::move(context);
    if (manual && !meta.empty()) manual->taken = lsn; // once its record is saved
    co_return homestore::ok();
}

std::vector< uint8_t > CraftGroupListener::capture_snapshot_meta_off_commit(CraftReplDev const& dev, int64_t lsn) {
    auto const calls = dev.commit_calls();
    if (calls.begun != calls.ended || calls.last_lsn > lsn) return {};
    auto meta = capture_snapshot_meta(lsn);
    if (dev.commit_calls() != calls) return {};
    return meta;
}

std::shared_ptr< homestore::snapshot_context > CraftGroupListener::last_snapshot() {
    std::lock_guard lk{snapshot_mu_};
    return last_snapshot_locked();
}

// After a restart, the one the group's record kept, until nuraft takes the next.
std::shared_ptr< homestore::snapshot_context > CraftGroupListener::last_snapshot_locked() {
    if (!last_snapshot_) {
        if (auto rec = hb_->craft_snapshot(group_id_)) {
            if (auto const rd = device()) { last_snapshot_ = rd->deserialize_snapshot_context(rec->ctx); }
        }
    }
    return last_snapshot_;
}

int CraftGroupListener::read_snapshot_obj(std::shared_ptr< homestore::snapshot_context > context,
                                          std::shared_ptr< homestore::snapshot_obj > snp_obj) {
    auto const lsn = context->get_lsn();
    auto const life = life_.enter();
    if (!life) return refuse_snapshot(lsn, "the group is leaving");
    auto*& slot = snp_obj->user_ctx;
    auto* t = static_cast< snapshot_transfer* >(slot);
    if (t && t->lsn != lsn) { // a new context on the same transfer slot
        delete t;
        slot = t = nullptr;
    }
    // Checked for every object, not only when a transfer starts: turned off (a rolling upgrade adding a member that
    // can't install one), a transfer running ends too, and its pin goes as its round fails.
    if (!HB_DYNAMIC_CONFIG(craft_snapshot_enabled)) {
        if (t) {
            std::static_pointer_cast< pin_round >(t->pin)->st.store(pin_round::state::failed);
            delete t;
            slot = nullptr;
        }
        return refuse_snapshot(lsn, "serving snapshots is off (craft_snapshot_enabled)");
    }
    if (!t) {
        auto const rec = hb_->craft_snapshot(group_id_);
        if (!rec || rec->lsn != lsn) { return refuse_snapshot(lsn, "no record of that snapshot here"); }
        if (rec->meta.empty()) {
            // A member that installed this snapshot didn't capture it at L (apply_snapshot()), and one without a
            // healthy replica at L couldn't. With a healthy one now, a newer snapshot is taken here.
            if (auto const dev = craft_device(); dev && !dev->is_faulted() && !dev->snapshot_installing()) {
                ask_newer_snapshot(lsn, 0);
            }
            return refuse_snapshot(lsn, "no tuple was captured for it here; a newer snapshot is asked for");
        }
        auto const dev = craft_device();
        if (!dev) { return refuse_snapshot(lsn, "no replica of the volume here"); }
        // A replica still installing a received snapshot (a restarted one can lead behind its barrier) serves none:
        // its regions are partly replaced. Asked again once the install completes.
        if (dev->snapshot_installing()) { return refuse_snapshot(lsn, "this replica is still installing a snapshot"); }
        // Nor one the RAFT log is compacted past, or a claim is compacting it past (CraftReplDev::
        // claim_log_compaction()): the receiver would install it and find no entry after it here. The compaction takes
        // a newer one, which nuraft serves next; nothing is pinned for this one.
        if (dev->log_compacted_past(lsn)) {
            return refuse_snapshot(lsn, "the RAFT log is compacted past it; the compaction takes a newer one");
        }
        auto obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
        if (!obj || !std::holds_alternative< craft_snapshot::snapshot_meta >(*obj)) {
            return refuse_snapshot(lsn, "its record doesn't decode");
        }
        auto meta = std::get< craft_snapshot::snapshot_meta >(std::move(*obj));
        // The receiver replays every slot above W from the members' journals: no object goes out before W is pinned
        // on every journal source and validated (resync.md 4.8). Until then nuraft asks again.
        if (dev->journal_reclaimed_upto() > meta.tuple.data_watermark) {
            ask_newer_snapshot(lsn, meta.digest); // this one can't be served again: one past the reclaim is
            return refuse_snapshot(lsn, "this member's journal is reclaimed past its W; a newer snapshot is coming");
        }
        // The source reads the index, which holds only what this member applied: after a restart it can be below W
        // until the entries the image held as pending apply again (their writes sit in the overlay meanwhile). Served
        // before, a region would miss writes at or below W that the receiver then certifies and never fetches. Asked
        // again until it gets there, before anything is pinned.
        if (auto const commit = dev->commit_lsn(); commit < meta.tuple.data_watermark) {
            LOGD("group={}: snapshot at raft lsn {} waits for the index to reach W={} (commit_lsn {})",
                 boost::uuids::to_string(group_id_), lsn, meta.tuple.data_watermark, commit);
            return -1;
        }
        auto const round = start_pin_round(dev, lsn, meta.digest, meta.tuple.data_watermark);
        // A pin taken over from a former leader (adopt_pins()): its sources were validated for that leader's transfer,
        // which this member never saw. Its round pins W afresh, with a RetainFrom ordered after anything a former
        // round proposed, and validates the sources again; the transfer is served once it has. Not asked for a newer
        // snapshot instead: with nothing committed past L that would release this pin (ask_newer_snapshot()), which a
        // receiver may still need, and a group whose only live follower needs this snapshot can commit nothing newer.
        if (round->adopted.load()) {
            round->revalidate.store(true);
            return refuse_snapshot(lsn,
                                   "its pin was taken over from a former leader: pinned again before it is served");
        }
        if (round->st.load() != pin_round::state::pinned) {
            if (round->st.load() == pin_round::state::failed) {
                // Asked at every refusal, not only when the round failed: then nothing may have committed past L yet,
                // and the request waits for one (ask_newer_snapshot() asks once per snapshot either way).
                ask_newer_snapshot(lsn, meta.digest);
                return refuse_snapshot(lsn, "a journal source reclaimed past its W; a newer snapshot is coming");
            }
            // A previous round still releasing whose pin is gone: a release it proposed may never append, so the round
            // may never end (releases_in_flight), and this snapshot can't be pinned again behind it. A newer one is.
            if (round->st.load() == pin_round::state::releasing && !dev->holds_retain_pin(lsn, meta.digest)) {
                ask_newer_snapshot(lsn, meta.digest);
                return refuse_snapshot(lsn, "its previous pin round is still releasing; a newer snapshot is coming");
            }
            return -1; // still pinning, or its previous round still releasing
        }
        auto source = CraftReplDev::make_snapshot_source(dev, meta.total_lbas);
        auto& src = *source;
        // At least what the snapshot's region geometry needs, so every region ends within k_max_batch - 1 batches and
        // never reaches the reader's unbounded last one: the budget may have been lowered since the capture sized the
        // regions with it.
        auto const lba = std::max< uint64_t >(meta.lba_size, 1);
        auto const needed =
            (meta.region_lbas + craft_snapshot::k_max_batch - 2) / (craft_snapshot::k_max_batch - 1) * lba;
        if (needed > craft_snapshot::k_max_batch_bytes) {
            ask_newer_snapshot(lsn, meta.digest);
            return refuse_snapshot(lsn, "its regions need batches above the object size limit; a newer one is coming");
        }
        auto const batch_bytes = std::clamp< uint64_t >(
            std::max< uint64_t >({uint64_t{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)} * k_mib, needed, lba}), lba,
            craft_snapshot::k_max_batch_bytes);
        auto const digest = meta.digest;
        meta.donor = hb_->our_uuid(); // this member serves it, whoever took it
        meta.exposure = hb_->craft_exposure_image(group_id_);
        // Its pins at or below L, which the receiver takes in place of its own (craft_snapshot::snapshot_meta::pins).
        auto& pins = meta.pins.emplace();
        for (auto const& p : dev->retain_pins())
            if (p.entry >= 0 && p.entry <= lsn)
                pins.push_back({.raft_idx = p.raft_idx, .digest = p.digest, .w = p.w, .entry = p.entry});
        t = new snapshot_transfer{
            lsn, digest, round, std::move(source),
            craft_snapshot::snapshot_reader{std::move(meta), src, batch_bytes, k_craft_crc16_seed}};
        slot = t;
        LOGI("group={}: serving the snapshot at raft lsn {}", boost::uuids::to_string(group_id_), lsn);
    }
    // Served only while its pin holds on this member: one released (a round that ended, or an adopted round's release)
    // no longer keeps the sources' tail, which the receiver needs to open its read gate. The transfer ends, and so does
    // this snapshot: a newer one is pinned and validated afresh.
    if (auto const dev = craft_device(); !dev || !dev->holds_retain_pin(lsn, t->digest)) {
        auto const round = std::static_pointer_cast< pin_round >(t->pin);
        round->st.store(pin_round::state::failed); // refused from now on, by start_pin_round(); its round ends
        auto const digest = t->digest;
        delete t;
        slot = nullptr;
        ask_newer_snapshot(lsn, digest);
        return refuse_snapshot(lsn, "its RetainFrom pin was released mid-transfer; a newer snapshot is coming");
    }
    // Nor once a claim compacts the RAFT log past it: a claim keeps the log for a snapshot pinned before it, not for
    // one pinned after it. The transfer ends and so does its round, which releases the pin; the compaction takes a
    // newer snapshot.
    if (auto const dev = craft_device(); dev && dev->log_compacted_past(lsn)) {
        std::static_pointer_cast< pin_round >(t->pin)->st.store(pin_round::state::failed);
        delete t;
        slot = nullptr;
        return refuse_snapshot(lsn, "the RAFT log is compacted past it mid-transfer; the compaction takes a newer one");
    }
    // Each object read whole inside the install barrier's admission: an install this member began since (it lost
    // leadership, and receives one) refuses it, or waits for it before replacing anything. The transfer ends then: its
    // regions so far were read from the index the install replaces. The install also records the received snapshot as
    // this member's last, so this one isn't served from here again.
    // And counted as a client op is, for the whole read: by shutdown, and on the volume, whose destroy waits for it
    // before it tears down the index and blocks the read uses, or is seen here.
    auto const off_shutdown = hb_->hold_off_shutdown();
    if (!off_shutdown) return refuse_snapshot(lsn, "shutting down");
    std::optional< vol_io_guard > vol_guard;
    if (auto const v = hb_->get_volume(group_id_)) {
        vol_guard.emplace(*v);
        if ((*v)->is_destroying()) {
            delete t;
            slot = nullptr;
            return refuse_snapshot(lsn, "the volume is being removed");
        }
    } else {
        delete t;
        slot = nullptr;
        return refuse_snapshot(lsn, "no replica of the volume here");
    }
    auto const replica = craft_device();
    auto const admitted = replica ? replica->admit_snapshot_read() : nullptr;
    if (!admitted) {
        delete t;
        slot = nullptr;
        return refuse_snapshot(lsn, "this replica began installing a snapshot mid-transfer");
    }
    auto reply = t->reader.serve(snp_obj->offset);
    using st = craft_snapshot::snapshot_reader::status;
    switch (reply.st) {
    case st::ok:
        snp_obj->blob = sisl::io_blob_safe{static_cast< uint32_t >(reply.blob.size())};
        std::memcpy(snp_obj->blob.bytes(), reply.blob.data(), reply.blob.size());
        COUNTER_INCREMENT(hb_->metrics(), craft_snapshot_objects_sent, 1);
        COUNTER_INCREMENT(hb_->metrics(), craft_snapshot_bytes_sent, reply.blob.size());
        return 0;
    case st::last: {
        snp_obj->is_last_obj = true;
        // The bound the trailer sent, not the tail now: the receiver's gate is that one.
        // Transfers of one snapshot to several receivers share its round, so the release waits for the highest bound
        // any of them was sent: a later trailer with a lower one doesn't lower it.
        auto& round_w_hi = std::static_pointer_cast< pin_round >(t->pin)->w_hi;
        auto raise = [&round_w_hi](int64_t v) {
            auto cur = round_w_hi.load();
            while (cur < v && !round_w_hi.compare_exchange_weak(cur, v)) {}
        };
        if (auto const w_hi = t->reader.trailer_w_hi()) {
            raise(*w_hi);
        } else if (auto const dev = craft_device()) {
            raise(dev->snapshot_last_append_lsn());
        }
        LOGI("group={}: snapshot at raft lsn {} sent (resends {}, checksum retries {})",
             boost::uuids::to_string(group_id_), lsn, t->reader.resends(), t->reader.checksum_retries());
        return 0;
    }
    case st::bad_cursor: // an empty object: the receiver asks for what it wants next again
        LOGW("group={}: snapshot object {:#x} out of order: reset", boost::uuids::to_string(group_id_),
             snp_obj->offset);
        return 0;
    case st::error:
        break;
    }
    COUNTER_INCREMENT(hb_->metrics(), craft_snapshot_read_errors, 1);
    return -1; // nuraft asks for the same object again
}

void CraftGroupListener::ask_newer_snapshot(int64_t lsn, uint32_t digest) {
    auto const rd_res = homestore::hs()->repl_service().get_repl_dev(group_id_);
    if (!rd_res || is_going_away(**rd_res)) return;
    auto const rd = *rd_res;
    // Once per snapshot, nuraft asks at every heartbeat; and only once something committed past it, because nuraft
    // skips a request at or below its last snapshot (create_snapshot() too).
    if (static_cast< int64_t >(rd->get_last_commit_lsn()) > lsn) {
        for (auto asked = newer_snapshot_asked_.load(); asked < lsn;) {
            if (!newer_snapshot_asked_.compare_exchange_weak(asked, lsn)) continue;
            take_snapshot_off_commit(*rd);
            return;
        }
        return;
    }
    // Nothing past it: an idle group may never commit one. This member's state is still lsn's, so the snapshot is taken
    // again here. A commit would need a vote, which a group whose only live follower is behind lsn can't give: that
    // follower appends nothing until it installs a snapshot.
    if (recapture_snapshot(lsn, digest)) return;
    // Else releasing this snapshot's pin, which it no longer needs, commits one; the snapshot is taken after it. Off
    // nuraft's thread, since the proposal waits for its commit.
    auto const releasing = newer_snapshot_releasing_;
    for (auto asked = releasing->load(); asked < lsn;) {
        if (!releasing->compare_exchange_weak(asked, lsn)) continue;
        auto const dev = craft_device();
        auto hold = hb_->hold_off_shutdown();
        if (!dev || !hold) {
            releasing->store(asked); // asked again at the next request
            return;
        }
        std::thread{[hold = std::move(hold), dev, rd, releasing, prev = asked, lsn, digest, group = group_id_] {
            if (auto r = detail::sync_get(dev->propose_release_retain(lsn, digest)); !r) {
                LOGW("group={}: releasing the pin of the snapshot at raft lsn {} failed ({}): asked again later",
                     boost::uuids::to_string(group), lsn, r.error().message());
                auto expected = lsn;
                releasing->compare_exchange_strong(expected, prev);
                return;
            }
            if (!is_going_away(*rd)) take_snapshot_off_commit(*rd);
        }}.detach();
        return;
    }
}

bool CraftGroupListener::recapture_snapshot(int64_t lsn, uint32_t digest) {
    auto const dev = craft_device();
    auto const rd_res = homestore::hs()->repl_service().get_repl_dev(group_id_);
    if (!dev || !rd_res || is_going_away(**rd_res)) return false;
    auto const rd = *rd_res;
    std::lock_guard lk{snapshot_mu_};
    auto const last = last_snapshot_locked();
    auto const rec = hb_->craft_snapshot(group_id_);
    if (!last || last->get_lsn() != lsn || !rec || rec->lsn != lsn) return false;
    uint32_t current = 0;
    if (!rec->meta.empty()) {
        auto const obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
        if (!obj || !std::holds_alternative< craft_snapshot::snapshot_meta >(*obj)) return false;
        current = std::get< craft_snapshot::snapshot_meta >(*obj).digest;
    }
    // Taken again already: its successor is served, and replaced only once it fails in turn.
    if (current != digest) return true;
    // The tuple is commit-time state: it is lsn's only while nothing past lsn committed, and no commit runs as it is
    // read (one of an entry at or below lsn included).
    if (static_cast< int64_t >(rd->get_last_commit_lsn()) != lsn) return false;
    auto meta = capture_snapshot_meta_off_commit(*dev, lsn);
    if (meta.empty() || static_cast< int64_t >(rd->get_last_commit_lsn()) != lsn) return false;
    auto const obj = craft_snapshot::decode(meta.data(), meta.size());
    if (!obj || std::get< craft_snapshot::snapshot_meta >(*obj).digest == digest) {
        return false; // the same tuple: it would fail the same way
    }
    hb_->save_craft_snapshot(group_id_, *last, meta);
    LOGI("group={}: the snapshot at raft lsn {} taken again (nothing committed past it): digest {:#x}",
         boost::uuids::to_string(group_id_), lsn, std::get< craft_snapshot::snapshot_meta >(*obj).digest);
    return true;
}

void CraftGroupListener::free_user_snp_ctx(void*& user_snp_ctx) {
    delete static_cast< snapshot_transfer* >(user_snp_ctx);
    user_snp_ctx = nullptr;
}

// ── RetainFrom (resync.md 4.8) ──

shared< CraftGroupListener::pin_round > CraftGroupListener::start_pin_round(shared< CraftReplDev > const& dev,
                                                                            int64_t lsn, uint32_t digest, int64_t w) {
    std::lock_guard lk{pins_->mu};
    // Failed rounds of older snapshots go: nuraft serves this newer one now, and a transfer still on an old one keeps
    // its round itself. Kept, each failure's newer snapshot would add one more.
    std::erase_if(pins_->rounds, [lsn](auto const& e) {
        return e.first.first < lsn && e.second->st.load() == pin_round::state::failed;
    });
    auto& slot = pins_->rounds[{lsn, digest}];
    if (slot) { // in progress, pinned, or failed (refused until nuraft serves a newer snapshot)
        ++slot->admissions;
        return slot;
    }
    slot = std::make_shared< pin_round >();
    // The thread holds off shutdown until it ends, because it uses HomeBlocks and the group's replica. It checks for
    // shutdown at every wait and ends then, so shutdown's wait for it is short.
    auto hold = hb_->hold_off_shutdown();
    if (!hold) {
        auto refused = std::exchange(slot, nullptr);
        pins_->rounds.erase({lsn, digest}); // nothing pinned
        refused->st.store(pin_round::state::failed);
        return refused;
    }
    // This snapshot's pin is in the log already (a former leader's round took it, before this member's sweep adopted
    // it): a fresh round would release it if its validation failed (fail()), stranding whoever that round served. The
    // round is adopted instead, and pins again for this transfer (revalidate), which keeps the pin if that fails.
    auto const pins_now = dev->retain_pins();
    auto const held = std::find_if(pins_now.begin(), pins_now.end(),
                                   [lsn, digest](auto const& p) { return p.raft_idx == lsn && p.digest == digest; });
    bool const adopted = held != pins_now.end();
    if (adopted) {
        slot->st.store(pin_round::state::pinned);
        slot->entry_idx.store(held->entry);
        slot->adopted.store(true);
        slot->revalidate.store(true);
        LOGI("group={}: the snapshot at raft lsn {} is pinned already (W={}): taken over, and pinned again for its "
             "transfer",
             boost::uuids::to_string(group_id_), lsn, held->w);
    }
    std::thread{[hb = hb_, hold = std::move(hold), group = group_id_, pins = pins_, round = slot, dev, lsn, digest,
                 w = adopted ? held->w : w, adopted] {
        run_pin_round(hb, group, pins, round, dev, lsn, digest, w, adopted);
    }}.detach();
    return slot;
}

// A pin is let go only by a ReleaseRetain the leader proposes: no member drops one on a timer
// (CraftReplDev::note_overdue_pins_locked()). So a pin whose round this member doesn't run, one a former leader's round
// took, or one whose release proposal failed, is taken over here: a round that holds it until no member still needs the
// slots above W, then releases it (run_pin_round(), adopted). Called by the leader's sweep, every second.
void CraftGroupListener::adopt_pins(shared< CraftReplDev > const& dev) {
    auto const rd_res = homestore::hs()->repl_service().get_repl_dev(group_id_);
    if (!rd_res || is_going_away(**rd_res) || !(*rd_res)->is_leader()) return;
    auto const pins = dev->retain_pins();
    if (pins.empty()) return;
    auto const now = std::chrono::steady_clock::now();
    for (auto const& pin : pins) {
        if (pin.raft_idx <= 0) continue; // the entry that changes nothing (propose_release_retain(0, 0)) pins nothing
        std::unique_lock lk{pins_->mu};
        auto& slot = pins_->rounds[{pin.raft_idx, pin.digest}];
        if (slot) {
            // A failed round stays registered so that its snapshot stays refused, and its release may not have reached
            // the log: proposed again, at most once a minute, until the pin is gone. So is a release whose proposal
            // ended with its outcome unknown: only a new leadership would end that round otherwise. Its round stays
            // registered meanwhile, so no newer round of the snapshot can put a RetainFrom ahead of the release.
            // Only while the pin is the round's own: one whose RetainFrom is another (a later leader pinned the same
            // snapshot again) isn't this round's to release; that round is stale, and the pin is taken over instead.
            auto const st = slot->st.load();
            bool const stuck =
                st == pin_round::state::failed || (st == pin_round::state::releasing && slot->release_unknown.load());
            bool const own = slot->entry_idx.load() == pin.entry;
            if (stuck && !own) {
                LOGI("group={}: the pin of the snapshot at raft lsn {} was taken again (RetainFrom at {}, not {}): "
                     "taken over from the stale round",
                     boost::uuids::to_string(group_id_), pin.raft_idx, pin.entry, slot->entry_idx.load());
                slot.reset(); // adopted below
            } else {
                if (!stuck || now < slot->release_retry_at) continue;
                slot->release_retry_at = now + std::chrono::seconds(60);
                // A releasing round counts the retry as a release still able to append (on_pre_commit()).
                bool const counted = st == pin_round::state::releasing;
                if (counted) slot->releases_in_flight.fetch_add(1);
                auto const round = slot;
                lk.unlock();
                detail::detach([](shared< CraftReplDev > dev, shared< pin_registry > registry,
                                  shared< pin_round > round, bool counted, int64_t lsn, uint32_t digest,
                                  std::string group) -> sisl::async::task< void > {
                    auto const r = co_await dev->propose_release_retain(lsn, digest);
                    if (!r) {
                        LOGW("group={}: releasing the pin of the snapshot at raft lsn {} failed ({}): tried again",
                             group, lsn, r.error().message());
                    }
                    if (counted && !r && r.error() != std::errc::timed_out &&
                        r.error() != std::errc::operation_canceled)
                        release_never_appended(*registry, round, lsn, digest);
                }(dev, pins_, round, counted, pin.raft_idx, pin.digest, boost::uuids::to_string(group_id_)));
                continue;
            }
        }
        auto hold = hb_->hold_off_shutdown();
        if (!hold) {
            pins_->rounds.erase({pin.raft_idx, pin.digest});
            return;
        }
        slot = std::make_shared< pin_round >();
        slot->st.store(pin_round::state::pinned); // already in every log that has its RetainFrom
        slot->entry_idx.store(pin.entry);
        slot->adopted.store(true);
        // The transfer's W_hi stays unknown: the round that served it is gone, and no member's tail bounds it (the
        // client writes to every member directly, so this one may be behind the donor). Each receiver reports itself
        // receiving until its commit passes its install's read gate, which is at least W_hi
        // (CraftReplDev::snapshot_receiving()).
        LOGI("group={}: took over the pin W={} of the snapshot at raft lsn {}: held until no member reports itself "
             "receiving",
             boost::uuids::to_string(group_id_), pin.w, pin.raft_idx);
        std::thread{[hb = hb_, hold = std::move(hold), group = group_id_, registry = pins_, round = slot, dev,
                     lsn = pin.raft_idx, digest = pin.digest, w = pin.w] {
            run_pin_round(hb, group, registry, round, dev, lsn, digest, w, true /* adopted */);
        }}.detach();
    }
}

// The joiner of a move whose START committed and that hasn't completed or been cleaned, if it is outside `members`:
// HomeStore keeps that task, persisted on every member at the START's commit, across restarts and leader changes. Its
// list names no group: a task of another partition moving a member of this one counts too, which only holds the pin
// longer. One whose `out` isn't among `members` is another partition's for certain. A list that can't be read holds
// the pin (the member itself, as a stand-in).
std::optional< homestore::replica_id_t >
CraftGroupListener::task_joiner_outside(std::vector< homestore::replica_id_t > const& members) {
    auto const tasks = homestore::hs()->repl_service().list_replace_member_tasks();
    auto const has = [&members](auto const& id) {
        return std::find(members.begin(), members.end(), id) != members.end();
    };
    if (!tasks) return members.empty() ? homestore::replica_id_t{} : members.front();
    for (auto const& t : *tasks)
        if (has(t.replica_out) && !has(t.replica_in)) return t.replica_in;
    return std::nullopt;
}

// A release a releasing round proposed that ended without its entry and never will append it: no longer counted, and
// the round ends once none is left that could (on_pre_commit() counts the appended ones).
void CraftGroupListener::release_never_appended(pin_registry& registry, shared< pin_round > const& round, int64_t lsn,
                                                uint32_t digest) {
    std::lock_guard lk{registry.mu};
    if (round->releases_in_flight.load() > 0) round->releases_in_flight.fetch_sub(1);
    if (round->releases_in_flight.load() > 0) return;
    if (auto it = registry.rounds.find({lsn, digest});
        it != registry.rounds.end() && it->second == round && round->st.load() == pin_round::state::releasing)
        registry.rounds.erase(it);
}

void CraftGroupListener::run_pin_round(HomeBlocksImpl* hb_, homestore::group_id_t group_id_,
                                       shared< pin_registry > pins, shared< pin_round > round,
                                       shared< CraftReplDev > dev, int64_t lsn, uint32_t digest, int64_t w,
                                       bool adopted) {
    auto const group = boost::uuids::to_string(group_id_);
    auto const rd_res = homestore::hs()->repl_service().get_repl_dev(group_id_);
    if (!rd_res) {
        round->st.store(pin_round::state::failed);
        return;
    }
    auto const rd = *rd_res;
    auto const forget = [&] {
        std::lock_guard lk{pins->mu};
        if (auto it = pins->rounds.find({lsn, digest}); it != pins->rounds.end() && it->second == round) {
            pins->rounds.erase(it);
        }
    };
    // Neither RetainFrom nor ReleaseRetain is waited on to commit: either may need a receiver's vote, and a receiver
    // behind L appends nothing until it installs the snapshot. With a member down, a three-member group's quorum is
    // the leader and that receiver, so waiting would hold back the very transfer the commit waits for. The pin is
    // taken as each member appends the entry, which is all the round needs; the release commits once the receivers
    // are back. A release that fails leaves the pin to the leader's sweep (adopt_pins()), which proposes it again. The
    // proposals run detached, without holding off shutdown, because one may never commit.
    auto const propose_release = [&] {
        detail::detach([](shared< CraftReplDev > dev, int64_t lsn, uint32_t digest,
                          std::string group) -> sisl::async::task< void > {
            if (auto r = co_await dev->propose_release_retain(lsn, digest); !r) {
                LOGW("group={}: releasing the pin of the snapshot at raft lsn {} failed ({}): the leader's sweep "
                     "proposes it again",
                     group, lsn, r.error().message());
            }
        }(dev, lsn, digest, group));
    };
    // The round stays registered, releasing, until its ReleaseRetain is in this member's log (on_pre_commit()) or the
    // proposal ends without it: a round started for the same snapshot before then could have its RetainFrom precede
    // the release in the log, and the release would drop the new round's pin with the old one's.
    // Proposed outside the registry's lock: the append calls on_pre_commit(), which takes it.
    auto const propose_releasing = [&] {
        round->releases_in_flight.fetch_add(1);
        detail::detach([](shared< CraftReplDev > dev, shared< pin_registry > pins, shared< pin_round > round,
                          int64_t lsn, uint32_t digest, std::string group) -> sisl::async::task< void > {
            auto const r = co_await dev->propose_release_retain(lsn, digest);
            if (!r) {
                LOGW("group={}: releasing the pin of the snapshot at raft lsn {} failed ({}): the leader's sweep "
                     "takes it over",
                     group, lsn, r.error().message());
            }
            // A proposal that timed out or was cancelled may still append its entry: the guard stays until
            // on_pre_commit() sees it, or until a new leadership of this member, which serves no snapshot before then
            // and whose log orders this one's entries before its own (CraftGroupListener::on_become_leader()).
            if (!r && (r.error() == std::errc::timed_out || r.error() == std::errc::operation_canceled)) {
                round->release_unknown.store(true);
                co_return;
            }
            // Appended (on_pre_commit() counted it), or refused before it could be: then it never will be.
            if (!r) release_never_appended(*pins, round, lsn, digest);
        }(dev, pins, round, lsn, digest, group));
    };
    // A round can outlive its group's deletion, and HomeStore's reaper tears down the RAFT server while the replica
    // may still exist: every access to it is checked first, as the proposer's are (craft_repl_dev.cpp), and the round
    // ends there. Nothing is pinned on a group that is going away.
    auto const leaving = [&] { return is_going_away(*rd); };
    auto const fail = [&](char const* why) {
        LOGW("group={}: the snapshot at raft lsn {} can't be served: {}; asking for a newer one", group, lsn, why);
        propose_release();
        round->st.store(pin_round::state::failed); // kept in the registry: this snapshot stays refused
        if (!leaving()) take_snapshot_off_commit(*rd);
    };

    // 1. Pin: every member takes it as soon as the entry is in its log (on_pre_commit(), which also records the
    // entry's index here). An adopted round's pin is in the log already (adopt_pins()): it starts at step 4.
    auto const propose_pin = [&] {
        detail::detach([](shared< CraftReplDev > dev, shared< pin_round > round, int64_t lsn, uint32_t digest,
                          int64_t w, std::string group) -> sisl::async::task< void > {
            if (auto r = co_await dev->propose_retain(lsn, digest, w); !r) {
                LOGW("group={}: proposing RetainFrom for the snapshot at raft lsn {} failed: {}", group, lsn,
                     r.error().message());
                round->propose_failed.store(true);
            }
        }(dev, round, lsn, digest, w, group));
    };
    if (!adopted) propose_pin();
    if (leaving()) return forget();
    auto const me = rd->get_leader_id();

    // 2. Wait until the entry is in this member's log, then until every journal source has it. A member behind L is a
    // snapshot recipient, not a source: it couldn't take the pin before its install, and every durable slot is on
    // another member as well.
    std::vector< homestore::replica_id_t > receivers;
    std::vector< homestore::replica_id_t > sources;
    // An adopted round doesn't know which members its transfer served, nor its W_hi: every other member counts as a
    // receiver, which must be past L and answer the poll without reporting itself receiving (past its install's read
    // gate, so past W_hi) before the release. None is a source, so every one must answer.
    if (adopted) {
        for (auto const& id : rd->get_replication_quorum())
            if (id != me) receivers.push_back(id);
    }
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (; !adopted;) {
        auto const pin_idx = round->entry_idx.load();
        if (pin_idx < 0 && round->propose_failed.load()) {
            round->st.store(pin_round::state::failed);
            return forget(); // nothing pinned: the next request tries again
        }
        receivers.clear();
        sources.clear();
        if (leaving()) return forget();
        bool all = pin_idx >= 0;
        for (auto const& p : rd->get_replication_status()) {
            if (p.id_ == me) continue;
            if (static_cast< int64_t >(p.replication_idx_) < lsn) {
                receivers.push_back(p.id_);
                continue;
            }
            sources.push_back(p.id_);
            if (static_cast< int64_t >(p.replication_idx_) < pin_idx) all = false;
        }
        if (all) break;
        if (hb_->is_shutting_down()) return forget();
        if (std::chrono::steady_clock::now() >= deadline) return fail("a journal source didn't take the pin in time");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    // 3. Validate, now that no source can reclaim past W any more: each source must show it still holds W + 1. One
    // that doesn't answer gives no evidence, and fails the round as one that reclaimed past W does.
    if (hb_->is_shutting_down()) return forget();
    if (!adopted) {
        auto const held = detail::sync_get(dev->sources_hold_above(w, sources, 5000));
        if (!held || !*held) return fail("a journal source reclaimed past W before it had the pin");
        round->st.store(pin_round::state::pinned);
        LOGI("group={}: W={} pinned on every journal source for the snapshot at raft lsn {} ({} receiver(s))", group, w,
             lsn, receivers.size());
    }

    // 4. Release once every receiver installed the snapshot, committed past its W_hi and no member reports itself
    // receiving. A move's joiner reports itself receiving until it reaches the client's swap point: the client's
    // all_committed_lsn counts only the members it writes to until then, so without the pin the other members reclaim
    // slots the joiner's catch-up hasn't fetched yet, and those come back only with a snapshot (C2). A receiver that
    // left the group needs nothing more. There is no timeout: released earlier, the pin would strand a receiver still
    // catching up, current on the RAFT log, so nuraft would send it nothing (C2 again). Past craft_retain_timeout_s the
    // round only reports it; a receiver stuck for good is moved (a partition move), and leaving the group frees it. A
    // member that stops leading leaves the round: the next leader takes the pin over (adopt_pins()).
    auto const timeout = std::chrono::seconds{HB_DYNAMIC_CONFIG(craft_retain_timeout_s)};
    auto const until = std::chrono::steady_clock::now() + timeout;
    bool held_logged = false;
    bool overdue_logged = false;
    for (;;) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        if (hb_->is_shutting_down() || leaving() || !rd->is_leader() || !hb_->get_volume(group_id_)) return forget();
        if (!overdue_logged && timeout.count() > 0 && std::chrono::steady_clock::now() >= until) {
            overdue_logged = true;
            LOGW("group={}: W={} of the snapshot at raft lsn {} held past craft_retain_timeout_s: a receiver hasn't "
                 "caught up past W_hi={} (a member stuck behind it needs a partition move)",
                 group, w, lsn, round->w_hi.load());
        }
        // An adopted round whose pin is gone (a release proposed before it was adopted reached the log) has nothing
        // to hold: it ends, and a transfer of this snapshot starts a round of its own.
        if (adopted && !dev->holds_retain_pin(lsn, digest)) return forget();
        // A transfer asked for an adopted pin's snapshot (read_snapshot_obj()): W pinned again, by a RetainFrom ordered
        // after any a former round proposed, on every journal source, then those sources validated as a fresh round's
        // are. The transfer is served from then on; the release still waits for every member, as adopted.
        if (round->adopted.load() && round->revalidate.exchange(false)) {
            auto const before = round->entry_idx.load();
            round->propose_failed.store(false);
            propose_pin();
            bool pinned = false;
            for (auto const until = std::chrono::steady_clock::now() + std::chrono::seconds(30);;) {
                if (hb_->is_shutting_down() || leaving() || !rd->is_leader()) return forget();
                auto const pin_idx = round->entry_idx.load();
                if (pin_idx <= before && round->propose_failed.load()) break;
                std::vector< homestore::replica_id_t > srcs;
                bool all = pin_idx > before;
                for (auto const& p : rd->get_replication_status()) {
                    if (p.id_ == me || static_cast< int64_t >(p.replication_idx_) < lsn) continue;
                    srcs.push_back(p.id_);
                    if (static_cast< int64_t >(p.replication_idx_) < pin_idx) all = false;
                }
                if (all) {
                    auto const held = detail::sync_get(dev->sources_hold_above(w, srcs, 5000));
                    pinned = held && *held;
                    break;
                }
                if (std::chrono::steady_clock::now() >= until) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            if (pinned) {
                round->adopted.store(false); // transfers of its snapshot are served
                LOGI("group={}: W={} pinned again on every journal source for the snapshot at raft lsn {}", group, w,
                     lsn);
            } else {
                // Still held for whoever needs it; the snapshot isn't served, and a newer one is taken once something
                // committed past L (never by releasing this pin).
                LOGW("group={}: the snapshot at raft lsn {} couldn't be pinned again: kept refused", group, lsn);
                if (static_cast< int64_t >(rd->get_last_commit_lsn()) > lsn) take_snapshot_off_commit(*rd);
            }
        }
        // Its transfer lost the pin before the end (read_snapshot_obj()): the round ends, kept in the registry, so
        // this snapshot stays refused.
        if (round->st.load() == pin_round::state::failed) {
            propose_release();
            return;
        }
        // Unknown until the transfer ends, and for an adopted round, or one whose transfer was abandoned before its
        // trailer: a receiver then shows its progress by reporting itself receiving, up to its install's read gate.
        // One still behind L hasn't installed (below), so a transfer still running holds the pin either way.
        auto const w_hi = round->w_hi.load();
        // Taken before the membership below: a transfer admitted until then serves a member of the configuration read
        // after it (nuraft sends a snapshot only to one), so its receiver is checked at this turn; one admitted since
        // stops the release (below).
        auto const admitted = [&] {
            std::lock_guard lk{pins->mu};
            return round->admissions;
        }();
        bool installed = true;
        if (leaving()) return forget();
        // Membership from the group's configuration, progress from the leader's replication status: a leadership lost
        // since the check above leaves the status incomplete, and a receiver missing from it is unconfirmed, not gone.
        // A member behind L now is a receiver too: a later transfer of this snapshot (a second move's joiner) shares
        // this round, and its receiver must hold the pin as the first does.
        auto const observed = std::chrono::steady_clock::now(); // before the read: a mark noted since outlives it
        auto const members = rd->get_replication_quorum();
        auto const status = rd->get_replication_status();
        for (auto const& p : status) {
            if (p.id_ == me || static_cast< int64_t >(p.replication_idx_) >= lsn) continue;
            if (std::find(receivers.begin(), receivers.end(), p.id_) != receivers.end()) continue;
            receivers.push_back(p.id_);
            LOGI("group={}: member {} receives the snapshot at raft lsn {} too: W={} holds for it as well", group,
                 boost::uuids::to_string(p.id_), lsn, w);
        }
        std::vector< homestore::replica_id_t > in_group;
        for (auto const& id : receivers) {
            if (std::find(members.begin(), members.end(), id) == members.end()) continue; // left: needs nothing more
            in_group.push_back(id);
            auto const it = std::find_if(status.begin(), status.end(), [&id](auto const& p) { return p.id_ == id; });
            if (it == status.end() || static_cast< int64_t >(it->replication_idx_) < lsn) installed = false;
        }
        if (!installed) continue;
        auto const polled = detail::sync_get(dev->poll_members(5000));
        // A poll that failed is no evidence either way: the pin stays.
        if (!polled) continue;
        // Without a peer plane nothing reports the receivers' progress, and no catch-up fetches from a journal either,
        // so the pin protects nothing a release could strand: held to craft_retain_timeout_s, then released. With one,
        // an empty poll is every member silent (the transport drops a member that doesn't answer): no evidence, so the
        // pin stays, unless there is no other member to hear from.
        bool const alone = std::none_of(members.begin(), members.end(), [&me](auto const& id) { return id != me; });
        if (polled->empty() && !alone) {
            if (!dev->has_peer_fetcher() && timeout.count() > 0 && std::chrono::steady_clock::now() >= until) {
                round->st.store(pin_round::state::releasing);
                propose_releasing();
                return;
            }
            continue;
        }
        // Every receiver still in the group must answer, committed past W_hi once known: the poll waits for every
        // member, but one that doesn't answer is missing from it, and gives no evidence, so the pin stays.
        auto const reply_of = [&](auto const& id) -> QuorumLsnResponse const* {
            auto const it = std::find_if(polled->begin(), polled->end(), [&](auto const& r) { return r.member == id; });
            return it == polled->end() ? nullptr : &*it;
        };
        auto const caught_up = std::all_of(in_group.begin(), in_group.end(), [&](auto const& id) {
            auto const r = reply_of(id);
            return r != nullptr && (w_hi == pin_round::k_unsent || r->reply.lsns.commit_lsn >= w_hi);
        });
        if (!caught_up) continue;
        // Nor while a move is adding a member the configuration doesn't name yet: nuraft serves a joiner its snapshot
        // before then, and it is in neither the status nor the configuration, so no check above sees it, and it isn't
        // polled. Its turn comes once it is in the configuration, receiving until its swap point. Every member notes
        // the mark from the move's START, so a leader elected mid-move holds it too.
        auto joining = dev->joining_outside(members, observed);
        if (!joining) joining = task_joiner_outside(members);
        if (joining) {
            if (!held_logged) {
                held_logged = true;
                LOGI("group={}: W={} of the snapshot at raft lsn {} held: member {} is joining, not yet in the "
                     "configuration",
                     group, w, lsn, boost::uuids::to_string(*joining));
            }
            continue;
        }
        // Any member reporting itself receiving holds it, a receiver this round didn't see among them: one whose
        // transfer of this snapshot began and ended between two of its turns. So every member that wasn't a source when
        // the round began must answer: one silent may be such a receiver. A source can't be one without leaving the
        // group and joining again, and one down would hold the pin for nothing. An adopted round has no sources.
        auto const unheard = std::find_if(members.begin(), members.end(), [&](auto const& id) {
            return id != me && std::find(sources.begin(), sources.end(), id) == sources.end() && !reply_of(id);
        });
        if (unheard != members.end()) continue;
        // Nor while this member is receiving itself: a leader elected before its own install's read gate was reached
        // is a receiver the poll doesn't cover.
        if (dev->snapshot_receiving()) continue;
        auto const receiving = std::find_if(polled->begin(), polled->end(), [&](auto const& r) {
            return r.reply.snapshot_receiving && std::find(members.begin(), members.end(), r.member) != members.end();
        });
        if (receiving != polled->end()) {
            if (!held_logged) {
                held_logged = true;
                LOGI("group={}: W={} of the snapshot at raft lsn {} held: member {} is still receiving (a joiner short "
                     "of the client's swap point), the receivers committed past W_hi={}",
                     group, w, lsn, boost::uuids::to_string(receiving->member), w_hi);
            }
            continue;
        }
        // A second transfer may have raised the round's W_hi during the poll: the replies are checked against it at
        // the next turn, not released at the bound they were polled for.
        if (round->w_hi.load() != w_hi) continue;
        // Nor while the poll ran past a membership change: a member added since (a second move's joiner) is neither
        // among the receivers checked nor among the members whose replies count, and its transfer of this snapshot
        // may have ended there without raising W_hi.
        auto sorted = [](std::vector< homestore::replica_id_t > v) {
            std::sort(v.begin(), v.end());
            return v;
        };
        if (leaving() || sorted(rd->get_replication_quorum()) != sorted(members)) continue;
        // And only if no transfer was admitted since this turn's checks began, decided under the registry's lock as the
        // round turns releasing: a transfer asking after that waits for the release to reach the log, then starts a
        // round of its own, which pins W again.
        bool const unchanged = [&] {
            std::lock_guard lk{pins->mu};
            if (round->admissions != admitted) return false;
            round->st.store(pin_round::state::releasing);
            return true;
        }();
        if (!unchanged) continue;
        propose_releasing();
        return;
    }
}

// ── the receiver ──

namespace {
// How long the install barrier waits for ops already running to finish.
constexpr std::chrono::seconds k_install_drain_timeout{30};
// How long the last object waits for a device still being recovered.
constexpr std::chrono::seconds k_publish_wait{30};

// Every id asked for is encodable: decode() refuses a batch that isn't its region's last at k_max_batch, and a meta
// whose trailer region (region_count + 1) passes k_max_region.
uint64_t id_of(uint64_t region, uint32_t batch) {
    auto const id = craft_snapshot::obj_id{.region = region, .batch = batch}.pack();
    RELEASE_ASSERT(id, "snapshot object {}|{} has no ID", region, batch);
    return *id;
}

// The object after region `r` is fully installed: the next region's first batch, or the trailer.
uint64_t after_region(uint64_t r, uint64_t regions) { return r < regions ? id_of(r + 1, 1) : id_of(regions + 1, 0); }
} // namespace

bool CraftGroupListener::load_receive_state() {
    // The restart's completion of an install received before it removes the record
    // (finish_received_snapshot_installs()).
    if (recv_ && !hb_->has_craft_snapshot_receive(group_id_)) { recv_.reset(); }
    if (recv_) { return true; }
    auto const rec = hb_->craft_snapshot_receive_record(group_id_);
    if (!rec) { return false; }
    auto obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
    if (!obj || !std::holds_alternative< craft_snapshot::snapshot_meta >(*obj)) { return false; }
    recv_ = receive_state{
        .hdr = rec->hdr, .meta = std::get< craft_snapshot::snapshot_meta >(std::move(*obj)), .pins = rec->pins};
    return true;
}

void CraftGroupListener::save_receive_state() {
    hb_->save_craft_snapshot_receive(HomeBlocksImpl::craft_snapshot_receive{
        .hdr = recv_->hdr, .meta = craft_snapshot::encode(recv_->meta), .pins = recv_->pins});
}

void CraftGroupListener::note_install_progress(CraftReplDev& dev) const {
    if (!recv_) return;
    auto const regions = recv_->hdr.control_only ? uint64_t{0} : recv_->meta.region_count;
    auto const next = recv_->hdr.next_region; // the regions before it are installed and durable
    auto const installed =
        next == craft_snapshot::snapshot_receive_sb_t::k_volume_pending ? uint64_t{0} : std::min(next - 1, regions);
    dev.note_install_progress(installed, regions);
}

void CraftGroupListener::write_snapshot_obj(std::shared_ptr< homestore::snapshot_context > context,
                                            std::shared_ptr< homestore::snapshot_obj > snp_obj) {
    // Leaving snp_obj->offset as it came asks the leader for the same object again.
    auto const lsn = context->get_lsn();
    auto const group = boost::uuids::to_string(group_id_);
    auto const life = life_.enter();
    if (!life) return; // the group is leaving: nothing is installed, and no record saved again
    // Counted by shutdown, as a client op is: this writes the replica's journal and index, and its completion lifts
    // the apply pause; a shutdown waits for it before it stops the device.
    auto const guard = hb_->hold_off_shutdown();
    if (!guard) { return; }
    // Against the restart's completion of an install received before it (finish_received_snapshot_installs()).
    HomeBlocksImpl::craft_receive_lock const receiving{*hb_, group_id_};
    load_receive_state();
    // And counted on the volume, as an op is: its destroy (a purge or a delete) waits for this before it tears down the
    // index and journal the install writes, or is seen here, and the object is asked again.
    std::optional< vol_io_guard > vol_guard;
    auto const guard_volume = [&] {
        auto const v = hb_->get_volume(group_id_);
        if (!v) return true; // none yet: created below, and guarded then
        vol_guard.emplace(*v);
        return !(*v)->is_destroying();
    };
    if (!guard_volume()) { return; }
    note_snapshot_raft_term(*context);

    if (snp_obj->is_last_obj) {
        if (!recv_ || recv_->hdr.raft_idx != lsn) {
            LOGE("group={}: snapshot at raft lsn {} ended with no install of it in progress", group, lsn);
            return;
        }
        // nuraft goes on to apply_snapshot() whatever happens here, so a device still being recovered is waited for,
        // briefly; apply_snapshot() tries the completion again.
        auto const until = std::chrono::steady_clock::now() + k_publish_wait;
        while (!craft_device() && hb_->get_volume(group_id_) && !hb_->is_shutting_down() &&
               std::chrono::steady_clock::now() < until) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        // Saved now, not in apply_snapshot(): nuraft compacts its log through L before it calls that, and a restart in
        // between must find the snapshot context. Saved even if the completion fails, once every object is durable:
        // the install then completes behind its barrier, in apply_snapshot() or, if this process stops first, at the
        // restart (HomeBlocksImpl::finish_received_snapshot_installs()), as nuraft won't send it again.
        (void)complete_receive(lsn);
        if (received_all(lsn)) { record_installed_snapshot(context); }
        return;
    }

    // An empty object is the donor's reset: it no longer knows the batch asked for (its reader started over). The
    // metadata again, whose resume handshake restarts at the first batch of the unfinished region.
    if (snp_obj->blob.size() == 0) {
        LOGI("group={}: the donor reset snapshot object {:#x}: starting from its metadata", group, snp_obj->offset);
        snp_obj->offset = id_of(0, 0);
        return;
    }
    auto const obj = craft_snapshot::decode(snp_obj->blob.cbytes(), snp_obj->blob.size());
    if (!obj) {
        LOGW("group={}: snapshot object {:#x} corrupt: asked again", group, snp_obj->offset);
        return;
    }

    if (std::holds_alternative< craft_snapshot::snapshot_meta >(*obj)) {
        auto meta = std::get< craft_snapshot::snapshot_meta >(*obj); // its donor moves to the record's header below
        // The meta is the snapshot nuraft is installing: the completion takes its L as the last applied log index, so
        // one naming another L would skip the entries between, or apply them twice.
        if (meta.raft_idx != lsn) {
            LOGE("group={}: refusing the snapshot at raft lsn {}: its meta is for raft lsn {}", group, lsn,
                 meta.raft_idx);
            return; // asked again
        }
        auto dev = craft_device();
        if (!dev && hb_->get_volume(group_id_)) {
            // The volume is here, its device not yet published (a restart still recovering it): asked again.
            return;
        }
        // The regions' geometry, checked against the volume it installs into before anything is replaced: the meta's
        // own checks only see it is consistent with itself, and a meta of zero regions for a non-empty volume would
        // replace nothing, then certify W over an index that never got the data. Parsed once: a replica created below
        // from the snapshot is created from this definition.
        auto def = parse_create_volume(sisl::blob{const_cast< uint8_t* >(meta.volume_def.data()),
                                                  static_cast< uint32_t >(meta.volume_def.size())});
        {
            auto const fits = [&meta](uint64_t size_bytes, uint64_t page_size) {
                return page_size > 0 && meta.lba_size == page_size && meta.total_lbas == size_bytes / page_size;
            };
            if (!def || !fits(def->size_bytes, def->page_size)) {
                LOGE("group={}: refusing the snapshot at raft lsn {}: {} LBAs of {} bytes don't match its volume's "
                     "definition",
                     group, lsn, meta.total_lbas, meta.lba_size);
                return; // asked again
            }
            if (def->id != group_id_) {
                LOGE("group={}: refusing the snapshot at raft lsn {}: its volume definition names group {}", group, lsn,
                     boost::uuids::to_string(def->id));
                return; // asked again
            }
            if (auto const v = hb_->get_volume(group_id_);
                v && !fits((*v)->info()->size_bytes, (*v)->info()->page_size)) {
                LOGE("group={}: refusing the snapshot at raft lsn {}: {} LBAs of {} bytes don't match the replica here",
                     group, lsn, meta.total_lbas, meta.lba_size);
                return; // asked again
            }
        }
        // The donor's exposure, checked before anything is created or replaced. A donor on an older version sends none:
        // this member then keeps its own.
        std::optional< exposure_state > exposure;
        if (!meta.exposure.empty()) {
            exposure = decode_exposure_state(meta.exposure.data(), meta.exposure.size());
            if (!exposure) {
                LOGE("group={}: refusing the snapshot at raft lsn {}: its exposure ({} bytes) doesn't decode", group,
                     lsn, meta.exposure.size());
                return; // asked again
            }
        }
        // Kept out of the receive record, as the donor is below: a resume compares the rest of the meta.
        meta.exposure = {};
        // So are the donor's pins: kept with the receive state, after the meta in the record (so a restart's completion
        // takes them too), and stamped again on every serve, a resume's included. Served again, they are the donor's
        // set then, which only lost pins whose release committed since (craft_snapshot::snapshot_meta::pins).
        auto const served_pins = std::exchange(meta.pins, std::nullopt);
        // The member serving it, as it stamped the meta. A donor on an older version stamps none: then the leader, if
        // nuraft knows it, which a member behind the log learns only from an append it accepted.
        boost::uuids::uuid donor = meta.donor;
        if (auto const rd = homestore::hs()->repl_service().get_repl_dev(group_id_); donor.is_nil() && rd) {
            donor = (*rd)->get_leader_id();
        }
        // Kept in the receive record's header (hdr.donor), not in its meta: the record stays version 1, which an
        // older version, rolled back to, still decodes. And a resume compares the rest of the meta as before.
        meta.donor = {};
        if (!dev) {
            // No replica here: a learner, or a member that lost it. The snapshot compacted the CreateVolume entry away.
            // The members are the receiving group's, not the definition's: a member that joined after the snapshot
            // was taken isn't in the definition, which validate_craft_volume() would then refuse here every time.
            if (auto const rd = device(); rd && !is_going_away(*rd)) {
                if (auto members = rd->get_replication_quorum(); !members.empty()) def->members = std::move(members);
            }
            // A member a move is adding gets the snapshot before the configuration naming it commits: nuraft commits
            // that only once this member caught up. Its group's configuration lacks it until then, so it's added here:
            // this member receives the group's snapshot, so it is joining it.
            if (std::find(def->members.begin(), def->members.end(), hb_->our_uuid()) == def->members.end()) {
                def->members.push_back(hb_->our_uuid());
            }
            // The install's intent, saved before the volume's first record: a restart that finds the volume finds this
            // too, and holds the empty replica behind the barrier before publishing it
            // (HomeBlocksImpl::hold_pending_snapshot_install()). begin_snapshot_install() below replaces it.
            craft_snapshot::snapshot_receive_sb_t intent{};
            intent.group_id = group_id_;
            intent.raft_idx = lsn;
            intent.donor = donor;
            intent.next_region = craft_snapshot::snapshot_receive_sb_t::k_volume_pending;
            recv_ = receive_state{.hdr = intent, .meta = meta, .pins = served_pins};
            save_receive_state();
            if (auto r = hb_->create_craft_volume_from_snapshot(std::move(*def)); !r) {
                LOGE("group={}: creating the volume for the snapshot failed: {}", group, r.error().message());
                return;
            }
            if (!guard_volume()) { return; }
            dev = craft_device();
            if (!dev) { return; }
            LOGI("group={}: volume created from the snapshot at raft lsn {}", group, lsn);
        }
        // Adopted now, with the replica here: the frontend hears of the replica before of its exposure. Its endpoint
        // is published once the install completes (complete_receive()).
        if (exposure) { hb_->adopt_craft_exposure(group_id_, std::move(*exposure)); }
        if (HomeBlocksImpl::snapshot_bootstrap_held_for_test()) return; // asked again
        auto const regions = meta.region_count;
        // Resume (requirement 6): the same transfer continues after the cursor. The whole object 0 | 0 must match, not
        // only {L, digest}: the cursor is a region number, and a donor with another region geometry would make it
        // skip a range never installed. And the same donor: another one's trailer doesn't bound the regions installed.
        // An intent (k_volume_pending) has installed nothing: the install begins below.
        if (recv_ && !recv_->hdr.completed && recv_->hdr.raft_idx == lsn && recv_->meta == meta &&
            recv_->hdr.next_region != craft_snapshot::snapshot_receive_sb_t::k_volume_pending &&
            recv_->hdr.donor == donor && !donor.is_nil() && dev->snapshot_installing()) {
            snp_obj->offset = recv_->hdr.control_only ? craft_snapshot::LAST_OBJ_ID
                : recv_->hdr.next_region <= regions   ? id_of(recv_->hdr.next_region, 1)
                                                      : id_of(regions + 1, 0);
            recv_->next_batch = 1;
            recv_->pins = served_pins;
            note_install_progress(*dev);
            LOGI("group={}: resuming the snapshot at raft lsn {} from region {}", group, lsn, recv_->hdr.next_region);
            return;
        }
        auto const was_installing = dev->snapshot_installing();
        // Behind a barrier, this member's commit_lsn vouches for its index only if the install the barrier is for is
        // known to be control-only: a full one may have replaced regions already. That needs its receive record, of
        // the snapshot the barrier names; with none (a restart removed one a later barrier superseded,
        // HomeBlocksImpl::finish_received_snapshot_install()), or a full one's, a replacement only completes as a full
        // install. One that would be control-only is refused, the barrier kept, until a snapshot that can replace
        // every region comes.
        bool const known_control_only =
            recv_ && !recv_->hdr.completed && recv_->hdr.control_only && recv_->hdr.raft_idx == dev->install_raft_idx();
        if (was_installing && !known_control_only && meta.tuple.data_watermark < dev->commit_lsn()) {
            LOGW("group={}: refusing the snapshot at raft lsn {}: its W={} is below commit_lsn {}, and the install "
                 "behind the barrier (the snapshot at raft lsn {}) may have replaced regions already",
                 group, lsn, meta.tuple.data_watermark, dev->commit_lsn(), dev->install_raft_idx());
            return; // asked again
        }
        auto const p = dev->begin_snapshot_install(k_install_drain_timeout, lsn);
        if (!p) { return; } // asked again
        craft_snapshot::snapshot_receive_sb_t hdr{};
        hdr.group_id = group_id_;
        hdr.raft_idx = lsn;
        hdr.donor = donor;
        // A transfer restarted on a member already behind the barrier keeps the P taken when it went up, which the
        // barrier saved.
        hdr.p = *p;
        // Never roll back data this member certified (requirement 4): below its commit_lsn, control only.
        hdr.control_only = meta.tuple.data_watermark < dev->commit_lsn() ? 1 : 0;
        recv_ = receive_state{.hdr = hdr, .meta = meta, .pins = served_pins};
        save_receive_state();
        note_install_progress(*dev);
        snp_obj->offset = hdr.control_only ? craft_snapshot::LAST_OBJ_ID : regions > 0 ? id_of(1, 1) : id_of(1, 0);
        LOGI("group={}: installing the snapshot at raft lsn {}: W={} S={} P={} {}", group, lsn,
             meta.tuple.data_watermark, meta.tuple.sync_watermark, hdr.p,
             hdr.control_only ? "control only" : "with data");
        return;
    }

    if (!recv_ || recv_->hdr.raft_idx != lsn || recv_->hdr.completed) {
        snp_obj->offset = id_of(0, 0); // no install of this snapshot in progress: start over
        return;
    }
    auto const regions = recv_->meta.region_count;

    if (std::holds_alternative< craft_snapshot::region_batch >(*obj)) {
        auto const& b = std::get< craft_snapshot::region_batch >(*obj);
        auto const restart_region = [&] {
            recv_->next_batch = 1;
            snp_obj->offset =
                recv_->hdr.next_region <= regions ? id_of(recv_->hdr.next_region, 1) : id_of(regions + 1, 0);
        };
        if (b.region != recv_->hdr.next_region) { return restart_region(); }
        if (auto const stall = HomeBlocksImpl::snapshot_receive_stall_for_test(); stall != 0 && b.region >= stall) {
            return; // asked again
        }
        // Before anything of the range is replaced: the batch must be the next one of its region, contiguous with the
        // one before it, inside the region, and the region's last exactly when it reaches the region's end. Else it
        // could replace a neighbouring region's range, skip batches never installed, or certify an unfinished region.
        auto const [region_start, region_end] =
            craft_snapshot::region_range(b.region, recv_->meta.total_lbas, recv_->meta.region_lbas);
        auto const start = recv_->next_batch == 1 ? region_start : recv_->next_start;
        if (b.region > regions || b.batch != recv_->next_batch || b.lba_size != recv_->meta.lba_size ||
            b.start != start || b.end > region_end || b.last_in_region != (b.end == region_end)) {
            LOGW("group={}: snapshot batch {}|{} [{}, {}){} isn't batch {} from {} of region [{}, {}): the region "
                 "starts over",
                 group, b.region, b.batch, b.start, b.end, b.last_in_region ? " (last)" : "", recv_->next_batch, start,
                 region_start, region_end);
            return restart_region();
        }
        auto const dev = craft_device();
        if (!dev) { return; }
        if (auto r = dev->install_snapshot_batch(b); !r) {
            LOGW("group={}: installing region {} batch {} failed: {}; asked again", group, b.region, b.batch,
                 r.error().message());
            return;
        }
        if (!b.last_in_region) {
            recv_->next_batch = b.batch + 1;
            recv_->next_start = b.end;
            snp_obj->offset = id_of(b.region, b.batch + 1);
            return;
        }
        recv_->next_batch = 1;
        // Region boundary: the new index durable first, then the blocks it replaced freed, then the cursor.
        // Through the device's trigger, which waits out HomeStore's initialization (a resumed install may get here
        // before it ends).
        if (!dev->checkpoint_for_install()) {
            LOGW("group={}: checkpoint at the end of region {} failed: the region is asked again", group, b.region);
            snp_obj->offset = id_of(b.region, 1);
            return;
        }
        dev->release_snapshot_frees();
        recv_->hdr.next_region = b.region + 1;
        save_receive_state();
        note_install_progress(*dev);
        snp_obj->offset = after_region(b.region, regions);
        return;
    }

    auto const& t = std::get< craft_snapshot::snapshot_trailer >(*obj);
    recv_->hdr.w_hi = t.w_hi;
    save_receive_state();
    snp_obj->offset = craft_snapshot::LAST_OBJ_ID;
}

void CraftGroupListener::record_installed_snapshot(std::shared_ptr< homestore::snapshot_context > const& context) {
    // The group's last snapshot now, kept in its record as create_snapshot keeps one: nuraft needs it after a restart.
    // Without its tuple: this member installed it, but didn't capture it at L, so it serves only the next one it takes.
    std::lock_guard lk{snapshot_mu_};
    if (auto const last = last_snapshot_locked(); !last || context->get_lsn() > last->get_lsn()) {
        hb_->save_craft_snapshot(group_id_, *context, {});
        last_snapshot_ = context;
    }
}

bool CraftGroupListener::received_all(int64_t lsn) const {
    if (!recv_ || recv_->hdr.raft_idx != lsn) return false;
    if (recv_->hdr.completed) return true;
    // A full install's last region and then its trailer: a region's completion alone doesn't bound what it holds.
    return recv_->hdr.next_region != craft_snapshot::snapshot_receive_sb_t::k_volume_pending &&
        (recv_->hdr.control_only ||
         (recv_->hdr.next_region > recv_->meta.region_count &&
          recv_->hdr.w_hi != craft_snapshot::snapshot_receive_sb_t::k_no_trailer));
}

bool CraftGroupListener::complete_receive(int64_t lsn) {
    if (!recv_ || recv_->hdr.raft_idx != lsn) return false;
    if (recv_->hdr.completed) return true;
    // Every object received: the trailer (a full install's W_hi) came after the last region.
    if (!received_all(lsn)) return false;
    auto const dev = craft_device();
    if (!dev) return false;
    if (auto r = dev->complete_snapshot_install(recv_->meta, recv_->hdr.w_hi, recv_->hdr.p,
                                                recv_->hdr.control_only != 0, recv_->pins);
        !r) {
        LOGE("group={}: completing the snapshot install at raft lsn {} failed: {}", boost::uuids::to_string(group_id_),
             lsn, r.error().message());
        return false;
    }
    recv_->hdr.completed = 1;
    save_receive_state();
    COUNTER_INCREMENT(hb_->metrics(), craft_snapshot_installs, 1);
    // The replica serves now: its endpoint may be due in the exposure it adopted, or kept.
    hb_->trigger_craft_reconcile(group_id_);
    return true;
}

bool CraftGroupListener::apply_snapshot(std::shared_ptr< homestore::snapshot_context > context) {
    auto const lsn = context->get_lsn();
    auto const life = life_.enter();
    if (!life) {
        // Refusing would stop this process for a group that is leaving anyway.
        LOGW("group={}: the RAFT snapshot up to lsn {}: the group is leaving, nothing installed",
             boost::uuids::to_string(group_id_), lsn);
        return true;
    }
    HomeBlocksImpl::craft_receive_lock const receiving{*hb_, group_id_};
    load_receive_state();
    note_snapshot_raft_term(*context);
    // The last object may have come while completing wasn't possible (a device still being recovered): tried again.
    // Shutting down, it can't be, and refusing stops this process; the barrier and the receive record are durable, so
    // the restart resumes the install.
    if (recv_ && recv_->hdr.raft_idx == lsn && !recv_->hdr.completed) {
        // Counted by shutdown, and on the volume as an op is (see write_snapshot_obj()). A volume being removed has
        // nothing left to install into: its group is leaving, and refusing would stop this process for it.
        auto const v = hb_->get_volume(group_id_);
        std::optional< vol_io_guard > vol_guard;
        if (v) vol_guard.emplace(*v);
        if (v && (*v)->is_destroying()) {
            LOGW("group={}: the RAFT snapshot up to lsn {}: the volume is being removed, nothing installed",
                 boost::uuids::to_string(group_id_), lsn);
            return true;
        }
        if (auto const guard = hb_->hold_off_shutdown()) { (void)complete_receive(lsn); }
    }
    if (!recv_ || recv_->hdr.raft_idx != lsn || !recv_->hdr.completed) {
        // Applying one not installed would leave this replica without the entries it covers; failing makes nuraft
        // stop this process instead.
        LOGE("group={}: the RAFT snapshot up to lsn {} isn't installed here", boost::uuids::to_string(group_id_), lsn);
        return false;
    }
    record_installed_snapshot(context);
    hb_->remove_craft_snapshot_receive(group_id_);
    recv_.reset();
    LOGI("group={}: RAFT snapshot up to lsn {} applied", boost::uuids::to_string(group_id_), lsn);
    return true;
}

// repl_dev::propose() reports its failures to its caller, never here.
void CraftGroupListener::on_error(homestore::ReplServiceError error, sisl::blob const&, sisl::blob const&,
                                  cintrusive< homestore::repl_req_ctx >&) {
    LOGW("group={}: replication error {}", boost::uuids::to_string(group_id_), enum_name(error));
}

} // namespace homeblocks
