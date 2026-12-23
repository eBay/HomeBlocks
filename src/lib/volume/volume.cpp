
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
#include "volume.hpp"
#include "lib/homeblks_impl.hpp"
#include "coro_helpers.hpp"
#include "home_blks_config.hpp"
#include "craft/craft_peer_transport.hpp"
#include <craft/peer.hpp>
#include <homestore/logstore/log_store.hpp>
#include <homestore/logstore_service.hpp>
#include <homestore/replication_service.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <iomgr/io_environment.hpp>
#include <sisl/grpc/generic_service.hpp>
#include <thread>

namespace homeblocks {

// The CRAFT journal is write-through, like every CRAFT journal test: flushed inline on append, the timer as backstop.
static constexpr auto craft_journal_flush_mode = static_cast< homestore::flush_mode_t >(
    static_cast< uint32_t >(homestore::flush_mode_t::TIMER) | static_cast< uint32_t >(homestore::flush_mode_t::INLINE));

uint64_t volume::get_index_size() { return index_size_for(vol_info_->size_bytes, vol_info_->page_size); }

uint64_t volume::index_size_for(uint64_t size_bytes, uint32_t page_size) {
    // Get approximate index size based on volume size. additional space for interior nodes.
    const int32_t index_kv_size = 32;
    return (size_bytes / page_size) * index_kv_size * 3;
}

// this API will be called by volume manager after volume sb is recovered and volume is created;
shared< VolumeIndexTable > volume::init_index_table(bool is_recovery, shared< VolumeIndexTable > tbl) {
    if (!is_recovery) {
        index_cfg_t cfg(homestore::hs()->index_service().node_size());
        cfg.m_leaf_node_type = btree_leaf_node_type;
        cfg.m_int_node_type = btree_int_node_type;

        // create index table;
        auto uuid = boost::uuids::random_generator()();

        // user_sb_size is not currently enabled in homestore;
        // parent uuid is used during recovery in homeblks layer;
        auto index_size = get_index_size();
        LOGI("Creating index table for volume: {}, index_uuid: {}, parent_uuid: {} index_size: {}", vol_info_->name,
             boost::uuids::to_string(uuid), boost::uuids::to_string(id()), index_size);
        uint32_t pdev_id;
        auto chunk_ids = index_chunk_selector_->allocate_init_chunks(vol_info_->ordinal, index_size, pdev_id,
                                                                     false /* lazy alloc */);
        if (chunk_ids.empty()) {
            LOGE("Couldnt find chunks for index creation for volume: {}", vol_info_->name);
            return nullptr;
        }

        LOGI("index table is going to be created with {} chunks on pdev id {}", chunk_ids.size(), pdev_id);
        indx_tbl_ = std::make_shared< VolumeIndexTable >(uuid, id() /* parent uuid */, 0 /* user_sb_size */, cfg,
                                                         ordinal(), chunk_ids, pdev_id, index_size);
    } else {
        indx_tbl_ = tbl;
    }

    homestore::hs()->index_service().add_index_table(indx_tbl_->index_table());
    return indx_table();
}

volume::volume(sisl::byte_view const& buf, void* cookie, shared< VolumeChunkSelector > vol_chunk_sel,
               shared< VolumeChunkSelector > index_chunk_sel) :
        sb_{VOL_META_NAME}, volume_chunk_selector_{vol_chunk_sel}, index_chunk_selector_{index_chunk_sel} {
    sb_.load(buf, static_cast< homestore::meta_blk* >(cookie));
    // Older layouts are not supported (the chunk list moved with every added field): fail loudly, never misparse. Not
    // fault containment either: a volume left unloaded would lose its journal, which HomeStore purges as unopened, and
    // its chunks, which startup resets as unowned.
    RELEASE_ASSERT(sb_->magic == VOL_SB_MAGIC && sb_->version == VOL_SB_VER,
                   "unsupported volume superblock, magic: {:#x} version: {:#x}", sb_->magic, sb_->version);
    // generate volume info from sb;
    vol_info_ = std::make_shared< volume_info >(sb_->id, sb_->size, sb_->page_size, sb_->name, sb_->ordinal);
    vol_info_->repl_mode = sb_->repl_mode;
    metrics_ = std::make_unique< VolumeMetrics >(vol_info_->name);
    if (is_craft()) { craft_metrics_ = std::make_unique< CraftVolumeMetrics >(vol_info_->name); }
    m_state_ = sb_->state;
    LOGI("volume superblock loaded from disk, vol_info : {}", vol_info_->to_string());
}

bool volume::init(bool is_recovery) {
    if (!is_recovery) {
        // first time creation of the volume, let's write the superblock;

        // Allocate initial set of chunks for the volume with thin provisioning.
        shared< HomeBlocksImpl > hb = HomeBlocksImpl::instance();
        uint32_t pdev_id;
        auto chunk_ids = volume_chunk_selector_->allocate_init_chunks(vol_info_->ordinal, vol_info_->size_bytes,
                                                                      pdev_id, hb->dynamic_chunk_allocation());
        if (chunk_ids.empty()) {
            LOGE("Failed to allocate chunks for volume: {}, uuid: {}", vol_info_->name,
                 boost::uuids::to_string(vol_info_->id));
            return false;
        }

        // 0. create the superblock and store chunk id's
        sb_.create(sizeof(vol_sb_t) + (chunk_ids.size() * sizeof(homestore::chunk_num_t)));
        sb_->init(vol_info_->page_size, vol_info_->size_bytes, vol_info_->id, vol_info_->name, vol_info_->ordinal,
                  pdev_id, chunk_ids);

        // 1. create solo repl dev for volume;
        // members left empty on purpose for solo repl dev
        LOGI("Creating solo repl dev for volume: {}, uuid: {}", vol_info_->name, boost::uuids::to_string(id()));
        // create_repl_dev now returns a coroutine (async_result); drive it synchronously here (init is a
        // synchronous control-plane call) and inspect the unified result<T>.
        auto ret = detail::sync_get(homestore::hs()->repl_service().create_repl_dev(id(), {} /*members*/));
        if (!ret.has_value()) {
            LOGE("Failed to create solo repl dev for volume: {}, uuid: {}, error: {}", vol_info_->name,
                 boost::uuids::to_string(vol_info_->id), ret.error());

            return false;
        }
        rd_ = ret.value();

        // 2. create the index table;
        if (!init_index_table(false /*is_recovery*/)) {
            LOGE("Failed to create index for volume: {}", vol_info_->name);
            return false;
        }

        // 3. mark state as online;
        state_change(volume_state::ONLINE);

        LOGI("Created volume: {} uuid: {} ordinal: {} size: {} pdev: {} num_chunks: {}", vol_info_->name,
             boost::uuids::to_string(vol_info_->id), vol_info_->ordinal, vol_info_->size_bytes, pdev_id,
             chunk_ids.size());
    } else {
        // recovery path
        LOGI("Getting repl dev for volume: {}, uuid: {}", vol_info_->name, boost::uuids::to_string(id()));
        auto ret = homestore::hs()->repl_service().get_repl_dev(id());

        if (!ret.has_value()) {
            LOGI("volume in destroying state? Failed to get repl dev for volume name: {}, uuid: {}, error: {}",
                 vol_info_->name, boost::uuids::to_string(vol_info_->id), ret.error());
            rd_ = nullptr;
            // DEBUG_ASSERT(false, "Failed to get repl dev for volume");
            // return false;
        } else {
            rd_ = ret.value();
        }

        // Get the chunk id's from metablk and pass to chunk selector for recovery.
        std::vector< chunk_num_t > chunk_ids(sb_->get_chunk_ids(), sb_->get_chunk_ids() + sb_->num_chunks);
        // Chunks it fails to claim stay in the free pool, where startup resets them as unowned: never continue
        bool success =
            volume_chunk_selector_->recover_chunks(vol_info_->ordinal, sb_->pdev_id, vol_info_->size_bytes, chunk_ids);
        RELEASE_ASSERT(success, "Failed to recover chunks for volume name: {}, uuid: {} ordinal: {}", vol_info_->name,
                       boost::uuids::to_string(vol_info_->id), vol_info_->ordinal);

        LOGI("Recovered volume: {} uuid: {} ordinal: {} size: {} pdev: {} num_chunks: {}", vol_info_->name,
             boost::uuids::to_string(vol_info_->id), vol_info_->ordinal, vol_info_->size_bytes, sb_->pdev_id,
             chunk_ids.size());
        // index table will be recovered via in subsequent callback with init_index_table API;
    }

    // set the in memory state from superblock;
    m_state_ = sb_->state;
    return true;
}

bool volume::init_craft(bool dynamic_chunk_alloc, VolIdxTablePtr orphan_idx, peer_id_t const& my_id,
                        std::function< void(CraftReplDev&) > const& before_serving, bool joiner) {
#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("craft_create_volume_init_error")) {
        LOGI("vol={}: flip craft_create_volume_init_error set, local create fails", id_str());
        return false;
    }
#endif
    // A table left by an earlier create of this volume was sized for that create's volume: a larger one outgrows it.
    if (orphan_idx) {
        if (auto const held = orphan_idx->index_table()->mutable_super_blk()->max_size_bytes; held < get_index_size()) {
            LOGE("vol={}: its leftover index table holds {} bytes, a volume of {} bytes needs {}: not taken over",
                 id_str(), held, vol_info_->size_bytes, get_index_size());
            return false;
        }
    }
    auto rd = homestore::hs()->repl_service().get_repl_dev(id());
    if (!rd) {
        LOGE("No RAFT group for CRAFT volume: {}, uuid: {}, error: {}", vol_info_->name, id_str(), rd.error());
        return false;
    }
    rd_ = rd.value();

    uint32_t pdev_id;
    auto chunk_ids =
        volume_chunk_selector_->allocate_init_chunks(ordinal(), vol_info_->size_bytes, pdev_id, dynamic_chunk_alloc);
    if (chunk_ids.empty()) {
        LOGE("Failed to allocate chunks for volume: {}, uuid: {}", vol_info_->name, id_str());
        return false;
    }

    // The volume's own journal: a dedicated logdev keeps its flush and truncation independent of the RAFT log's.
    auto& logstores = homestore::logstore_service();
    auto const logdev_id = logstores.create_new_logdev(craft_journal_flush_mode);
    auto journal = (logdev_id != 0) ? logstores.create_new_log_store(logdev_id, false /* append_mode */) : nullptr;
    // Read before the table moves into the call: the order the arguments are evaluated in is unspecified.
    bool const taken_over = orphan_idx != nullptr;
    if (!journal || !init_index_table(taken_over, std::move(orphan_idx))) {
        LOGE("Failed to create the journal or index of volume: {}, uuid: {}", vol_info_->name, id_str());
        if (logdev_id != 0) { logstores.destroy_log_dev(logdev_id); }
        volume_chunk_selector_->release_chunks(ordinal());
        return false;
    }
#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("craft_create_volume_crash_after_index")) {
        // Stands for a crash between the index table and the superblock: nothing is cleaned up, the test restarts.
        LOGI("vol={}: flip craft_create_volume_crash_after_index set, stopping before the superblock", id_str());
        return false;
    }
#endif

    // A joiner's mark, durable before the superblock: a restart that finds the volume finds the mark too (the device
    // restores it from this record), and one that finds the record alone removes it. Nothing below fails before the
    // superblock is written, so a create that fails leaves no second record behind.
    if (joiner) { seed_craft_state(id(), craft_state_sb_, CraftDurableState{.joiner = 1}); }
    sb_.create(sizeof(vol_sb_t) + (chunk_ids.size() * sizeof(homestore::chunk_num_t)));
    sb_->init(vol_info_->page_size, vol_info_->size_bytes, vol_info_->id, vol_info_->name, vol_info_->ordinal, pdev_id,
              chunk_ids);
    sb_->repl_mode = replication_mode::CRAFT;
    sb_->journal_logdev_id = logdev_id;
    sb_->journal_store_id = journal->get_store_id();
    journal_open_ = true;
    // First write of the superblock: from here on the volume exists, and a replayed CreateVolume finds it.
    state_change(volume_state::ONLINE);

    craft_dev_ = make_craft_dev(std::move(journal), my_id); // a new partition: nothing to recover
    // The device starts from a blank image; its mark, saved above, goes into the image it persists from now on.
    if (joiner) { (void)craft_dev_->mark_joiner(); }
    // Before the peers can poll it: a replica created for a snapshot install is held behind its barrier first, so a
    // login's quorum never counts the empty replica.
    if (before_serving) before_serving(*craft_dev_);
    serve_craft_peers();
    LOGI("Created CRAFT volume: {} uuid: {} ordinal: {} size: {} pdev: {} num_chunks: {} journal: {}/{}",
         vol_info_->name, id_str(), ordinal(), vol_info_->size_bytes, pdev_id, chunk_ids.size(), logdev_id,
         sb_->journal_store_id);
    return true;
}

// Reopens the volume's journal at load, ahead of the log store service start: HomeStore purges every logdev nobody
// reopened. The device recovers from the journal, so it waits for the journal's log replay.
void volume::reopen_craft_journal(std::function< void(shared< homestore::home_log_store >) > replayed) {
    auto& logstores = homestore::logstore_service();
    logstores.open_logdev(sb_->journal_logdev_id, craft_journal_flush_mode);
    journal_open_ = true;
    {
        std::lock_guard lk{craft_hold_mu_};
        craft_dev_expected_ = true;
    }
    // The task only waits for the store to open, before its replay: not needed.
    (void)logstores.open_log_store(
        sb_->journal_logdev_id, sb_->journal_store_id, false /* append_mode */, nullptr /* log_found_cb */,
        [replayed = std::move(replayed)](shared< homestore::home_log_store > journal, homestore::logstore_seq_num_t) {
            replayed(std::move(journal));
        });
}

async_status volume::reattach_craft_dev(shared< homestore::home_log_store > journal, peer_id_t my_id,
                                        std::function< void(CraftReplDev&) > const& before_publish) {
    // Counted in flight until the device is published: the volume's destroy, which removes the journal and the state
    // record the recovery reads, waits for it, or is seen here (as by a CRAFT op, see craft_api.cpp).
    vol_io_guard const guard{shared_from_this()};
    if (is_destroying()) {
        LOGI("CRAFT volume: {} uuid: {} is being destroyed, not reattached", vol_info_->name, id_str());
        co_return ok();
    }
    auto dev = make_craft_dev(std::move(journal), my_id);
    // Nothing reaches the device before it recovered. A recovery that fails faults the partition (logged), which then
    // refuses client I/O and peer fetches.
    // Held before recover() requeues the pending entries (a replica created for an install), and checked again where
    // it's published, for a record loaded meanwhile.
    if (before_publish) before_publish(*dev);
    auto const recovered = co_await dev->recover();
    auto const delivered = publish_craft_dev(dev, recovered.has_value(), before_publish);
    serve_craft_peers();
    LOGI("CRAFT volume: {} uuid: {} reattached to its journal, {} entr(ies) held meanwhile", vol_info_->name, id_str(),
         delivered);
    co_return recovered;
}

size_t volume::publish_craft_dev(shared< CraftReplDev > const& dev, bool recovered,
                                 std::function< void(CraftReplDev&) > const& before_publish) {
    size_t delivered = 0;
    // Then the entries committed meanwhile, in log order and outside the lock, ahead of any that commits from now on:
    // those wait in the hold until it is empty and the device published.
    for (;;) {
        std::vector< held_craft_entry > held;
        {
            std::lock_guard lk{craft_hold_mu_};
            // Before the device is published or handed what was held: a peer request it answers sees the term.
            if (auto const t = std::exchange(craft_held_raft_term_, 0)) dev->note_raft_term(t);
            if (craft_held_.empty()) {
                if (recovered && before_publish) before_publish(*dev);
                craft_dev_expected_ = false;
                craft_dev_ = dev;
                break;
            }
            held.swap(craft_held_);
        }
        // In the order they were held: a pin taken at its entry's pre-commit comes ahead of the commits held after it
        // (a ReleaseRetain's among them), and a rollback or a release after it.
        for (auto& e : held) {
            switch (e.what) {
            case held_craft_entry::kind::pin:
                dev->pin_retain(e.lsn, e.digest, e.w, e.entry);
                break;
            case held_craft_entry::kind::unpin:
                dev->unpin_retain(e.lsn, e.digest, e.entry);
                break;
            case held_craft_entry::kind::owner_pin:
                dev->pin_owner(e.owner, e.w, e.entry);
                break;
            case held_craft_entry::kind::owner_unpin:
                dev->unpin_owner(e.owner, e.entry);
                break;
            case held_craft_entry::kind::owner_drop:
                dev->drop_owner_pin(e.owner);
                break;
            case held_craft_entry::kind::commit:
                dev->note_raft_term(e.raft_term);
                dev->raft_listener().on_commit(
                    e.lsn, sisl::blob{e.header.data(), static_cast< uint32_t >(e.header.size())},
                    sisl::blob{e.key.data(), static_cast< uint32_t >(e.key.size())}, {}, e.ctx);
                ++delivered;
                break;
            }
        }
    }
    return delivered;
}

shared< CraftReplDev > volume::unpublish_craft_dev_for_test() {
    std::lock_guard lk{craft_hold_mu_};
    craft_dev_expected_ = true;
    return std::exchange(craft_dev_, nullptr);
}

void volume::pin_craft_retain(int64_t raft_idx, uint32_t digest, int64_t w, int64_t entry) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_ && !is_destroying())
                craft_held_.push_back(held_pin(held_craft_entry::kind::pin, raft_idx, digest, w, entry));
            return;
        }
        dev = craft_dev_;
    }
    dev->pin_retain(raft_idx, digest, w, entry);
}

void volume::unpin_craft_retain(int64_t raft_idx, uint32_t digest, int64_t entry) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_ && !is_destroying())
                craft_held_.push_back(held_pin(held_craft_entry::kind::unpin, raft_idx, digest, -1, entry));
            return;
        }
        dev = craft_dev_;
    }
    dev->unpin_retain(raft_idx, digest, entry);
}

// As pin_craft_retain(): handed to the device, or held for one expected, in order with the commits held.
void volume::pin_craft_owner(boost::uuids::uuid const& owner, int64_t w, int64_t entry) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_ && !is_destroying())
                craft_held_.push_back(held_owner(held_craft_entry::kind::owner_pin, owner, w, entry));
            return;
        }
        dev = craft_dev_;
    }
    dev->pin_owner(owner, w, entry);
}

void volume::unpin_craft_owner(boost::uuids::uuid const& owner, int64_t entry) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_ && !is_destroying())
                craft_held_.push_back(held_owner(held_craft_entry::kind::owner_unpin, owner, -1, entry));
            return;
        }
        dev = craft_dev_;
    }
    dev->unpin_owner(owner, entry);
}

void volume::drop_craft_owner(boost::uuids::uuid const& owner) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_ && !is_destroying())
                craft_held_.push_back(held_owner(held_craft_entry::kind::owner_drop, owner, -1, -1));
            return;
        }
        dev = craft_dev_;
    }
    dev->drop_owner_pin(owner);
}

void volume::fault_unreplayed_craft() {
    std::lock_guard lk{craft_hold_mu_};
    if (!craft_dev_expected_) return; // being destroyed
    LOGE("CRAFT volume: {} uuid: {}: its journal never replayed, partition faulted for good; {} committed entr(ies) "
         "held for it dropped",
         vol_info_->name, id_str(), craft_held_.size());
    mark_craft_state_faulted(id(), craft_state_sb_);
    craft_held_.clear();
    craft_dev_expected_ = false;
    craft_unreplayed_ = true;
}

void volume::note_craft_raft_term(uint64_t raft_term) {
    if (raft_term == 0) return;
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (!craft_dev_) {
            if (craft_dev_expected_) craft_held_raft_term_ = std::max(craft_held_raft_term_, raft_term);
            return;
        }
        dev = craft_dev_;
    }
    dev->note_raft_term(raft_term);
}

bool volume::deliver_craft_entry(int64_t lsn, uint64_t raft_term, sisl::blob const& header, sisl::blob const& key,
                                 std::vector< homestore::multi_blk_id > const& blkids,
                                 cintrusive< homestore::repl_req_ctx >& ctx) {
    shared< CraftReplDev > dev;
    {
        std::lock_guard lk{craft_hold_mu_};
        if (craft_dev_) {
            dev = craft_dev_;
        } else if (craft_dev_expected_ && !is_destroying()) {
            craft_held_.push_back({.what = held_craft_entry::kind::commit,
                                   .lsn = lsn,
                                   .header = {header.cbytes(), header.cbytes() + header.size()},
                                   .key = {key.cbytes(), key.cbytes() + key.size()},
                                   .ctx = ctx,
                                   .raft_term = raft_term});
            return true;
        } else {
            return false;
        }
    }
    // Before the entry: a peer request answered from here on sees the term of what this member has committed.
    dev->note_raft_term(raft_term);
    dev->raft_listener().on_commit(lsn, header, key, blkids, ctx);
    return true;
}

namespace {
async_result< std::vector< uint8_t > > answer_peer_poll(std::weak_ptr< volume > const& weak,
                                                        sisl::io_blob const& request) {
    auto const vol = weak.lock();
    if (!vol) co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    co_return co_await serve_peer_poll(vol, std::span{request.cbytes(), request.size()});
}

async_result< shared< PeerFetchReply > > answer_peer_fetch(std::weak_ptr< volume > const& weak,
                                                           sisl::io_blob const& request) {
    auto const vol = weak.lock();
    if (!vol) co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    co_return co_await serve_peer_fetch(vol, std::span{request.cbytes(), request.size()});
}

void refuse_peer_request(boost::intrusive_ptr< sisl::GenericRpcData > const& rpc, std::string const& why) {
    grpc::Status status{grpc::StatusCode::UNAVAILABLE, why};
    rpc->set_status(status);
    rpc->send_response();
}

sisl::async::task< void > respond_to_peer_poll(std::weak_ptr< volume > weak,
                                               boost::intrusive_ptr< sisl::GenericRpcData > rpc) {
    auto reply = co_await answer_peer_poll(weak, rpc->request_blob());
    if (!reply) {
        refuse_peer_request(rpc, reply.error().message());
        co_return;
    }
    // Sent from the buffer in place, so it lives until gRPC is done with it.
    auto const bytes = std::make_shared< std::vector< uint8_t > >(std::move(*reply));
    rpc->set_comp_cb([bytes](boost::intrusive_ptr< sisl::GenericRpcData >&) {});
    rpc->send_response(
        sisl::io_blob_list_t{sisl::io_blob{bytes->data(), static_cast< uint32_t >(bytes->size()), false}});
}

sisl::async::task< void > respond_to_peer_fetch(std::weak_ptr< volume > weak,
                                                boost::intrusive_ptr< sisl::GenericRpcData > rpc) {
    auto reply = co_await answer_peer_fetch(weak, rpc->request_blob());
    if (!reply) {
        refuse_peer_request(rpc, reply.error().message());
        co_return;
    }
    // Sent in place from the reply, which references the slots' bytes: both live until gRPC is done with them.
    auto const held = *reply;
    rpc->set_comp_cb([held](boost::intrusive_ptr< sisl::GenericRpcData >&) {});
    rpc->send_response(held->blobs());
}

// Registers `verb` on rd's data RPC, answered on a worker reactor by `respond`.
template < typename Respond >
bool serve_peer_verb(homestore::repl_dev& rd, std::weak_ptr< volume > weak, std::string_view verb, Respond respond) {
    auto const answer = [weak = std::move(weak), respond](boost::intrusive_ptr< sisl::GenericRpcData >& rpc) {
        if (iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                                    [weak, rpc, respond] { detail::detach(respond(weak, rpc)); }) == 0)
            refuse_peer_request(rpc, "no worker reactor");
    };
    return rd.add_data_rpc_service(std::string{verb}, answer);
}
} // namespace

shared< CraftReplDev > volume::make_craft_dev(shared< homestore::home_log_store > journal, peer_id_t const& my_id) {
    // The device keeps the index table it is given; without one it could neither apply commits nor serve reads.
    RELEASE_ASSERT(indx_tbl_ != nullptr, "CRAFT volume: {} uuid: {} has no index table to attach its device to",
                   vol_info_->name, id_str());
    // Nor propose anything without its group: every CRAFT volume made here has one.
    RELEASE_ASSERT(rd_ != nullptr, "CRAFT volume: {} uuid: {} has no RAFT group to attach its device to",
                   vol_info_->name, id_str());
    auto const lba_size = static_cast< uint32_t >(vol_info_->page_size);
    auto dev = CraftReplDev::create(id(), make_homestore_journal_backend(std::move(journal), ordinal(), lba_size),
                                    lba_size, indx_tbl_, make_homestore_state_store(id(), std::move(craft_state_sb_)),
                                    make_homestore_raft_proposer(rd_, my_id));
    dev->set_checkpoint_trigger(make_homestore_checkpoint_trigger_fn());
    dev->set_peer_fetch_timeout_ms(HB_DYNAMIC_CONFIG(peer_fetch_timeout_ms));
    dev->set_checkpoint_lsn_interval(HB_DYNAMIC_CONFIG(sync_rs_commit_lsn_interval));
    // The device owns its fetcher, so the fetcher asks it for the term through a weak reference.
    dev->adopt_peer_fetcher(make_craft_peer_fetcher(make_homestore_group_rpc(rd_, my_id), id(), lba_size,
                                                    [weak = std::weak_ptr< CraftReplDev >{dev}](bool leader_op) {
                                                        auto const d = weak.lock();
                                                        return d ? d->peer_request_raft_term(leader_op) : uint64_t{0};
                                                    }));
    return dev;
}

void volume::serve_craft_peers() {
    // A peer's request arrives on a gRPC thread; its answer may persist a login fence (a poll) or read the journal (a
    // fetch), so it runs on a worker reactor.
    if (!serve_peer_verb(*rd_, weak_from_this(), craft::peer::k_get_rs_commit_lsn, respond_to_peer_poll))
        LOGW("CRAFT volume: {} uuid: {}: its group already serves peer polls", vol_info_->name, id_str());
    if (!serve_peer_verb(*rd_, weak_from_this(), craft::peer::k_fetch_data, respond_to_peer_fetch))
        LOGW("CRAFT volume: {} uuid: {}: its group already serves peer fetches", vol_info_->name, id_str());
}

// Runs once, by the removal that claimed it (try_start_destroy).
sisl::async::task< void > volume::destroy() {
    LOGI("Start destroying volume: {}, uuid: {}", vol_info_->name, boost::uuids::to_string(id()));

    // The CRAFT device goes before the index and journal it works on: no CRAFT op runs anymore (each one counts itself
    // in flight on the volume, and the destroy starts only when none is), no committed RAFT entry applies anymore, and
    // neither its journal reclaim nor its watchdog runs (stop() waits out what is in progress). Its durable state
    // record goes first of all on disk: removed after the superblock, a crash in between would leave it behind for
    // good.
    {
        std::lock_guard lk{craft_hold_mu_};
        craft_held_.clear(); // held for a device that won't come
        craft_dev_expected_ = false;
    }
    if (craft_dev_) {
        (void)co_await craft_dev_->stop(false /* keep_queued */);
        craft_dev_->destroy_state();
#ifdef _PRERELEASE
        // Holds the destroy between the record's removal and the device's release, for a test to checkpoint meanwhile.
        // A thread of its own waits it out, as in HomeBlocksImpl::reattach_craft_volume().
        if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_destroy_delay_ms")) {
            auto held = std::make_shared< sisl::async::value_awaitable< bool > >();
            std::thread([held, ms = *ms]() {
                std::this_thread::sleep_for(std::chrono::milliseconds{ms});
                iomanager.run_on_forget(iomgr::reactor_regex::random_worker, [held]() { held->complete(true); });
            }).detach();
            co_await *held;
        }
#endif
    } else if (!craft_state_sb_.is_empty()) {
        craft_state_sb_.destroy(); // never reattached (e.g. a destroy resumed after a crash): the record loaded at boot
    }
    {
        std::lock_guard lk{craft_hold_mu_};
        craft_dev_.reset();
    }

    // 1. destroy the repl dev. A CRAFT volume's RAFT group is destroyed through RAFT, by whoever removes the partition;
    // every member's teardown follows it, so this one leaves the group alone.
    if (rd_ && !is_craft()) {
        LOGI("Destroying repl dev for volume: {}", vol_info_->name);
        // remove_repl_dev is a coroutine (async_status); co_await it (rather than a blocking sync_get) so this
        // path can run on an iomgr reactor without parking it. Best-effort during destroy, result ignored.
        (void)co_await homestore::hs()->repl_service().remove_repl_dev(id());
    }
    rd_ = nullptr;

#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("vol_destroy_crash_simulation")) {
        // this is to simulate crash during volume destroy;
        // volume should be able to resume destroy on next reboot;
        LOGINFO("volume destroy crash simulation flip is set, aborting");
        co_return;
    }
#endif

    // 2. destroy the index table;
    if (indx_tbl_) {
        LOGI("Destroying index table for volume: {}, uuid: {}", vol_info_->name, boost::uuids::to_string(id()));
        // table superblk deletes in destroy(), hence it is safe to release chunks afterwards
        co_await indx_tbl_->destroy();
        index_chunk_selector_->release_chunks(vol_info_->ordinal);
        indx_tbl_ = nullptr;
    }

    // The CRAFT journal, if this boot opened it. One left unopened (a destroy resumed after a crash) is purged by
    // HomeStore when it starts.
    if (journal_open_) {
        LOGI("Destroying journal for volume: {}, uuid: {}", vol_info_->name, id_str());
        homestore::logstore_service().remove_log_store(sb_->journal_logdev_id, sb_->journal_store_id);
        homestore::logstore_service().destroy_log_dev(sb_->journal_logdev_id);
        journal_open_ = false;
    }

#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("vol_destroy_crash_after_index_destroy")) {
        // simulate crash after the index table is destroyed but before the volume superblock is;
        // volume should be able to resume destroy on next reboot without its index table;
        LOGINFO("volume destroy crash after index destroy simulation flip is set, aborting");
        co_return;
    }
#endif

    // Stop chunk selection and resize for this volume before its superblock goes away: a resize worker persists the
    // new chunk list into the volume superblock.
    volume_chunk_selector_->quiesce_chunks(vol_info_->ordinal);

    // destroy the superblock which will remove sb from meta svc;
    sb_.destroy();

#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("vol_destroy_crash_before_chunk_release")) {
        // simulate crash after the volume superblock is destroyed but before its chunks are released; the chunks are
        // unowned on next reboot with the volume's blks still allocated, and have to be reclaimed;
        LOGINFO("volume destroy crash before chunk release simulation flip is set, aborting");
        co_return;
    }
#endif

    // Release all the chunk's used by the volume. Superblock is destroyed before releasing
    // chunks, so that even after crash, these chunks will be available for other volumes.
    volume_chunk_selector_->release_chunks(vol_info_->ordinal);
}

void volume::update_vol_sb_cb(const std::vector< chunk_num_t >& chunk_ids) {
    // Update the volume superblk with latest set of chunk id's. resize() value-initializes the header, so carry every
    // field (state, ...) over and rewrite only the chunk list.
    auto const hdr = *sb_;
    sb_.resize(sizeof(vol_sb_t) + (chunk_ids.size() * sizeof(homestore::chunk_num_t)));
    *sb_ = hdr;
    sb_->init(vol_info_->page_size, vol_info_->size_bytes, vol_info_->id, vol_info_->name, vol_info_->ordinal,
              hdr.pdev_id, chunk_ids);
    sb_.write();
}

async_status volume::write(io_req& vol_req) {
    vol_req.io_start_time = sisl::Clock::now();
    // Step 1. Allocate new blkids. Homestore might return multiple blkid's pointing
    // to different contigious memory locations.
    auto data_size = vol_req.nlbas * rd()->get_blk_size();
    homestore::blk_alloc_hints hints;
    hints.application_hint = vol_info_->ordinal;
    std::vector< homestore::multi_blk_id > new_blkids;
    // alloc_blks now returns homestore::status (std::expected); a value means success (was an error_code where
    // truthy meant failure -- hence the flipped check).
    if (auto const alloc_res = rd()->alloc_blks(data_size, hints, new_blkids); !alloc_res) {
        LOGE("Failed to allocate blocks data_size={}", data_size);
        co_return std::unexpected(std::errc::no_space_on_device);
    }
    COUNTER_INCREMENT(*metrics_, volume_write_count, 1);

    // Step 2. Write the data to those allocated blkids.
    vol_req.data_svc_start_time = sisl::Clock::now();
    sisl::sg_list data_sgs;
    data_sgs.iovs.emplace_back(iovec{.iov_base = vol_req.buffer, .iov_len = data_size});
    data_sgs.size = data_size;
    // NOTE: v8 io_batch is a reactor-local RAII scope, not the old cross-call part_of_batch accumulator, so we
    // issue the op un-batched (see HomeBlocksImpl::submit_io_batch()).
    if (auto const wr = co_await rd()->async_write(new_blkids, data_sgs, nullptr); !wr) {
        co_return std::unexpected(std::errc::io_error);
    }
    HISTOGRAM_OBSERVE(*metrics_, volume_data_write_latency, get_elapsed_time_us(vol_req.data_svc_start_time));
    vol_req.index_start_time = sisl::Clock::now();
    using homestore::blk_id;
    std::vector< blk_id > old_blkids;
    std::unordered_map< lba_t, BlockInfo > blocks_info;
    auto blk_size = rd()->get_blk_size();
    auto data_buffer = vol_req.buffer;
    lba_t start_lba = vol_req.lba;
    for (auto& blkid : new_blkids) {
        DEBUG_ASSERT_EQ(blkid.num_pieces(), 1, "Multiple blkid pieces");
        LOGT("volume write blkid={} start_lba={}", blkid.to_string(), start_lba);

        // Split the large blkid to individual blkid having only one block because each LBA points
        // to a blkid containing single blk which is stored in index value. Calculate the checksum for each
        // block which is also stored in index.
        for (uint32_t i = 0; i < blkid.blk_count(); i++) {
            auto new_bid = blk_id{blkid.blk_num() + i, 1 /* nblks */, blkid.chunk_num()};
            auto csum = crc16_t10dif(init_crc_16, static_cast< unsigned char* >(data_buffer), blk_size);
            blocks_info.emplace(start_lba + i, BlockInfo{new_bid, blk_id{}, csum});
            LOGT("volume write blkid={} csum={} start_lba={} lba={}", new_bid.to_string(),
                 blocks_info[start_lba + i].new_checksum, start_lba, start_lba + i);
            data_buffer += blk_size;
        }

        // Step 3. For range [start_lba, end_lba] in this blkid, write the values to index.
        // Should there be any overwritten on existing lbas, old blocks to be freed will be collected
        // in blocks_info after write_to_index
        lba_t end_lba = start_lba + blkid.blk_count() - 1;
        if (auto const idx_res = indx_table()->write_to_index(start_lba, end_lba, blocks_info); !idx_res) {
            co_return std::unexpected(volume_error::INDEX_ERROR);
        }

        start_lba = end_lba + 1;
    }
    HISTOGRAM_OBSERVE(*metrics_, volume_map_write_latency, get_elapsed_time_us(vol_req.index_start_time));

    vol_req.journal_start_time = sisl::Clock::now();
    // Collect all old blocks to write to journal.
    for (auto& [_, info] : blocks_info) {
        if (info.old_blkid.is_valid()) {
            LOGT("volume write start_lba={} old blkids={}", vol_req.lba, info.old_blkid.to_string());
            old_blkids.emplace_back(info.old_blkid);
        }
    }

    auto csum_size = sizeof(homestore::csum_t) * vol_req.nlbas;
    auto old_blkids_size = sizeof(blk_id) * old_blkids.size();
    auto key_size = sizeof(VolJournalEntry) + csum_size + old_blkids_size;

    auto req = repl_result_ctx< status >::make(sizeof(MsgHeader) /* header size */, key_size);
    req->vol_ptr_ = shared_from_this();
    req->header()->msg_type = MsgType::WRITE;
    // Store volume id for recovery path (log replay)
    req->header()->volume_id = id();

    // Step 4. Store lba, nlbas, list of checksum of each blk, list of old blkids as key in the journal.
    // New blkid's are written to journal by the homestore async_write_journal. After journal flush,
    // on_commit will be called where we free the old blkid's and the write iscompleted.
    VolJournalEntry hb_key{vol_req.lba, vol_req.nlbas, static_cast< uint16_t >(old_blkids.size())};
    auto key_buf = req->key_buf().bytes();
    std::memcpy(key_buf, &hb_key, sizeof(VolJournalEntry));
    key_buf += sizeof(VolJournalEntry);

    auto lba = vol_req.lba;
    for (lba_count_t count = 0; count < vol_req.nlbas; count++) {
        std::memcpy(key_buf, &blocks_info[lba].new_checksum, sizeof(homestore::csum_t));
        key_buf += sizeof(homestore::csum_t);
        lba++;
    }

    for (auto& blkid : old_blkids) {
        std::memcpy(key_buf, &blkid, sizeof(blk_id));
        key_buf += sizeof(blk_id);
    }

#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("vol_write_crash_after_data_write")) {
        // this is to simulate crash during write where data is persisted journal is
        // not persisted. After recovery there is no index for.
        LOGINFO("volume write crash simulation flip is set, aborting");
        co_return status();
    }
#endif

    rd()->async_write_journal(new_blkids, req->cheader_buf(), req->ckey_buf(), data_size, req);

    // Wait for the journal flush -> on_commit -> HomeBlocksImpl::on_write completion. The result is delivered
    // cross-thread via the repl_result_ctx's value_awaitable; we resume inline
    // on the commit thread.
    auto const jres = co_await req->promise_;
    if (!jres.has_value()) {
        LOGE("Failed to write to journal for volume: {}, lba: {}, nlbas: {}, error: {}", vol_info_->name, vol_req.lba,
             vol_req.nlbas, jres.error());
        co_return std::unexpected(jres.error());
    }
    HISTOGRAM_OBSERVE(*metrics_, volume_journal_write_latency, get_elapsed_time_us(vol_req.journal_start_time));
    auto write_size = vol_req.nlbas * rd()->get_blk_size();
    COUNTER_INCREMENT(*metrics_, volume_write_size_total, write_size);
    HISTOGRAM_OBSERVE(*metrics_, volume_write_size_distribution, write_size);
    HISTOGRAM_OBSERVE(*metrics_, volume_write_latency, get_elapsed_time_us(vol_req.io_start_time));
    co_return homeblocks::ok();
}

async_status volume::read(io_req& req) {
    req.io_start_time = sisl::Clock::now();
    // Step 1: get the blk ids from index table
    vol_read_ctx read_ctx{.req = &req, .blk_size = rd()->get_blk_size()};
    if (auto index_resp = indx_table()->read_from_index(req.lba, req.end_lba(), read_ctx.index_kvs);
        !index_resp.has_value()) {
        LOGE("Failed to read from index table for range=[{}, {}], volume id: {}, error: {}", req.lba, req.end_lba(),
             boost::uuids::to_string(id()), index_resp.error());
        co_return status();
    }
    HISTOGRAM_OBSERVE(*metrics_, volume_map_read_latency, get_elapsed_time_us(req.io_start_time));
    COUNTER_INCREMENT(*metrics_, volume_read_count, 1);

    // Step 2: Consolidate the blocks by merging the contiguous blkids
    std::vector< sisl::async::task< iomgr::io_result > > futs;
    // async_read takes sisl::sg_list by reference and the returned task is lazy (consumed only when when_all
    // starts it). The sg_lists must therefore outlive the co_await below, so we keep them here (stable
    // addresses via unique_ptr) rather than in submit_read_to_backend's per-iteration scope.
    std::vector< std::unique_ptr< sisl::sg_list > > sgs_keepalive;
    read_blks_list_t blks_to_read;
    generate_blkids_to_read(read_ctx.index_kvs, blks_to_read);

    // Step 3: Submit the read requests to backend
    req.data_svc_start_time = sisl::Clock::now();
    submit_read_to_backend(blks_to_read, req, futs, sgs_keepalive);

    if (read_ctx.index_kvs.empty()) { co_return status(); }

    // Step 4: wait for all the reads, then verify the checksum.
    auto const results = co_await sisl::async::when_all(std::move(futs));
    for (auto const& r : results) {
        if (sisl_unlikely(!r.has_value())) { co_return std::unexpected(r.error()); }
    }
    HISTOGRAM_OBSERVE(*metrics_, volume_data_read_latency, get_elapsed_time_us(read_ctx.req->data_svc_start_time));
    // verify the checksum and return
    co_return verify_checksum(read_ctx);
}

void volume::generate_blkids_to_read(const index_kv_list_t& index_kvs, read_blks_list_t& blks_to_read) {
    for (uint32_t i = 0, start_idx = 0; i < index_kvs.size(); ++i) {
        auto const& [key, value] = index_kvs[i];
        bool is_contiguous = (i == 0 ||
                              (key.lba() == index_kvs[i - 1].first.lba() + 1 &&
                               value.blkid().blk_num() == index_kvs[i - 1].second.blkid().blk_num() + 1 &&
                               value.blkid().chunk_num() == index_kvs[i - 1].second.blkid().chunk_num()));
        if (is_contiguous && i < index_kvs.size() - 1) {
            // continue to the next entry if it is contiguous
            continue;
        }
        // prepare the previous contiguous blkids to read
        auto blk_num = index_kvs[start_idx].second.blkid().blk_num();
        auto chunk_num = index_kvs[start_idx].second.blkid().chunk_num();
        // if the last entry is part of the contiguous block,
        // we need to account for it in the blk_count
        auto blk_count = is_contiguous ? (i - start_idx + 1) : (i - start_idx);
        blks_to_read.emplace_back(index_kvs[start_idx].first.lba(),
                                  homestore::multi_blk_id(blk_num, blk_count, chunk_num));
        start_idx = i;
        if (!is_contiguous && i == index_kvs.size() - 1) {
            // if the last entry is not contiguous, we need to add it as well
            blks_to_read.emplace_back(key.lba(),
                                      homestore::multi_blk_id(value.blkid().blk_num(), 1, value.blkid().chunk_num()));
        }
    }
}

status volume::verify_checksum(vol_read_ctx const& read_ctx) {
    auto read_buf = read_ctx.req->buffer;
    for (uint64_t cur_lba = read_ctx.req->lba, i = 0; i < read_ctx.index_kvs.size();) {
        auto const& [key, value] = read_ctx.index_kvs[i];
        // ignore the holes
        if (cur_lba != key.lba()) {
            read_buf += (key.lba() - cur_lba) * read_ctx.blk_size;
            cur_lba = key.lba();
            continue;
        }
        DEBUG_ASSERT_EQ(read_buf - read_ctx.req->buffer, (cur_lba - read_ctx.req->lba) * read_ctx.blk_size,
                        "Read buffer size mismatch, expected: {}, actual: {}",
                        (cur_lba - read_ctx.req->lba) * read_ctx.blk_size, read_buf - read_ctx.req->buffer);
        auto checksum = crc16_t10dif(init_crc_16, static_cast< unsigned char* >(read_buf), read_ctx.blk_size);
        if (checksum != value.checksum()) {
            LOGE("crc mismatch for lba: {} start: {}, end: {} blk id {}, expected: {}, actual: {}", cur_lba,
                 read_ctx.req->lba, read_ctx.req->end_lba(), value.blkid().to_string(), value.checksum(), checksum);
            return std::unexpected(volume_error::CRC_MISMATCH);
        }

        read_buf += read_ctx.blk_size;
        ++i;
        ++cur_lba;
    }
    auto read_size = read_ctx.req->nlbas * read_ctx.blk_size;
    COUNTER_INCREMENT(*metrics_, volume_read_size_total, read_size);
    HISTOGRAM_OBSERVE(*metrics_, volume_read_size_distribution, read_size);
    HISTOGRAM_OBSERVE(*metrics_, volume_read_latency, get_elapsed_time_us(read_ctx.req->io_start_time));
    return {};
}

void volume::submit_read_to_backend(read_blks_list_t const& blks_to_read, const io_req& req,
                                    std::vector< sisl::async::task< iomgr::io_result > >& futs,
                                    std::vector< std::unique_ptr< sisl::sg_list > >& sgs_keepalive) {
    auto* read_buf = req.buffer;
    auto inst = HomeBlocksImpl::instance();

    if (read_buf == nullptr && inst->fc_on()) {
        auto const reason = fmt::format("read_buf of volume: {} is null", this->to_string());
        inst->fault_containment(shared_from_this(), reason);
    } else {
        RELEASE_ASSERT(read_buf != nullptr, "Read buffer is null");
    }
    uint32_t prev_lba = req.lba;
    uint32_t prev_nblks = 0;
    for (uint32_t i = 0; i < blks_to_read.size(); ++i) {
        auto const& [start_lba, blkids] = blks_to_read[i];
        DEBUG_ASSERT(start_lba >= prev_lba + prev_nblks, "Invalid start lba: {}, prev_lba: {}, prev_nblks: {}",
                     start_lba, prev_lba, prev_nblks);
        auto holes_size = (start_lba - (prev_lba + prev_nblks)) * rd()->get_blk_size();
        // if there are holes, fill the holes with zeros
        if (holes_size > 0) {
            std::memset(read_buf, 0, holes_size);
            read_buf += holes_size;
        }
        DEBUG_ASSERT_EQ(read_buf - req.buffer, (start_lba - req.lba) * rd()->get_blk_size(),
                        "Read buffer size mismatch, expected: {}, actual: {}",
                        (start_lba - req.lba) * rd()->get_blk_size(), read_buf - req.buffer);
        auto sgs = std::make_unique< sisl::sg_list >();
        sgs->size = blkids.blk_count() * rd()->get_blk_size();
        sgs->iovs.emplace_back(iovec{.iov_base = read_buf, .iov_len = sgs->size});
        read_buf += sgs->size;
        // un-batched read (see volume::write note on v8 io_batch). The sg_list must outlive the lazy task, so
        // it is owned by sgs_keepalive (in the caller's coroutine frame), not this loop scope.
        futs.emplace_back(rd()->async_read(blkids, *sgs, sgs->size, nullptr));
        sgs_keepalive.emplace_back(std::move(sgs));
        prev_lba = start_lba;
        prev_nblks = blkids.blk_count();
    }
    // if there are any holes at the end, fill them with zeros
    if (prev_lba + prev_nblks < req.end_lba() + 1) {
        auto holes_size = (req.end_lba() + 1 - (prev_lba + prev_nblks)) * rd()->get_blk_size();
        if (holes_size > 0) {
            std::memset(read_buf, 0, holes_size);
            read_buf += holes_size;
        }
    }
    DEBUG_ASSERT_EQ(read_buf - req.buffer, req.nlbas * rd()->get_blk_size(),
                    "Read buffer size mismatch, expected: {}, actual: {}", req.nlbas * rd()->get_blk_size(),
                    read_buf - req.buffer);
}

// Note: Metrics scrapping can happen at any point after volume instance is created and registered with metrics farm;
void VolumeMetrics::on_gather() {}

volume_status volume::get_status() const {
    volume_status s;
    s.id = vol_info_->id;
    s.name = vol_info_->name;
    s.size_bytes = vol_info_->size_bytes;
    s.page_size = vol_info_->page_size;
    s.repl_mode = vol_info_->repl_mode;
    s.state = m_state_.load();
    if (rd_) {
        uint64_t used_blks{0};
        for (auto const& chunk : volume_chunk_selector_->get_chunks(ordinal())) {
            used_blks += chunk->get_used_blks();
        }
        s.data_used_bytes = used_blks * rd_->get_blk_size();
    }
    if (!is_craft()) return s;
    bool const group_running = rd_ && !is_going_away(*rd_);
    if (rd_) {
        raft_group_status r;
        r.stage = enum_name(rd_->get_stage());
        if (group_running) {
            r.leader = rd_->get_leader_id();
            r.is_leader = rd_->is_leader();
            r.ready_for_traffic = rd_->is_ready_for_traffic();
            r.commit_lsn = rd_->get_last_commit_lsn();
            // HomeStore reads the RAFT server's log without checking it exists; leading, it does.
            if (r.is_leader) r.last_log_idx = rd_->get_last_append_lsn();
            r.members = rd_->get_replication_quorum();
            for (auto const& p : rd_->get_replication_status()) {
                raft_peer_status peer;
                peer.id = p.id_;
                peer.replication_idx = p.replication_idx_;
                peer.last_resp_us = p.last_succ_resp_us_;
                peer.priority = p.priority_;
                peer.can_vote = p.can_vote;
                r.peers.push_back(peer);
            }
        }
        s.raft = std::move(r);
    }
    if (auto const dev = craft_dev_ref()) {
        auto const m = dev->metrics_sample();
        if (group_running) {
            s.raft->member_lag = m.member_lag_raft_entries;
            s.raft->log_compacted_through = m.log_compacted_through;
        }
        s.craft = dev->status_of(m);
        s.craft->applied_raft_idx = dev->last_applied_raft_idx();
    }
    return s;
}

void volume::publish_craft_metrics() {
    auto const dev = craft_dev_ref();
    if (!dev || !craft_metrics_) return;
    auto const s = dev->metrics_sample();
    auto& m = *craft_metrics_;
    GAUGE_UPDATE(m, craft_commit_lsn, s.commit_lsn);
    GAUGE_UPDATE(m, craft_last_append_lsn, s.last_append_lsn);
    GAUGE_UPDATE(m, craft_missing_slots, s.missing_slots);
    GAUGE_UPDATE(m, craft_catch_up_target, s.catch_up_target);
    GAUGE_UPDATE(m, craft_catch_up_reclaimed_below, s.catch_up_reclaimed_below);
    GAUGE_UPDATE(m, craft_owner_pins_pruned, s.owner_pins_pruned);
    GAUGE_UPDATE(m, craft_journal_floor, s.journal_floor);
    GAUGE_UPDATE(m, craft_log_compacted_through, s.log_compacted_through);
    GAUGE_UPDATE(m, craft_retention_cut, s.retention_cut);
    GAUGE_UPDATE(m, craft_member_lag_raft_entries, s.member_lag_raft_entries);
    GAUGE_UPDATE(m, craft_snapshot_installing, s.snapshot_installing ? 1 : 0);
    GAUGE_UPDATE(m, craft_snapshot_regions_installed, s.snapshot_regions_installed);
    GAUGE_UPDATE(m, craft_snapshot_regions, s.snapshot_regions);
}

} // namespace homeblocks
