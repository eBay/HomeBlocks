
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
#include <algorithm>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <limits>
#include <optional>
#include <set>
#include <thread>
#include <boost/uuid/nil_generator.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <craft/status.hpp>
#include <iomgr/iomgr.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <homestore/crc.hpp>
#include <homestore/replication_service.hpp>
#include "volume/volume.hpp"
#include "homeblks_impl.hpp"
#include "coro_helpers.hpp"
#include "home_blks_config.hpp"

namespace homeblocks {

namespace {
// Whether `a` and `b` point at the same group, compared by owner (control block), not address: a weak pointer keeps
// its control block, so a later group at a freed group's address is never taken for it. Two empty ones (no group
// then) are the same record.
bool same_group(std::weak_ptr< void const > const& a, std::weak_ptr< void const > const& b) {
    return !a.owner_before(b) && !b.owner_before(a);
}
} // namespace

void HomeBlocksImpl::on_vol_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    auto vol_ptr = volume::make_volume(buf, cookie, volume_chunk_selector_, index_chunk_selector_);
    auto id = vol_ptr->id();
    // A volume works only in the mode it was created in, and a CRAFT volume loaded without the RAFT service finds no
    // group and is torn down below. Only a restart in its mode fixes that: stop before anything changes on disk,
    // whatever the FC setting.
    RELEASE_ASSERT(vol_ptr->is_craft() == is_craft(),
                   "volume {} was created in {} mode, but HomeBlocks runs in {} mode: restart it in {} mode",
                   vol_ptr->id_str(), enum_name(vol_ptr->info()->repl_mode), enum_name(config_.repl_mode),
                   enum_name(vol_ptr->info()->repl_mode));

    {
        auto lg = std::scoped_lock(index_lock_);
        auto it = idx_tbl_map_.find(vol_ptr->id_str());
        if (it != idx_tbl_map_.end()) {
            vol_ptr->init_index_table(true /*is_recovery*/, it->second.first /* table */);

            // don't need it after volume is initialized with index table;
            idx_tbl_map_.erase(it);
        } else {
            // A destroy that crashed after destroying the index table but before the volume superblock leaves the
            // volume without index table; the destroy resumed below skips it. Any other volume must have one.
            RELEASE_ASSERT(vol_ptr->is_destroying(), "index pid: {} not exists in recovery path, not expected!",
                           vol_ptr->id_str());
            LOGINFO("volume {} has no index table, it was destroyed before the crash", vol_ptr->id_str());
        }
    }

    // Its CRAFT state record, if it ever persisted one: a destroy removes it, a reattach recovers from it.
    if (auto it = craft_state_sbs_.find(id); it != craft_state_sbs_.end()) {
        vol_ptr->adopt_craft_state(std::move(it->second));
        craft_state_sbs_.erase(it);
    }

    {
        auto lg = std::scoped_lock(vol_lock_);
        DEBUG_ASSERT(vol_map_.find(id) == vol_map_.end(),
                     "volume id: {} already exists in recovery path, not expected!", boost::uuids::to_string(id));
        vol_map_.emplace(std::make_pair(id, vol_ptr));
        // Its index table, recovered before it, already holds the ordinal; one destroyed before the crash doesn't.
        if (!ordinal_reserver_->is_reserved(vol_ptr->ordinal())) { ordinal_reserver_->reserve(vol_ptr->ordinal()); }
    }

    if (vol_ptr->is_destroying()) {
        // resume volume destroying;
        LOGINFO("volume {} is in destroying state, resume destroy", vol_ptr->id_str());
        start_volume_removal(id);
    } else if (vol_ptr->is_craft() && !vol_ptr->rd()) {
        // Its RAFT group was destroyed while this node was down, or with the destroy still pending at the crash (when
        // HomeStore drops the group without calling on_destroy): the replica goes with it.
        LOGINFO("volume {} has no RAFT group anymore, removing it", vol_ptr->id_str());
        // on_destroy never ran, so its departure isn't recorded yet: a later move back must find this member a joiner,
        // not an original one its old CreateVolume lists. A delete can't be told from a move away here (what marks
        // it, craft_not_departed_, isn't kept): recorded too, which costs a recreate under the same id only a joiner's
        // wait, settled at once on a fresh group. Written once the volumes are read (write_staged_craft_left()):
        // HomeStore holds its meta lock through this callback, and the write takes it again. The removal starts after
        // that write: started first, it could mark the volume destroying, and a crash before the write would leave the
        // next boot a destroying volume (the branch above) with no departure to note.
        note_craft_group_left_here(id, false /* staged */);
        stage_craft_removal(id);
    } else if (vol_ptr->is_craft()) {
        // Only now that its index table is installed: the CraftReplDev made once the journal replays keeps it. A CRAFT
        // volume torn down above leaves its journal unopened, and HomeStore purges it.
        expect_craft_reattach(id);
        vol_ptr->reopen_craft_journal(
            [this, id, weak = std::weak_ptr< volume >(vol_ptr)](shared< homestore::home_log_store > journal) {
#ifdef _PRERELEASE
                // As if HomeStore never reported this journal's replay, its log store missing.
                if (iomgr_flip::instance()->test_flip("craft_journal_replay_lost", boost::uuids::to_string(id))) {
                    return;
                }
#endif
                on_craft_journal_replayed(id, weak.lock(), std::move(journal));
            });
    }
}

void HomeBlocksImpl::on_craft_state_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    superblk< craft_state_sb_t > sb{craft_state_meta_name};
    sb.load(buf, static_cast< homestore::meta_blk* >(cookie));
    // The CRC passed, so a bad header is a format bug: never restart a partition without its state.
    RELEASE_ASSERT(sb.size() >= sizeof(craft_state_sb_t) && sb->magic == craft_state_sb_t::k_magic &&
                       sb->version == craft_state_sb_t::k_version,
                   "CRAFT state record of {} bytes, magic {:#x} version {}: unknown format", sb.size(), sb->magic,
                   sb->version);
    volume_id_t const id = sb->vol_id;
    auto const [it, added] = craft_state_sbs_.try_emplace(id, std::move(sb));
    RELEASE_ASSERT(added, "two CRAFT state records for volume {}", boost::uuids::to_string(id));
}

void HomeBlocksImpl::on_craft_snapshot_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    superblk< craft_snapshot_sb_t > sb{craft_snapshot_meta_name};
    sb.load(buf, static_cast< homestore::meta_blk* >(cookie));
    // The CRC passed, so a bad header is a format bug: never rejoin a group without its snapshot.
    // Version 1's header is version 2's without meta_len: read only once the version says it is there.
    bool const known = sb.size() >= craft_snapshot_sb_t::header_size(craft_snapshot_sb_t::k_version_v1) &&
        sb->magic == craft_snapshot_sb_t::k_magic &&
        (sb->version == craft_snapshot_sb_t::k_version || sb->version == craft_snapshot_sb_t::k_version_v1);
    auto const header = known ? craft_snapshot_sb_t::header_size(sb->version) : 0;
    // And the whole of its version's header before meta_len is read: a truncated version 2 record passes the check
    // above.
    bool const whole_header = known && sb.size() >= header;
    auto const payload = whole_header
        ? uint64_t{sb->ctx_len} + (sb->version == craft_snapshot_sb_t::k_version_v1 ? 0 : sb->meta_len)
        : 0;
    RELEASE_ASSERT(whole_header && payload <= sb.size() - header,
                   "CRAFT snapshot record of {} bytes, magic {:#x} version {}: unknown format", sb.size(), sb->magic,
                   sb->version);
    volume_id_t const id = sb->group_id;
    std::lock_guard lk{craft_snapshot_mu_};
    auto const [it, added] = craft_snapshot_sbs_.try_emplace(id, std::move(sb));
    RELEASE_ASSERT(added, "two CRAFT snapshot records for group {}", boost::uuids::to_string(id));
}

std::optional< HomeBlocksImpl::craft_snapshot_record > HomeBlocksImpl::craft_snapshot(volume_id_t const& group_id) {
    std::lock_guard lk{craft_snapshot_mu_};
    auto const it = craft_snapshot_sbs_.find(group_id);
    if (it == craft_snapshot_sbs_.end() || it->second->ctx_len == 0) { return std::nullopt; }
    auto& sb = it->second; // raw_buf() isn't const
    auto const* const ctx = sb.raw_buf()->cbytes() + craft_snapshot_sb_t::header_size(sb->version);
    craft_snapshot_record rec{.lsn = sb->lsn, .ctx = sisl::io_blob_safe{sb->ctx_len}};
    std::memcpy(rec.ctx.bytes(), ctx, sb->ctx_len);
    if (sb->version != craft_snapshot_sb_t::k_version_v1) {
        rec.meta.assign(ctx + sb->ctx_len, ctx + sb->ctx_len + sb->meta_len);
    }
    return rec;
}

void HomeBlocksImpl::save_craft_snapshot(volume_id_t const& group_id, homestore::snapshot_context& ctx,
                                         std::vector< uint8_t > const& meta) {
    auto const data = ctx.serialize();
    std::lock_guard lk{craft_snapshot_mu_};
    auto& sb = craft_snapshot_sbs_.try_emplace(group_id, craft_snapshot_meta_name).first->second;
    // A new buffer each time, sized to this snapshot; the record keeps its meta blk. Always written in the current
    // version, so a version 1 record is gone with the first snapshot after an upgrade.
    sb.create(static_cast< uint32_t >(sizeof(craft_snapshot_sb_t) + data.size() + meta.size()));
    sb->group_id = group_id;
    sb->lsn = ctx.get_lsn();
    sb->ctx_len = static_cast< uint32_t >(data.size());
    sb->meta_len = static_cast< uint32_t >(meta.size());
    auto* const tail = sb.raw_buf()->bytes() + sizeof(craft_snapshot_sb_t);
    std::memcpy(tail, data.cbytes(), data.size());
    if (!meta.empty()) { std::memcpy(tail + data.size(), meta.data(), meta.size()); }
    sb.write();
}

void HomeBlocksImpl::remove_craft_snapshot(volume_id_t const& group_id) {
    std::lock_guard lk{craft_snapshot_mu_};
    if (auto const it = craft_snapshot_sbs_.find(group_id); it != craft_snapshot_sbs_.end()) {
        it->second.destroy();
        craft_snapshot_sbs_.erase(it);
    }
}

void HomeBlocksImpl::on_craft_exposure_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    craft_exposure_rec rec;
    rec.sb.load(buf, static_cast< homestore::meta_blk* >(cookie));
    // The CRC passed, so a record that doesn't decode is a format bug: never serve a partition with part of its
    // exposure.
    RELEASE_ASSERT(rec.sb.size() >= sizeof(craft_exposure_sb_t) && rec.sb->magic == craft_exposure_sb_t::k_magic &&
                       rec.sb->version == craft_exposure_sb_t::k_version &&
                       rec.sb->image_len <= rec.sb.size() - sizeof(craft_exposure_sb_t),
                   "CRAFT exposure record of {} bytes, magic {:#x} version {}: unknown format", rec.sb.size(),
                   rec.sb->magic, rec.sb->version);
    volume_id_t const id = rec.sb->group_id;
    auto state = decode_exposure_state(rec.sb.raw_buf()->cbytes() + sizeof(craft_exposure_sb_t), rec.sb->image_len);
    RELEASE_ASSERT(state, "CRAFT exposure record of group {} doesn't decode", boost::uuids::to_string(id));
    rec.state = std::move(*state);
    std::lock_guard lk{craft_exposure_mu_};
    auto const [it, added] = craft_exposures_.try_emplace(id, std::move(rec));
    RELEASE_ASSERT(added, "two CRAFT exposure records for group {}", boost::uuids::to_string(id));
}

void HomeBlocksImpl::write_craft_exposure(volume_id_t const& group_id, craft_exposure_rec& rec) {
    auto const image = encode_exposure_state(rec.state);
    rec.sb.create(static_cast< uint32_t >(sizeof(craft_exposure_sb_t) + image.size()));
    rec.sb->group_id = group_id;
    rec.sb->image_len = static_cast< uint32_t >(image.size());
    std::memcpy(rec.sb.raw_buf()->bytes() + sizeof(craft_exposure_sb_t), image.data(), image.size());
    rec.sb.write();
}

void HomeBlocksImpl::on_craft_exposure_commit(volume_id_t const& group_id, int64_t lsn, CraftEntryType type,
                                              sisl::blob const& key, cintrusive< homestore::repl_req_ctx > const& ctx,
                                              bool replaying) {
    auto const entry = parse_exposure_entry(type, key);
    if (!entry) {
        LOGE("group={} lsn={}: {} key malformed ({} bytes), ignored", boost::uuids::to_string(group_id), lsn,
             enum_name(type), key.size());
        complete_proposal(ctx, std::unexpected(make_error_condition(volume_error::INVALID_ENTRY)));
        return;
    }
    bool reconcile = false;
    {
        std::lock_guard lk{craft_exposure_mu_};
        auto& rec = craft_exposures_[group_id];
        auto const applied = apply_exposure_entry(rec.state, lsn, *entry);
        if (applied.changed) {
            write_craft_exposure(group_id, rec);
            LOGI("group={} lsn={}: {} applied, epoch={} client={} endpoints={}", boost::uuids::to_string(group_id), lsn,
                 enum_name(type), rec.state.epoch, rec.state.client.name, rec.state.endpoints.size());
            if (!replaying && craft_handler_) { craft_handler_->on_exposure_changed(group_id, rec.state); }
        }
        // Even an ignored one of this member's: it may have kept an older address than the one last proposed.
        auto const* own = std::get_if< AddEndpointEntry >(&*entry);
        reconcile = (applied.reconcile || (own && own->member == our_uuid())) && !replaying;
    }
    if (reconcile) { trigger_craft_reconcile(group_id); }
    complete_proposal(ctx, ok());
}

std::vector< uint8_t > HomeBlocksImpl::craft_exposure_image(volume_id_t const& group_id) const {
    std::lock_guard lk{craft_exposure_mu_};
    auto const it = craft_exposures_.find(group_id);
    return encode_exposure_state(it == craft_exposures_.end() ? exposure_state{} : it->second.state);
}

void HomeBlocksImpl::adopt_craft_exposure(volume_id_t const& group_id, exposure_state s) {
    std::lock_guard lk{craft_exposure_mu_};
    auto const it = craft_exposures_.find(group_id);
    // Nothing to write for an unexposed state this member has no record of: it is what get_exposure() reports anyway.
    if (it == craft_exposures_.end() ? !s.exposed() : it->second.state == s) { return; }
    auto& rec = it == craft_exposures_.end() ? craft_exposures_[group_id] : it->second;
    rec.state = std::move(s);
    write_craft_exposure(group_id, rec);
    LOGI("group={}: exposure adopted from a snapshot: epoch={} client={} endpoints={}",
         boost::uuids::to_string(group_id), rec.state.epoch, rec.state.client.name, rec.state.endpoints.size());
    if (craft_handler_ && !craft_exposure_replaying_.contains(group_id)) {
        craft_handler_->on_exposure_changed(group_id, rec.state);
    }
}

result< std::pair< volume_handle, shared< CraftReplDev > > >
HomeBlocksImpl::exposure_device(volume_id_t const& id) const {
    if (!is_craft() || is_restricted() || is_shutting_down()) {
        return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    }
    auto vol = get_volume(id);
    if (!vol) { return std::unexpected(make_error_condition(volume_error::UNKNOWN_VOLUME)); }
    auto dev = (*vol)->craft_dev_ref();
    if (!dev) { return std::unexpected(make_error_condition(volume_error::OFFLINE)); }
    return std::pair{std::move(*vol), std::move(dev)};
}

async_result< exposure_state > HomeBlocksImpl::expose_volume(volume_id_t id, exposure_client client) {
    OutstandingRef const ref{*this};
    if (client.name.empty() || !exposure_strings_fit({client.name, client.addr})) {
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    auto const dev = exposure_device(id);
    if (!dev) { co_return std::unexpected(dev.error()); }
    vol_io_guard const guard{dev->first};
    if (auto const r =
            co_await dev->second->propose_exposure(CraftEntryType::AddExposure, serialize_add_exposure(client));
        !r) {
        LOGW("vol={}: exposing it to {} ({}) failed: {}", boost::uuids::to_string(id), client.name, client.addr,
             r.error().message());
        co_return std::unexpected(r.error());
    }
    std::lock_guard lk{craft_exposure_mu_};
    auto const it = craft_exposures_.find(id);
    if (it == craft_exposures_.end() || !it->second.state.exposed()) {
        co_return std::unexpected(std::make_error_condition(std::errc::operation_canceled));
    }
    // Its endpoints carry that client's credentials.
    if (it->second.state.client != client) {
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    }
    co_return it->second.state;
}

async_status HomeBlocksImpl::conceal_volume(volume_id_t id, std::string client_name) {
    OutstandingRef const ref{*this};
    if (!exposure_strings_fit({client_name})) {
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    auto const dev = exposure_device(id);
    if (!dev) { co_return std::unexpected(dev.error()); }
    vol_io_guard const guard{dev->first};
    auto const r =
        co_await dev->second->propose_exposure(CraftEntryType::RemExposure, serialize_rem_exposure(client_name));
    if (!r) {
        LOGW("vol={}: concealing it from '{}' failed: {}", boost::uuids::to_string(id), client_name,
             r.error().message());
        co_return r;
    }
    if (client_name.empty()) { co_return r; }
    std::lock_guard lk{craft_exposure_mu_};
    auto const it = craft_exposures_.find(id);
    if (it != craft_exposures_.end() && it->second.state.exposed() && it->second.state.client.name != client_name) {
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    }
    co_return r;
}

std::optional< exposure_state > HomeBlocksImpl::get_exposure(volume_id_t const& id) const {
    if (!is_craft()) { return std::nullopt; }
    {
        std::lock_guard lk{craft_exposure_mu_};
        if (craft_exposure_replaying_.contains(id)) { return std::nullopt; }
        if (auto const it = craft_exposures_.find(id); it != craft_exposures_.end()) { return it->second.state; }
    }
    if (!homestore::hs()->repl_service().get_repl_dev(id)) { return std::nullopt; }
    return exposure_state{};
}

void HomeBlocksImpl::set_craft_handler(std::shared_ptr< craft_handler > handler) {
    std::vector< volume_id_t > exposed;
    {
        std::lock_guard lk{craft_exposure_mu_};
        craft_handler_ = std::move(handler);
        if (!craft_handler_) { return; }
        {
            auto lg = std::shared_lock(vol_lock_);
            std::lock_guard dlk{craft_destroyed_mu_};
            for (auto const& [id, vol] : vol_map_) {
                if (!vol->is_craft() || vol->is_destroying() || craft_exposure_replaying_.contains(id) ||
                    craft_destroyed_.contains(id)) {
                    continue;
                }
                craft_handler_->on_volume_created(id, vol->info()->name, vol);
            }
        }
        for (auto const& [id, rec] : craft_exposures_) {
            if (craft_exposure_replaying_.contains(id)) { continue; }
            craft_handler_->on_exposure_changed(id, rec.state);
            if (rec.state.exposed()) { exposed.push_back(id); }
        }
    }
    for (auto const& id : exposed) {
        trigger_craft_reconcile(id);
    }
}

void HomeBlocksImpl::notify_craft_volume_created(volume_handle const& vol) {
    std::lock_guard lk{craft_exposure_mu_};
    // Rechecked here, under the lock the teardown's on_volume_removed() is sent under (remove_craft_exposure()), and
    // after which: a group's teardown records it destroyed before that removal (CraftGroupListener::on_destroy()), so a
    // replica announced here is either announced before the removal or not at all. The physical removal of a replica
    // sends no second notification, so one announced after it would stay registered.
    if (vol->is_destroying() || is_craft_destroyed(vol->id())) { return; }
    if (craft_handler_ && !craft_exposure_replaying_.contains(vol->id())) {
        craft_handler_->on_volume_created(vol->id(), vol->info()->name, vol);
    }
}

void HomeBlocksImpl::on_craft_group_listened(volume_id_t const& group_id, bool recovered) {
    std::lock_guard lk{craft_exposure_mu_};
    if (recovered) {
        craft_exposure_replaying_.insert(group_id);
    } else {
        craft_exposure_replaying_.erase(group_id);
    }
}

void HomeBlocksImpl::on_craft_group_replayed(volume_id_t const& group_id) {
    bool reconcile = false;
    {
        std::lock_guard lk{craft_exposure_mu_};
        craft_exposure_replaying_.erase(group_id);
        if (!craft_handler_) { return; }
        if (auto const vol = get_volume(group_id); vol && !(*vol)->is_destroying() && !is_craft_destroyed(group_id)) {
            craft_handler_->on_volume_created(group_id, (*vol)->info()->name, *vol);
        }
        auto const it = craft_exposures_.find(group_id);
        if (it == craft_exposures_.end()) { return; }
        craft_handler_->on_exposure_changed(group_id, it->second.state);
        reconcile = it->second.state.exposed();
    }
    if (reconcile) { trigger_craft_reconcile(group_id); }
}

void HomeBlocksImpl::trigger_craft_reconcile(volume_id_t const& group_id) {
    if (is_shutting_down() || !craft_reconciler_.trigger(group_id)) { return; }
    start_craft_reconcile(group_id);
}

void HomeBlocksImpl::start_craft_reconcile(volume_id_t const& group_id) {
    iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                            [this, group_id, ref = std::make_shared< OutstandingRef >(*this)]() {
                                detail::detach(run_craft_reconcile(group_id, ref));
                            });
}

sisl::async::task< void > HomeBlocksImpl::run_craft_reconcile(volume_id_t group_id,
                                                              [[maybe_unused]] shared< OutstandingRef > ref) {
    if (co_await craft_reconciler_.run_once(group_id)) { start_craft_reconcile(group_id); }
}

sisl::async::task< void > HomeBlocksImpl::reconcile_craft_exposure(volume_id_t group_id) {
    if (is_shutting_down()) { co_return; }
    shared< craft_handler > handler;
    exposure_state s;
    {
        std::lock_guard lk{craft_exposure_mu_};
        auto const it = craft_exposures_.find(group_id);
        if (!craft_handler_ || craft_exposure_replaying_.contains(group_id) || it == craft_exposures_.end() ||
            !it->second.state.exposed()) {
            co_return;
        }
        handler = craft_handler_;
        s = it->second.state;
    }
    auto const vol = get_volume(group_id);
    auto const dev = vol ? (*vol)->craft_dev_ref() : nullptr;
    auto const group_str = boost::uuids::to_string(group_id);
    if (!dev || dev->is_faulted()) {
        LOGD("group={}: no CRAFT device here, or it is faulted: endpoint not published", group_str);
        co_return;
    }
    auto const local = handler->local_endpoint(group_id);
    if (!local) { LOGD("group={}: the frontend has no local endpoint for it: endpoint not published", group_str); }
    auto const ep = endpoint_to_publish(s, our_uuid(), local, [&handler] { return handler->mint_credential(); });
    auto const retry = [this, &group_id](bool again) {
        std::lock_guard lk{craft_exposure_mu_};
        if (again) {
            craft_reconcile_retry_.insert(group_id);
        } else {
            craft_reconcile_retry_.erase(group_id);
        }
    };
    if (!ep) {
        retry(false);
        co_return;
    }
    if (!exposure_strings_fit({ep->host, ep->username, ep->password})) {
        LOGE("group={}: this member's endpoint {}:{} doesn't fit an AddEndpoint", group_str, ep->host, ep->port);
        co_return;
    }
    auto const r =
        co_await dev->propose_exposure(CraftEntryType::AddEndpoint, serialize_add_endpoint(s.epoch, our_uuid(), *ep));
    if (!r) {
        LOGW("group={} epoch={}: this member's endpoint {}:{} wasn't published: {}; tried again in a second", group_str,
             s.epoch, ep->host, ep->port, r.error().message());
    }
    retry(!r);
}

void HomeBlocksImpl::retry_craft_reconciles() {
    std::unordered_set< volume_id_t > due;
    {
        std::lock_guard lk{craft_exposure_mu_};
        due.swap(craft_reconcile_retry_);
    }
    for (auto const& id : due) {
        trigger_craft_reconcile(id);
    }
}

void HomeBlocksImpl::remove_craft_exposure(volume_id_t const& group_id) {
    std::lock_guard lk{craft_exposure_mu_};
    craft_reconcile_retry_.erase(group_id);
    bool const replaying = craft_exposure_replaying_.erase(group_id) > 0;
    if (auto const it = craft_exposures_.find(group_id); it != craft_exposures_.end()) {
        if (it->second.state.exposed() && !replaying && craft_handler_) {
            craft_handler_->on_exposure_changed(group_id, exposure_state{});
        }
        it->second.sb.destroy();
        craft_exposures_.erase(it);
    }
    if (!replaying && craft_handler_) { craft_handler_->on_volume_removed(group_id); }
}

void HomeBlocksImpl::on_craft_snapshot_receive_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    using craft_snapshot::snapshot_receive_sb_t;
    superblk< snapshot_receive_sb_t > sb{craft_snapshot::snapshot_receive_meta_name};
    sb.load(buf, static_cast< homestore::meta_blk* >(cookie));
    // The CRC passed, so a bad header is a format bug: a half-installed partition must not lose its cursor silently.
    RELEASE_ASSERT(sb.size() >= sizeof(snapshot_receive_sb_t) && sb->magic == snapshot_receive_sb_t::k_magic &&
                       sb->version == snapshot_receive_sb_t::k_version &&
                       sb.size() - sizeof(snapshot_receive_sb_t) >= sb->meta_len,
                   "CRAFT snapshot receive record of {} bytes: unknown format", sb.size());
    volume_id_t const id = sb->group_id;
    std::lock_guard lk{craft_snapshot_mu_};
    auto const [it, added] = craft_snapshot_recv_sbs_.try_emplace(id, std::move(sb));
    RELEASE_ASSERT(added, "two CRAFT snapshot receive records for group {}", boost::uuids::to_string(id));
}

namespace {
// The donor's pins after the meta in a receive record: this tag, their count, then each pin's fields. The record's
// version stays: an older record has none (or the meta blk's zero padding), which reads as no pins.
constexpr uint32_t k_recv_pins_tag = 0x534e4950; // "PINS" little-endian
constexpr size_t k_recv_pin_bytes = sizeof(int64_t) + sizeof(uint32_t) + sizeof(int64_t) + sizeof(int64_t);

std::vector< uint8_t > encode_recv_pins(std::optional< std::vector< craft_snapshot::snapshot_pin > > const& pins) {
    if (!pins) return {};
    std::vector< uint8_t > out(2 * sizeof(uint32_t) + pins->size() * k_recv_pin_bytes);
    size_t off = 0;
    auto const put = [&out, &off](auto v) {
        std::memcpy(out.data() + off, &v, sizeof(v));
        off += sizeof(v);
    };
    put(k_recv_pins_tag);
    put(static_cast< uint32_t >(pins->size()));
    for (auto const& p : *pins) {
        put(p.raft_idx);
        put(p.digest);
        put(p.w);
        put(p.entry);
    }
    return out;
}

std::optional< std::vector< craft_snapshot::snapshot_pin > > decode_recv_pins(uint8_t const* buf, size_t len) {
    uint32_t tag{0};
    uint32_t count{0};
    if (len < 2 * sizeof(uint32_t)) return std::nullopt;
    std::memcpy(&tag, buf, sizeof(tag));
    std::memcpy(&count, buf + sizeof(tag), sizeof(count));
    if (tag != k_recv_pins_tag || (len - 2 * sizeof(uint32_t)) / k_recv_pin_bytes < count) return std::nullopt;
    std::vector< craft_snapshot::snapshot_pin > pins(count);
    size_t off = 2 * sizeof(uint32_t);
    auto const get = [buf, &off](auto& v) {
        std::memcpy(&v, buf + off, sizeof(v));
        off += sizeof(v);
    };
    for (auto& p : pins) {
        get(p.raft_idx);
        get(p.digest);
        get(p.w);
        get(p.entry);
    }
    return pins;
}
} // namespace

void HomeBlocksImpl::save_craft_snapshot_receive(craft_snapshot_receive const& rec) {
    using craft_snapshot::snapshot_receive_sb_t;
    auto const pins = encode_recv_pins(rec.pins);
    std::lock_guard lk{craft_snapshot_mu_};
    auto [it, added] = craft_snapshot_recv_sbs_.try_emplace(
        rec.hdr.group_id, superblk< snapshot_receive_sb_t >{craft_snapshot::snapshot_receive_meta_name});
    auto& sb = it->second;
    sb.create(static_cast< uint32_t >(sizeof(snapshot_receive_sb_t) + rec.meta.size() + pins.size()));
    *sb.get() = rec.hdr;
    sb->meta_len = static_cast< uint32_t >(rec.meta.size());
    auto* const tail = sb.raw_buf()->bytes() + sizeof(snapshot_receive_sb_t);
    std::memcpy(tail, rec.meta.data(), rec.meta.size());
    if (!pins.empty()) std::memcpy(tail + rec.meta.size(), pins.data(), pins.size());
    sb.write();
}

std::optional< HomeBlocksImpl::craft_snapshot_receive >
HomeBlocksImpl::craft_snapshot_receive_record(volume_id_t const& group) {
    std::lock_guard lk{craft_snapshot_mu_};
    auto const it = craft_snapshot_recv_sbs_.find(group);
    if (it == craft_snapshot_recv_sbs_.end()) { return std::nullopt; }
    auto& sb = it->second;
    auto const buf = sb.raw_buf(); // may be longer than the record: rounded up to the meta blk alignment
    auto const* const tail = buf->cbytes() + sizeof(craft_snapshot::snapshot_receive_sb_t);
    size_t const rest = buf->size() - sizeof(craft_snapshot::snapshot_receive_sb_t);
    craft_snapshot_receive rec{.hdr = *sb.get(), .meta = std::vector< uint8_t >(tail, tail + sb->meta_len)};
    if (rest > sb->meta_len) rec.pins = decode_recv_pins(tail + sb->meta_len, rest - sb->meta_len);
    return rec;
}

void HomeBlocksImpl::hold_pending_snapshot_install(volume_id_t const& group, CraftReplDev& dev) {
    if (dev.snapshot_installing() || dev.is_faulted()) return;
    auto const rec = craft_snapshot_receive_record(group);
    if (!rec || rec->hdr.completed || rec->hdr.next_region != craft_snapshot::snapshot_receive_sb_t::k_volume_pending) {
        return;
    }
    LOGW("vol={}: created for a snapshot install that hadn't begun: held behind the barrier until it does",
         boost::uuids::to_string(group));
    dev.hold_new_replica_for_install();
}

bool HomeBlocksImpl::has_craft_snapshot_receive(volume_id_t const& group) {
    std::lock_guard lk{craft_snapshot_mu_};
    return craft_snapshot_recv_sbs_.contains(group);
}

HomeBlocksImpl::craft_receive_lock::craft_receive_lock(HomeBlocksImpl& hb, volume_id_t const& group) :
        hb_{hb}, group_{group} {
    {
        std::lock_guard lk{hb_.craft_snapshot_mu_};
        auto& mu = hb_.craft_receive_mus_[group_];
        if (!mu) mu = std::make_shared< std::mutex >();
        mu_ = mu; // counted before the wait, so a holder letting go meanwhile keeps the entry
    }
    mu_->lock();
}

HomeBlocksImpl::craft_receive_lock::~craft_receive_lock() {
    mu_->unlock();
    std::lock_guard lk{hb_.craft_snapshot_mu_};
    mu_.reset();
    // Only the registry's count left: nobody holds or waits for it.
    if (auto it = hb_.craft_receive_mus_.find(group_);
        it != hb_.craft_receive_mus_.end() && it->second.use_count() == 1)
        hb_.craft_receive_mus_.erase(it);
}

void HomeBlocksImpl::finish_received_snapshot_installs() {
    struct todo {
        volume_id_t group;
        craft_snapshot_receive rec;
        craft_snapshot::snapshot_meta meta;
    };
    std::vector< todo > todos;
    std::vector< volume_id_t > groups;
    {
        std::lock_guard lk{craft_snapshot_mu_};
        for (auto const& [group, sb] : craft_snapshot_recv_sbs_)
            groups.push_back(group);
    }
    for (auto const& group : groups) {
        auto rec = craft_snapshot_receive_record(group);
        auto const snap = craft_snapshot(group);
        // Only a snapshot nuraft has as installed: any other it sends again, and the receiver resumes it.
        if (!rec || !snap || snap->lsn < rec->hdr.raft_idx) continue;
        auto obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
        if (!obj || !std::holds_alternative< craft_snapshot::snapshot_meta >(*obj)) continue;
        auto meta = std::get< craft_snapshot::snapshot_meta >(std::move(*obj));
        // Every region and the trailer received, as the listener's received_all() checks: a newer snapshot nuraft
        // has can pass the check above while this one still lacks its trailer, which bounds the fuzzy regions.
        bool const all = rec->hdr.completed ||
            (rec->hdr.next_region != craft_snapshot::snapshot_receive_sb_t::k_volume_pending &&
             (rec->hdr.control_only ||
              (rec->hdr.next_region > meta.region_count &&
               rec->hdr.w_hi != craft_snapshot::snapshot_receive_sb_t::k_no_trailer)));
        if (!all) continue;
        todos.push_back(todo{.group = group, .rec = std::move(*rec), .meta = std::move(meta)});
    }
    if (todos.empty()) return;
    auto hold = hold_off_shutdown();
    if (!hold) return;
    // Off this thread, and only once HomeBlocks' start has ended: the completion checkpoints, which fails while
    // HomeStore initializes, and the volume may not be loaded nor its device published yet. Tried again until it
    // completes, or until shutdown: the replica stays behind its barrier meanwhile.
    // Each pass tries every group still pending, so one that can't complete yet (or ever: a device that won't come)
    // doesn't hold back the others.
    std::thread([this, hold = std::move(hold), todos = std::move(todos)]() mutable {
        for (auto delay = std::chrono::milliseconds{100};;
             delay = std::min(delay * 2, std::chrono::milliseconds{5000})) {
            if (is_shutting_down()) return;
            std::erase_if(todos,
                          [this](todo const& t) { return finish_received_snapshot_install(t.group, t.rec, t.meta); });
            if (todos.empty()) return;
            std::this_thread::sleep_for(delay);
        }
    }).detach();
}

bool HomeBlocksImpl::finish_received_snapshot_install(volume_id_t const& group, craft_snapshot_receive const& rec,
                                                      craft_snapshot::snapshot_meta const& meta) {
    auto const id = boost::uuids::to_string(group);
    if (!recovery_done_.load()) return false;
    auto const vol = get_volume(group);
    if (!vol) return true; // gone (deleted): nothing to complete
    // Counted on the volume, as an op is: its destroy waits for this, or is seen here.
    vol_io_guard const guard{*vol};
    if ((*vol)->is_destroying()) return true;
    auto const dev = (*vol)->craft_dev_ref();
    if (!dev) {
        if (!(*vol)->craft_unreplayed()) return false; // not published yet
        // Its journal never replayed: the partition is faulted for good, and no device will come.
        LOGW(
            "group={}: the snapshot at raft lsn {} was received, but its replica faulted at the restart: not completed",
            id, rec.hdr.raft_idx);
        return true;
    }
    // Published but faulted (its recovery failed after): it refuses to persist, so the completion could never succeed.
    // Given up as for a journal that never replayed, rather than retried until shutdown.
    if (dev->is_faulted()) {
        LOGW("group={}: the snapshot at raft lsn {} was received, but its replica is faulted: not completed", id,
             rec.hdr.raft_idx);
        return true;
    }
    // Under the group's receive lock, against the record as it is now: a newer snapshot's receive may have begun
    // since (it saves its own record), and that install is the listener's.
    craft_receive_lock const receiving{*this, group};
    auto const now = craft_snapshot_receive_record(group);
    if (!now || std::memcmp(&now->hdr, &rec.hdr, sizeof(rec.hdr)) != 0 || now->meta != rec.meta) {
        LOGI("group={}: the receive of the snapshot at raft lsn {} changed since the restart: left to the listener", id,
             rec.hdr.raft_idx);
        return true;
    }
    if (!rec.hdr.completed) {
        // Completed only behind the barrier saved for this snapshot. With none up, the replica completed it durably
        // (only a completion lifts a saved barrier) and the crash came before the record was marked; with another's up,
        // a later install saved its barrier and the crash came before it replaced this record. Either way the record
        // is stale: removed, as completing it again would rebase the replica on this older snapshot's W. The later
        // install's snapshot isn't one nuraft has as installed, so it is sent again, and its receive saves its record.
        auto const barrier = dev->install_raft_idx();
        if (!dev->snapshot_installing() || barrier != rec.hdr.raft_idx) {
            LOGW("group={}: the receive record of the snapshot at raft lsn {} is stale ({}): removed", id,
                 rec.hdr.raft_idx,
                 dev->snapshot_installing() ? fmt::format("the barrier is the snapshot at raft lsn {}'s", barrier)
                                            : std::string{"the replica completed it"});
            remove_craft_snapshot_receive(group);
            return true;
        }
        if (auto r = dev->complete_snapshot_install(meta, rec.hdr.w_hi, rec.hdr.p, rec.hdr.control_only != 0, rec.pins);
            !r) {
            LOGW("group={}: completing the snapshot at raft lsn {} after the restart failed ({}): tried again", id,
                 rec.hdr.raft_idx, r.error().message());
            return false;
        }
        COUNTER_INCREMENT(metrics_, craft_snapshot_installs, 1);
        LOGI("group={}: the snapshot at raft lsn {} completed after the restart", id, rec.hdr.raft_idx);
    } else {
        LOGI("group={}: the snapshot at raft lsn {} completed before the restart: its receive record removed", id,
             rec.hdr.raft_idx);
    }
    remove_craft_snapshot_receive(group);
    return true;
}

void HomeBlocksImpl::remove_craft_snapshot_receive(volume_id_t const& group) {
    std::lock_guard lk{craft_snapshot_mu_};
    if (auto it = craft_snapshot_recv_sbs_.find(group); it != craft_snapshot_recv_sbs_.end()) {
        it->second.destroy();
        craft_snapshot_recv_sbs_.erase(it);
    }
}

shared< hs_index_table_t > HomeBlocksImpl::recover_index_table(homestore::superblk< homestore::index_table_sb >&& sb) {
    auto pid_str = boost::uuids::to_string(sb->parent_uuid); // parent_uuid is the volume id
    {
        auto lg = std::scoped_lock(index_lock_);
        index_cfg_t cfg(homestore::hs()->index_service().node_size());
        cfg.m_leaf_node_type = btree_leaf_node_type;
        cfg.m_int_node_type = btree_int_node_type;

        LOGI("Recovering index table for  index_uuid: {}, parent_uuid: {}", boost::uuids::to_string(sb->uuid), pid_str);
        std::vector< chunk_num_t > chunk_ids(sb->get_chunk_ids(), sb->get_chunk_ids() + sb->index_num_chunks);
        // Chunks it fails to claim stay in the free pool, where startup resets them as unowned: never continue
        bool success = index_chunk_selector_->recover_chunks(sb->ordinal, sb->pdev_id, sb->max_size_bytes, chunk_ids);
        RELEASE_ASSERT(success, "Failed to recover chunks for index table index_uuid: {}, parent_uuid: {} ordinal: {}",
                       boost::uuids::to_string(sb->uuid), pid_str, sb->ordinal);
        // The table holds its ordinal from here on, whether or not a volume comes to take it: a volume given the
        // ordinal anew would get the table's chunks.
        ordinal_reserver_->reserve(sb->ordinal);
        uint64_t const ordinal = sb->ordinal;
        auto tbl = std::make_shared< VolumeIndexTable >(std::move(sb), cfg);
        idx_tbl_map_.emplace(pid_str, std::pair{tbl, ordinal});
        return tbl->index_table();
    }
}

//
// The reason create volume needs a ref_cnt:
// 1. if graceful shutdow is received and visited volume map and check there is no volume being created.
// 2. after graceful shutdown release the vol map lock, create volume arrives and successfully take the vol map lock,
// 3. now we have a race that allow create volume to go through and graceful shutdown also happen in parallel which will
// cause crash;
//
async_result< volume_handle > HomeBlocksImpl::create_volume(volume_info vol_info) {
    // Counted before anything else and released on every exit: a shutdown either waits for this create or is seen by
    // it below, before it touches HomeStore.
    struct CreateRef {
        HomeBlocksImpl& hb;
        ~CreateRef() { hb.dec_ref(); }
    };
    inc_ref();
    CreateRef const ref{*this};
    if (is_restricted()) {
        LOGE("Can't serve volume create, System is in restricted mode.");
        co_return std::unexpected(std::errc::operation_not_supported);
    }
    if (is_shutting_down()) {
        LOGE("Can't serve volume create, system is shutting down.");
        co_return std::unexpected(std::errc::operation_not_supported);
    }
    if (is_craft()) { co_return co_await create_craft_volume(std::move(vol_info)); }
    if (vol_info.repl_mode != replication_mode::DISABLED) {
        LOGE("vol={}: a CRAFT volume needs an instance in CRAFT mode", boost::uuids::to_string(vol_info.id));
        co_return std::unexpected(std::errc::not_supported);
    }

    auto id = vol_info.id;

    LOGI("[vol={}] is of capacity [{}B]", boost::uuids::to_string(id), vol_info.size_bytes);

    {
        auto lg = std::shared_lock(vol_lock_);
        vol_info.ordinal = ordinal_reserver_->reserve();
        if (vol_info.ordinal >= MAX_NUM_VOLUMES) {
            LOGE("No space to create volume with id: {}", boost::uuids::to_string(id));
            co_return std::unexpected(volume_error::INTERNAL_ERROR);
        }

        if (auto it = vol_map_.find(id); it != vol_map_.end()) {
            LOGW("create_volume with input id: {} already exists,", boost::uuids::to_string(id));
            co_return std::unexpected(std::errc::invalid_argument);
        }
    }

    auto vol_ptr = volume::make_volume(std::move(vol_info), volume_chunk_selector_, index_chunk_selector_);
    if (vol_ptr) {
        auto lg = std::scoped_lock(vol_lock_);
        vol_map_.emplace(std::make_pair(id, vol_ptr));
        LOGW("create_volume with input id: {} ordinal: {} ", boost::uuids::to_string(id), vol_ptr->info()->ordinal);
    } else {
        LOGE("failed to create volume with id: {}", boost::uuids::to_string(id));
        co_return std::unexpected(volume_error::INTERNAL_ERROR);
    }

    co_return vol_ptr;
}

// A CRAFT volume in logs: its id, then its name, the partition ID.
static std::string craft_vol_str(volume_info const& info) {
    return fmt::format("{} ({})", boost::uuids::to_string(info.id), info.name);
}

// CRAFT create on the member that receives it: forms the partition's RAFT group with every member, then replicates the
// volume itself through the group's first entry, CreateVolume. Returns once that entry committed and this member
// created its replica; the other members create theirs as they apply it.
async_result< volume_handle > HomeBlocksImpl::create_craft_volume(volume_info info) {
    if (auto const valid = validate_craft_volume(info); !valid) { co_return std::unexpected(valid.error()); }
    auto const id = info.id;
    auto const vol_str = craft_vol_str(info);
    // Looked up before taking vol_lock_, so this never calls into HomeStore while holding it. So are the group's
    // members, which a retry must name: asked only of a group not going away, whose RAFT server a reaped one has lost.
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    std::vector< peer_id_t > group_members;
    if (group && !is_going_away(**group)) { group_members = (*group)->get_replication_quorum(); }
    std::sort(group_members.begin(), group_members.end());
    {
        auto lg = std::scoped_lock(vol_lock_);
        // A create of this volume still in flight here decides it, even once its replica exists: it may yet time out
        // and roll the group back. So does its CreateVolume, while it applies here: the create waits for neither.
        if (creating_vols_.contains(id)) { co_return std::unexpected(std::errc::operation_in_progress); }
        if (auto it = vol_map_.find(id); it != vol_map_.end()) {
            // A replica whose group is gone or going is removed with it: e.g. a failed create whose CreateVolume still
            // committed before its rollback's destroy. So may one whose create's rollback here hasn't applied here yet
            // (its DeleteVolume may still delete the group). Not a volume to hand back, whatever its parameters.
            if (it->second->is_destroying() || (it->second->is_craft() && (!group || is_going_away(**group))) ||
                unfinished_deletes_.contains(id)) {
                LOGE("vol={}: its previous replica is still being removed", vol_str);
                co_return std::unexpected(std::errc::operation_in_progress);
            }
            // A retry of a create that already succeeded here, its members in any order: the volume doesn't keep them
            // (one loaded at a restart has none), its group does.
            auto const& existing = *it->second->info();
            auto members = info.members;
            std::sort(members.begin(), members.end());
            if (it->second->is_craft() && existing.size_bytes == info.size_bytes &&
                existing.page_size == info.page_size && existing.name == info.name && members == group_members) {
                co_return it->second;
            }
            LOGE("vol={}: already exists with different parameters: {}, its group has {} members; asked {}", vol_str,
                 existing.to_string(), group_members.size(), info.to_string());
            co_return std::unexpected(std::errc::invalid_argument);
        }
        creating_vols_.insert(id);
    }

    // Group formation blocks this thread until the election and every member's join are done, and HomeStore drives
    // it with sync_get: it must never run on a reactor. A thread of its own is safe whatever thread the caller is on.
    auto done = std::make_shared< sisl::async::value_awaitable< result< volume_handle > > >();
    std::thread([self = shared_from_this(), info = std::move(info), done]() mutable {
        done->complete(self->form_craft_volume(std::move(info)));
    }).detach();
    auto ret = co_await *done;

    {
        auto lg = std::scoped_lock(vol_lock_);
        creating_vols_.erase(creating_vols_.find(id));
    }
    // An election while it ran was dropped (creating_vols_), so leadership is checked again either way, because each
    // outcome has its own follow-up. Failed, it leaves no replica here while the group may live on (a create retried
    // on a member without one): whether to hand leadership off. Succeeded, the replica is published: a login the
    // previous leader left unfinished elsewhere must still be ended (CraftReplDev::on_become_leader()).
    on_craft_group_leader(id);
    co_return ret;
}

status HomeBlocksImpl::validate_craft_volume(volume_info const& info) const {
    auto const vol_str = craft_vol_str(info);
    if (info.repl_mode != replication_mode::CRAFT) {
        LOGE("vol={}: an instance in CRAFT mode only creates CRAFT volumes", vol_str);
        return std::unexpected(std::errc::invalid_argument);
    }
    auto members = info.members;
    std::sort(members.begin(), members.end());
    if (members.empty() || members.size() > std::numeric_limits< uint16_t >::max() ||
        std::adjacent_find(members.begin(), members.end()) != members.end() ||
        !std::binary_search(members.begin(), members.end(), our_uuid())) {
        LOGE("vol={}: members must be distinct and include this node {}; got {}", vol_str,
             boost::uuids::to_string(our_uuid()), info.members.size());
        return std::unexpected(std::errc::invalid_argument);
    }
    // CraftReplDev writes and checksums one page per HomeStore data block, whose size is the node's.
    if (info.page_size != DATA_BLK_SIZE) {
        LOGE("vol={}: page size {} is not this node's data block size {}", vol_str, info.page_size, DATA_BLK_SIZE);
        return std::unexpected(std::errc::invalid_argument);
    }
    // CRAFT IO is whole pages within the volume: a partial last page could never be written or read.
    if (info.size_bytes == 0 || info.size_bytes % info.page_size != 0) {
        LOGE("vol={}: size {} is not a positive multiple of the page size {}", vol_str, info.size_bytes,
             info.page_size);
        return std::unexpected(std::errc::invalid_argument);
    }
    // The whole name must come back from the superblock, which keeps it as a C string: a retry, also after a restart,
    // is matched against the stored one.
    if (info.name.size() > volume::MAX_NAME_LEN || info.name.find('\0') != std::string::npos) {
        LOGE("vol={}: invalid name of {} bytes (at most {}, without NUL)", vol_str, info.name.size(),
             volume::MAX_NAME_LEN);
        return std::unexpected(std::errc::invalid_argument);
    }
    // The id is the name's: a create of the same partition, on any member, forms the same group.
    if (auto const name_id = craft_volume_id(info.name); info.id != name_id) {
        LOGE("vol={}: the id is not its name's, {}", vol_str, boost::uuids::to_string(name_id));
        return std::unexpected(std::errc::invalid_argument);
    }
    return ok();
}

static std::vector< uint8_t > create_volume_key(volume_info const& info) {
    std::vector< uint8_t > key(create_volume_key_size(info.members.size(), info.name.size()));
    serialize_create_volume(key.data(), info);
    return key;
}

// Fails the create waiting under `request_id` with the proposal's final error (final_proposal_error()). Success needs
// nothing more: the entry's commit here completes the request.
static sisl::async::task< void > fail_create_on_propose_error(homestore::async_status proposed, volume_id_t id,
                                                              uint64_t request_id) {
    auto const r = co_await std::move(proposed);
    if (r) co_return;
    if (auto const err = final_proposal_error(r.error())) {
        create_volume_ctx::complete(proposal_waiters().take(id, request_id), std::unexpected(*err));
    }
}

// Hands propose()'s answer to the thread waiting for it.
static sisl::async::task< void > answer_proposal(homestore::async_status proposed,
                                                 shared< std::promise< status > > answer) {
    answer->set_value(co_await std::move(proposed));
}

// A DeleteVolume proposal's outcome, and whether its entry may still commit: proposed, and its wait ended (deadline,
// shutdown) before propose() answered, or propose() failed with other than HomeStore's refusals before it appends
// (final_proposal_error()). Any other failure is final, nothing proposed included.
struct delete_outcome {
    status st;
    bool open{false};
};

// Proposes DeleteVolume to `group` and waits, at most `timeout` (none: no deadline; zero: nothing is proposed), for
// propose()'s answer, which is the delete's: OK once the entry committed when this member leads (HomeStore applies it
// within the commit, so this member has left the group), or once the leader accepted it when forwarded. A forwarded
// entry its leader loses before committing leaves the partition whole, for the reconcile (partition_ids() then
// purge_volume()) to clear, as any delete that fails. A group without a leader, or on its way out, is refused at once
// (NOT_LEADER, SERVER_IS_LEAVING). propose() has no deadline of its own (NuRaft's async handler has no client request
// timeout), nor a hook for `stopping` (a shutdown), which ends the wait as the deadline does: both are polled for.
// Blocks: never on a reactor.
static delete_outcome propose_delete(shared< homestore::repl_dev > const& group,
                                     std::function< bool() > const& stopping,
                                     std::optional< std::chrono::milliseconds > const timeout) {
    auto const timed_out = std::unexpected(std::make_error_condition(std::errc::timed_out));
    if (stopping() || (timeout && timeout->count() == 0)) { return {timed_out}; }
    auto const deadline = std::chrono::steady_clock::now() + timeout.value_or(std::chrono::milliseconds{0});
    auto const answer = std::make_shared< std::promise< status > >();
    auto answered = answer->get_future();
    DeleteVolumePayload key{DeleteVolumePayload::VERSION};
    // No request id: nothing waits on its apply.
    auto const msg = make_craft_message(CraftEntryType::DeleteVolume, 0,
                                        sisl::blob{reinterpret_cast< uint8_t* >(&key), sizeof(key)});
    detail::detach(
        answer_proposal(group->propose(sisl::blob{msg.data(), static_cast< uint32_t >(msg.size())}), answer));
    for (auto const poll = std::chrono::milliseconds(100);;) {
        auto const now = std::chrono::steady_clock::now();
        if (answered.wait_until(timeout ? std::min(deadline, now + poll) : now + poll) == std::future_status::ready) {
            break;
        }
        if (stopping() || (timeout && std::chrono::steady_clock::now() >= deadline)) { return {timed_out, true}; }
    }
    auto const st = answered.get();
    if (st) { return {st}; }
    if (auto const err = final_proposal_error(st.error())) { return {std::unexpected(*err)}; }
    return {timed_out, true};
}

result< volume_handle > HomeBlocksImpl::form_craft_volume(volume_info info) {
    auto const id = info.id;
    auto const vol_str = craft_vol_str(info);

    // A group of this volume is already here, without a replica of it here: an earlier one still being destroyed (e.g.
    // by a failed create's rollback), or one an earlier create formed that didn't finish on this member (this node
    // crashed before its rollback, or its local create failed). This create neither proposes into it, since the
    // definition and members of what it committed aren't known here, nor destroys it, since other members may hold
    // replicas: its destroy, or the partition's cleanup, comes first. (create_repl_dev would also hand a group being
    // destroyed back as if formed.)
    bool check = true;
#ifdef _PRERELEASE
    // Stands for a group that a peer's join installs right after this check.
    if (iomgr_flip::instance()->test_flip("craft_create_volume_skip_group_check")) { check = false; }
#endif
    if (auto const old = homestore::hs()->repl_service().get_repl_dev(id); check && old) {
        LOGE("vol={}: a RAFT group of this volume is already here ({}): not one this create forms", vol_str,
             is_going_away(**old) ? "being destroyed" : "without a replica here");
        return std::unexpected(std::errc::operation_in_progress);
    }

    // 1. Form the group: this node creates it, wins its first election, then adds every other member. A peer's join can
    // still install a group of this volume first: create_repl_dev then hands that one back, or fails waiting to lead
    // it. Only a group this call made is proposed into or rolled back.
    std::set< homestore::replica_id_t > const members(info.members.begin(), info.members.end());
    craft_group_forming forming{.id = id};
    forming_ = &forming;
    auto rd = detail::sync_get(homestore::hs()->repl_service().create_repl_dev(id, members));
    forming_ = nullptr;
    if (!forming.made && (rd || homestore::hs()->repl_service().get_repl_dev(id))) {
        LOGE("vol={}: a RAFT group of this volume was installed meanwhile: not one this create forms", vol_str);
        return std::unexpected(std::errc::operation_in_progress);
    }
    if (!rd) {
        LOGE("vol={}: failed to form its RAFT group: {}", vol_str, rd.error().message());
        if (forming.made) { remove_craft_group(id); }
        return std::unexpected(rd.error());
    }
    auto const& group = *rd;

    // create_repl_dev returns once the RAFT layer reports this node as the group's leader. For a group id used before
    // in this process (a create retried after its group was destroyed), that layer still holds the old group's leader
    // flag, so it may not have waited: wait for a leader, which a proposal from any member reaches. The election and
    // the commit share one deadline.
    auto const deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(HB_DYNAMIC_CONFIG(craft_create_volume_timeout_ms));
    while (group->get_leader_id().is_nil() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

#ifdef _PRERELEASE
    // Holds the create between forming its group and proposing CreateVolume, for a test to act meanwhile.
    if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_create_volume_delay_ms")) {
        std::this_thread::sleep_for(std::chrono::milliseconds{*ms});
    }
#endif
    // 2. Replicate the volume itself: every member creates its replica when this entry commits.
    auto ctx = intrusive< create_volume_ctx >{new create_volume_ctx()};
    auto applied = ctx->done_.get_future();
    bool propose = !group->get_leader_id().is_nil();
    if (!propose) {
        LOGE("vol={}: its RAFT group elected no leader in time, CreateVolume not proposed", vol_str);
        ctx->complete(std::unexpected(std::errc::timed_out));
    }
#ifdef _PRERELEASE
    if (propose && iomgr_flip::instance()->test_flip("craft_create_volume_propose_error")) {
        LOGI("vol={}: flip craft_create_volume_propose_error set, CreateVolume not proposed", vol_str);
        ctx->complete(std::unexpected(std::errc::io_error));
        propose = false;
    }
#endif
    uint64_t request_id = 0;
    if (propose) {
        request_id = proposal_waiters().add(id, ctx);
        auto key = create_volume_key(info);
        auto const msg = make_craft_message(CraftEntryType::CreateVolume, request_id,
                                            sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
        detail::detach(fail_create_on_propose_error(
            group->propose(sisl::blob{msg.data(), static_cast< uint32_t >(msg.size())}), id, request_id));
    }

    status st = std::unexpected(std::make_error_condition(std::errc::timed_out));
    if (applied.wait_until(deadline) == std::future_status::ready) { st = applied.get(); }
    proposal_waiters().take(id, request_id);
    if (!st) {
        LOGE("vol={}: CreateVolume did not commit and apply here: {}", vol_str, st.error().message());
        bool rollback = true;
#ifdef _PRERELEASE
        // Stands for a receiver that crashed before its rollback: the group outlives the create.
        if (iomgr_flip::instance()->test_flip("craft_create_volume_no_rollback")) { rollback = false; }
#endif
        // The rollback's DeleteVolume may apply here only later (forwarded, or timed out), after a CreateVolume that
        // applies here late: until the group goes (on_craft_group_destroyed), a retry here doesn't hand that replica
        // back. Still in flight here, this create keeps retries out until then.
        if (rollback) {
            mark_unfinished_delete(id);
            if (!remove_craft_group(id)) { unmark_unfinished_delete(id); }
        }
        return std::unexpected(st.error());
    }
    LOGI("vol={}: created, RAFT group formed with {} members", vol_str, info.members.size());
    return get_volume(id);
}

// Rolls a failed create back: deletes the partition through its group (DeleteVolume), so every member that joined the
// group leaves it, whichever member the create ran on: with forwarding, a create proposes from a member that doesn't
// lead too, where HomeStore's own destroy would fail NOT_LEADER. A member that already created its replica removes it
// as the group is reaped (on_craft_group_left()). Bounded: without a quorum the entry can't commit, and the group
// stays. Returns whether its DeleteVolume may delete the group without having applied here yet: accepted by the leader
// (forwarded), or still able to commit.
bool HomeBlocksImpl::remove_craft_group(volume_id_t const& id) {
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    if (!group || is_going_away(**group)) { return false; } // gone, or already on its way out
    // Bounded by the create's deadline as well, so never without one: the create waits for its rollback, also without a
    // proposal deadline. A create deadline of 0 (the create gave up at once) leaves the rollback no time: nothing is
    // proposed.
    auto const propose_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
    auto const create_ms = HB_DYNAMIC_CONFIG(craft_create_volume_timeout_ms);
    auto const timeout = std::chrono::milliseconds{propose_ms == 0 ? create_ms : std::min(propose_ms, create_ms)};
    auto const [st, open] = propose_delete(*group, [this] { return is_shutting_down(); }, timeout);
    // Left here already (this member leads, so it applied the entry within its commit), or failed while another delete
    // of the group applied here: the group goes all the same, and its stage keeps a retry out until then.
    if (is_going_away(**group)) { return false; }
    if (st) { return true; }
    LOGE("vol={}: failed to delete its RAFT group: {}", boost::uuids::to_string(id), st.error().message());
    COUNTER_INCREMENT(metrics_, craft_partition_teardowns_failed, 1);
    return open;
}

// OM places a volume by its own books, which miss what only this node knows, such as space a destroyed volume hasn't
// given back yet. Checked as allocate_init_chunks() will: the volume's chunks on one device, for the data and for the
// index. A warning only: the create commits anyway, and a member whose local create then fails stays without a replica
// (craft_groups_without_replica), which a partition move replaces.
void HomeBlocksImpl::warn_if_create_wont_fit(int64_t lsn, sisl::blob const& key) {
    if (!volume_chunk_selector_ || !index_chunk_selector_) return;
    auto const info = parse_create_volume(key);
    // Already here, or malformed (its commit refuses it): a zero page size would divide below.
    if (!info || get_volume(info->id) || !validate_craft_volume(*info)) return;
    auto const data = volume_chunk_selector_->room_for(info->size_bytes);
    auto const index = index_chunk_selector_->room_for(volume::index_size_for(info->size_bytes, info->page_size));
    if (data.needed <= data.most_free && index.needed <= index.most_free) return;
    LOGW(
        "vol={} lsn={}: may not fit here: needs {} data chunk(s) on one device (at most {} free) and {} index chunk(s) "
        "(at most {} free) -- its local create may fail",
        craft_vol_str(*info), lsn, data.needed, data.most_free, index.needed, index.most_free);
}

void HomeBlocksImpl::on_create_volume_commit(int64_t lsn, sisl::blob const& key,
                                             cintrusive< homestore::repl_req_ctx > const& ctx, bool replaying) {
    auto entry = parse_create_volume(key);
    if (!entry) {
        LOGE("lsn={}: malformed CreateVolume entry ({} bytes), ignored", lsn, key.size());
        create_volume_ctx::complete(ctx, std::unexpected(volume_error::INVALID_ENTRY));
        return;
    }
    auto const vol_str = craft_vol_str(*entry);
    // A member the CreateVolume doesn't list joined the group after it (a replacement, Case 7): it applies the create
    // from the group's log, empty, so it is a joiner, as one that gets its replica from a snapshot is. Applying the
    // group's log makes it a member, though not yet in the configuration the log has reached here (nuraft applies the
    // configuration entries in log order, and the one adding this member comes later): it counts itself in.
    bool joiner = false;
    if (!entry->members.empty() && std::ranges::find(entry->members, our_uuid()) == entry->members.end()) {
        LOGI("vol={} lsn={}: not among its members, applying its group's log: this replica is a joiner", vol_str, lsn);
        entry->members.push_back(our_uuid());
        joiner = true;
    }
    // Held to the rules its proposer applied, this node a member included: the entry is log data, and a page size
    // this node can't serve (zero, say) would get as far as the index sizing.
    if (auto const valid = validate_craft_volume(*entry); !valid) {
        LOGE("vol={} lsn={}: CreateVolume refused here, ignored", vol_str, lsn);
        create_volume_ctx::complete(ctx, std::unexpected(valid.error()));
        return;
    }
    if (auto vol = get_volume(entry->id)) {
        if ((*vol)->is_destroying()) {
            // An earlier replica of the same volume, its group destroyed, is still being removed here.
            LOGE("vol={} lsn={}: its previous replica is still being removed, CreateVolume fails here", vol_str, lsn);
            create_volume_ctx::complete(ctx, std::unexpected(std::errc::operation_in_progress));
            return;
        }
        // Already applied here: a replay, or a commit re-delivered after a restart.
        create_volume_ctx::complete(ctx, ok());
        return;
    }
    if (replaying) {
        // Replay re-applies entries that committed before the restart. Its volume superblock is written before the
        // commit completes, so a missing one means the create failed here back then. Leave it failed: a journal (a
        // logdev) must not be created while the log store service replays.
        LOGW("vol={} lsn={}: CreateVolume failed here before the restart, not retried by the replay", vol_str, lsn);
        return;
    }

    // Counted like a create, so a shutdown either waits for this apply or is seen by it: a replica made while HomeStore
    // shuts down would itself never be shut down.
    inc_ref();
    status st = std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    auto const id = entry->id;
    // A member that left the group already (a purge here, or a DeleteVolume ahead of this entry) is out of it: no
    // replica to make for the reaper to remove. One that leaves while this apply runs removes the replica with the
    // group. The group is looked up before vol_lock_: never call into HomeStore holding it.
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    if (is_shutting_down()) {
        LOGW("vol={} lsn={}: HomeBlocks is shutting down, no replica created here", vol_str, lsn);
    } else if (group && is_going_away(**group)) {
        LOGW("vol={} lsn={}: this member left the group already, no replica created here", vol_str, lsn);
        st = std::unexpected(std::errc::operation_in_progress);
    } else {
        enum class gate { taken, published, busy } g;
        {
            auto lg = std::scoped_lock(vol_lock_);
            // A snapshot made the replica since the check above, or is making it now (see craft_replica_creating_).
            if (vol_map_.contains(id)) {
                g = gate::published;
            } else if (!craft_replica_creating_.insert(id).second) {
                g = gate::busy;
            } else {
                g = gate::taken;
                // In flight like a create, on every member, with an entry of its own beside a create of the volume
                // running here: until the replica is published, its group isn't one without a replica, a leadership
                // won meanwhile stays here, and a create of the volume sent here answers operation_in_progress.
                creating_vols_.insert(id);
            }
        }
        if (g != gate::taken) {
            dec_ref();
            if (g == gate::published) {
                LOGI("vol={} lsn={}: its replica was created from a snapshot here, CreateVolume already applied",
                     vol_str, lsn);
                create_volume_ctx::complete(ctx, ok());
            } else {
                // The snapshot covers this entry: its replica, once published, is the one this would have made. If it
                // fails, nuraft sends the snapshot again.
                LOGW("vol={} lsn={}: its replica is being created from a snapshot here, CreateVolume makes none",
                     vol_str, lsn);
                create_volume_ctx::complete(ctx, std::unexpected(std::errc::operation_in_progress));
            }
            return;
        }
#ifdef _PRERELEASE
        // Holds this apply before its local create: for a test, a CreateVolume that applies past its create's deadline.
        if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_create_volume_apply_delay_ms")) {
            std::this_thread::sleep_for(std::chrono::milliseconds{*ms});
        }
#endif
        if (craft_create_apply_failures_.load() > 0 && craft_create_apply_failures_.fetch_sub(1) > 0) {
            LOGI("vol={} lsn={}: failing the local create, for a test", vol_str, lsn);
            st = std::unexpected(volume_error::INTERNAL_ERROR);
        } else {
            st = create_craft_volume_local(std::move(*entry), {}, joiner);
        }
        if (st) {
            if (auto const vol = get_volume(id)) { notify_craft_volume_created(*vol); }
        }
        {
            auto lg = std::scoped_lock(vol_lock_);
            creating_vols_.erase(creating_vols_.find(id));
            craft_replica_creating_.erase(id);
        }
        // An election meanwhile was dropped, so leadership is checked again whatever the outcome, because each needs
        // its follow-up: failed, whether to hand leadership off; succeeded, the unfinished-login cleanup.
        on_craft_group_leader(id);
    }
    dec_ref();
    if (!st) { LOGE("vol={} lsn={}: failed to create the volume locally: {}", vol_str, lsn, st.error().message()); }
    create_volume_ctx::complete(ctx, st);
}

status HomeBlocksImpl::create_craft_volume_from_snapshot(volume_info&& info) {
    auto const id = info.id;
    // As on_create_volume_commit() does: parse_create_volume() checks only the encoding, and an unsupported geometry
    // (a zero page size, say) must not reach the allocation below.
    if (auto const valid = validate_craft_volume(info); !valid) return std::unexpected(valid.error());
    // A member that left the group already (a purge here, or a DeleteVolume applied) is out of it: no replica to make,
    // as on_create_volume_commit() decides. The group is looked up before vol_lock_: never call into HomeStore holding
    // it.
    //
    // In flight from before the group is checked, until the teardown's record is looked for below: a teardown that
    // finds no replica keeps its record only while a creation is in flight. One that starts after this check sees the
    // group going away (its stage is set before on_destroy, and on_craft_group_left() runs after permanent_destroy()),
    // so it needs no record; one that checked before is in flight here, and the teardown keeps its record for it.
    {
        std::lock_guard lk{craft_destroyed_mu_};
        craft_snapshot_creating_.insert(id);
    }
    // Each way out leaves it once: the early returns and a failed create here, a published replica below.
    auto const end_creation = [this, &id]() {
        std::lock_guard lk{craft_destroyed_mu_};
        craft_snapshot_creating_.erase(craft_snapshot_creating_.find(id));
    };
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    if (!group || is_going_away(**group) || is_craft_destroyed(id)) {
        end_creation();
        LOGW("vol={}: this member left the group, no replica created from the snapshot", boost::uuids::to_string(id));
        return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    }
    auto const guard = hold_off_shutdown();
    if (!guard) {
        end_creation();
        LOGW("vol={}: HomeBlocks is shutting down, no replica created from the snapshot", boost::uuids::to_string(id));
        return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    }
    // In flight like a create (see on_create_volume_commit()): until the replica is published, its group isn't one
    // without a replica, and a create of the volume sent here waits.
    {
        std::unique_lock lg{vol_lock_};
        // A CreateVolume apply made the replica since the listener looked, or is making it now (see
        // craft_replica_creating_): none made here. nuraft sends the object again, and the install goes into that one.
        if (vol_map_.contains(id) || !craft_replica_creating_.insert(id).second) {
            lg.unlock();
            end_creation();
            LOGW("vol={}: its replica is being created by its CreateVolume here, none created from the snapshot",
                 boost::uuids::to_string(id));
            return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
        }
        creating_vols_.insert(id);
    }
    // The install barrier goes up before the replica is published, and before its peers are served: until then it's
    // empty, and a client finding it would take it for the volume's data, as a login polling it would count it toward
    // its quorum (the poll is refused behind the barrier). In memory only, as nothing in the replica needs saving: the
    // receiver saved its receive record, marked k_volume_pending, before the volume's first record, and a restart that
    // finds both raises the barrier again before publishing the replica (hold_pending_snapshot_install()). The
    // receiver's begin_snapshot_install() saves it.
    // Empty, behind its barrier until the install, and a joiner (CraftReplDev::pending_joiner()): it holds nothing it
    // was sent by the client.
    auto st = create_craft_volume_local(
        std::move(info), [](CraftReplDev& dev) { dev.hold_new_replica_for_install(); }, true /* joiner */);
    {
        auto lg = std::scoped_lock(vol_lock_);
        creating_vols_.erase(creating_vols_.find(id));
        craft_replica_creating_.erase(id);
    }
    // The group may have left while the replica was made. Its teardown (on_craft_group_left()) records itself, then
    // looks for the replica; this looks for that record once the replica is published. Whichever erases the record
    // removes the replica, once the group is out of HomeStore's map: the teardown if it found the replica, else this.
    // A record of another group (one destroyed before this group was made) is only dropped. The record is looked for
    // and this creation leaves craft_snapshot_creating_ under one lock, so a teardown never drops a record this still
    // has to see.
    if (!st) end_creation();
    if (st) {
        bool missed = false;
        {
            std::lock_guard lk{craft_destroyed_mu_};
            if (auto it = craft_left_without_replica_.find(id); it != craft_left_without_replica_.end()) {
                missed = same_group(it->second, std::weak_ptr< void const >{*group});
                craft_left_without_replica_.erase(it);
            }
            craft_snapshot_creating_.erase(craft_snapshot_creating_.find(id));
        }
        auto const vol = get_volume(id);
        if (missed && vol) {
            LOGW("vol={}: the group left while its replica was created from the snapshot: removed",
                 boost::uuids::to_string(id));
            remove_replica_once_group_gone(id, *group, *vol);
            return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
        }
        // Announced as a create is, now that the install barrier guards it.
        if (vol) { notify_craft_volume_created(*vol); }
    }
    on_craft_group_leader(id); // an election meanwhile was dropped
    return st;
}

shared< void > HomeBlocksImpl::hold_off_shutdown() {
    inc_ref();
    // After the count, so a shutdown either waits for this hold or is seen here (as on_create_volume_commit()).
    if (is_shutting_down()) {
        dec_ref();
        return nullptr;
    }
    return shared< void >(this, [](HomeBlocksImpl* hb) { hb->dec_ref(); });
}

status HomeBlocksImpl::create_craft_volume_local(volume_info&& info,
                                                 std::function< void(CraftReplDev&) > const& before_serving,
                                                 bool joiner) {
    auto const id_str = boost::uuids::to_string(info.id);
#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("craft_create_volume_apply_error")) {
        LOGI("vol={}: flip craft_create_volume_apply_error set, local create fails", id_str);
        return std::unexpected(volume_error::INTERNAL_ERROR);
    }
#endif

    // A create that crashed between its index table and its superblock left the table behind (recovered without a
    // volume). Take it over, with the ordinal it holds since its recovery: a second table for the same volume would
    // compete with it at the next recovery.
    std::optional< std::pair< shared< VolumeIndexTable >, uint64_t > > orphan_idx;
    {
        auto lg = std::scoped_lock(index_lock_);
        if (auto it = idx_tbl_map_.find(id_str); it != idx_tbl_map_.end()) {
            orphan_idx = std::move(it->second);
            idx_tbl_map_.erase(it);
        }
    }

    if (orphan_idx) {
        DEBUG_ASSERT(ordinal_reserver_->is_reserved(orphan_idx->second),
                     "vol={}: leftover index table's ordinal {} free", id_str, orphan_idx->second);
        info.ordinal = orphan_idx->second;
    } else {
        auto lg = std::scoped_lock(vol_lock_);
        info.ordinal = ordinal_reserver_->reserve();
        if (info.ordinal >= MAX_NUM_VOLUMES) {
            ordinal_reserver_->unreserve(info.ordinal);
            LOGE("vol={}: no free volume ordinal", id_str);
            return std::unexpected(std::errc::no_space_on_device);
        }
    }

    auto const ordinal = info.ordinal;
    // A replica of a group this node left before (a move back) is new and empty, whatever the group's CreateVolume
    // says: a joiner.
    auto const vol_id = info.id;
    auto const left_gen = left_craft_group(vol_id);
    bool const rejoining = left_gen.has_value();
    if (rejoining && !joiner) { LOGI("vol={}: this node left the group before: the replica is a joiner", id_str); }
    auto vol = volume::make_craft_volume(std::move(info), volume_chunk_selector_, index_chunk_selector_,
                                         dynamic_chunk_allocation(), orphan_idx ? orphan_idx->first : nullptr,
                                         our_uuid(), before_serving, joiner || rejoining);
    // Marked now, durably (its state record): the left record has done its job.
    if (vol && rejoining) { forget_craft_left(vol_id, *left_gen); }
    if (!vol) {
        if (orphan_idx) {
            // The table stays behind, holding its ordinal, for the next create of this volume to take over.
            auto lg = std::scoped_lock(index_lock_);
            idx_tbl_map_.emplace(id_str, std::move(*orphan_idx));
        } else {
            // Nothing is left under the ordinal: a failed create releases its chunks and journal.
            ordinal_reserver_->unreserve(ordinal);
        }
        return std::unexpected(volume_error::INTERNAL_ERROR);
    }
    auto lg = std::scoped_lock(vol_lock_);
    vol_map_.emplace(vol->id(), vol);
    return ok();
}

//
// Why we don't need do ref_cnt for remove_volume:
// vol in destroying state already indicates an outstanding volume which consumed in no_outstanding_vols() API;
//
// Coroutine that performs the actual volume teardown on a worker reactor. It co_awaits volume::destroy()
// (which co_awaits the repl-dev removal and a forced index CP flush), so the reactor yields during those waits
// instead of parking -- which is what lets the CP flush complete. Launched via detach from remove_volume.
sisl::async::task< void > HomeBlocksImpl::do_remove_volume(volume_id_t id) {
    // Hand-made RAII: release the count taken by remove_volume on every exit path
    struct RemovalGuard {
        std::atomic< uint32_t >& pending;
        ~RemovalGuard() { pending.fetch_sub(1); }
    } removal_guard{pending_vol_removals_};

    // 1. get the volume ptr from the map;
    volume_handle vol_ptr = nullptr;
    {
        auto lg = std::scoped_lock(vol_lock_);
        if (auto it = vol_map_.find(id); it != vol_map_.end()) {
            vol_ptr = it->second;
        } else {
            LOGWARN("volume with id {} not found, cannot remove", boost::uuids::to_string(id));
            co_return;
        }
    }

    vol_ptr->state_change(volume_state::DESTROYING);
    // A CRAFT replica goes with its group: a request still waiting on a proposal can't see it commit here any more, and
    // one without a deadline (craft_raft_propose_timeout_ms 0) would hold the destroy below forever. Ended when this
    // member left the group already (end_craft_proposals()), well before; here again for any left since.
    if (auto const dev = vol_ptr->craft_dev_ref()) { dev->stop_proposing(); }

    // Only the removal that claims the destroy runs it: another removal of this volume may run on another worker. One
    // that finds requests still in flight leaves the volume to the reaper thread.
    if (vol_ptr->try_start_destroy()) {
#ifdef _PRERELEASE
        // Holds this removal, its destroy claimed, so that a test can start another removal meanwhile. It resumes from
        // a message on a worker, as it started. The flip's timer fires inside this reactor's timer callback, where the
        // destroy deadlocks, and a message sent from there to this reactor would run inline: a thread sends it.
        if (auto held = std::make_shared< sisl::async::value_awaitable< bool > >();
            iomgr_flip::instance()->delay_flip("vol_remove_delay_after_claim", [held]() {
                std::thread([held]() {
                    iomanager.run_on_forget(iomgr::reactor_regex::random_worker, [held]() { held->complete(true); });
                }).detach();
            })) {
            co_await *held;
        }
#endif
        // 2. do volume destroy;
        co_await vol_ptr->destroy();
#ifdef _PRERELEASE
        if (iomgr_flip::instance()->test_flip("vol_destroy_crash_simulation") ||
            iomgr_flip::instance()->test_flip("vol_destroy_crash_before_chunk_release") ||
            iomgr_flip::instance()->test_flip("vol_destroy_crash_after_index_destroy")) {
            co_return;
        }
#endif
        // 3. remove volume from vol_map;
        {
            auto lg = std::scoped_lock(vol_lock_);
            vol_map_.erase(vol_ptr->id());
            ordinal_reserver_->unreserve(vol_ptr->info()->ordinal);
        }

        LOGINFO("volume {} ordinal={} removed successfully", vol_ptr->id_str(), vol_ptr->info()->ordinal);
    } else {
        LOGD("volume {}: another removal claimed its destroy, or it has outstanding requests: {}, backing off and "
             "wait for GC to cleanup.",
             vol_ptr->id_str(), vol_ptr->num_outstanding_reqs());
    }
    // volume Destructor will be called after vol_ptr goes out of scope;
}

async_status HomeBlocksImpl::remove_volume(const volume_id_t& id) {
    if (is_restricted()) {
        LOGE("Can't serve volume remove, System is in restricted mode.");
        co_return std::unexpected(std::errc::operation_not_supported);
    }
    if (is_craft()) { co_return co_await remove_craft_volume(id); }

    auto vol = get_volume(id);
    if (!vol) {
        LOGE("volume with id {} not found, cannot remove", boost::uuids::to_string(id));
        co_return std::unexpected(std::errc::invalid_argument);
    } else if ((*vol)->is_offline()) {
        LOGE("volume {} is offline, cannot remove", (*vol)->id_str());
        co_return std::unexpected(volume_error::OFFLINE);
    }

    LOGINFO("remove_volume with input id: {}", boost::uuids::to_string(id));
    if (!start_volume_removal(id)) { co_return std::unexpected(std::errc::operation_not_supported); }
    co_return ok();
}

// CRAFT delete, on any member, best effort as Access Manager's: replicates DeleteVolume through the partition's RAFT
// group, which forwards it to its leader when this member doesn't lead. Every member leaves the group as it applies the
// entry; HomeStore's reaper destroys the group a minute later, and each member's replica with it
// (on_craft_group_left()). Answers with propose()'s answer (propose_delete()): OK once committed, or once accepted by
// the leader when forwarded. What a delete leaves, failed or lost, the reconcile clears: OM's BM purges each partition
// it no longer assigns to the node (partition_ids(), purge_volume()). A partition unknown here, or already deleted
// here, answers UNKNOWN_VOLUME: OM's "not found".
async_status HomeBlocksImpl::remove_craft_volume(volume_id_t id) {
    // Counted like a create: a shutdown either waits for this delete or is seen by it, before it touches HomeStore.
    struct DeleteRef {
        HomeBlocksImpl& hb;
        ~DeleteRef() { hb.dec_ref(); }
    };
    inc_ref();
    DeleteRef const ref{*this};
    if (is_shutting_down()) {
        LOGE("vol={}: can't delete, system is shutting down", boost::uuids::to_string(id));
        co_return std::unexpected(std::errc::operation_not_supported);
    }
    auto done = std::make_shared< sisl::async::value_awaitable< status > >();
    std::thread([self = shared_from_this(), id, done]() { done->complete(self->delete_craft_volume(id)); }).detach();
    co_return co_await *done;
}

status HomeBlocksImpl::delete_craft_volume(volume_id_t const& id) {
    auto const id_str = boost::uuids::to_string(id);
    // Unknown here, or deleted already: its group gone, or on its way out (a replica without one goes with it).
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    if (!group || is_going_away(**group)) {
        LOGI("vol={}: not here, or already deleted", id_str);
        return std::unexpected(volume_error::UNKNOWN_VOLUME);
    }
#ifdef _PRERELEASE
    // Holds the delete between its check and its proposal, for a test to delete the partition meanwhile.
    if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_delete_volume_delay_ms")) {
        std::this_thread::sleep_for(std::chrono::milliseconds{*ms});
    }
#endif

    std::optional< std::chrono::milliseconds > timeout; // 0: no deadline
    if (auto const ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms); ms > 0) {
        timeout = std::chrono::milliseconds{ms};
    }
    auto const [st, open] = propose_delete(*group, [this] { return is_shutting_down(); }, timeout);
    if (st) {
        LOGI(
            "vol={}: deleted: its DeleteVolume committed, or its leader accepted it; each member's replica goes as the "
            "group is reaped",
            id_str);
    } else if (is_going_away(**group)) {
        // Another delete (or a purge) of the partition left the group here first, and HomeStore refused this one's
        // proposal to a group on its way out; or this one applied just past its deadline. Deleted either way.
        LOGI("vol={}: deleted meanwhile: {}", id_str, st.error().message());
        return std::unexpected(volume_error::UNKNOWN_VOLUME);
    } else {
        LOGE("vol={}: DeleteVolume failed{}: {}", id_str, open ? ", it may still commit" : "", st.error().message());
    }
    return st;
}

void HomeBlocksImpl::end_craft_proposals(volume_id_t const& id) {
    if (auto const vol = get_volume(id)) {
        if (auto const dev = (*vol)->craft_dev_ref()) { dev->stop_proposing(); }
    }
}

void HomeBlocksImpl::mark_unfinished_delete(volume_id_t const& id) {
    auto lg = std::scoped_lock(vol_lock_);
    unfinished_deletes_.insert(id);
}

void HomeBlocksImpl::unmark_unfinished_delete(volume_id_t const& id) {
    auto lg = std::scoped_lock(vol_lock_);
    // This delete's mark only: another's, still open, stays. None left if the group was destroyed meanwhile.
    if (auto const it = unfinished_deletes_.find(id); it != unfinished_deletes_.end()) {
        unfinished_deletes_.erase(it);
    }
}

// Every member, as DeleteVolume commits (also replayed at a restart): it leaves the group, as HomeStore's own destroy
// entry makes it at the same point of the commit. From here the group is DESTROYED and its CRAFT ops are refused;
// HomeStore's reaper destroys it repl_dev_cleanup_interval_sec later (a minute), and on_craft_group_left() removes the
// replica. Leaving again is a no-op: a duplicate or replayed DeleteVolume changes nothing.
void HomeBlocksImpl::on_delete_volume_commit(volume_id_t const& id, int64_t lsn, sisl::blob const& key) {
    auto const id_str = boost::uuids::to_string(id);
    if (!is_delete_volume_key(key)) {
        LOGE("vol={} lsn={}: malformed DeleteVolume entry ({} bytes), ignored", id_str, lsn, key.size());
        return;
    }
    // Checked and left as one step, as a purge does (craft_leave_mu_).
    std::lock_guard leaving{craft_leave_mu_};
    // A second DeleteVolume of the group (two deletes appended before the first committed) finds it left already.
    if (auto const group = homestore::hs()->repl_service().get_repl_dev(id); group && is_going_away(**group)) {
        LOGI("vol={} lsn={}: deleted already, this member has left its RAFT group", id_str, lsn);
        return;
    }
#ifdef _PRERELEASE
    // Holds this apply between its check and its leave, for a test to propose a delete, or purge, meanwhile.
    if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_delete_volume_apply_delay_ms")) {
        std::this_thread::sleep_for(std::chrono::milliseconds{*ms});
    }
#endif
    // The delete committed whatever happens here: the other members leave. A member that fails to leave (HomeStore 8.4
    // never fails it) keeps the group, counted, until a purge: its proposer's delete still succeeded.
    // Deleted everywhere, not moved away: a partition made again under this id is a new one, not a rejoin.
    not_a_departure(id);
    if (auto const left = homestore::hs()->repl_service().destroy_repl_dev(id); !left) {
        LOGE("vol={} lsn={}: deleted, but this member failed to leave its RAFT group: {}", id_str, lsn,
             left.error().message());
        COUNTER_INCREMENT(metrics_, craft_partition_teardowns_failed, 1);
    } else {
        LOGI("vol={} lsn={}: deleted, this member left its RAFT group", id_str, lsn);
        end_craft_proposals(id);
        COUNTER_INCREMENT(metrics_, craft_partitions_deleted, 1);
    }
}

namespace {
homestore::replica_member_info member_info(peer_id_t const& id) {
    homestore::replica_member_info m{};
    m.id = id;
    auto const name = boost::uuids::to_string(id);
    std::strncpy(m.name, name.c_str(), homestore::replica_member_info::max_name_len - 1);
    return m;
}
} // namespace

// Case 7 (resync.md), a short serial sequence on HomeStore's API, as access_mgr's migrateVolume is, each step safe to
// repeat, since the caller (block_mgr2's MigrateVolume, for OM) resends until OK:
//   1. this member takes the group's leadership (HomeStore starts a move only on the leader, and doesn't forward);
//   2. HomeStore's replace_member adds `in` as a voter, `out` turned learner (idempotent for the same task id), once
//      this member's RAFT log is compacted through its newest Sync (CraftReplDev::log_ready_for_joiner()): `in`
//      then gets a snapshot, not the log's Syncs for slots the journals reclaimed or reclaim before it asks. Until
//      then the answer is operation_in_progress, nothing done;
//   3. once `in` is within k_member_caught_up_lag entries of the leader's log, `out` is removed, best effort, and the
//      answer is OK. Until then the answer is operation_in_progress, and the resend does this step. nuraft may commit
//      `in`'s configuration before `in` caught up, and removing `out` then would leave a lagging voter.
// A removal that failed is retried by HomeStore's own check, which also clears the task once `out` is gone; a replica
// left on an `out` unreachable when removed is the BM's stale-volume cleanup. Starting or re-adding `in` that fails
// rolls the move back (rollback_replace()), so a bad `in` doesn't leave `out` a learner and the group on two voters;
// one whose `in` joined anyway goes on forward.
// `in` gets its replica from a snapshot or the log, as a joiner (CraftReplDev::pending_joiner()).
namespace {
// HomeStore's own laggy_threshold default: a member this close to the leader's log has caught up.
constexpr uint64_t k_member_caught_up_lag = 2000;
// How long a rollback waits for HomeStore's START entry to commit before cleaning the task it records
// (rollback_replace()).
constexpr auto k_rollback_commit_wait = std::chrono::seconds(5);
} // namespace

void HomeBlocksImpl::write_craft_left_locked() {
    if (craft_left_.empty()) {
        if (!craft_left_sb_.is_empty()) { craft_left_sb_.destroy(); }
        return;
    }
    craft_left_sb_.create(static_cast< uint32_t >(sizeof(craft_left_sb_t) + craft_left_.size() * sizeof(volume_id_t)));
    craft_left_sb_->count = static_cast< uint32_t >(craft_left_.size());
    auto* ids = craft_left_sb_.raw_buf()->bytes() + sizeof(craft_left_sb_t);
    for (auto const& id : craft_left_) {
        std::memcpy(ids, &id, sizeof(id));
        ids += sizeof(id);
    }
    craft_left_sb_.write();
}

void HomeBlocksImpl::on_craft_left_meta_blk_found(sisl::byte_view const& buf, void* cookie) {
    std::lock_guard lk{craft_left_mu_};
    craft_left_sb_.load(buf, static_cast< homestore::meta_blk* >(cookie));
    RELEASE_ASSERT(craft_left_sb_.size() >= sizeof(craft_left_sb_t) &&
                       craft_left_sb_->magic == craft_left_sb_t::k_magic &&
                       craft_left_sb_->version == craft_left_sb_t::k_version &&
                       (craft_left_sb_.size() - sizeof(craft_left_sb_t)) / sizeof(volume_id_t) >= craft_left_sb_->count,
                   "CRAFT left-groups record of {} bytes: unknown format", craft_left_sb_.size());
    auto const* ids = craft_left_sb_.raw_buf()->cbytes() + sizeof(craft_left_sb_t);
    for (uint32_t i = 0; i < craft_left_sb_->count; ++i) {
        volume_id_t id;
        std::memcpy(&id, ids + i * sizeof(id), sizeof(id));
        craft_left_.insert(id);
    }
}

void HomeBlocksImpl::not_a_departure(volume_id_t const& group_id) {
    std::lock_guard lk{craft_left_mu_};
    craft_not_departed_.insert(group_id);
}

void HomeBlocksImpl::note_craft_group_left_here(volume_id_t const& group_id, bool write) {
    std::lock_guard lk{craft_left_mu_};
    // A delete, or a create rolled back, removes the partition rather than moving it away: nothing to rejoin.
    if (craft_not_departed_.erase(group_id) > 0) return;
    ++craft_left_gen_[group_id]; // a new departure, even of a group recorded already
    if (!craft_left_.insert(group_id).second) return;
    if (!write) {
        craft_left_staged_ = true;
        return;
    }
    write_craft_left_locked();
}

void HomeBlocksImpl::stage_craft_removal(volume_id_t const& id) {
    std::lock_guard lk{craft_left_mu_};
    craft_removals_staged_.push_back(id);
}

void HomeBlocksImpl::write_staged_craft_left() {
    std::vector< volume_id_t > removals;
    {
        std::lock_guard lk{craft_left_mu_};
        if (std::exchange(craft_left_staged_, false)) write_craft_left_locked();
        removals = std::exchange(craft_removals_staged_, {});
    }
    for (auto const& id : removals)
        start_volume_removal(id);
}

std::optional< uint64_t > HomeBlocksImpl::left_craft_group(volume_id_t const& group_id) {
    std::lock_guard lk{craft_left_mu_};
    if (!craft_left_.contains(group_id)) return std::nullopt;
    auto const it = craft_left_gen_.find(group_id);
    return it == craft_left_gen_.end() ? 0 : it->second;
}

void HomeBlocksImpl::forget_craft_left(volume_id_t const& group_id, uint64_t gen) {
    std::lock_guard lk{craft_left_mu_};
    auto const it = craft_left_gen_.find(group_id);
    if (it != craft_left_gen_.end() && it->second != gen) return; // torn down again meanwhile: that departure stays
    if (craft_left_.erase(group_id) == 0) return;
    write_craft_left_locked();
}

// Counted in flight on the volume and the node for the whole settle, as the sweep's other CRAFT work is.
sisl::async::task< void > HomeBlocksImpl::settle_craft_joiner(shared< CraftReplDev > dev, volume_handle vol,
                                                              [[maybe_unused]] shared< OutstandingRef > ref,
                                                              uint32_t timeout_ms) {
    vol_io_guard const guard{vol};
    // Checked once counted, as a hand-off is: shutdown sets its flag before it waits for the count, and the sweep can
    // run after that wait (it stays armed through stop_craft_devices()), so either shutdown waits for this poll or
    // this sees the flag. A volume whose removal started meanwhile, seen once its guard is held, settles nothing.
    if (is_shutting_down() || vol->is_destroying()) co_return;
    co_await dev->settle_joiner_without_session(timeout_ms);
}

void HomeBlocksImpl::settle_craft_joiners() {
    if (is_shutting_down()) return;
    for (auto const& vol : craft_volumes()) {
        if (vol->is_destroying()) continue;
        auto dev = vol->craft_dev_ref();
        if (!dev || !dev->pending_joiner()) continue;
        iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                                [this, dev = std::move(dev), vol, ref = std::make_shared< OutstandingRef >(*this)]() {
                                    detail::detach(
                                        settle_craft_joiner(dev, vol, ref, HB_DYNAMIC_CONFIG(peer_fetch_timeout_ms)));
                                });
    }
}

sisl::async::task< bool > HomeBlocksImpl::rollback_replace(volume_id_t id, std::string task_id,
                                                           homestore::replica_member_info out,
                                                           homestore::replica_member_info in) {
    auto& svc = homestore::hs()->repl_service();
    auto const vol_str = boost::uuids::to_string(id);
    // It never removes a member: `in`'s removal could run as HomeStore's check completes the move (it removes `out`
    // on its own thread once `in` is a member, and the task a clean finds gone may be one it cleared just so), or
    // remove a member the move never added. `in` a member already (its add failed late, or timed out and committed):
    // no rollback, HomeStore's check completes the move, and the resend sees it.
    auto const rd = svc.get_repl_dev(id);
    if (!rd) co_return true; // nothing left to roll back
    if (auto const members = (*rd)->get_replication_quorum(); std::ranges::find(members, in.id) != members.end()) {
        LOGW("vol={}: not rolling the move back: {} joined anyway", vol_str, boost::uuids::to_string(in.id));
        co_return false;
    }
    // HomeStore's replace_member proposes its START entry without waiting for it, and records the task only as it
    // commits: a clean before then finds no task, succeeds without proposing anything, and START commits after it,
    // leaving a task nobody clears. So first wait for the log appended so far, START included, to commit. Not
    // committed in time: nothing changed, and a resend finds the task or `out` a learner without one.
    auto const appended = (*rd)->get_last_append_lsn();
    auto const deadline = std::chrono::steady_clock::now() + k_rollback_commit_wait;
    while ((*rd)->get_last_commit_lsn() < appended) {
        if (std::chrono::steady_clock::now() >= deadline) {
            LOGW("vol={}: not rolling the move back yet: the log up to {} not committed (at {})", vol_str, appended,
                 (*rd)->get_last_commit_lsn());
            co_return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    // The task first, so HomeStore's check can't complete the move once `in` joins late; failed, nothing changed.
    if (auto const r = co_await svc.clean_replace_member_task(id, task_id, 0); !r) {
        LOGW("vol={}: rolling a move back: cleaning task {} failed: {}", vol_str, task_id, r.error().message());
        co_return true;
    }
    // Then `out` a voter again. Failed, or a stop before it: a resend finds `out` a learner with no task, and makes it
    // a voter (replace_member()). An `in` whose add commits after all makes a fourth voter, or, its add committed
    // before the clean, lets HomeStore's check complete the move: no member lost either way.
    if (auto const r = co_await svc.flip_learner_flag(id, out, false /* a voter again */, 0); !r) {
        LOGW("vol={}: rolling a move back: making {} a voter again failed: {}", vol_str,
             boost::uuids::to_string(out.id), r.error().message());
    }
    co_return true;
}

async_status HomeBlocksImpl::replace_member(volume_id_t const& id, peer_id_t const& out, peer_id_t const& in) {
    OutstandingRef const ref{*this};
    auto const vol_str = boost::uuids::to_string(id);
    auto const out_str = boost::uuids::to_string(out);
    auto const in_str = boost::uuids::to_string(in);
    if (!is_craft() || is_restricted() || is_shutting_down()) {
        co_return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    }
    if (out.is_nil() || in.is_nil() || out == in) {
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    // The member leaving can't drive its own replacement: HomeStore has it yield leadership instead.
    if (out == our_uuid()) {
        LOGW("vol={}: replace_member out={} asked of that member: ask another one", vol_str, out_str);
        co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
    }
    auto const rd = homestore::hs()->repl_service().get_repl_dev(id);
    if (!rd || is_going_away(**rd)) { co_return std::unexpected(make_error_condition(volume_error::UNKNOWN_VOLUME)); }
    // 1. Leadership: a move is started and reported only on the leader, and a follower seeing `out` gone and `in`
    // present can't tell a finished move from one HomeStore is still completing.
    bool const took_leadership = !(*rd)->is_leader();
    if (took_leadership) {
        if (auto const led = co_await (*rd)->become_leader(); !led || !(*rd)->is_leader()) {
            LOGW("vol={}: replace_member: this member couldn't take leadership: {}", vol_str,
                 led ? std::string{"another member was elected"} : led.error().message());
            co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
        }
    }
    // One task per move, the same however often the caller resends it: a name-based uuid of (out, in), as HomeStore
    // keeps at most 64 characters of a task id (an id it cut would never match its resend).
    std::string task_id = boost::uuids::to_string(craft_volume_id(fmt::format("craft-move:{}>{}", out_str, in_str)));
    auto const out_info = member_info(out);
    auto const in_info = member_info(in);
    auto& svc = homestore::hs()->repl_service();
    auto const members = (*rd)->get_replication_quorum(); // the leader's: learners included
    auto const has = [&members](peer_id_t const& m) { return std::ranges::find(members, m) != members.end(); };
    auto const can_vote = [&rd](peer_id_t const& m) {
        auto const peers = (*rd)->get_replication_status();
        auto const it = std::ranges::find_if(peers, [&m](auto const& p) { return p.id_ == m; });
        return it == peers.end() || it->can_vote;
    };
    // Every failure past a fresh start is one retryable answer: the move may be half done, and the caller resends.
    auto const retry_later = [] { return std::unexpected(craft::make_error_condition(craft::craft_error::INTERNAL)); };

    // The move is over: a later one adding `in`, or `out`, again compacts again (CraftReplDev::forget_joiner()).
    auto const forget = [this, &id](peer_id_t const& member) {
        auto const vol = get_volume(id);
        if (auto const dev = vol ? (*vol)->craft_dev_ref() : nullptr) dev->forget_joiner(member);
    };
    auto const done = [&] {
        forget(in);
        forget(out);
        return ok();
    };

    bool fresh = false;
    switch (svc.get_replace_member_status(id, task_id, out_info, in_info, {})) {
    case homestore::ReplaceMemberStatus::COMPLETED: // `out` gone, `in` a member, no task left: a resend
        co_return done();
    case homestore::ReplaceMemberStatus::TASK_ID_MISMATCH:
        LOGW("vol={}: replace_member out={} in={}: another move of this partition is running", vol_str, out_str,
             in_str);
        co_return std::unexpected(std::make_error_condition(std::errc::device_or_resource_busy));
    case homestore::ReplaceMemberStatus::NOT_LEADER:
        co_return std::unexpected(craft::make_error_condition(craft::craft_error::NOT_LEADER));
    case homestore::ReplaceMemberStatus::IN_PROGRESS: // this move: resumed below
        break;
    case homestore::ReplaceMemberStatus::TASK_NOT_FOUND:
    case homestore::ReplaceMemberStatus::UNKNOWN:
        // A rollback that stopped short (rollback_replace()): its task cleaned, `out` still the learner HomeStore
        // made it. Only a move makes `out` a learner, though not necessarily one to this `in`: only `out` is touched,
        // made a voter again, which is right whichever move it was, and the resend goes on from there.
        if (has(out) && !can_vote(out)) {
            LOGW("vol={}: replace_member out={} in={}: {} is a learner with no move running: a voter again", vol_str,
                 out_str, in_str, out_str);
            if (auto const r = co_await svc.flip_learner_flag(id, out_info, false /* a voter again */, 0); !r) {
                LOGW("vol={}: making {} a voter again failed: {}", vol_str, out_str, r.error().message());
            }
            co_return retry_later();
        }
        // No move of this partition running: a new one needs `out` a member and `in` not one. HomeStore accepts an
        // `in` already in the group, which would shrink it by one.
        if (!has(out) || has(in)) {
            LOGW("vol={}: replace_member out={} in={}: {}", vol_str, out_str, in_str,
                 !has(out) ? "out isn't a member" : "in is a member already");
            co_return std::unexpected(std::make_error_condition(std::errc::invalid_argument));
        }
        fresh = true;
        break;
    }

    // A joiner replaying the log from CreateVolume would apply Syncs naming slots the journals reclaimed (or reclaim
    // before it asks), and find them nowhere: this member's log is compacted through them first, so that nuraft sends
    // `in` a snapshot. Asked again at each resend, so a leader elected meanwhile compacts its own log too. Without
    // compaction or snapshots (compact_craft_logs()), nothing would run it: the move goes on as before. A leader with
    // no volume or CRAFT device here (one still being opened, or handing its leadership off) can't compact: not ready,
    // and the caller resends, to it once the device is open or to the member it handed off to.
    auto const joiner_ready = [this, &id, &in, &vol_str] {
        if (!HB_DYNAMIC_CONFIG(craft_log_compaction_enabled) || !HB_DYNAMIC_CONFIG(craft_snapshot_enabled)) return true;
        auto const vol = get_volume(id);
        auto const dev = vol ? (*vol)->craft_dev_ref() : nullptr;
        if (!dev) {
            LOGW("vol={}: replace_member: no CRAFT device on this member to compact its RAFT log with", vol_str);
            return false;
        }
        return dev->log_ready_for_joiner(in);
    };

    // 2. `in` added: a fresh start, or a resend of a move whose START committed while adding `in` failed (HomeStore's
    // check completes a move only once `in` is a member, and waits for the caller to start it again).
    if (fresh || !has(in)) {
        if (!joiner_ready()) {
            LOGI("vol={}: replace_member out={} in={}: compacting the RAFT log before adding {}", vol_str, out_str,
                 in_str, in_str);
            co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
        }
        LOGI("vol={}: replacing member {} with {} (task {}){}", vol_str, out_str, in_str, task_id,
             fresh ? "" : ": adding it again");
        // Before the add: its snapshot may be served, and its pin round end, before `in` is in the configuration.
        if (auto const vol = get_volume(id)) {
            if (auto const dev = (*vol)->craft_dev_ref()) dev->note_joining(in);
        }
        if (auto const started = co_await svc.replace_member(id, task_id, out_info, in_info); !started) {
            LOGW("vol={}: replace_member out={} in={}: adding {} failed: {}", vol_str, out_str, in_str, in_str,
                 started.error().message());
            // A fresh start refused: no move began, and the caller may not resend. One started later, after more
            // Syncs, compacts again (CraftReplDev::forget_joiner()).
            auto const refused = [&](std::error_condition e) {
                forget(in);
                return std::unexpected(e);
            };
            if (fresh && started.error() == homestore::ReplServiceError::NOT_LEADER) {
                co_return refused(craft::make_error_condition(craft::craft_error::NOT_LEADER));
            }
            // Safe to answer only while nothing was done: HomeStore checks the quorum before it changes anything.
            // It counts a voter other than `out` live only if it answered the leader lately and its log is known to
            // reach the leader's start index (8.4.3), so a peer that is down refuses the move here, rather than
            // leaving the group without a live majority once `out` is demoted. A leader elected by this call hasn't
            // heard from its peers yet: the resend, a heartbeat later, gets the real answer.
            // The mark noted for the joiner goes with any answer that started no move: the caller may not resend, and
            // a mark left would hold every pin on this member for a member that isn't joining. A resend notes it again.
            auto const unnote = [&] {
                if (auto const vol = get_volume(id)) {
                    if (auto const dev = (*vol)->craft_dev_ref()) dev->forget_joining(in);
                }
            };
            if (fresh && started.error() == homestore::ReplServiceError::QUORUM_NOT_MET) {
                if (took_leadership) {
                    unnote();
                    co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
                }
                co_return refused(craft::make_error_condition(craft::craft_error::NO_QUORUM));
            }
            if (fresh && started.error() == homestore::ReplServiceError::REPLACE_MEMBER_TASK_MISMATCH) {
                co_return refused(std::make_error_condition(std::errc::device_or_resource_busy));
            }
            if (!co_await rollback_replace(id, task_id, out_info, in_info)) {
                co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
            }
            // Rolled back, or its outcome unknown: the mark only covered the time before START commits. A START that
            // did commit stays as HomeStore's task until it is cleaned, which holds the joiner's pin on its own
            // (CraftGroupListener::task_joiner_outside()). A resend notes the mark again.
            unnote();
            co_return retry_later();
        }
        // In the configuration now; caught up on the log some time later.
        co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    }

    // 3. `in` caught up on the log: `out` removed, best effort, and done.
    uint64_t leader_idx = 0;
    std::optional< uint64_t > in_idx;
    for (auto const& p : (*rd)->get_replication_status()) {
        leader_idx = std::max(leader_idx, p.replication_idx_);
        if (p.id_ == in) in_idx = p.replication_idx_;
    }
    // A leader elected since the add compacts its own log for `in` too, before `in` counts as caught up: within the
    // lag of a short log, `in` may not have its snapshot yet, and would replay this leader's log from its start.
    if (!joiner_ready()) {
        LOGI("vol={}: replace_member out={} in={}: compacting the RAFT log for {} before the move completes", vol_str,
             out_str, in_str, in_str);
        co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    }
    if (!in_idx || *in_idx + k_member_caught_up_lag < leader_idx) {
        LOGD("vol={}: replace_member out={} in={}: {} at {}, the leader at {}: still catching up", vol_str, out_str,
             in_str, in_str, in_idx.value_or(0), leader_idx);
        co_return std::unexpected(std::make_error_condition(std::errc::operation_in_progress));
    }
    if (has(out)) {
        if (auto const removed = co_await svc.remove_member(id, out, 0); !removed) {
            LOGW("vol={}: replace_member: removing {} failed ({}); HomeStore's check removes it later", vol_str,
                 out_str, removed.error().message());
        }
    }
    LOGI("vol={}: member {} replaced with {}", vol_str, out_str, in_str);
    co_return done();
}

void HomeBlocksImpl::drop_craft_endpoint(volume_id_t const& group_id, peer_id_t const& member) {
    std::lock_guard lk{craft_exposure_mu_};
    auto const it = craft_exposures_.find(group_id);
    if (it == craft_exposures_.end() || it->second.state.endpoints.erase(member) == 0) { return; }
    write_craft_exposure(group_id, it->second);
    LOGI("group={}: member {} left: its endpoint dropped from the exposure", boost::uuids::to_string(group_id),
         boost::uuids::to_string(member));
    if (craft_handler_ && !craft_exposure_replaying_.contains(group_id)) {
        craft_handler_->on_exposure_changed(group_id, it->second.state);
    }
}

bool HomeBlocksImpl::start_volume_removal(volume_id_t const& id) {
    if (is_restricted()) {
        LOGE("Can't remove volume {}, system is in restricted mode.", boost::uuids::to_string(id));
        return false;
    }
    // Shutdown waits for pending removals. Count this one before checking for shutdown: shutdown sets its flag before
    // checking the count, so either shutdown waits for this removal or this removal sees the flag.
    pending_vol_removals_.fetch_add(1);
    if (is_shutting_down()) {
        pending_vol_removals_.fetch_sub(1);
        LOGE("Can't remove volume {}, system is shutting down.", boost::uuids::to_string(id));
        return false;
    }

    // volume::destroy() co_awaits a forced CP flush (IndexTable::destroy) and the repl-dev removal, so it must
    // run as a coroutine on the worker reactor (detach) -- a blocking callable would park the reactor and the
    // flush it awaits could never run. See do_remove_volume.
    iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                            [this, id]() { detail::detach(do_remove_volume(id)); });
    return true;
}

void HomeBlocksImpl::note_craft_group_destroyed(volume_id_t const& id) {
    {
        // Here, on every destroy, not with the removal, because a member without a replica has nothing to remove: a
        // volume created again gets a new group under this id, whose leader mustn't wait out this one's backoff.
        std::lock_guard lk{craft_handoff_mu_};
        craft_handed_off_at_.erase(id);
    }
    {
        // Gone, an unfinished delete of it has nothing left to delete.
        auto lg = std::scoped_lock(vol_lock_);
        unfinished_deletes_.erase(id);
    }
    std::lock_guard lk{craft_destroyed_mu_};
    craft_destroyed_.insert(id);
}

bool HomeBlocksImpl::is_craft_destroyed(volume_id_t const& id) {
    std::lock_guard lk{craft_destroyed_mu_};
    return craft_destroyed_.contains(id);
}

void HomeBlocksImpl::on_craft_group_left(volume_id_t const& id) {
    {
        std::lock_guard lk{craft_destroyed_mu_};
        if (craft_destroyed_.erase(id) == 0) return; // not a CRAFT group's destroy
    }
    // Captured now, while HomeStore still holds the group: the group it destroyed and this member's replica of it.
    // The wait below goes by the group, not the id, and the removal only takes that replica, because a create retried
    // under the same id can install a new group and replica meanwhile, which must not be removed.
    auto const group = homestore::hs()->repl_service().get_repl_dev(id);
    std::weak_ptr< void const > destroyed;
    if (group) destroyed = *group;
    // Recorded before the replica is looked for, as a snapshot's creation of one publishes it before it looks for this
    // record: either this finds the replica, or that creation finds the record. Whichever erases the record removes
    // the replica, so it is removed once (see create_craft_volume_from_snapshot()).
    {
        std::lock_guard lk{craft_destroyed_mu_};
        craft_left_without_replica_.insert_or_assign(id, destroyed);
    }
    auto const vol = get_volume(id);
    std::unique_lock lk{craft_destroyed_mu_};
    auto const it = craft_left_without_replica_.find(id);
    if (it == craft_left_without_replica_.end() || !same_group(it->second, destroyed)) return; // the creation took it
    if (!vol) {
        // None yet: one a snapshot is creating meanwhile finds the record and removes itself. With no creation in
        // flight, none can need the record (see create_craft_volume_from_snapshot()), so it goes now rather than
        // staying behind the freed group.
        if (!craft_snapshot_creating_.contains(id)) craft_left_without_replica_.erase(it);
        return;
    }
    craft_left_without_replica_.erase(it);
    lk.unlock();
    remove_replica_once_group_gone(id, destroyed, *vol);
}

void HomeBlocksImpl::remove_replica_once_group_gone(volume_id_t const& id, std::weak_ptr< void const > destroyed,
                                                    volume_handle const& replica) {
    // Counted before the shutdown check, as start_volume_removal() does: shutdown sets its flag before it checks the
    // count, so either it waits for this, or this sees the flag. A replica left by a shutdown is removed at the next
    // boot (a CRAFT volume whose group is gone).
    inc_ref();
    if (is_shutting_down()) {
        dec_ref();
        return;
    }
    // HomeStore calls this from its GC thread before it drops the group from its map, and a checkpoint flush reaches
    // every group still in it. So the removal waits until that group has left the map, however long that takes,
    // because removing earlier forces a checkpoint whose flush writes the freed superblock. On a thread of its own,
    // not a reactor, which it would block. A shutdown ends the wait, leaving the replica to the next boot.
    // The group is compared by owner, not address: a later group of the same id can reuse a freed group's address,
    // and this would then wait while that live group stays.
    std::thread([this, id, destroyed = std::move(destroyed), replica]() {
        while (!is_shutting_down()) {
            auto const current = homestore::hs()->repl_service().get_repl_dev(id);
            if (!current || !same_group(destroyed, std::weak_ptr< void const >{*current})) {
                on_craft_group_destroyed(id, replica);
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
        }
        dec_ref();
    }).detach();
}

void HomeBlocksImpl::on_craft_group_destroyed(volume_id_t const& id, volume_handle const& replica) {
    auto const vol = get_volume(id);
    if (!vol) { return; } // never created here, or already removed
    // Only the replica of the destroyed group, because a create retried under the same id may have replaced it.
    if (*vol != replica) {
        LOGINFO("vol={}: its RAFT group was destroyed, but the replica here is a newer one -- kept",
                craft_vol_str(*(*vol)->info()));
        return;
    }
    LOGINFO("vol={}: its RAFT group was destroyed, removing the local replica", craft_vol_str(*(*vol)->info()));
#ifdef _PRERELEASE
    // Holds the removal after HomeStore dropped the group, for a test to list the partitions in between. This runs on
    // on_craft_group_left()'s thread, which may sleep.
    if (auto const ms = iomgr_flip::instance()->get_test_flip< long >("craft_replica_removal_delay_ms")) {
        std::this_thread::sleep_for(std::chrono::milliseconds{*ms});
    }
#endif
    // Refused while shutting down, the replica goes at the next boot (its group is gone): not a failure.
    if (!start_volume_removal(id) && !is_shutting_down()) {
        COUNTER_INCREMENT(metrics_, craft_partition_teardowns_failed, 1);
    }
}

// A member whose local create failed stays in the group without a replica, reported, until a partition move replaces
// it; RAFT may still elect it, as it has the whole log. So may a member whose replica can't serve the partition: its
// device faulted, or never came back at a restart, or fault containment took the volume offline, or the whole node
// (restricted: the CRAFT API refuses every op either way). Not while a create of the volume runs here (that create
// needs this member to lead) or its CreateVolume applies here, nor while its device is being reattached, nor when alone
// in the group: there is nobody to hand leadership to. A replica can also stop serving after the election (its device
// faults while it leads, or fails its recovery): HomeBlocks' timer checks those every second (retry_craft_handoffs()).
void HomeBlocksImpl::on_craft_group_leader(volume_id_t const& id) {
    if (is_shutting_down()) { return; }
    iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                            [this, id]() { hand_off_craft_leadership(id, true /* elected */); });
}

void HomeBlocksImpl::hand_off_craft_leadership(volume_id_t const& id, bool elected) {
    // Counted before the shutdown check and released on every exit, as a create is: a shutdown either waits for this
    // or is seen here, before it calls into HomeStore.
    struct HandOffRef {
        HomeBlocksImpl& hb;
        ~HandOffRef() { hb.dec_ref(); }
    };
    inc_ref();
    HandOffRef const ref{*this};
    // A hand-off is forgotten only once its backoff is over: a job queued before it (a retry's, an earlier election's)
    // finds this member following, and forgetting it then would let the next election hand off again at once.
    auto const now = std::chrono::steady_clock::now();
    auto const backoff = std::chrono::milliseconds{HB_DYNAMIC_CONFIG(craft_leadership_handoff_backoff_ms)};
    auto const forget = [this, &id, now, backoff] {
        std::lock_guard lk{craft_handoff_mu_};
        if (auto const it = craft_handed_off_at_.find(id);
            it != craft_handed_off_at_.end() && now - it->second >= backoff) {
            craft_handed_off_at_.erase(it);
        }
    };
    if (is_shutting_down()) { return; }
    volume_handle vol;
    {
        auto lg = std::shared_lock(vol_lock_);
        if (creating_vols_.contains(id)) { return forget(); }
        if (auto const it = vol_map_.find(id); it != vol_map_.end()) { vol = it->second; }
    }
    // A joiner still catching up leads no resolution (CraftReplDev::pending_joiner()): it hands leadership off too.
    auto const dev = vol ? vol->craft_dev_ref() : nullptr;
    bool const pending_joiner = dev && dev->pending_joiner();
    if (vol && vol->serves_craft() && !pending_joiner && !is_restricted()) {
        // A login the previous leader left unfinished would keep the old session fenced: this leader ends it.
        if (dev) { dev->on_become_leader(); }
        return forget();
    }
    // A joiner elected ends a login the previous leader left unfinished first, as any leader does: that takes no
    // resolution, only a poll for fences and LoginAborted. Joiners a login poll fenced (pending again) refuse every
    // login poll and can't settle while fenced, so with the leader that fenced them gone, a quorum of them would keep
    // the fence up for good. One attempt, then the hand-off: retry_craft_handoffs() comes back every second. Nor while
    // a login of its own runs: a joiner settled with no client is pending again once that login's poll fences it, and
    // handing off then would fail a login that has its quorum.
    if (pending_joiner && vol->serves_craft() && !is_restricted()) {
        if (elected) { dev->on_become_leader(); }
        if (dev->unfinished_login_unattempted() || dev->login_running()) { return; }
    }
    auto const rd = homestore::hs()->repl_service().get_repl_dev(id);
    // Its stage before its RAFT server: once a destroyed group's reaper has run, the server is freed, and is_leader()
    // would read freed memory.
    // ponytail: the check and the calls after it aren't atomic. The reaper frees the server
    // repl_dev_cleanup_interval_sec (a minute) after the destroy commits, so this would have to stall that long in
    // between; a guard needs HomeStore's is_leader() and yield_leadership() to count themselves in the drain its
    // teardown waits for (protected today).
    if (!rd || is_going_away(**rd) || !(*rd)->is_leader() || (*rd)->get_replication_quorum().size() < 2) {
        return forget();
    }
    // nuraft nominates the responsive member of the highest priority, deterministically: with the member holding the
    // replica (the group's creator) unresponsive, two members without one would nominate each other forever.
    {
        std::lock_guard lk{craft_handoff_mu_};
        // Again under the lock note_craft_group_destroyed() forgets the record under: a group destroyed since the check
        // above would otherwise leave a record that a group created later under the same id inherits.
        if (is_going_away(**rd)) { return; }
        auto const [it, first] = craft_handed_off_at_.try_emplace(id, now);
        if (!first) {
            if (now - it->second < backoff) {
                return; // keeps leadership for now: retry_craft_handoffs() tries again
            }
            it->second = now;
        }
    }
    // A joiner names the member: it took the priority of the member it replaces (HomeStore's replace_member), and
    // nuraft, picking by priority, could pick it again. The voter furthest along, of those that can vote.
    peer_id_t target = boost::uuids::nil_uuid(); // nuraft picks the member
    if (pending_joiner) {
        uint64_t best = 0;
        for (auto const& p : (*rd)->get_replication_status()) {
            if (p.id_ == our_uuid() || !p.can_vote) continue;
            if (target.is_nil() || p.replication_idx_ > best) {
                target = p.id_;
                best = p.replication_idx_;
            }
        }
    }
    LOGW("vol={}: RAFT leader {} here: handing leadership to {}", boost::uuids::to_string(id),
         pending_joiner ? "with a joiner still catching up"
             : vol      ? "with a replica that can't serve"
                        : "without a replica",
         target.is_nil() ? std::string{"another member"} : boost::uuids::to_string(target));
    COUNTER_INCREMENT(metrics_, craft_leaderships_handed_off, 1);
    (*rd)->yield_leadership(false /* immediate_yield */, target);
}

void HomeBlocksImpl::retry_craft_handoffs() {
    auto const now = std::chrono::steady_clock::now();
    auto const backoff = std::chrono::milliseconds{HB_DYNAMIC_CONFIG(craft_leadership_handoff_backoff_ms)};
    std::vector< volume_id_t > due;
    {
        std::lock_guard lk{craft_handoff_mu_};
        for (auto const& [id, at] : craft_handed_off_at_) {
            if (now - at >= backoff) { due.push_back(id); }
        }
    }
    // Not one being destroyed: its group is going away too.
    bool const restricted = is_restricted();
    for (auto const& vol : craft_volumes()) {
        if (vol->is_destroying()) continue;
        auto const dev = vol->craft_dev_ref();
        if (restricted || !vol->serves_craft() || (dev && dev->pending_joiner())) { due.push_back(vol->id()); }
    }
    for (auto const& id : due) {
        iomanager.run_on_forget(iomgr::reactor_regex::random_worker,
                                [this, id]() { hand_off_craft_leadership(id, false /* elected */); });
    }
}

int64_t HomeBlocksImpl::craft_groups_without_replica() const {
    // The groups first, then vol_lock_: never call into HomeStore while holding it.
    std::vector< volume_id_t > groups;
    homestore::hs()->repl_service().iterate_repl_devs([&groups](cshared< homestore::repl_dev >& rd) {
        if (!is_going_away(*rd)) { groups.push_back(rd->group_id()); }
    });
    auto lg = std::shared_lock(vol_lock_);
    return std::ranges::count_if(
        groups, [this](auto const& id) { return !vol_map_.contains(id) && !creating_vols_.contains(id); });
}

result< volume_handle > HomeBlocksImpl::get_volume(const volume_id_t& id) const {
    auto lg = std::shared_lock(vol_lock_);
    if (auto it = vol_map_.find(id); it != vol_map_.end()) { return it->second; }
    return std::unexpected(volume_error::UNKNOWN_VOLUME);
}

void HomeBlocksImpl::update_vol_sb_cb(uint64_t volume_ordinal, const std::vector< chunk_num_t >& chunk_ids) {
    volume_handle vol_ptr = nullptr;
    {
        auto lg = std::shared_lock(vol_lock_);
        for (auto it = vol_map_.begin(); it != vol_map_.end(); it++) {
            if (it->second->info()->ordinal == volume_ordinal) {
                vol_ptr = it->second;
                break;
            }
        }
    }

    RELEASE_ASSERT(vol_ptr != nullptr, "volume not found");
    vol_ptr->update_vol_sb_cb(chunk_ids);
}

result< volume_stats > HomeBlocksImpl::get_stats(volume_id_t id) const {
    auto lg = std::shared_lock(vol_lock_);
    auto it = vol_map_.find(id);
    if (it == vol_map_.end()) {
        LOGE("volume with id {} not found, cannot get stats", boost::uuids::to_string(id));
        return std::unexpected(volume_error::UNKNOWN_VOLUME);
    }

    volume_stats stats;
    it->second->get_stats(stats);
    return stats;
}

result< volume_status > HomeBlocksImpl::get_status(volume_id_t id) const {
    auto vol = get_volume(id);
    if (!vol) return std::unexpected(vol.error());
    vol_io_guard const guard{*vol};
    if (is_shutting_down()) return std::unexpected(std::make_error_condition(std::errc::operation_not_supported));
    if ((*vol)->is_destroying()) return std::unexpected(volume_error::UNKNOWN_VOLUME);
    try {
        return (*vol)->get_status();
    } catch (std::exception const& e) {
        LOGE("status of volume {} threw: {}", (*vol)->id_str(), e.what());
        return std::unexpected(std::make_error_condition(std::errc::io_error));
    }
}

std::vector< volume_id_t > HomeBlocksImpl::volume_ids() const {
    auto lg = std::shared_lock(vol_lock_);
    std::vector< volume_id_t > vol_ids;
    vol_ids.reserve(vol_map_.size());
    for (const auto& it : vol_map_) {
        vol_ids.push_back(it.first);
    }
    return vol_ids;
}

result< std::vector< volume_id_t > > HomeBlocksImpl::partition_ids() const {
    // Counted like a create: a shutdown either waits for this listing or is seen by it, before it touches HomeStore.
    // Seen, it can't list the groups: no list rather than a partial one.
    struct ListRef {
        HomeBlocksImpl const& hb;
        ~ListRef() { hb.dec_ref(); }
    };
    inc_ref();
    ListRef const ref{*this};
    if (!is_craft() || is_shutting_down()) { return std::unexpected(std::errc::operation_not_supported); }
    // The groups first, then vol_lock_: never call into HomeStore while holding it. A partition whose group is going
    // away is being dropped here, its replica with it.
    std::set< volume_id_t > ids, dropped;
    homestore::hs()->repl_service().iterate_repl_devs([&ids, &dropped](cshared< homestore::repl_dev >& rd) {
        (is_going_away(*rd) ? dropped : ids).insert(rd->group_id());
    });
    std::vector< std::pair< volume_id_t, shared< homestore::repl_dev > > > replicas;
    {
        auto lg = std::shared_lock(vol_lock_);
        for (auto const& [id, vol] : vol_map_) {
            if (vol->is_destroying() || dropped.contains(id)) { continue; }
            // Counted in flight while its group is read: the destroy, which resets it, starts only when the replica is
            // DESTROYING and nothing is in flight, so it waits for this or is seen here (as by a CRAFT op).
            vol_io_guard const guard{vol};
            if (!vol->is_destroying()) { replicas.emplace_back(id, vol->rd()); }
        }
    }
    // So is one whose group the reaper erased already, before its removal marked the replica DESTROYING: the replica
    // still holds the group, and its stage.
    for (auto const& [id, rd] : replicas) {
        if (rd && !is_going_away(*rd)) { ids.insert(id); }
    }
    return std::vector< volume_id_t >{ids.begin(), ids.end()};
}

async_status HomeBlocksImpl::purge_volume(volume_id_t id) {
    // Counted like a create: a shutdown either waits for this purge or is seen by it, before it touches HomeStore.
    struct PurgeRef {
        HomeBlocksImpl& hb;
        ~PurgeRef() { hb.dec_ref(); }
    };
    inc_ref();
    PurgeRef const ref{*this};
    if (is_restricted() || is_shutting_down() || !is_craft()) {
        LOGE("vol={}: can't purge: the system is restricted, shutting down, or not in CRAFT mode",
             boost::uuids::to_string(id));
        co_return std::unexpected(std::errc::operation_not_supported);
    }
    // Leaving writes the group's superblock: on a thread of its own, as a delete's proposal, never on the caller's.
    auto done = std::make_shared< sisl::async::value_awaitable< status > >();
    std::thread([self = shared_from_this(), id, done]() { done->complete(self->purge_craft_volume(id)); }).detach();
    co_return co_await *done;
}

// Leaves the group here only, as the apply of a DeleteVolume does on every member: no RAFT round, so it works for a
// member its peers left behind (they deleted the partition, or moved it away, while it was down), which can no longer
// reach a quorum. Idempotent: a group already on its way out is left alone. The reaper then destroys the group and
// on_craft_group_left() removes the replica; a replica whose group is already gone is removed at once.
status HomeBlocksImpl::purge_craft_volume(volume_id_t const& id) {
    auto const id_str = boost::uuids::to_string(id);
    if (auto const group = homestore::hs()->repl_service().get_repl_dev(id)) {
        // Checked and left as one step: HomeStore leaves a group for one caller at a time, and a DeleteVolume may be
        // applying here too.
        std::lock_guard leaving{craft_leave_mu_};
        if (is_going_away(**group)) {
            LOGI("vol={}: purged already: its RAFT group is on its way out", id_str);
            return ok();
        }
        if (auto const left = homestore::hs()->repl_service().destroy_repl_dev(id); !left) {
            LOGE("vol={}: failed to leave its RAFT group: {}", id_str, left.error().message());
            COUNTER_INCREMENT(metrics_, craft_partition_teardowns_failed, 1);
            return std::unexpected(left.error());
        }
        LOGI("vol={}: purged here: this member left its RAFT group", id_str);
        end_craft_proposals(id);
        COUNTER_INCREMENT(metrics_, craft_partitions_purged, 1);
        return ok();
    }
    if (!get_volume(id)) { return std::unexpected(volume_error::UNKNOWN_VOLUME); }
    if (!start_volume_removal(id)) { return std::unexpected(std::errc::operation_not_supported); }
    LOGI("vol={}: purged here: its replica, without a RAFT group, is being removed", id_str);
    COUNTER_INCREMENT(metrics_, craft_partitions_purged, 1);
    return ok();
}

// ======================= public data-plane: free functions over a volume_handle =======================
// (declared in homeblks/home_blocks.hpp). Each guards against a system/volume that cannot serve IO, converts the
// byte address to the volume's block granularity, builds an internal vol_interface_req, and drives
// volume::read/write. read/write resolve to the byte count transferred (sgs.size); unmap is currently a no-op.

// Shared guard. Returns the volume's block size on success, or the rejecting volume_error.
static result< uint32_t > io_precheck(volume_handle const& vol, uint64_t addr, uint64_t len, const char* op) {
    auto hb = HomeBlocksImpl::instance();
    if (!hb || hb->is_restricted()) { // the instance is gone once a shutdown finished
        LOGE("Can't serve {}, system is in restricted mode or shut down.", op);
        return std::unexpected(std::errc::operation_not_supported);
    }
    if (vol->is_craft()) {
        // A CRAFT volume's data rides the CRAFT API; a legacy op would propose a data entry into its RAFT group.
        LOGE("Can't serve {} on CRAFT volume {}, use the CRAFT API.", op, vol->id_str());
        return std::unexpected(std::errc::operation_not_supported);
    }
    if (vol->is_offline()) {
        LOGE("Can't serve {}, volume {} is offline.", op, vol->id_str());
        return std::unexpected(volume_error::OFFLINE);
    }
    if (vol->is_destroying() || hb->is_shutting_down()) {
        LOGE("Can't serve {}, volume {} is destroying or system is shutting down.", op, vol->id_str());
        return std::unexpected(std::errc::operation_not_supported);
    }
    auto const blk_size = vol->rd()->get_blk_size();
    if (addr % blk_size != 0 || len % blk_size != 0) {
        LOGE("Can't serve {} on volume {}: addr {} / len {} not block-aligned ({}B).", op, vol->id_str(), addr, len,
             blk_size);
        return std::unexpected(std::errc::invalid_argument);
    }
    return blk_size;
}

async_result< size_t > async_write(volume_handle const& vol, uint64_t addr, sisl::sg_list sgs) {
    auto blk_size = io_precheck(vol, addr, sgs.size, "write");
    if (!blk_size) co_return std::unexpected(blk_size.error());
    // TODO: scatter-gather (multi-iov) not yet plumbed through the write pipeline; single contiguous buffer only.
    if (sgs.iovs.size() != 1) co_return std::unexpected(std::errc::invalid_argument);
#ifdef _PRERELEASE
    if (HomeBlocksImpl::instance()->delay_fake_io(vol)) { co_return sgs.size; } // delayed; completes via flip later
#endif
    vol_io_guard guard{vol}; // marks this IO in-flight on the volume (and keeps it alive) for the op's duration
    io_req req{.buffer = static_cast< uint8_t* >(sgs.iovs[0].iov_base),
               .lba = addr / *blk_size,
               .nlbas = static_cast< lba_count_t >(sgs.size / *blk_size)};
    if (auto st = co_await vol->write(req); !st) { co_return std::unexpected(st.error()); }
    co_return sgs.size;
}

async_result< size_t > async_read(volume_handle const& vol, uint64_t addr, sisl::sg_list sgs) {
    auto blk_size = io_precheck(vol, addr, sgs.size, "read");
    if (!blk_size) co_return std::unexpected(blk_size.error());
    if (sgs.iovs.size() != 1) co_return std::unexpected(std::errc::invalid_argument);
#ifdef _PRERELEASE
    if (HomeBlocksImpl::instance()->delay_fake_io(vol)) { co_return sgs.size; }
#endif
    vol_io_guard guard{vol}; // marks this IO in-flight on the volume (and keeps it alive) for the op's duration
    io_req req{.buffer = static_cast< uint8_t* >(sgs.iovs[0].iov_base),
               .lba = addr / *blk_size,
               .nlbas = static_cast< lba_count_t >(sgs.size / *blk_size)};
    if (auto st = co_await vol->read(req); !st) { co_return std::unexpected(st.error()); }
    co_return sgs.size;
}

async_status async_unmap(volume_handle const& vol, uint64_t addr, uint64_t len) {
    LOGWARN("Unmap to vol: {} not implemented", vol->id_str());
    auto blk_size = io_precheck(vol, addr, len, "unmap");
    if (!blk_size) co_return std::unexpected(blk_size.error());
    co_return ok();
}

void HomeBlocksImpl::on_write(int64_t lsn, const sisl::blob& header, const sisl::blob& key,
                              const std::vector< homestore::multi_blk_id >& new_blkids,
                              cintrusive< homestore::repl_req_ctx >& ctx) {

    // We are not expecting log reply for a graceful restart;
    // if we are in recovery path, we must be recovering from a crash.
    DEBUG_ASSERT(ctx != nullptr || !is_graceful_shutdown(),
                 "repl ctx is null (recovery path) in graceful shutdown scenario, this is not expected!");

    repl_result_ctx< status >* repl_ctx{nullptr};
    if (ctx) { repl_ctx = boost::static_pointer_cast< repl_result_ctx< status > >(ctx).get(); }
    auto msg_header = reinterpret_cast< MsgHeader* >(const_cast< uint8_t* >(header.cbytes()));

    // Key contains the list of checksums and old blkids. Before we ack the client
    // request, we free the old blkid's. Also if its recovery we overwrite the index
    // with checksum and new blkid's. We need to overwrite index during recovery as all the
    // index writes may not be flushed to disk during crash.
    volume_handle vol_ptr{nullptr};
    auto journal_entry = reinterpret_cast< const VolJournalEntry* >(key.cbytes());
    auto key_buffer = reinterpret_cast< const uint8_t* >(journal_entry + 1);

    if (repl_ctx == nullptr) {
        // For recovery path repl_ctx and vol_ptr wont be available.
        auto lg = std::shared_lock(vol_lock_);
        auto it = vol_map_.find(msg_header->volume_id);
        RELEASE_ASSERT(it != vol_map_.end(), "Didnt find volume {}", boost::uuids::to_string(msg_header->volume_id));
        vol_ptr = it->second;

        // During log recovery overwrite new blkid and checksum to index.
        std::unordered_map< lba_t, BlockInfo > blocks_info;
        lba_t start_lba = journal_entry->start_lba;
        for (auto& blkid : new_blkids) {
            for (uint32_t i = 0; i < blkid.blk_count(); i++) {
                auto new_bid = blk_id{blkid.blk_num() + i, 1 /* nblks */, blkid.chunk_num()};
                auto csum = *reinterpret_cast< const homestore::csum_t* >(key_buffer);
                blocks_info.emplace(start_lba + i, BlockInfo{new_bid, blk_id{}, csum});
                key_buffer += sizeof(homestore::csum_t);
            }

            // We ignore the existing values we got in blocks_info from index as it will be
            // same checksum, blkid we see in the journal entry.
            lba_t end_lba = start_lba + blkid.blk_count() - 1;
            auto status = vol_ptr->indx_table()->write_to_index(start_lba, end_lba, blocks_info);
            RELEASE_ASSERT(status, "Index error during recovery");
            start_lba = end_lba + 1;
        }
    } else {
        // Avoid expensive lock during normal write flow.
        vol_ptr = repl_ctx->vol_ptr_;
        key_buffer += (journal_entry->nlbas * sizeof(homestore::csum_t));
    }

    // Free all the old blkids. This happens for both normal writes
    // and crash recovery. During recovery we also if it has been alloced,
    // because we could have stale log entries which have old blkid's
    // which may be already freed.
    for (uint32_t i = 0; i < journal_entry->num_old_blks; i++) {
        blk_id old_blkid = *reinterpret_cast< const blk_id* >(key_buffer);
        if (repl_ctx == nullptr) {
            if (homestore::hs()->data_service().is_blk_alloced(old_blkid)) {
                LOGT("volume write on commit free blk {} start_lba {}", old_blkid, journal_entry->start_lba);
                // free_blk_now is synchronous and returns a [[nodiscard]] status; this recovery-path free is
                // best-effort (matches the prior void-returning behavior), so the result is intentionally ignored.
                (void)homestore::hs()->data_service().free_blk_now(old_blkid);
            }
        } else {
            if (homestore::hs()->data_service().is_blk_alloced(old_blkid)) {
                LOGT("volume write on commit free blk {} start_lba {}", old_blkid, journal_entry->start_lba);
                // async_free_blks returns a lazy task; on_write is not a coroutine, so fire-and-forget it
                // (detach starts it) rather than dropping the un-awaited task (which would never run).
                detail::detach(vol_ptr->rd()->async_free_blks(lsn, old_blkid));
            }
        }
        key_buffer += sizeof(blk_id);
    }

#ifdef _PRERELEASE
    if (iomgr_flip::instance()->test_flip("vol_write_crash_after_journal_write")) {
        // this is to simulate crash during write where both data and journal
        // is persisted. After recovery log entries are replayed.
        LOGINFO("volume write crash simulation flip is set, aborting");
        return;
    }
#endif

    // Deliver the journal-write completion to the awaiting volume::write coroutine;
    // value_awaitable::complete resumes it inline on this commit thread.
    if (repl_ctx) { repl_ctx->promise_.complete(ok()); }
}

#ifdef _PRERELEASE
bool HomeBlocksImpl::delay_fake_io(volume_handle v) {
    if (iomgr_flip::instance()->delay_flip("vol_fake_io_delay_simulation", [this, v]() mutable {
            LOGI("Resuming fake IO delay flip is done. Do nothing ");
            v->dec_ref();
        })) {
        LOGI("Slow down vol fake IO flip is enabled, scheduling to call later.");
        v->inc_ref();
        return true;
    }
    return false;
}
#endif

} // namespace homeblocks
