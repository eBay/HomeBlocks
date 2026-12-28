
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

#pragma once
#include <atomic>
#include <future>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <chrono>
#include <unordered_map>
#include <unordered_set>
#include <boost/uuid/uuid_hash.hpp> // std::hash of volume ids
#include <sisl/fds/id_reserver.hpp>
#include <sisl/logging/logging.h>
#include <sisl/utility/obj_life_counter.hpp>
#include <homestore/crc.hpp>
#include <homestore/homestore.hpp>
#include <homestore/index/index_table.hpp>
#include <homestore/superblk_handler.hpp>
#include <homestore/fault_cmt_service.hpp>
#include "hb_internal.hpp"
#include "craft/craft_exposure.hpp"
#include "volume/volume.hpp"
#include "volume/volume_chunk_selector.hpp"
#include "craft/craft_snapshot.hpp"

namespace homeblocks {

class volume;

struct hs_chunk_size_cfg_t {
    uint64_t index;
    uint64_t data;
};

// The meta blk record holding a CRAFT RAFT group's last snapshot: this header, then ctx_len bytes (the context as
// HomeStore serializes it), then meta_len bytes (the CRAFT snapshot's object 0 | 0 as create_snapshot captured it at
// the snapshot's lsn, craft_snapshot::encode()). One per group, removed with it. Version 1 had no meta_len and no
// object: such a record still loads, its snapshot unservable until the next one replaces it, because nothing captured
// its tuple at its lsn.
#pragma pack(push, 1)
struct craft_snapshot_sb_t {
    static constexpr uint64_t k_magic = 0x50414E53'54465243ull; // "CRFTSNAP" little-endian
    static constexpr uint32_t k_version = 2;
    static constexpr uint32_t k_version_v1 = 1;

    uint64_t magic{k_magic};
    uint32_t version{k_version};
    volume_id_t group_id{};
    int64_t lsn{-1}; // the last RAFT entry it covers
    uint32_t ctx_len{0};
    uint32_t meta_len{0}; // version 2

    // The header's size in a record of this version.
    static constexpr size_t header_size(uint32_t version) {
        return version == k_version_v1 ? sizeof(craft_snapshot_sb_t) - sizeof(uint32_t) : sizeof(craft_snapshot_sb_t);
    }
};
#pragma pack(pop)
static_assert(offsetof(craft_snapshot_sb_t, meta_len) ==
                  craft_snapshot_sb_t::header_size(craft_snapshot_sb_t::k_version_v1),
              "version 2 only appends meta_len to version 1's header");
inline const std::string craft_snapshot_meta_name{"CraftSnapshot"};

// This node's metrics; each volume has its own (VolumeMetrics, and a CRAFT volume CraftVolumeMetrics too).
class HomeBlocksMetrics : public sisl::MetricsGroup {
public:
    HomeBlocksMetrics() : sisl::MetricsGroup("homeblocks", "node") {
        REGISTER_COUNTER(craft_snapshot_transfers_refused,
                         "RAFT snapshot transfers this node couldn't serve (no record for the context, no replica, or "
                         "its journal reclaimed past the snapshot's W)");
        REGISTER_COUNTER(craft_snapshot_objects_sent, "CRAFT snapshot objects this node sent");
        REGISTER_COUNTER(craft_snapshot_bytes_sent, "CRAFT snapshot object bytes this node sent");
        REGISTER_COUNTER(craft_snapshot_read_errors, "CRAFT snapshot objects this node failed to read (retried)");
        REGISTER_COUNTER(craft_snapshot_installs, "CRAFT snapshots this node received and installed in full");
        REGISTER_COUNTER(craft_log_compactions,
                         "RAFT log compactions after the retention cap this node, leading, completed: each took a "
                         "snapshot to serve");
        REGISTER_GAUGE(craft_groups_without_replica,
                       "CRAFT groups this node is a member of without a replica here, until a partition move "
                       "replaces this member");
        REGISTER_COUNTER(craft_leaderships_handed_off,
                         "RAFT leaderships this node handed to another member, having no replica of the volume");
        REGISTER_COUNTER(craft_recoveries_failed,
                         "CRAFT partitions whose recovery at restart failed: faulted, they refuse I/O until replaced");
        REGISTER_COUNTER(
            craft_partitions_deleted,
            "CRAFT partitions this node left as their DeleteVolume applied here (deletes, and failed creates' "
            "rollbacks); each replica goes as its group is reaped");
        REGISTER_COUNTER(craft_partitions_purged, "CRAFT partitions purge_volume dropped here, without a RAFT round");
        REGISTER_COUNTER(
            craft_partition_teardowns_failed,
            "CRAFT partitions this node failed to leave or to roll back, or whose replica it couldn't start "
            "removing as their group went: purge_volume retries each");
        register_me_to_farm();
    }
    ~HomeBlocksMetrics() { deregister_me_from_farm(); }
};

class HomeBlocksImpl : public home_blocks, public std::enable_shared_from_this< HomeBlocksImpl > {
    // The free data-plane functions need the system-level guards (restricted / shutting-down / fake-io delay).
    friend async_result< size_t > async_read(volume_handle const&, uint64_t, sisl::sg_list);
    friend async_result< size_t > async_write(volume_handle const&, uint64_t, sisl::sg_list);
    friend async_status async_unmap(volume_handle const&, uint64_t, uint64_t);

    struct homeblks_sb_t {
        uint64_t magic;
        uint32_t version;
        uint32_t flag;
        uint64_t boot_cnt;
        peer_id_t svc_id;

        void init_flag(uint32_t f) { flag = f; }
        void set_flag(uint32_t bit) { flag |= bit; }
        void clear_flag(uint32_t bit) { flag &= ~bit; }
        bool test_flag(uint32_t bit) { return flag & bit; }
    };

private:
    inline static auto const HB_META_NAME = std::string("HomeBlks2");
    static constexpr uint64_t HB_SB_MAGIC{0xCEEDDEEB};
    static constexpr uint32_t HB_SB_VER{0x1};
    static constexpr uint64_t HS_CHUNK_SIZE = 2 * Gi;
    static constexpr uint32_t DATA_BLK_SIZE = 4096;
    static constexpr uint32_t SB_FLAGS_GRACEFUL_SHUTDOWN{0x00000001};
    static constexpr uint32_t SB_FLAGS_RESTRICTED{0x00000002};
    static constexpr uint64_t MAX_VOL_IO_SIZE = 1 * Mi; // 1 MiB

private:
    /// bring-up configuration (devices, threads, app_mem_size, on_svc_id hook)
    home_blocks_config config_;

    /// volume management
    mutable std::shared_mutex vol_lock_;
    std::unordered_map< volume_id_t, volume_handle > vol_map_;
    // CRAFT creates, and CreateVolume applies, in flight on this node: an entry each, so one that ends never clears
    // another's (guarded by vol_lock_)
    std::unordered_multiset< volume_id_t > creating_vols_;
    // A local CRAFT replica being made, by a CreateVolume apply or from a snapshot (guarded by vol_lock_): one at a
    // time per volume, because both write the replica's durable records, and the second's vol_map_ entry would be
    // dropped with its records left behind. NuRaft saves a snapshot's objects while the commit thread still applies, so
    // the two can overlap. Taken together with a check of vol_map_, so neither makes a replica the other published.
    std::unordered_set< volume_id_t > craft_replica_creating_;
    std::atomic< int > craft_create_apply_failures_{0};                // see fail_craft_create_applies_for_test()
    static inline std::atomic< bool > snapshot_bootstrap_held_{false}; // see hold_snapshot_bootstrap_for_test()
    static inline std::atomic< uint64_t > snapshot_receive_stall_{0};  // see stall_snapshot_receive_for_test()
    // Failed CRAFT creates here whose rollback's DeleteVolume may delete the group without having applied here yet
    // (forwarded, or timed out), one mark each from before it proposes: a create retry here doesn't hand back the
    // replica it would remove, until the group goes. OM never creates a volume it deleted again, so its own deletes
    // need no mark (guarded by vol_lock_)
    std::unordered_multiset< volume_id_t > unfinished_deletes_;

    // Index tables recovered and not yet installed in a volume: volume id -> {table, its ordinal}. A volume takes its
    // table at load; one left by a create that crashed stays, holding its ordinal, until that volume's next create
    // takes it.
    mutable std::shared_mutex index_lock_;
    std::unordered_map< std::string, std::pair< shared< VolumeIndexTable >, uint64_t > > idx_tbl_map_;

    // CRAFT durable state records read at boot, by volume id, until their volumes take them. Only on_init_complete()
    // uses it, reading the records and then the volumes on one thread.
    std::unordered_map< volume_id_t, superblk< craft_state_sb_t > > craft_state_sbs_;

    // CRAFT RAFT groups' last snapshots, by group: read at boot, kept up to date by their listeners.
    std::mutex craft_snapshot_mu_;
    std::unordered_map< volume_id_t, superblk< craft_snapshot_sb_t > > craft_snapshot_sbs_; // guarded by the same
    // CRAFT snapshot transfers this member is installing, by group (craft_snapshot::snapshot_receive_sb_t): read at
    // boot, kept by the groups' listeners. Guarded by craft_snapshot_mu_.
    std::unordered_map< volume_id_t, superblk< craft_snapshot::snapshot_receive_sb_t > > craft_snapshot_recv_sbs_;
    // The receive locks' mutexes, by group, while held or waited for (craft_receive_lock). Guarded by
    // craft_snapshot_mu_.
    std::unordered_map< volume_id_t, shared< std::mutex > > craft_receive_mus_;

    // CRAFT groups' exposures, by group: read at boot, updated as their entries apply. The handler is called under
    // craft_exposure_mu_, so it sees each group's changes in log order.
    struct craft_exposure_rec {
        superblk< craft_exposure_sb_t > sb{craft_exposure_meta_name};
        exposure_state state;
    };
    mutable std::mutex craft_exposure_mu_;
    std::unordered_map< volume_id_t, craft_exposure_rec > craft_exposures_; // guarded by craft_exposure_mu_
    shared< craft_handler > craft_handler_;                                 // guarded by craft_exposure_mu_
    // Groups still replaying their logs at boot: their state may be behind or ahead of the log until done.
    std::unordered_set< volume_id_t > craft_exposure_replaying_; // guarded by craft_exposure_mu_
    // Groups whose last reconcile failed to publish this member's endpoint (a member that just joined or installed a
    // snapshot may know no leader yet): reconciled again every second (retry_craft_reconciles()) until one publishes
    // it or finds none due.
    std::unordered_set< volume_id_t > craft_reconcile_retry_; // guarded by craft_exposure_mu_
    // The CRAFT groups this node left (craft_left_sb_t), read at boot.
    std::mutex craft_left_mu_;
    superblk< craft_left_sb_t > craft_left_sb_{craft_left_meta_name}; // guarded by craft_left_mu_
    std::set< volume_id_t > craft_left_;                              // guarded by craft_left_mu_
    // How many departures were noted per group since boot: a create that rejoins forgets the record only if no teardown
    // noted another while it made the replica (forget_craft_left()). Guarded by craft_left_mu_.
    std::unordered_map< volume_id_t, uint64_t > craft_left_gen_;
    // Groups this node is destroying itself (a delete, a create rolled back): their teardown records no departure.
    std::unordered_set< volume_id_t > craft_not_departed_; // guarded by craft_left_mu_
    // Departures noted while the volumes are recovered, not written yet (write_staged_craft_left()). Guarded by
    // craft_left_mu_.
    bool craft_left_staged_{false};
    // Their volumes' removals, started once those departures are written. Guarded by craft_left_mu_.
    std::vector< volume_id_t > craft_removals_staged_;
    ExposureReconciler craft_reconciler_{[this](volume_id_t id) { return reconcile_craft_exposure(id); }};

    // CRAFT reattaches started and not done yet, and what their waiters await: completed when the count drops to 0.
    std::mutex craft_reattach_mu_;
    uint32_t craft_reattaching_{0};                                             // guarded by craft_reattach_mu_
    shared< sisl::async::shared_awaitable< bool > > craft_reattached_{nullptr}; // guarded by craft_reattach_mu_
    std::unordered_set< volume_id_t > craft_unreplayed_; // counted, journal not replayed yet; guarded by the same

    std::atomic< bool > recovery_done_{false};
    bool gracefully_shutdown_{false};
    std::mutex sb_lock_; // this lock is only used when FC is triggered;
    superblk< homeblks_sb_t > sb_;
    peer_id_t our_uuid_;
    shared< VolumeChunkSelector > volume_chunk_selector_;
    shared< VolumeChunkSelector > index_chunk_selector_;
    std::unique_ptr< sisl::IDReserver > ordinal_reserver_;

    // Calls in flight that may touch HomeStore (a const listing too); shutdown waits for them.
    mutable sisl::atomic_counter< uint64_t > outstanding_reqs_{0};
    // Removals accepted by remove_volume whose do_remove_volume has not finished yet; shutdown waits for them.
    std::atomic< uint32_t > pending_vol_removals_{0};
    std::atomic_flag shutdown_started_{};
    std::atomic< bool > is_restricted_{false}; // avoid taking lock in IO path;

    std::promise< void > shutdown_promise_;
    iomgr::timer_handle_t vol_gc_timer_hdl_{iomgr::null_timer_handle};
    iomgr::timer_handle_t shutdown_timer_hdl_{iomgr::null_timer_handle};
    iomgr::timer_handle_t craft_sweep_timer_hdl_{iomgr::null_timer_handle}; // CRAFT: expire_overdue_craft_waits()
    // CRAFT: when this member last handed off each group's leadership, while it leads it without a replica.
    std::mutex craft_handoff_mu_;
    std::unordered_map< volume_id_t, std::chrono::steady_clock::time_point > craft_handed_off_at_;
    // CRAFT: held by a DeleteVolume's apply and a purge across their check that the group isn't leaving already and
    // their leave: HomeStore's leave() assumes one caller at a time.
    std::mutex craft_leave_mu_;
    // CRAFT: set while compact_craft_logs() claims a compaction or one runs. Each blocks on two forced checkpoints, and
    // checkpoints are the process's, so a member that leads many groups doesn't start a thread for each.
    std::atomic< bool > craft_log_compacting_{false};
    // CRAFT: where compact_craft_logs() starts its next sweep of craft_volumes(): after the group it last started a
    // compaction for. A change to the volume map only moves where that is.
    std::atomic< size_t > craft_compaction_next_{0};

    HomeBlocksMetrics metrics_;

public:
    // static uint64_t _hs_chunk_size;
    static shared< HomeBlocksImpl > s_instance_;

public:
    explicit HomeBlocksImpl(home_blocks_config&& cfg);

    ~HomeBlocksImpl() override = default;
    HomeBlocksImpl(const HomeBlocksImpl&) = delete;
    HomeBlocksImpl(HomeBlocksImpl&&) noexcept = delete;
    HomeBlocksImpl& operator=(const HomeBlocksImpl&) = delete;
    HomeBlocksImpl& operator=(HomeBlocksImpl&&) noexcept = delete;

    /// home_blocks
    home_blocks_stats get_stats() const final;
    iomgr::drive_type data_drive_type() const final;

    peer_id_t our_uuid() const final { return our_uuid_; }

    uint64_t max_vol_io_size() const final { return MAX_VOL_IO_SIZE; }

    void shutdown() final;

    /// volume control plane
    [[nodiscard]] async_result< volume_handle > create_volume(volume_info info) final;

    [[nodiscard]] async_status remove_volume(const volume_id_t& id) final;

    [[nodiscard]] result< volume_handle > get_volume(const volume_id_t& id) const final;

    [[nodiscard]] result< volume_stats > get_stats(volume_id_t id) const final;
    [[nodiscard]] result< volume_status > get_status(volume_id_t id) const final;
    std::vector< volume_id_t > volume_ids() const final;
    [[nodiscard]] result< std::vector< volume_id_t > > partition_ids() const final;
    [[nodiscard]] async_status purge_volume(volume_id_t id) final;

    [[nodiscard]] async_status replace_member(volume_id_t const& id, peer_id_t const& out, peer_id_t const& in,
                                              std::string in_member_id = {}) final;
    [[nodiscard]] async_result< exposure_state > expose_volume(volume_id_t id, exposure_client client) final;
    [[nodiscard]] async_status conceal_volume(volume_id_t id, std::string client_name) final;
    [[nodiscard]] async_status set_member_ids(volume_id_t id, std::map< peer_id_t, std::string > ids) final;
    std::optional< exposure_state > get_exposure(volume_id_t const& id) const final;
    void set_craft_handler(std::shared_ptr< craft_handler > handler) final;
    void reconcile_exposure(volume_id_t const& id) final { trigger_craft_reconcile(id); }

    // Index
    shared< hs_index_table_t > recover_index_table(homestore::superblk< homestore::index_table_sb >&& sb);

    // HomeStore
    void init_homestore();
    void init_cp();

    uint64_t get_current_timestamp();

    void on_init_complete();

    void on_write(int64_t lsn, const sisl::blob& header, const sisl::blob& key,
                  const std::vector< homestore::multi_blk_id >& blkids, cintrusive< homestore::repl_req_ctx >& ctx);

    // CRAFT: applies a committed CreateVolume entry on this member, creating its local replica of the volume. Runs on
    // the RAFT commit thread. `replaying`: the commit is a log replay at restart.
    // For a test: the snapshot path's creation (create_craft_volume_from_snapshot(), private), compiled always because
    // the volume tests link the library built without _PRERELEASE.
    status create_craft_volume_from_snapshot_for_test(volume_info&& info) {
        return create_craft_volume_from_snapshot(std::move(info));
    }
    // For a test, compiled always as above: this member's next `n` CreateVolume applies fail before their local create,
    // leaving its group here without a replica.
    void fail_craft_create_applies_for_test(int n) { craft_create_apply_failures_.store(n); }
    // For a test: while set, a snapshot's receiver installs nothing, so a replica it made for the snapshot stays empty
    // behind the install's intent (k_volume_pending), and a restart finds it so. Process-wide, so it holds across a
    // restart of HomeBlocks and from the moment one starts.
    static void hold_snapshot_bootstrap_for_test(bool hold) { snapshot_bootstrap_held_.store(hold); }
    static bool snapshot_bootstrap_held_for_test() { return snapshot_bootstrap_held_.load(); }
    // For a test (Case 8): while `region` is non-zero, a snapshot's receiver installs no region numbered `region` or
    // higher; nuraft asks for the batch again until it's lifted. 0 lifts it. Process-wide, like the hold above, so it
    // holds across a restart of HomeBlocks.
    static void stall_snapshot_receive_for_test(uint64_t region) { snapshot_receive_stall_.store(region); }
    static uint64_t snapshot_receive_stall_for_test() { return snapshot_receive_stall_.load(); }
    void on_create_volume_commit(int64_t lsn, sisl::blob const& key, cintrusive< homestore::repl_req_ctx > const& ctx,
                                 bool replaying);
    // CRAFT: a CreateVolume entry about to commit here. Warns if this node may lack the space for the replica's data
    // and index; it changes nothing (see the .cpp).
    void warn_if_create_wont_fit(int64_t lsn, sisl::blob const& key);
    // CRAFT: applies a committed DeleteVolume entry of volume `id`'s group on this member: it leaves the group. Runs on
    // the RAFT commit thread, also for a log replay at restart. Nothing waits on it: propose() answers its proposer.
    void on_delete_volume_commit(volume_id_t const& id, int64_t lsn, sisl::blob const& key);
    // CRAFT: a volume's RAFT group was destroyed (rollback of its create, or the partition's removal): removes this
    // node's replica, if it has one. Called from HomeStore's reaper reactor: the teardown runs on a worker.
    // Removes `replica`, the destroyed group's replica of volume `id`, unless a newer replica has replaced it.
    void on_craft_group_destroyed(volume_id_t const& id, volume_handle const& replica);
    // A CRAFT group's destroy, split around HomeStore's permanent_destroy(): note_craft_group_destroyed() records it
    // from the listener's on_destroy(), which runs first, and on_craft_group_left() starts the replica's removal once
    // HomeStore has dropped the group. Because the removal forces a checkpoint, and HomeStore's checkpoint flush writes
    // every group's superblock it still holds, the one being freed included.
    void note_craft_group_destroyed(volume_id_t const& id);
    void on_craft_group_left(volume_id_t const& id);
    // Removes `replica` once HomeStore has dropped the group `destroyed` (the group as it was when it left) from its
    // map, on a thread of its own: removing earlier forces a checkpoint whose flush writes the freed superblock.
    void remove_replica_once_group_gone(volume_id_t const& id, std::weak_ptr< void const > destroyed,
                                        volume_handle const& replica);
    std::mutex craft_destroyed_mu_;
    std::set< volume_id_t > craft_destroyed_; // guarded by craft_destroyed_mu_
    // Groups in teardown (on_craft_group_left()), each with the group destroyed, until the replica's removal is taken:
    // by the teardown, if it finds the replica published, or by a snapshot's creation of it
    // (create_craft_volume_from_snapshot()), which publishes it and then looks here. Each takes it by erasing the
    // entry, so exactly one removes the replica, whichever order the two run in. Guarded by craft_destroyed_mu_.
    // The group is held by a weak pointer, compared by owner, because a raw address can be reused by a later group of
    // the same id once the destroyed one is freed; the weak pointer keeps its control block, so its identity can't be.
    // A teardown that finds no replica and no snapshot creation in flight drops its entry: none can need it.
    std::map< volume_id_t, std::weak_ptr< void const > > craft_left_without_replica_;
    // Snapshot creations of a replica (create_craft_volume_from_snapshot()) in flight, an entry each: from before the
    // creation checks its group until it has looked for the teardown's entry above. Guarded by craft_destroyed_mu_.
    std::multiset< volume_id_t > craft_snapshot_creating_;
    // CRAFT: rolls a failed create back, deleting the partition through its group (see the .cpp). Blocks: never on a
    // reactor. Returns whether its DeleteVolume may delete the group without having applied here yet.
    bool remove_craft_group(volume_id_t const& id);
    // CRAFT: a RAFT group's last snapshot, in its own record: nuraft takes one every snapshot_freq_distance entries and
    // compacts the log on it, and needs it back after a restart. With it, the CRAFT snapshot's object 0 | 0 captured at
    // its lsn (resync.md 4.9), which a leader serves on every retry and after a restart, so a receiver always sees the
    // tuple of that lsn, not one sampled when the object is read. Empty `meta`: this member had no replica to capture
    // from (or the record predates it), so it can't serve that snapshot. nullopt if the group has none.
    struct craft_snapshot_record {
        int64_t lsn{-1};
        sisl::io_blob_safe ctx{};
        std::vector< uint8_t > meta{};
    };
    std::optional< craft_snapshot_record > craft_snapshot(volume_id_t const& group_id);
    void save_craft_snapshot(volume_id_t const& group_id, homestore::snapshot_context& ctx,
                             std::vector< uint8_t > const& meta);
    void remove_craft_snapshot(volume_id_t const& group_id);
    // CRAFT: applies a committed AddExposure, AddEndpoint or RemExposure of the group, its record written before the
    // handler hears of it, and completes this node's proposal of it. Nothing reaches the handler while `replaying`.
    // Runs on the RAFT commit thread.
    void on_craft_exposure_commit(volume_id_t const& group_id, int64_t lsn, CraftEntryType type, sisl::blob const& key,
                                  cintrusive< homestore::repl_req_ctx > const& ctx, bool replaying);
    void remove_craft_exposure(volume_id_t const& group_id);
    // CRAFT snapshots carry the group's exposure (craft_snapshot::snapshot_meta::exposure). The image of this member's,
    // as it serves one: an unexposed state if it has none, so a receiver drops an exposure it kept past a conceal.
    std::vector< uint8_t > craft_exposure_image(volume_id_t const& group_id) const;
    // Makes the exposure a received snapshot carries this member's, its record written before the handler hears of it.
    // The snapshot is ahead of this member's log, and the entries after it apply on top. Endpoints are reconciled once
    // the install completes, not here: a member behind its install barrier doesn't serve yet.
    void adopt_craft_exposure(volume_id_t const& group_id, exposure_state s);
    // A member left the group (a completed replace_member): its endpoint goes from the exposure, its record written
    // before the handler hears of it. Runs on the RAFT commit thread, at the same entry on every member.
    void drop_craft_endpoint(volume_id_t const& group_id, peer_id_t const& member);
    // CRAFT: this node left the group (its replica destroyed). Saved, so a replica of it made again is a joiner.
    // `write` false stages it in memory, for write_staged_craft_left(): inside a meta-block recovery callback, which
    // holds HomeStore's meta lock.
    void note_craft_group_left_here(volume_id_t const& group_id, bool write = true);
    // Writes the departures staged, then starts the removals staged with them (stage_craft_removal()).
    void write_staged_craft_left();
    void stage_craft_removal(volume_id_t const& id);
    // The group's coming teardown removes the partition (a delete, a create rolled back): no departure to record.
    void not_a_departure(volume_id_t const& group_id);
    // Whether this node left the group before; forget_craft_left() once a replica made again is marked a joiner.
    // Whether this node left the group before, with the departure generation forget_craft_left() takes.
    std::optional< uint64_t > left_craft_group(volume_id_t const& group_id);
    // Forgets the departure, unless another was noted since `gen` (a teardown racing the rejoining create).
    void forget_craft_left(volume_id_t const& group_id, uint64_t gen);
    void write_craft_left_locked();
    void on_craft_left_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    // CRAFT, every second from the sweep: a pending joiner of a partition with no session settles if it can
    // (CraftReplDev::settle_joiner_without_session()).
    void settle_craft_joiners();
    // CRAFT, a move that couldn't add its new member: the task cleaned, then `out` a voter again, each best effort
    // (replace_member()). False if `in` is a member after all, which leaves the move to complete forward.
    sisl::async::task< bool > rollback_replace(volume_id_t id, std::string task_id, homestore::replica_member_info out,
                                               homestore::replica_member_info in);
    // CRAFT, a move's member once it is in the group: its id set (set_member_ids()) unless already set or empty.
    // operation_in_progress if setting it failed: the caller's resend asks again.
    async_status name_member(volume_id_t id, peer_id_t member, std::string member_id);
    // Whether this member's exposure record holds every one of `ids` already: a resend proposes nothing, and so needs
    // no leader (a member just restarted, say).
    bool member_ids_recorded(volume_id_t const& id, std::map< peer_id_t, std::string > const& ids) const;
    void notify_craft_volume_created(volume_handle const& vol);
    bool is_craft_destroyed(volume_id_t const& id);
    // CRAFT: a group got its listener (`recovered`: its log is still to replay), or has replayed its log. Once
    // replayed, the handler hears of the group's exposure and this member's endpoint is reconciled.
    void on_craft_group_listened(volume_id_t const& group_id, bool recovered);
    void on_craft_group_replayed(volume_id_t const& group_id);
    // CRAFT: gets this member's endpoint for the group into its exposure if it is due (endpoint_to_publish()), on a
    // worker, never two at once for a group.
    void trigger_craft_reconcile(volume_id_t const& group_id);
    // CRAFT: this member was elected leader of a volume's RAFT group. Without a replica here that serves, it would fail
    // every CRAFT op of the volume, so it hands leadership to another member. The hand-off runs on a worker, inline if
    // called on one: never with a lock held.
    void on_craft_group_leader(volume_id_t const& id);
    // CRAFT: the groups this node is a member of without a replica of their volume here (a local create that failed
    // leaves one), other than those of a create in flight here and those being destroyed.
    int64_t craft_groups_without_replica() const;
    // CRAFT: the transfer a receiver is installing for a group (snapshot_receive_sb_t + its encoded object 0 | 0).
    struct craft_snapshot_receive {
        craft_snapshot::snapshot_receive_sb_t hdr{};
        std::vector< uint8_t > meta{};
    };
    void save_craft_snapshot_receive(craft_snapshot_receive const& rec);
    // One attempt of the above for a group: false to try again later.
    bool finish_received_snapshot_install(volume_id_t const& group, craft_snapshot_receive const& rec,
                                          craft_snapshot::snapshot_meta const& meta);
    std::optional< craft_snapshot_receive > craft_snapshot_receive_record(volume_id_t const& group);
    bool has_craft_snapshot_receive(volume_id_t const& group);
    // A replica created for a snapshot install whose barrier wasn't saved yet (a receive record with next_region
    // k_volume_pending) is held behind the barrier: it is empty, and a client finding it would take it for the volume.
    void hold_pending_snapshot_install(volume_id_t const& group, CraftReplDev& dev);
    // At a restart: completes, behind its barrier, each install whose every object was received and whose snapshot
    // context was saved, but that didn't complete (nuraft compacts through L before apply_snapshot(), so it won't send
    // the snapshot again). Removes the receive record of each one completed whose apply_snapshot() never came.
    void finish_received_snapshot_installs();
    // A group's receive lock, held while it lives: serializes the group's snapshot receive (the listener's
    // write_snapshot_obj() and apply_snapshot()), its teardown's removal of the receive record, and the restart's
    // completion of an install received before it (finish_received_snapshot_installs()). The registry keeps a group's
    // mutex only while a lock holds or waits for it: the last to let go removes the entry, so the groups torn down
    // leave none behind, and a later lock makes a new mutex, which nobody holds the old one against.
    class craft_receive_lock {
    public:
        craft_receive_lock(HomeBlocksImpl& hb, volume_id_t const& group);
        ~craft_receive_lock();
        craft_receive_lock(craft_receive_lock const&) = delete;
        craft_receive_lock& operator=(craft_receive_lock const&) = delete;

    private:
        HomeBlocksImpl& hb_;
        volume_id_t group_;
        shared< std::mutex > mu_; // counted while held or waited for, so the registry keeps it
    };
    void remove_craft_snapshot_receive(volume_id_t const& group);
    // CRAFT: creates a group's volume on this member from a snapshot's definition (a learner, or a member that lost
    // it): what applying the CreateVolume entry would have done, which the snapshot compacted away.
    // Counted and bookkept as on_create_volume_commit() does, because a snapshot can arrive while HomeBlocks shuts
    // down: refused once shutdown started, and shutdown waits for one already running.
    status create_craft_volume_from_snapshot(volume_info&& info);
    // Holds off shutdown while the returned handle lives (counted with the outstanding requests); null once shutdown
    // started. For work that outlives the call that starts it, such as a leader's RetainFrom round.
    shared< void > hold_off_shutdown();
    // CRAFT: the checkpoint step. Persists every CRAFT partition's durable state, with the RAFT entries it has not
    // applied yet; stops the process if one can't be.
    sisl::async::task< void > save_craft_states();
#ifdef _PRERELEASE
    // Reads every CRAFT state record in the meta service again, as a boot does, and hands them over by volume.
    std::unordered_map< volume_id_t, superblk< craft_state_sb_t > > read_craft_state_records() {
        homestore::hs()->meta_service().read_sub_sb(craft_state_meta_name);
        return std::exchange(craft_state_sbs_, {});
    }
#endif
    // CRAFT: HomeStore asks for a new RAFT group's listener on the thread that instantiated the group.
    static void on_craft_group_made(volume_id_t const& id) {
        if (forming_ && forming_->id == id) { forming_->made = true; }
    }

    void start_reaper_thread();
    // CRAFT: a volume loaded at boot reopens its journal: its reattach is counted from now on, so a checkpoint, even
    // one a partition recovered earlier triggers, waits for the entries held for it.
    void expect_craft_reattach(volume_id_t const& id);
    // CRAFT: that journal replayed: the volume's device is made and recovered on a worker (reattach_craft_volume),
    // counted until published. HomeStore calls this from the replay, with the log device locked. `vol`: null if gone.
    void on_craft_journal_replayed(volume_id_t const& id, volume_handle vol,
                                   shared< homestore::home_log_store > journal);
    // CRAFT: one counted reattach is over.
    void end_craft_reattach();
    // CRAFT: once no reattach is pending. A checkpoint's flush waits for this, so it never covers entries a volume
    // holds for its device.
    sisl::async::task< void > craft_reattaches_done();
    // CRAFT, end of init: faults for good the partitions whose journal never replayed, then waits for every reattach.
    void finish_craft_reattach();
    // CRAFT, at shutdown: stops every CRAFT device (CraftReplDev::stop), keeping their queued entries.
    void stop_craft_devices();
    // CRAFT, at shutdown, before it waits for the requests in flight: ends every device's proposals
    // (CraftReplDev::stop_proposing()).
    void stop_craft_proposals();
    // CRAFT, every second from start_reaper_thread()'s timer: fails each device's proposals and journal writes past
    // their deadline (CraftReplDev::expire_overdue()), those of a volume being destroyed too.
    void expire_overdue_craft_waits();
    // Every CRAFT device keeps its own pin while it needs one (CraftReplDev::tend_own_pin()).
    void tend_craft_own_pins();
    // CRAFT, every second from the same timer: each device's client-liveness watchdog (CraftReplDev::tick_watchdog()).
    void tick_craft_watchdogs();
    // CRAFT, on a worker: hands the group's RAFT leadership off if this member leads it without a replica here that
    // serves, unless it did within craft_leadership_handoff_backoff_ms (it keeps leadership; retry_craft_handoffs()
    // tries again).
    // `elected`: on the election itself (on_craft_group_leader()), not a retry.
    void hand_off_craft_leadership(volume_id_t const& id, bool elected);
    // CRAFT, every second from the same timer: hands off again the groups whose backoff is over, and checks those whose
    // replica here doesn't serve: it may have stopped after the election.
    void retry_craft_handoffs();
    // CRAFT, every second from the same timer: reconciles again each group whose endpoint wasn't published.
    void retry_craft_reconciles();
    // CRAFT, every second from the same timer, while craft_log_compaction_enabled and craft_snapshot_enabled (both on
    // by default): compacts the RAFT log of each group this member leads past a member the journal retention cap left
    // behind (CraftReplDev::claim_log_compaction()), so nuraft sends that member a snapshot (resync.md 4.8). One
    // compaction runs at a time in the process.
    void compact_craft_logs();
    // CRAFT, every second from the same timer: refreshes each CRAFT volume's metrics (volume::publish_craft_metrics()).
    void publish_craft_metrics();
    // A trigger_snapshot_creation() off nuraft's commit thread: compact_craft_logs()', or a listener's own (a snapshot
    // read, a pin round, a pin release). HomeStore takes that snapshot on the calling thread, compacts the log only if
    // it took one, and reports nothing: the group's listener reads the snapshot's CRAFT state only if nothing commits
    // past it meanwhile, and records here that it did.
    struct manual_craft_snapshot {
        int64_t taken{-1}; // the RAFT index of the snapshot taken, with the CRAFT state at it; -1 if none
        // Whether the listener was asked for a new one: not when HomeStore refused (one at the last commit already,
        // or one being taken), nor when the listener holds one at or above the index.
        bool attempted{false};
    };
    static inline thread_local manual_craft_snapshot* t_manual_craft_snapshot{nullptr};
    std::vector< volume_handle > craft_volumes() const;

    void fault_containment(const volume_handle vol, const std::string& reason = "");
    bool fc_on() const;
    void exit_fc(volume_handle& vol);
    bool is_restricted() const { return is_restricted_.load(); }
    bool is_shutting_down() const { return shutdown_started_.test(); }
    hs_chunk_size_cfg_t get_chunk_size() const;
    bool dynamic_chunk_allocation() const;
    bool is_graceful_shutdown() const { return gracefully_shutdown_; }
    bool has_pending_chunk_releases() const;
    home_blocks_config const& config() const { return config_; }
    HomeBlocksMetrics& metrics() { return metrics_; }
    // CRAFT process mode: every volume is a CRAFT partition replicated by its own RAFT group.
    bool is_craft() const { return config_.repl_mode == replication_mode::CRAFT; }

public:
    // public static APIs;
    static shared< HomeBlocksImpl > instance() { return s_instance_; }
    static void reset_instance() {
        if (s_instance_) {
            s_instance_.reset();
            s_instance_ = nullptr;
        }
    }

private:
    // Should only be called for first-time-boot
    void superblk_init();
    void check_craft_journal_flush_settings() const;
    void register_metablk_cb();

    void get_dev_info(std::vector< homestore::dev_info >& device_info, bool& has_data_dev, bool& has_fast_dev);

    dev_type get_device_type(std::string const& devname);

    void update_vol_sb_cb(uint64_t volume_ordinal, const std::vector< chunk_num_t >& chunk_ids);

    // CRAFT: creates this member's replica of a volume a committed CreateVolume entry defines.
    // before_serving runs on the new replica's device before anything can reach it, peers included (see
    // create_craft_volume_from_snapshot()).
    // `joiner`: the replica joins its group empty (a snapshot made it, or a CreateVolume that doesn't list this node).
    status create_craft_volume_local(volume_info&& info,
                                     std::function< void(CraftReplDev&) > const& before_serving = {},
                                     bool joiner = false);

    // CRAFT create_volume on the member that receives it. form_craft_volume blocks (group formation, then the wait
    // for CreateVolume), so it runs on a thread of its own, never on a reactor.
    async_result< volume_handle > create_craft_volume(volume_info info);
    status validate_craft_volume(volume_info const& info) const;
    result< volume_handle > form_craft_volume(volume_info info);
    // CRAFT remove_volume on any member. delete_craft_volume blocks (proposing waits for a log flush on the leader,
    // then for propose()'s answer), so it runs on a thread of its own, never on a reactor.
    async_status remove_craft_volume(volume_id_t id);
    status delete_craft_volume(volume_id_t const& id);
    status purge_craft_volume(volume_id_t const& id);
    // A failed create's rollback marks volume `id` before proposing, so the group's destruction, which clears every
    // mark, can't come first; it unmarks its own mark unless its DeleteVolume may still delete the group
    // (unfinished_deletes_).
    void mark_unfinished_delete(volume_id_t const& id);
    void unmark_unfinished_delete(volume_id_t const& id);
    // This member left volume `id`'s group (a DeleteVolume's apply, a purge): ends its replica's proposals in flight,
    // which can't commit here any more, well before the replica's removal waits for its requests in flight.
    void end_craft_proposals(volume_id_t const& id);
    // The group this thread's create_repl_dev forms, and whether that call made it rather than was handed one a peer's
    // join installed: nuraft_mesg instantiates a group once, on the thread whose create or join won.
    struct craft_group_forming {
        volume_id_t id;
        bool made{false};
    };
    static inline thread_local craft_group_forming* forming_{nullptr};

    // recovery apis
    void on_hb_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    void on_vol_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    void on_craft_state_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    void on_craft_snapshot_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    void on_craft_exposure_meta_blk_found(sisl::byte_view const& buf, void* cookie);
    void write_craft_exposure(volume_id_t const& group_id, craft_exposure_rec& rec);
    // Shutdown waits while one is held.
    class OutstandingRef {
    public:
        explicit OutstandingRef(HomeBlocksImpl& hb) : hb_{hb} { hb_.inc_ref(); }
        OutstandingRef(OutstandingRef const&) = delete;
        OutstandingRef& operator=(OutstandingRef const&) = delete;
        ~OutstandingRef() { hb_.dec_ref(); }

    private:
        HomeBlocksImpl& hb_;
    };
    // The volume and its CRAFT device for an expose or conceal.
    result< std::pair< volume_handle, shared< CraftReplDev > > > exposure_device(volume_id_t const& id) const;
    sisl::async::task< void > reconcile_craft_exposure(volume_id_t group_id);
    void start_craft_reconcile(volume_id_t const& group_id);
    sisl::async::task< void > settle_craft_joiner(shared< CraftReplDev > dev, volume_handle vol,
                                                  shared< OutstandingRef > ref, uint32_t timeout_ms);
    sisl::async::task< void > run_craft_reconcile(volume_id_t group_id, shared< OutstandingRef > ref);
    void on_craft_snapshot_receive_meta_blk_found(sisl::byte_view const& buf, void* cookie);

    void vol_gc();

    // Coroutine driving the actual volume teardown (co_awaits volume::destroy); launched via detach on a
    // worker reactor by remove_volume so the reactor yields during the destroy's CP flush instead of parking.
    sisl::async::task< void > do_remove_volume(volume_id_t id);
    // CRAFT: one volume's reattach (volume::reattach_craft_dev), counted in craft_reattaching_.
    sisl::async::task< void > reattach_craft_volume(volume_handle vol, shared< homestore::home_log_store > journal);
    // Starts a volume's teardown (do_remove_volume) on a worker. False if the system is restricted or shutting down.
    bool start_volume_removal(volume_id_t const& id);

    uint64_t gc_timer_nsecs() const;

    void inc_ref(uint64_t n = 1) const { outstanding_reqs_.increment(n); }
    void dec_ref(uint64_t n = 1) const { outstanding_reqs_.decrement(n); }
    bool can_shutdown() const;

    bool no_outstanding_vols() const;

    std::future< void > shutdown_start();
    void do_shutdown();
    uint64_t shutdown_timer_nsecs() const;

#ifdef _PRERELEASE
    // For testing purpose only
    // If delay flip is not set, false will be returned;
    // If delay flip is set, it will delay the IOs for a given volume_handle
    bool delay_fake_io(volume_handle vol);
#endif
};

class HBIndexSvcCB : public homestore::IndexServiceCallbacks {
public:
    HBIndexSvcCB(HomeBlocksImpl* hb) : hb_(hb) {}
    shared< homestore::IndexTableBase >
    on_index_table_found(homestore::superblk< homestore::index_table_sb >&& sb) override {
        LOGI("Recovered index table to index service");
        return hb_->recover_index_table(std::move(sb));
    }

private:
    HomeBlocksImpl* hb_;
};

class HBFCSvcCB : public homestore::FaultContainmentCallback {
public:
    HBFCSvcCB(HomeBlocksImpl* hb) : hb_(hb) {}

    void on_fault_containment(const homestore::FaultContainmentEvent event, void* cookie,
                              const std::string& reason) override {
        if (event == homestore::FaultContainmentEvent::ENTER_GLOBAL) {
            hb_->fault_containment(nullptr);
            LOGI("Global fault containment event received, reason: {}", reason);
            DEBUG_ASSERT(cookie == nullptr, "Global fault containment event should not have a cookie");
            return;
        }

        if (cookie == nullptr) {
            LOGW("Fault containment event received with null cookie, ignoring");
            return;
        }

        auto vol_id = static_cast< volume_id_t* >(cookie);
        auto vol = hb_->get_volume(*vol_id);
        if (!vol) {
            LOGW("Fault containment event for unknown volume {}, ignoring", boost::uuids::to_string(*vol_id));
            return;
        }
        if (event == homestore::FaultContainmentEvent::ENTER) {
            hb_->fault_containment(*vol, reason);
        } else if (event == homestore::FaultContainmentEvent::EXIT) {
            hb_->exit_fc(*vol);
        }
    }

private:
    HomeBlocksImpl* hb_;
};

} // namespace homeblocks
