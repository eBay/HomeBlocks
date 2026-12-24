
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
#include <functional>
#include <map>

#include "hb_internal.hpp"
#include <sisl/utility/obj_life_counter.hpp>
#include "sisl/utility/enum.hpp"
#include <homestore/homestore.hpp>
#include <homestore/index/index_table.hpp>
#include <homestore/replication/repl_dev.hpp>
#include <homestore/logstore/log_store_internal.hpp>
#include <iomgr/io_op.hpp>
#include <future>
#include <sisl/async/task.hpp>
#include <sisl/async/value_awaitable.hpp>
#include <sisl/async/when_all.hpp>
#include <sisl/metrics/metrics.hpp>

#if USE_FIXED_INDEX
#include "index_fixed_table.hpp"
#else
#include "index_prefix_table.hpp"
#endif

#include "volume_chunk_selector.hpp"
#include "io_req.hpp"
#include "craft/craft_repl_dev.hpp" // CraftReplDev: the volume's CRAFT backend (complete type -- held by value in a shared<>)
#include "sisl/utility/atomic_counter.hpp"

namespace homeblocks {

using VolIdxTablePtr = shared< VolumeIndexTable >;

using ReplDevPtr = shared< homestore::repl_dev >;
using index_cfg_t = homestore::BtreeConfig;

using read_blks_list_t = std::vector< std::pair< lba_t, homestore::multi_blk_id > >;
struct vol_read_ctx {
    const io_req* req;
    uint32_t blk_size;
    index_kv_list_t index_kvs{};
};

struct VolJournalEntry {
    lba_t start_lba;
    lba_count_t nlbas;
    uint16_t num_old_blks;
};

ENUM(MsgType, uint8_t, READ, WRITE, UNMAP);
struct MsgHeader {
    MsgHeader() = default;
    MsgType msg_type;
    volume_id_t volume_id;

    std::string to_string() const {
        return fmt::format(" msg_type={}volume={}\n", enum_name(msg_type), boost::uuids::to_string(volume_id));
    }
};

class VolumeMetrics : public sisl::MetricsGroup {
public:
    explicit VolumeMetrics(const std::string& vol_name) : sisl::MetricsGroup("volume", vol_name) {
        // counters
        REGISTER_COUNTER(volume_read_count, "Total volume read operations", "volume_op_count", {"op", "read"});
        REGISTER_COUNTER(volume_write_count, "Total volume write operations", "volume_op_count", {"op", "write"});
        REGISTER_COUNTER(volume_write_size_total, "Total volume data size written", "volume_data_size",
                         {"op", "write"});
        REGISTER_COUNTER(volume_read_size_total, "Total volume data size read", "volume_data_size", {"op", "read"});
        // gauges
        REGISTER_GAUGE(volume_data_used_size, "Total volume data used size");
        // histograms
        REGISTER_HISTOGRAM(volume_write_size_distribution, "Distribution of volume write sizes",
                           HistogramBucketsType(OpSizeBuckets));
        REGISTER_HISTOGRAM(volume_read_size_distribution, "Distribution of volume read sizes",
                           HistogramBucketsType(OpSizeBuckets));
        REGISTER_HISTOGRAM(volume_read_latency, "volume overall read latency", "volume_op_latency", {"op", "read"},
                           HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_write_latency, "volume overall write latency", "volume_op_latency", {"op", "write"},
                           HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_data_read_latency, "volume data blocks read latency", "volume_data_op_latency",
                           {"op", "read"}, HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_data_write_latency, "volume data blocks write latency", "volume_data_op_latency",
                           {"op", "write"}, HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_map_read_latency, "volume mapping read latency", "volume_map_op_latency",
                           {"op", "read"}, HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_map_write_latency, "volume mapping write latency", "volume_map_op_latency",
                           {"op", "write"}, HistogramBucketsType(OpLatecyBuckets));
        REGISTER_HISTOGRAM(volume_journal_write_latency, "volume journal write latency", "volume_journal_op_latency",
                           {"op", "write"}, HistogramBucketsType(OpLatecyBuckets));

        register_me_to_farm();
        attach_gather_cb(std::bind(&VolumeMetrics::on_gather, this));
    }

    VolumeMetrics(const VolumeMetrics&) = delete;
    VolumeMetrics(VolumeMetrics&&) noexcept = delete;
    VolumeMetrics& operator=(const VolumeMetrics&) = delete;
    VolumeMetrics& operator=(VolumeMetrics&&) noexcept = delete;
    ~VolumeMetrics() { deregister_me_from_farm(); }

    void on_gather();
};

// A CRAFT volume's resync state as this member sees it (CraftReplDev::metrics_sample()), refreshed by HomeBlocks' 1 s
// CRAFT sweep (volume::publish_craft_metrics()). docs/craft/api.md, Metrics.
class CraftVolumeMetrics : public sisl::MetricsGroup {
public:
    explicit CraftVolumeMetrics(const std::string& vol_name) : sisl::MetricsGroup("craft_volume", vol_name) {
        REGISTER_GAUGE(craft_commit_lsn, "CRAFT: the dLSN this member's committed prefix ends at (-1: none)");
        REGISTER_GAUGE(craft_last_append_lsn, "CRAFT: the highest dLSN this member journaled (-1: none)");
        REGISTER_GAUGE(craft_missing_slots, "CRAFT: dLSNs between commit_lsn and last_append_lsn this member lacks");
        REGISTER_GAUGE(craft_catch_up_target, "CRAFT: the highest Sync watermark this member's catch-up works to");
        REGISTER_GAUGE(craft_catch_up_reclaimed_below,
                       "CRAFT: in this member's current catch-up, a responder had reclaimed the dLSNs below this: a "
                       "snapshot brings them, not a fetch (-1: none)");
        REGISTER_GAUGE(craft_owner_pins_pruned,
                       "CRAFT: members' own journal pins this member dropped past craft_retain_max_slots since it "
                       "started: each such member may need a snapshot or a partition move");
        REGISTER_GAUGE(craft_journal_floor, "CRAFT: this member's journal holds nothing at or below this dLSN");
        REGISTER_GAUGE(craft_log_compacted_through,
                       "CRAFT: the RAFT index this member compacted its log through (-1: none)");
        REGISTER_GAUGE(craft_retention_cut,
                       "CRAFT: the dLSN a retention round lets this member's reclaim reach past the set-wide committed "
                       "prefix (-1: none)");
        REGISTER_GAUGE(craft_member_lag_raft_entries,
                       "CRAFT: on the leader, the RAFT entries the member furthest behind lacks (0 elsewhere)");
        REGISTER_GAUGE(craft_snapshot_installing, "CRAFT: 1 while this member installs a snapshot");
        REGISTER_GAUGE(craft_snapshot_regions_installed,
                       "CRAFT: regions of the snapshot this member installs, installed so far");
        REGISTER_GAUGE(craft_snapshot_regions, "CRAFT: regions of the snapshot this member installs");
        register_me_to_farm();
    }

    CraftVolumeMetrics(const CraftVolumeMetrics&) = delete;
    CraftVolumeMetrics(CraftVolumeMetrics&&) noexcept = delete;
    CraftVolumeMetrics& operator=(const CraftVolumeMetrics&) = delete;
    CraftVolumeMetrics& operator=(CraftVolumeMetrics&&) noexcept = delete;
    ~CraftVolumeMetrics() { deregister_me_from_farm(); }
};

class volume : public std::enable_shared_from_this< volume > {
public:
    inline static auto const VOL_META_NAME = std::string("Volume2"); // different from old releae;
    static constexpr uint64_t MAX_NAME_LEN = 99; // the longest name the superblock keeps; it truncates longer ones
private:
    static constexpr uint64_t VOL_SB_MAGIC = 0xc01fadeb; // different from old release;
    static constexpr uint64_t VOL_SB_VER = 0x4;          // 0x4: repl_mode and the CRAFT journal ids
    static constexpr uint64_t VOL_NAME_SIZE = MAX_NAME_LEN + 1;
    static constexpr homestore::csum_t init_crc_16 = 0x8005;

    struct vol_sb_t {
        uint64_t magic;
        uint32_t version;
        uint32_t num_streams{0}; // number of streams in the volume; only used in HDD case;
        uint32_t page_size;
        uint64_t size; // privisioned size in bytes of volume;
        volume_id_t id;
        char name[VOL_NAME_SIZE];
        volume_state state{volume_state::INIT};
        uint64_t ordinal; // Id unique to local homeblk instance.
        uint32_t pdev_id; // All chunks for this volume allocated from this physical dev.
        uint32_t num_chunks;
        replication_mode repl_mode{replication_mode::DISABLED};
        homestore::logdev_id_t journal_logdev_id{0}; // CRAFT: the volume's own journal (logdev + log store)
        homestore::logstore_id_t journal_store_id{0};
        // List of chunk ids allocated for this volume are stored after this.

        void init(uint32_t page_sz, uint64_t sz_bytes, volume_id_t vid, std::string const& name_str, uint64_t ord,
                  uint32_t pdev, std::vector< homestore::chunk_num_t > const& chunk_ids) {
            magic = VOL_SB_MAGIC;
            version = VOL_SB_VER;
            page_size = page_sz;
            size = sz_bytes;
            id = vid;
            ordinal = ord;
            // name will be truncated if input name is longer than VOL_NAME_SIZE;
            std::strncpy((char*)name, name_str.c_str(), VOL_NAME_SIZE - 1);
            name[VOL_NAME_SIZE - 1] = '\0';

            // Store the pdev, num_chunks and chunk id's.
            pdev_id = pdev;
            num_chunks = chunk_ids.size();
            auto chunk_id_ptr = get_chunk_ids_mutable();
            for (auto& chunk_id : chunk_ids) {
                *chunk_id_ptr = chunk_id;
                chunk_id_ptr++;
            }
        }

        homestore::chunk_num_t* get_chunk_ids_mutable() {
            return reinterpret_cast< homestore::chunk_num_t* >(reinterpret_cast< uint8_t* >(this) + sizeof(vol_sb_t));
        }

        const homestore::chunk_num_t* get_chunk_ids() const {
            return reinterpret_cast< const homestore::chunk_num_t* >(reinterpret_cast< const uint8_t* >(this) +
                                                                     sizeof(vol_sb_t));
        }
    };

public:
    explicit volume(volume_info&& info, shared< VolumeChunkSelector > vol_chunk_sel,
                    shared< VolumeChunkSelector > index_chunk_sel) :
            sb_{VOL_META_NAME}, volume_chunk_selector_{vol_chunk_sel}, index_chunk_selector_{index_chunk_sel} {
        vol_info_ = std::make_shared< volume_info >(std::move(info));
        metrics_ = std::make_unique< VolumeMetrics >(vol_info_->name);
        if (is_craft()) { craft_metrics_ = std::make_unique< CraftVolumeMetrics >(vol_info_->name); }
    }
    explicit volume(sisl::byte_view const& buf, void* cookie, shared< VolumeChunkSelector > vol_chunk_sel,
                    shared< VolumeChunkSelector > index_chunk_sel);
    volume(volume const& volume) = delete;
    volume(volume&& volume) = default;
    volume& operator=(volume const& volume) = delete;
    volume& operator=(volume&& volume) = default;

    virtual ~volume() = default;

    // static APIs exposed to HomeBlks Implementation Layer;
    static volume_handle make_volume(sisl::byte_view const& buf, void* cookie,
                                     shared< VolumeChunkSelector > volume_chunk_sel,
                                     shared< VolumeChunkSelector > index_chunk_sel) {
        auto vol = std::make_shared< volume >(buf, cookie, volume_chunk_sel, index_chunk_sel);
        auto ret = vol->init(true /*is_recovery*/);
        return ret ? vol : nullptr;
    }
    void get_stats(volume_stats& stats) const {
        stats.id = vol_info_->id;
        stats.state = sb_->state;
    }
    // Reads the RAFT group and the chunks, so the caller counts the volume in flight and skips one being destroyed.
    volume_status get_status() const;

    static volume_handle make_volume(volume_info&& info, shared< VolumeChunkSelector > volume_chunk_sel,
                                     shared< VolumeChunkSelector > index_chunk_sel) {
        auto vol = std::make_shared< volume >(std::move(info), volume_chunk_sel, index_chunk_sel);
        auto ret = vol->init(false /* is_recovery */);
        // in failure case, volume shared ptr will be destroyed automatically;
        return ret ? vol : nullptr;
    }

    // CRAFT: creates this node's replica of a partition whose RAFT group (the volume's repl dev) already exists: data
    // chunks, the volume's own journal, the index table and the superblock, then the CraftReplDev on top. Applied on
    // CreateVolume commit. `orphan_idx` is the index table of a create that crashed before its superblock, reused
    // instead of creating a second table for the same volume.
    // `my_id` is this member's id in the group, which proposes through it.
    static volume_handle make_craft_volume(volume_info&& info, shared< VolumeChunkSelector > volume_chunk_sel,
                                           shared< VolumeChunkSelector > index_chunk_sel, bool dynamic_chunk_alloc,
                                           VolIdxTablePtr orphan_idx, peer_id_t const& my_id,
                                           std::function< void(CraftReplDev&) > const& before_serving = {},
                                           bool joiner = false) {
        auto vol = std::make_shared< volume >(std::move(info), volume_chunk_sel, index_chunk_sel);
        if (!vol->init_craft(dynamic_chunk_alloc, std::move(orphan_idx), my_id, before_serving, joiner)) {
            return nullptr;
        }
        return vol;
    }

    VolIdxTablePtr indx_table() const { return indx_tbl_; }
    volume_id_t id() const { return vol_info_->id; };
    uint64_t ordinal() const { return vol_info_->ordinal; }
    std::string id_str() const { return boost::uuids::to_string(vol_info_->id); };
    const ReplDevPtr& rd() const { return rd_; }

    // The CRAFT per-replica backend: the volume's own CraftReplDev, which the public CRAFT free functions in
    // home_blocks.hpp forward to 1:1 (see craft_api.cpp). Null on a non-CRAFT volume and until a CRAFT volume is
    // wired -- those verbs then return not_supported. HomeBlocks is the CRAFT *backend*, so this is a concrete
    // engine object, NOT a craft::craft_replica: that interface is the CLIENT's view of a member and belongs on
    // the far side of the wire.
    CraftReplDev* craft_dev() const { return craft_dev_.get(); }
    // The same, safe to read while a destroy may reset it; held, the device outlives that reset.
    shared< CraftReplDev > craft_dev_ref() const {
        std::lock_guard lk{craft_hold_mu_};
        return craft_dev_;
    }
    bool is_craft() const { return vol_info_->repl_mode == replication_mode::CRAFT; }
    // CRAFT: refreshes this volume's CraftVolumeMetrics from its device, if it has one. The device reads the RAFT
    // group, so the caller counts the volume in flight (vol_io_guard) and skips one being destroyed.
    void publish_craft_metrics();
    CraftVolumeMetrics const* craft_metrics() const { return craft_metrics_.get(); } // null unless CRAFT
    // CRAFT: this replica serves its partition, or will once its device is reattached. One that fault containment took
    // offline doesn't (the CRAFT API refuses its every op), nor one whose device faulted, or never came back at a
    // restart (its journal didn't replay).
    bool serves_craft() const {
        if (is_offline()) return false;
        std::lock_guard lk{craft_hold_mu_};
        return craft_dev_expected_ || (craft_dev_ && !craft_dev_->is_faulted());
    }
    // CRAFT: faulted for good at a restart, without a device: its journal never replayed (fault_unreplayed_craft()).
    bool craft_unreplayed() const {
        std::lock_guard lk{craft_hold_mu_};
        return craft_unreplayed_;
    }
    // CRAFT recovery, at load: reopens the volume's journal, before HomeStore purges the logdevs nobody reopened, and
    // hands its store to `replayed` once HomeStore's log replay has replayed it. HomeStore calls that with the log
    // device locked: it only passes the store on. From here on the volume expects its device: the committed entries
    // that reach it meanwhile are held for it.
    void reopen_craft_journal(std::function< void(shared< homestore::home_log_store >) > replayed);
    // CRAFT recovery, at load: the volume's durable state record (none if it never persisted one).
    void adopt_craft_state(superblk< craft_state_sb_t > sb) { craft_state_sb_ = std::move(sb); }
    // CRAFT recovery: makes the CraftReplDev on the replayed journal, the state record and the index table installed at
    // load, recovers it, hands it the entries held meanwhile in log order, then publishes it. Returns recover()'s
    // outcome; on a failure the device is published faulted. `my_id`: as in make_craft_volume().
    // before_publish runs on the device before it recovers, and again under the lock that publishes it, so a check
    // against a record loaded meanwhile (HomeBlocksImpl::hold_pending_snapshot_install()) sees either the device or
    // the record.
    async_status reattach_craft_dev(shared< homestore::home_log_store > journal, peer_id_t my_id,
                                    std::function< void(CraftReplDev&) > const& before_publish = {});
    // CRAFT recovery: the device expected since the load won't come, as the journal never replayed (its log store is
    // missing): the partition is faulted for good, its state record marked so, and what is held for it dropped.
    void fault_unreplayed_craft();
    // CRAFT: an entry the volume's RAFT group committed, for its CraftReplDev: handed to it, or held until it is
    // published while one is expected. False if this volume won't have one (being destroyed, or never reattached).
    // A RetainFrom's pin at its pre-commit, and its rollback. A device being reattached takes them as it's published:
    // the leader counts this member's replicated index past the entry as the pin held.
    // `entry`: the RetainFrom's log index (CraftReplDev::pin_retain()).
    void pin_craft_retain(int64_t raft_idx, uint32_t digest, int64_t w, int64_t entry);
    void unpin_craft_retain(int64_t raft_idx, uint32_t digest, int64_t entry);
    // A member's own pin at its RetainOwner's pre-commit, its rollback, and its owner leaving the group
    // (CraftReplDev::pin_owner(), unpin_owner(), drop_owner_pin()); held in order with the rest for a device not yet
    // published.
    void pin_craft_owner(boost::uuids::uuid const& owner, int64_t w, int64_t entry);
    void unpin_craft_owner(boost::uuids::uuid const& owner, int64_t entry);
    void drop_craft_owner(boost::uuids::uuid const& owner);
    // Records a RAFT term this member's group committed or installed in (an entry of any kind, or a snapshot): the
    // device's peer-plane fence. Kept until the device is published if it isn't yet, then handed to it first.
    void note_craft_raft_term(uint64_t raft_term);
    // `raft_term`: the RAFT term the entry was committed in (0 if HomeStore gave none): the device's peer-plane fence.
    bool deliver_craft_entry(int64_t lsn, uint64_t raft_term, sisl::blob const& header, sisl::blob const& key,
                             std::vector< homestore::multi_blk_id > const& blkids,
                             cintrusive< homestore::repl_req_ctx >& ctx);
    // Tests: takes the published device back, as a reattach finds it (expected, unpublished), and publishes it again
    // through the reattach's delivery of what was held meanwhile.
    shared< CraftReplDev > unpublish_craft_dev_for_test();
    void publish_craft_dev_for_test(shared< CraftReplDev > const& dev) { (void)publish_craft_dev(dev, true, {}); }

    volume_info_ptr info() const { return vol_info_; }

    std::string to_string() { return vol_info_->to_string(); }

    //
    // Initialize index table for this volume and saves the index handle in the volume object;
    //
    VolIdxTablePtr init_index_table(bool is_recovery, VolIdxTablePtr tbl = nullptr);
    uint64_t get_index_size();
    // The index table's size for a volume of size_bytes in pages of page_size, before the volume exists.
    static uint64_t index_size_for(uint64_t size_bytes, uint32_t page_size);

    bool is_online() const { return m_state_.load() == volume_state::ONLINE; }

    sisl::async::task< void > destroy();
    bool is_destroying() const { return m_state_.load() == volume_state::DESTROYING; }
    bool is_destroy_started() const { return destroy_started_.load(); }
    bool is_offline() const { return m_state_.load() == volume_state::OFFLINE; }

    //
    // This API will be called to set the volume state and persist to disk;
    //
    void state_change(volume_state s) {
        if (sb_->state != s) {
            sb_->state = s;
            sb_.write();
            m_state_ = s;
        }
    }

    async_status write(io_req& vol_req);

    async_status read(io_req& req);

    //
    // if destroy_started_ is true, it means volume destroy has started and we should not call remove again;
    // if outstanding_reqs_ is not zero, it means there are still requests outstanding and we should not call remove;
    // destroy_started_ will be set to true when a removal claims the destroy (try_start_destroy);
    //
    bool can_remove() const { return !destroy_started_ && outstanding_reqs_.test_eq(0); }

    // Claims the volume's destroy once no request is in flight: true for exactly one caller, which then runs destroy().
    // Two removals of one volume can run at once on different workers (e.g. a GC pass and the removal that marked it
    // DESTROYING): with can_remove() checked apart from the claim, both would destroy it.
    bool try_start_destroy() { return outstanding_reqs_.test_eq(0) && !destroy_started_.exchange(true); }

    void inc_ref(uint64_t n = 1) { outstanding_reqs_.increment(n); }
    void dec_ref(uint64_t n = 1) { outstanding_reqs_.decrement(n); }
    uint64_t num_outstanding_reqs() const { return outstanding_reqs_.get(); }
    void update_vol_sb_cb(const std::vector< chunk_num_t >& chunk_ids);

private:
    //
    // this API will be called to initialize volume in both volume creation and volume recovery;
    // it also creates repl dev underlying the volume which provides read/write apis to the volume;
    // init is synchronous and will return false in case of failure to create repl dev and volume instance will be
    // destroyed automatically; if success, the repl dev will be stored in the volume object;
    //
    bool init(bool is_recovery);
    // before_serving runs on the new device before the group's peers can poll it. `joiner`: the replica joins its
    // group empty (CraftReplDev::mark_joiner()), marked durably before the superblock is written.
    bool init_craft(bool dynamic_chunk_alloc, VolIdxTablePtr orphan_idx, peer_id_t const& my_id,
                    std::function< void(CraftReplDev&) > const& before_serving, bool joiner = false);
    shared< CraftReplDev > make_craft_dev(shared< homestore::home_log_store > journal, peer_id_t const& my_id);
    // Hands `dev` what was held for it, in order, and publishes it once nothing more is: the entries committed during
    // the delivery are held too, until then. Returns how many commits it delivered.
    size_t publish_craft_dev(shared< CraftReplDev > const& dev, bool recovered,
                             std::function< void(CraftReplDev&) > const& before_publish);
    // Called once craft_dev_ is published: a poll reads it unlocked, as every CRAFT op does.
    void serve_craft_peers();

    status verify_checksum(vol_read_ctx const& read_ctx);

    void submit_read_to_backend(read_blks_list_t const& blks_to_read, const io_req& req,
                                std::vector< sisl::async::task< iomgr::io_result > >& futs,
                                std::vector< std::unique_ptr< sisl::sg_list > >& sgs_keepalive);

    void generate_blkids_to_read(const index_kv_list_t& index_kvs, read_blks_list_t& blks_to_read);

private:
    volume_info_ptr vol_info_; // volume info
    ReplDevPtr rd_;            // replication device for this volume, which provides read/write APIs to the volume;
    VolIdxTablePtr indx_tbl_;  // index table for this volume
    superblk< vol_sb_t > sb_;  // meta data of the volume
    shared< VolumeChunkSelector > volume_chunk_selector_; // volume chunk selector.
    shared< VolumeChunkSelector > index_chunk_selector_;  // index chunk selector.

    sisl::atomic_counter< uint64_t > outstanding_reqs_{0}; // number of outstanding requests
    std::atomic< bool > destroy_started_{
        false}; // indicates if volume destroy has started, avoid destroy to be executed more than once.
    std::atomic< volume_state > m_state_; // in-memory sb state, avoid taking lock in IO path;
    std::unique_ptr< VolumeMetrics > metrics_;
    std::unique_ptr< CraftVolumeMetrics > craft_metrics_; // CRAFT volumes only
    shared< CraftReplDev > craft_dev_{nullptr}; // CRAFT per-replica backend; null until a craft volume is wired
    bool journal_open_{false};                  // CRAFT: this boot created or reopened the volume's journal
    // CRAFT: the durable state record until the CraftReplDev's store takes it (empty if there is none yet).
    superblk< craft_state_sb_t > craft_state_sb_{craft_state_meta_name};
    // CRAFT: the committed entries held for the device expected since the load, in log order. Publishing the device,
    // or giving it up, clears them. Guarded by craft_hold_mu_, which also orders craft_dev_'s changes against them.
    // RetainFrom pins taken at pre-commit (and their rollbacks) are held in the same queue as the commits, because
    // their order matters: a ReleaseRetain committed before a new pin of the same snapshot must not release it, nor a
    // pin come back after the ReleaseRetain that followed it.
    struct held_craft_entry {
        enum class kind : uint8_t { commit, pin, unpin, owner_pin, owner_unpin, owner_drop };
        kind what{kind::commit};
        int64_t lsn{-1}; // commit: the entry's lsn; pin, unpin: the snapshot's raft index
        std::vector< uint8_t > header;
        std::vector< uint8_t > key;
        cintrusive< homestore::repl_req_ctx > ctx;
        uint64_t raft_term{0};      // commit: the term it was committed in
        uint32_t digest{0};         // pin, unpin
        int64_t w{-1};              // pin
        int64_t entry{-1};          // pin, unpin: the RetainFrom's log index; owner_pin, owner_unpin: the RetainOwner's
        boost::uuids::uuid owner{}; // owner_*
    };
    static held_craft_entry held_owner(held_craft_entry::kind what, boost::uuids::uuid const& owner, int64_t w,
                                       int64_t entry) {
        held_craft_entry e;
        e.what = what;
        e.owner = owner;
        e.w = w;
        e.entry = entry;
        return e;
    }
    static held_craft_entry held_pin(held_craft_entry::kind what, int64_t raft_idx, uint32_t digest, int64_t w,
                                     int64_t entry) {
        held_craft_entry e;
        e.what = what;
        e.lsn = raft_idx;
        e.digest = digest;
        e.w = w;
        e.entry = entry;
        return e;
    }
    mutable std::mutex craft_hold_mu_;
    std::vector< held_craft_entry > craft_held_;
    uint64_t craft_held_raft_term_{0}; // note_craft_raft_term() before the device is published (craft_hold_mu_)
    bool craft_dev_expected_{false};
    bool craft_unreplayed_{false}; // fault_unreplayed_craft() ran
};

// RAII: marks an IO in-flight on its volume for the op's duration -- so destroy()/shutdown() wait for it (and
// the volume stays alive). Replaces the refcount the old heap-allocated request carried; lives in the
// async_read/async_write coroutine frame.
struct vol_io_guard {
    volume_handle vol;
    explicit vol_io_guard(volume_handle v) : vol(std::move(v)) { vol->inc_ref(); }
    ~vol_io_guard() { vol->dec_ref(); }
    vol_io_guard(vol_io_guard const&) = delete;
    vol_io_guard& operator=(vol_io_guard const&) = delete;
};

struct vol_repl_ctx : public homestore::repl_req_ctx {
    sisl::io_blob_safe hdr_buf_;
    sisl::io_blob_safe key_buf_;

    vol_repl_ctx(uint32_t hdr_extn_size, uint32_t key_size = 0) : homestore::repl_req_ctx{} {
        hdr_buf_ = std::move(sisl::io_blob_safe{static_cast< uint32_t >(sizeof(MsgHeader) + hdr_extn_size), 0});
        new (hdr_buf_.bytes()) MsgHeader();

        if (key_size) { key_buf_ = std::move(sisl::io_blob_safe{key_size, 0}); }
    }

    ~vol_repl_ctx() {
        if (hdr_buf_.bytes()) { header()->~MsgHeader(); }
    }

    template < typename T >
    T* to() {
        return reinterpret_cast< T* >(this);
    }

    MsgHeader* header() { return reinterpret_cast< MsgHeader* >(hdr_buf_.bytes()); }
    uint8_t* header_extn() { return hdr_buf_.bytes() + sizeof(MsgHeader); }

    sisl::io_blob_safe& header_buf() { return hdr_buf_; }
    sisl::io_blob_safe const& cheader_buf() const { return hdr_buf_; }

    sisl::io_blob_safe& key_buf() { return key_buf_; }
    sisl::io_blob_safe const& ckey_buf() const { return key_buf_; }
};

template < typename T >
struct repl_result_ctx : public vol_repl_ctx {
    // Cross-thread single-shot completion for the journal write. The producer
    // (HomeBlocksImpl::on_write, on the commit thread) calls promise_.complete(value); the consumer
    // (volume::write coroutine) co_awaits promise_ directly. This ctx is heap-allocated and kept alive by an
    // intrusive_ptr through completion, satisfying value_awaitable's stable-address / outlive-the-await rule.
    sisl::async::value_awaitable< T > promise_;
    volume_handle vol_ptr_{nullptr};

    template < typename... Args >
    static intrusive< repl_result_ctx< T > > make(Args&&... args) {
        return intrusive< repl_result_ctx< T > >{new repl_result_ctx< T >(std::forward< Args >(args)...)};
    }

    repl_result_ctx(uint32_t hdr_extn_size, uint32_t key_size = 0) : vol_repl_ctx{hdr_extn_size, key_size} {}
};

// The CRAFT CreateVolume or DeleteVolume proposal: carries its outcome (commit plus local apply, or a rollback / error)
// back to the proposing create_volume or remove_volume.
struct create_volume_ctx : public homestore::repl_req_ctx {
    std::promise< status > done_;
    std::atomic_flag completed_{};

    void complete(status s) {
        if (!completed_.test_and_set()) { done_.set_value(std::move(s)); }
    }
    // Completes ctx if it is this node's proposal; a no-op for a follower's or a replayed request.
    static void complete(cintrusive< homestore::repl_req_ctx > const& ctx, status s) {
        if (auto* c = dynamic_cast< create_volume_ctx* >(ctx.get())) { c->complete(std::move(s)); }
    }
};

} // namespace homeblocks
