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
#include <list>
#include <homestore/chunk_selector.hpp>
#include <homestore/vchunk.hpp>
#include <homestore/homestore_decl.hpp>
#include <homestore/homestore.hpp>
#include "hb_internal.hpp"

namespace homeblocks {

using chunk_num_t = homestore::chunk_num_t;
using Chunk = homestore::Chunk;

class VolumeChunkSelector : public homestore::ChunkSelector {
    static constexpr homestore::chunk_num_t num_chunks_per_vol_init = 1;
    static constexpr homestore::chunk_num_t num_chunks_per_resize = 3;
    static constexpr uint64_t INVALID_VOL_ORDINAL = UINT64_MAX; // not owned by any volume

    struct HBChunk : public homestore::VChunk {
        HBChunk(homestore::cshared< Chunk >& chunk) : homestore::VChunk(chunk) {}
        ~HBChunk() = default;
        uint64_t m_vol_ordinal{INVALID_VOL_ORDINAL};

        void reset() {
            m_vol_ordinal = INVALID_VOL_ORDINAL;
            homestore::VChunk::reset();
        }
    };

private:
    // Queued: a resize worker has been scheduled but has not started running yet.
    // InProgress: the worker is running (allocating chunks / persisting the volume superblock).
    enum class ResizeOp { Idle, Queued, InProgress };

    enum class ResizeResult {
        Busy,       // another thread is resizing
        Started,    // resize worker launched
        NotNeeded,  // enough free blocks already
        NoCapacity, // cannot add more chunks
        Releasing
    };

    struct VolumeChunksInfo {
        // List of active chunks allocated for the volume.
        // Each volume is assigned and physical device and
        // all chunks are allocated from same physical device.
        std::vector< shared< HBChunk > > m_chunks;

        // max_num_chunks is total chunks possible for whole volume
        // size. num_active_chunks is the number of chunks which is
        // used for allocation. m_next_chunk_index is a shared atomic cursor
        // that round-robins (lock-free) over the active chunks; select_chunk()
        // runs without the selector mutex, so this must be atomic.
        uint64_t max_num_chunks;
        std::atomic< uint64_t > num_active_chunks{0};
        std::atomic< uint32_t > m_next_chunk_index{0};
        uint64_t ordinal;
        uint32_t pdev;

        std::atomic< ResizeOp > resize_op{ResizeOp::Idle};
        std::atomic< uint32_t > inflight_selects{};
        std::atomic< bool > releasing{false};
    };

public:
    using UpdateVolSbCb = std::function< void(uint64_t ordinal, const std::vector< chunk_num_t >&) >;
    VolumeChunkSelector(std::string module_name, UpdateVolSbCb update_sb_cb);
    ~VolumeChunkSelector() = default;

    // Allocate some initial set of chunks during volume or index create. The number is num_chunks_per_resize
    std::vector< chunk_num_t > allocate_init_chunks(uint64_t volume_ordinal, uint64_t volume_size, uint32_t& pdev_id,
                                                    bool lazy_alloc = true);

    // Called during destroy of volume, before its superblock is destroyed. Stops chunk selection and resize for the
    // volume and waits for a running resize worker, so no resize can persist into the superblock afterwards.
    void quiesce_chunks(uint64_t volume_ordinal);

    // Called during destroy of volume or index. Quiesces the volume if not done already and returns its chunks to the
    // free pool, asynchronously when write-back cache entries have to be evicted first.
    void release_chunks(uint64_t volume_ordinal);

    // How a released chunk's index write-back cache entries are evicted. Only the index selector sets this: data chunk
    // blkids can never be in the index write-back cache. Without it chunks are released synchronously.
    using EvictChunkFn = std::function< void(const shared< HBChunk >&) >;
    void set_evict_chunk_fn(EvictChunkFn fn) { m_evict_chunk_fn = std::move(fn); }

    // Called when shutdown starts. Asynchronous releases skip write-back cache eviction from then on (the cache is
    // memory only and gone after restart) and only reset the chunk allocators, so they finish quickly.
    void start_shutdown() { m_stopping.store(true); }

    // Shutdown must wait for these: they still touch homestore, and their allocator resets have to be persisted by
    // homestore's final checkpoint.
    bool has_pending_releases() const { return m_pending_releases.load() != 0; }

    // Called during recovery of volume or index .
    bool recover_chunks(uint64_t volume_ordinal, uint32_t pdev_id, uint64_t volume_size,
                        const std::vector< chunk_num_t >& chunk_ids);

    // Called once at startup, after every volume and index has recovered its chunks. Chunks still in the free pool are
    // unowned, so allocated blks in them are left over from a volume whose destroy crashed before resetting them.
    // Resets those chunks so they are empty before they are handed out again.
    void reset_dirty_free_chunks();

    // Called by homestore during start.
    void add_chunk(homestore::cshared< Chunk >&) override;

    // Called by homestore during cp flush.
    void foreach_chunks(std::function< void(homestore::cshared< Chunk >&) >&& cb) override;

    // Called by homestore during blk alloc.
    homestore::cshared< Chunk > select_chunk(homestore::blk_count_t nblks,
                                             const homestore::blk_alloc_hints& hints) override;

    std::vector< shared< VolumeChunkSelector::HBChunk > > get_chunks(uint64_t volume_ordinal);
    uint64_t num_free_chunks() const;

    // What allocate_init_chunks() needs for a volume of size_bytes, that many free chunks on one device, and the most
    // free on any one device now: a check ahead of it, as racy as any.
    struct Room {
        uint64_t needed{1};
        uint64_t most_free{0};
    };
    Room room_for(uint64_t size_bytes) const;

private:
    std::vector< shared< HBChunk > > allocate_init_chunks_from_pdev(uint64_t init_chunks, uint64_t total_chunks);
    std::vector< shared< HBChunk > > allocate_resize_chunks_from_pdev(uint32_t pdev, uint64_t num_chunks);
    ResizeResult resize_volume_num_chunks(homestore::blk_count_t nblks, shared< VolumeChunksInfo > volc);
    void wait_for_quiesce(const VolumeChunksInfo& volc) const;
    void dump_per_pdev_chunks() const;
    std::string dump_chunks() const;

private:
    // Store volume chunks details with index as volume ordinal.
    std::vector< shared< VolumeChunksInfo > > m_volume_chunks;

    using ChunkMap = std::unordered_map< chunk_num_t, shared< HBChunk > >;

    // Mapping of chunk id to chunk. All chunks assigned to volume and
    // unassigned chunks are stored in this pool.
    ChunkMap m_all_chunks;

    // Mapping from physical device to group of chunks which are available
    // for allocation. This pool is used for allocation of chunks to volume.
    // Chunks once allocated to volume are removed from this pool.
    std::unordered_map< uint64_t, ChunkMap > m_per_dev_chunks;
    mutable std::shared_mutex m_chunk_sel_mutex;
    UpdateVolSbCb m_update_vol_sb_cb;
    EvictChunkFn m_evict_chunk_fn;
    std::atomic< bool > m_stopping{false};
    std::atomic< uint32_t > m_pending_releases{0};
    std::string m_module_name;
};

} // namespace homeblocks
