#pragma once

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>

namespace homeblocks::craft_snapshot {

// The lifetime of one RAFT group's snapshot work on this member: the callbacks nuraft makes on the group's listener
// (serving and receiving objects, taking and applying snapshots) each run inside a hold, and the group's teardown
// leaves once: no hold is given after that, and leave() returns once every hold given before has ended. So nothing a
// callback saves (the receive record, the snapshot context) can outlive the teardown that removes it, and a later group
// of the same id never inherits it.
//
// Holds nest (a callback calling another path that holds too), and a hold is cheap. leave() blocks: never call it from
// inside a hold of the same group.
class group_lifetime {
    struct state {
        std::mutex mu;
        std::condition_variable cv;
        bool leaving{false};
        uint64_t active{0};
    };

public:
    // Empty (false) once the group is leaving; else the work it guards runs to its end before leave() returns.
    class hold {
    public:
        hold() = default;
        hold(hold&& o) noexcept : st_{std::move(o.st_)} {}
        hold& operator=(hold&& o) noexcept {
            if (this != &o) {
                release();
                st_ = std::move(o.st_);
            }
            return *this;
        }
        hold(hold const&) = delete;
        hold& operator=(hold const&) = delete;
        ~hold() { release(); }
        explicit operator bool() const { return st_ != nullptr; }

    private:
        friend class group_lifetime;
        explicit hold(std::shared_ptr< state > st) : st_{std::move(st)} {}
        void release() {
            if (!st_) return;
            {
                std::lock_guard lk{st_->mu};
                --st_->active;
            }
            st_->cv.notify_all();
            st_.reset();
        }
        std::shared_ptr< state > st_;
    };

    hold enter() const {
        std::lock_guard lk{st_->mu};
        if (st_->leaving) return hold{};
        ++st_->active;
        return hold{st_};
    }

    // From now on enter() refuses; waits for the holds given before to end. `on_wait` is called each `every` while
    // some remain (to log what the teardown waits for), with the number left.
    template < typename OnWait >
    void leave(std::chrono::milliseconds every, OnWait&& on_wait) {
        std::unique_lock lk{st_->mu};
        st_->leaving = true;
        while (!st_->cv.wait_for(lk, every, [this] { return st_->active == 0; }))
            on_wait(st_->active);
    }
    void leave() {
        leave(std::chrono::milliseconds{1000}, [](uint64_t) {});
    }

    bool leaving() const {
        std::lock_guard lk{st_->mu};
        return st_->leaving;
    }

private:
    std::shared_ptr< state > st_{std::make_shared< state >()};
};

} // namespace homeblocks::craft_snapshot
