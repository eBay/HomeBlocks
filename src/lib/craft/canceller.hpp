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
#include <mutex>
#include <utility>

namespace homeblocks {

// Ends a coroutine's open-ended waits from another thread (a deadline sweep), without destroying its frame. A wait
// arms it with two steps:
//   - `detach`: take its waiter off the queue it's in, under that queue's own lock. True if it was still there, false
//     if a release already took it (that release resumes it, so the cancel must not).
//   - `resume`: complete the detached waiter as cancelled.
// cancel() runs detach, then (outside every lock here) resume if detach took it. Every later arm() refuses at once. The
// wait disarms once it resumes, however it ended.
class Canceller {
public:
    // Arms the next wait. False, without arming, if cancel() already ran: the wait mustn't start.
    bool arm(std::function< bool() > detach, std::function< void() > resume) {
        std::lock_guard lk{mu_};
        if (cancelled_) return false;
        detach_ = std::move(detach);
        resume_ = std::move(resume);
        return true;
    }
    // The wait ended: forget its steps. Waits for a cancel() running detach to finish with it. A cancel() that detached
    // this wait resumes it before the wait can call this, so nothing runs a step after it returns.
    void disarm() {
        std::lock_guard run{run_mu_};
        std::lock_guard lk{mu_};
        detach_ = nullptr;
        resume_ = nullptr;
    }
    // Ends the armed wait, if any, and every later one. Idempotent.
    void cancel() {
        std::function< void() > resume;
        {
            std::lock_guard run{run_mu_};
            std::function< bool() > detach;
            {
                std::lock_guard lk{mu_};
                if (cancelled_) return;
                cancelled_ = true;
                detach = std::exchange(detach_, nullptr);
                resume = std::exchange(resume_, nullptr);
            }
            if (!detach || !detach()) return;
        }
        resume(); // outside both locks: it resumes the wait inline, which then disarms
    }
    bool cancelled() const {
        std::lock_guard lk{mu_};
        return cancelled_;
    }

private:
    std::mutex run_mu_; // held while detach runs, and by disarm()
    mutable std::mutex mu_;
    bool cancelled_{false};
    std::function< bool() > detach_;
    std::function< void() > resume_;
};

} // namespace homeblocks
