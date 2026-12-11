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

// homeblocks coroutine bridge helpers -- the two places we cross between synchronous, non-coroutine code and
// the stdexec/sisl::async::task world
//   - sync_get(task) : block the caller until the task completes and return its value. Safe only OFF a reactor (test
//                      mains, sync control-plane); blocking a reactor here would park its iomgr loop (see
//                      sync-get-on-reactor-deadlock note).
//   - detach(task)   : fire-and-forget a coroutine from a non-coroutine context (e.g. a void on_commit/timer
//                      callback). exec::task is lazy, so an un-awaited task never runs -- this starts it.
//
// homestore keeps an equivalent (internal, unexported) src/lib/common/coro_helpers.hpp; we keep our own minimal
// copy rather than depend on its internals.

#include <coroutine>
#include <cstddef>
#include <deque>
#include <exception>
#include <tuple>
#include <utility>

#include <stdexec/execution.hpp>
#include <exec/inline_scheduler.hpp>

#include <sisl/async/task.hpp>
#include <sisl/logging/logging.h>

namespace homeblocks::detail {

// Block the calling thread until the task completes and return its value (void for task<void>). The task is
// fulfilled by other (reactor) threads; sync_wait drains a run_loop here. Do NOT call on an iomgr reactor.
// co_await at the top of a loop whose body awaits work that may complete inline (a journal read, a free): each such
// await resumes the loop nested inside the previous completion, so the stack grows with every iteration and a long
// enough loop overflows it. A trampoline, as stdexec's trampoline_scheduler (whose header doesn't build here): the
// first call on a thread becomes the owner and resumes the loop from inside its own await_suspend, so its frame stays
// at the bottom; later calls continue inline while the nesting is shallow, and past k_max_depth they suspend instead,
// which unwinds the stack back to the owner, and the owner resumes them from there. Per thread: a coroutine that
// moves to another thread finds a new owner there.
class unwind_if_deep_t {
public:
    static constexpr std::size_t k_max_depth = 16;

    bool await_ready() const noexcept {
        auto& t = state();
        if (!t.draining || t.depth >= k_max_depth) return false;
        ++t.depth;
        return true;
    }
    void await_suspend(std::coroutine_handle<> h) const {
        auto& t = state();
        t.queue.push_back(h);
        if (t.draining) return; // too deep: unwind to the owner, which resumes it
        t.draining = true;
        while (!t.queue.empty()) {
            auto next = t.queue.front();
            t.queue.pop_front();
            t.depth = 0;
            next.resume();
        }
        t.draining = false;
    }
    void await_resume() const noexcept {}

private:
    struct thread_state {
        bool draining{false};
        std::size_t depth{0};
        std::deque< std::coroutine_handle<> > queue;
    };
    static thread_state& state() noexcept {
        static thread_local thread_state t;
        return t;
    }
};
inline unwind_if_deep_t unwind_if_deep() noexcept { return {}; }

template < typename Task >
inline auto sync_get(Task&& task) {
    auto result = stdexec::sync_wait(std::forward< Task >(task)).value();
    if constexpr (std::tuple_size_v< decltype(result) > == 0) {
        return;
    } else {
        return std::get< 0 >(std::move(result));
    }
}

// Fire-and-forget a coroutine whose result we don't need. The task is taken by value (copied into the
// self-owning wrapper frame); the wrapper swallows exceptions so a throwing body can't reach start_detached's
// receiver (which would std::terminate) -- tasks normally complete errors-as-values, so this is a backstop.
// write_env injects an inline scheduler so the sticky-affinity exec::task can start without an enclosing
// scheduler (it resumes inline on whatever thread completes its awaited work) -- same idiom as sisl's when_all.
template < typename T >
inline void detach(sisl::async::task< T > task) {
    auto wrapper = [](sisl::async::task< T > t) -> sisl::async::task< void > {
        try {
            co_await std::move(t);
        } catch (const std::exception& e) { LOGERROR("Detached task threw, swallowing: {}", e.what()); } catch (...) {
            LOGERROR("Detached task threw an unknown exception, swallowing");
        }
    }(std::move(task));
    stdexec::start_detached(
        stdexec::write_env(std::move(wrapper), stdexec::prop{stdexec::get_scheduler, exec::inline_scheduler{}}));
}

} // namespace homeblocks::detail
