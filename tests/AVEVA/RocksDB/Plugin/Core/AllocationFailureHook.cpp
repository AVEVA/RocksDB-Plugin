// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 AVEVA

#include <cstddef>
#include <cstdlib>
#include <new>

namespace {
// Fails the Nth allocation of at least kMinFailedAllocation bytes after arming (1-based); 0 means disarmed. Small
// allocations (e.g. debug-STL iterator proxies) are skipped because they occur in noexcept contexts.
constexpr size_t kMinFailedAllocation = 64;
} // namespace

// Shared with the tests of this executable, which see the same replaced operator new.
thread_local size_t g_failAllocationIn = 0;

void* operator new(const size_t size) {
    if (size >= kMinFailedAllocation && g_failAllocationIn != 0 && --g_failAllocationIn == 0)
        throw std::bad_alloc();
    if (void* p = std::malloc(size ? size : 1))
        return p;
    throw std::bad_alloc();
}

void operator delete(void* p) noexcept { std::free(p); }

void operator delete(void* p, size_t) noexcept { std::free(p); }
