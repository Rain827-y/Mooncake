#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include <glog/logging.h>

#include "client_buffer.h"
#include "common/client_buffer_allocation.h"
#include "device/accelerator_device.h"
#include "storage/remote_shared_kv/staging_buffer_pool.h"

namespace mooncake {

struct StagingBufferPool::Arena::Lease {
    ~Lease() {
        block.reset();
        dedicated.reset();
        if (arena) {
            arena->Release();
        }
    }
    Arena* arena = nullptr;
    std::optional<BufferHandle> block;
    PinnedHostBuffer dedicated;
};

std::shared_ptr<void> StagingBufferPool::Acquire(
    const device::AcceleratorDevice& accelerator, int32_t device_id,
    size_t bytes) {
    if (bytes == 0 || bytes > std::numeric_limits<int64_t>::max()) {
        return {};
    }
    // Keep the next direct I/O block aligned even after a partial layer.
    const auto extent =
        accelerator.Vendor() == device::AcceleratorVendor::kAscend
            ? bytes
            : align_up(bytes, kDirectIOAlignment);
    auto& arena = extent <= kSmallLimit ? small_ : large_;
    return arena.Acquire(&accelerator, device_id, extent);
}

std::shared_ptr<void> StagingBufferPool::Arena::Acquire(
    const device::AcceleratorDevice* accelerator, int32_t id, size_t bytes) {
    auto lease = std::make_shared<Lease>();
    // Only one producer retries allocation. Smaller requests cannot
    // consume each freed extent while a larger one waits for a merge.
    std::unique_lock producer(producers_);
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] {
        if (!allocator_ || owner_ != accelerator || device_id_ != id ||
            bytes > capacity_) {
            return active_ == 0;
        }
        lease->block = allocator_->allocateExact(bytes);
        return lease->block.has_value() || active_ == 0;
    });
    ++active_;
    lease->arena = this;
    if (lease->block) {
        void* data = lease->block->ptr();
        return {std::move(lease), data};
    }

    // With one active lease and no allocator, this producer exclusively
    // owns the arena until it publishes the new allocator or releases it.
    allocator_.reset();
    lock.unlock();
    producer.unlock();
    return Initialize(lease, accelerator, id, bytes);
}

std::shared_ptr<void> StagingBufferPool::Arena::Initialize(
    const std::shared_ptr<Lease>& lease,
    const device::AcceleratorDevice* accelerator, int32_t id, size_t bytes) {
    pinned_.reset();
    if (accelerator->CurrentDeviceId() != id) {
        accelerator->SetContext(id);
    }
    const auto size = std::max(capacity_, bytes);
    const bool align =
        accelerator->Vendor() != device::AcceleratorVendor::kAscend;
    auto space = size + (align ? kDirectIOAlignment : 0);
    auto pinned = accelerator->AllocatePinnedHost(space);
    if (!pinned.addr) {
        LOG_EVERY_N(ERROR, 100)
            << "Failed to allocate pinned staging buffer, device=" << id
            << ", bytes=" << space << ".";
        return {};
    }
    void* base = pinned.addr;
    if (align) {
        base = std::align(kDirectIOAlignment, size, base, space);
    }
    if (bytes > capacity_) {
        lease->dedicated = std::move(pinned);
        return {lease, base};
    }

    auto allocator = ClientBufferAllocator::create(base, capacity_);
    lease->block = allocator->allocateExact(bytes);
    if (!lease->block) {
        LOG_EVERY_N(ERROR, 100)
            << "Failed to suballocate staging buffer, device=" << id
            << ", bytes=" << bytes << ", capacity=" << capacity_ << ".";
        return {};
    }
    {
        std::lock_guard lock(mutex_);
        pinned_ = std::move(pinned);
        allocator_ = std::move(allocator);
        owner_ = accelerator;
        device_id_ = id;
    }
    ready_.notify_one();
    return {lease, lease->block->ptr()};
}

void StagingBufferPool::Arena::Release() {
    {
        std::lock_guard lock(mutex_);
        --active_;
    }
    ready_.notify_one();
}

}  // namespace mooncake
