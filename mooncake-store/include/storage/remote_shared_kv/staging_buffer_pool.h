#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>

#include "pinned_host_buffer.h"

namespace mooncake {

class ClientBufferAllocator;
namespace device {
class AcceleratorDevice;
}

// Use a separate pool for each transfer direction. The pool must outlive
// all its leases, including those queued for device copies or file I/O.
class StagingBufferPool {
   public:
    static constexpr size_t kDirectIOAlignment = 4096;

    // Only producers wait for space. The last owner returns the block.
    [[nodiscard]] std::shared_ptr<void> Acquire(
        const device::AcceleratorDevice& accelerator, int32_t device_id,
        size_t bytes);

   private:
    class Arena {
       public:
        explicit Arena(size_t capacity) : capacity_(capacity) {}

        std::shared_ptr<void> Acquire(
            const device::AcceleratorDevice* accelerator, int32_t id,
            size_t bytes);

       private:
        struct Lease;
        std::shared_ptr<void> Initialize(
            const std::shared_ptr<Lease>& lease,
            const device::AcceleratorDevice* accelerator, int32_t id,
            size_t bytes);
        void Release();

        const size_t capacity_;
        std::mutex producers_;
        // Protects device binding, allocator publication and the lease count.
        std::mutex mutex_;
        std::condition_variable ready_;
        size_t active_ = 0;
        const device::AcceleratorDevice* owner_ = nullptr;
        int32_t device_id_ = -1;
        PinnedHostBuffer pinned_;
        std::shared_ptr<ClientBufferAllocator> allocator_;
    };

    static constexpr size_t kMiB = 1024 * 1024;
    static constexpr size_t kSmallLimit = kMiB;
    static constexpr size_t kSmallCapacity = 64 * kMiB;
    static constexpr size_t kLargeCapacity = 192 * kMiB;
    Arena small_{kSmallCapacity};
    Arena large_{kLargeCapacity};
};

}  // namespace mooncake
