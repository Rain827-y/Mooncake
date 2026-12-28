#include "storage/remote_shared_kv/remote_shared_kv_backend.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <climits>
#include <condition_variable>
#include <filesystem>
#include <limits>
#include <mutex>
#include <utility>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <glog/logging.h>
#include <openssl/sha.h>

#include "device/accelerator_registry.h"

namespace mooncake {
namespace {

using Backend = RemoteSharedKVBackend;
using Status = Backend::Status;
using Bytes = Backend::Bytes;
using Request = RemoteSharedKVRequest;
constexpr size_t kAlignment = 4096;
constexpr size_t kWriteThreads = 32;
constexpr size_t kReadThreads = 32;
constexpr size_t kQueryThreads = 16;
constexpr size_t kH2DThreads = 8;
constexpr size_t kD2HThreads = 8;
constexpr size_t kMaxFileBytes = std::numeric_limits<int64_t>::max();

template <typename Result>
struct Batch {
    std::promise<std::vector<Result>> done;
    std::vector<Result> results;
    std::atomic<size_t> next{0};
    std::atomic<size_t> remaining{0};

    // Each key finishes exactly once, in its last stage. Only the last
    // completion can move the vector out from under the workers.
    void Complete(size_t i, Result result) {
        results[i] = std::move(result);
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            done.set_value(std::move(results));
        }
    }

    template <typename Function>
    void Run(size_t i, Function run) {
        try {
            run();
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "File task " << i << " failed: " << e.what() << ".";
            Complete(i, tl::unexpected(ErrorCode::INTERNAL_ERROR));
        }
    }
};

// Only producers drain a batch. Consumers receive one ready key at a time.
template <typename Result, typename Function>
std::future<std::vector<Result>> DispatchAsync(ThreadPool& pool, size_t count,
                                               Function run) {
    auto batch = std::make_shared<Batch<Result>>();
    auto future = batch->done.get_future();
    batch->results.resize(count);
    const auto workers = std::min(pool.size(), count);
    if (!workers) {
        batch->done.set_value({});
        return future;
    }
    batch->remaining = count;
    auto drain = [batch, count, run] {
        size_t i;
        while ((i = batch->next.fetch_add(1, std::memory_order_relaxed)) <
               count) {
            batch->Run(i, [&] { run(i, batch); });
        }
    };
    for (size_t i = 0; i < workers; ++i) {
        try {
            pool.enqueue(drain);
        } catch (const std::exception& e) {
            LOG_EVERY_N(WARNING, 100)
                << "File worker unavailable: " << e.what() << ".";
            drain();
        }
    }
    return future;
}

template <typename Result, typename Function>
std::future<std::vector<Result>> Dispatch(ThreadPool& pool, size_t count,
                                          Function run) {
    return DispatchAsync<Result>(
        pool, count,
        [run](size_t i, const auto& batch) { batch->Complete(i, run(i)); });
}

template <typename Result, typename Function>
void SubmitNext(ThreadPool& pool, const std::shared_ptr<Batch<Result>>& batch,
                size_t i, Function run) {
    pool.enqueue([batch, i, run = std::move(run)]() mutable {
        batch->Run(i, [&] { batch->Complete(i, run()); });
    });
}

tl::expected<std::string, ErrorCode> Path(const std::string& root,
                                          std::string_view key) {
    if (key.empty()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::array<unsigned char, SHA256_DIGEST_LENGTH> hash{};
    if (!SHA256(reinterpret_cast<const unsigned char*>(key.data()), key.size(),
                hash.data())) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    constexpr char hex[] = "0123456789abcdef";
    std::array<char, SHA256_DIGEST_LENGTH * 2> name{};
    size_t index = 0;
    for (const auto b : hash) {
        name[index++] = hex[b >> 4];
        name[index++] = hex[b & 0xf];
    }
    std::string result;
    result.reserve(root.size() + name.size() + 8);
    result.append(root)
        .append("/")
        .append(name.data(), 2)
        .append("/")
        .append(name.data() + 2, 3)
        .append("/")
        .append(name.data(), name.size());
    return result;
}

ErrorCode FileError(ErrorCode error, int code) {
    if (code == ENOENT && error != ErrorCode::FILE_WRITE_FAIL) {
        return ErrorCode::OBJECT_NOT_FOUND;
    }
    LOG_EVERY_N(ERROR, 100)
        << "Shared file operation failed, error=" << static_cast<int>(error)
        << ", errno=" << code << ".";
    return error;
}

struct File {
    int fd = -1;
    ~File() {
        if (fd >= 0 && ::close(fd) != 0) {
            LOG_EVERY_N(WARNING, 100)
                << "Shared file close failed, errno=" << errno << ".";
        }
    }
    Status Close() {
        if (::close(std::exchange(fd, -1)) != 0) {
            return tl::unexpected(FileError(ErrorCode::FILE_WRITE_FAIL, errno));
        }
        return {};
    }
};

Bytes FileSize(const std::string& root, std::string_view key) {
    const auto path = Path(root, key);
    if (!path) {
        return tl::unexpected(path.error());
    }
    struct stat st{};
    if (::stat(path->c_str(), &st) != 0) {
        return tl::unexpected(FileError(ErrorCode::FILE_READ_FAIL, errno));
    }
    if (!S_ISREG(st.st_mode) || st.st_size <= 0) {
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return st.st_size;
}

Status CreateTemp(File& file, const std::string& path, int flags) {
    flags |= O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC;
    file.fd = ::open(path.c_str(), flags, 0640);
    if (file.fd < 0 && errno == ENOENT) {
        std::error_code ec;
        std::filesystem::create_directories(
            std::filesystem::path(path).parent_path(), ec);
        if (ec) {
            return tl::unexpected(
                FileError(ErrorCode::FILE_OPEN_FAIL, ec.value()));
        }
        file.fd = ::open(path.c_str(), flags, 0640);
    }
    if (file.fd < 0) {
        return tl::unexpected(FileError(ErrorCode::FILE_OPEN_FAIL, errno));
    }
    return {};
}

struct Publication {
    std::string target;
    std::string pending;
    bool owned = false;

    explicit Publication(std::string path)
        : target(std::move(path)),
          pending(target + ".tmp." + UuidToString(generate_uuid())) {}
    ~Publication() {
        if (owned && ::unlink(pending.c_str()) != 0 && errno != ENOENT) {
            LOG_EVERY_N(WARNING, 100)
                << "Temp cleanup failed, errno=" << errno << ".";
        }
    }
    Status Create(File& file, int flags) {
        auto status = CreateTemp(file, pending, flags);
        owned = status.has_value();
        return status;
    }
    Status Finish(bool publish) {
        if (!owned) {
            return {};
        }
        const int rc = publish ? ::rename(pending.c_str(), target.c_str())
                               : ::unlink(pending.c_str());
        if (rc && (publish || errno != ENOENT)) {
            return tl::unexpected(FileError(ErrorCode::FILE_WRITE_FAIL, errno));
        }
        owned = false;
        return {};
    }
};

bool Aligned(size_t value) { return value % kAlignment == 0; }

struct Staging {
    PinnedHostBuffer pinned;
    void* data = nullptr;
    size_t capacity = 0;
    const device::AcceleratorDevice* owner = nullptr;
    int32_t device_id = -1;
    bool supports_direct = false;

    void* Allocate(const device::AcceleratorDevice* accelerator, int32_t id,
                   size_t bytes) {
        if (owner == accelerator && device_id == id && capacity >= bytes) {
            return data;
        }

        *this = {};
        if (accelerator->CurrentDeviceId() != id) {
            accelerator->SetContext(id);
        }
        // Linux can reject aclrtMallocHost mappings with EFAULT even when
        // aligned. Use the original pinned address and buffered I/O on Ascend.
        supports_direct =
            accelerator->Vendor() != device::AcceleratorVendor::kAscend;
        auto space = bytes + (supports_direct ? kAlignment : 0);
        pinned = accelerator->AllocatePinnedHost(space);
        if (!pinned.addr) {
            LOG_EVERY_N(ERROR, 100)
                << "Failed to allocate pinned staging buffer, device=" << id
                << ", bytes=" << space << ".";
            return nullptr;
        }
        void* base = pinned.addr;
        data =
            supports_direct ? std::align(kAlignment, bytes, base, space) : base;
        capacity = bytes;
        owner = accelerator;
        device_id = id;
        return data;
    }
};

// Only the producer waits for space. The consumer already owns its buffer
// and can always drain the queue, including during backend shutdown.
class StagingPool {
   public:
    StagingPool() {
        available_.reserve(buffers_.size());
        for (auto& buffer : buffers_) {
            available_.push_back(&buffer);
        }
    }

    std::shared_ptr<Staging> Acquire(size_t bytes) {
        // Charge at least one cache slot, and admit an oversized key alone.
        const auto charge = std::clamp(bytes, kMaxCachedBytes, kBudget);
        Staging* buffer;
        {
            std::unique_lock lock(mutex_);
            // Stop admitting small keys while a large key needs headroom.
            if (charge > kMaxCachedBytes) {
                ++large_waiters_;
                ready_.wait(lock,
                            [&] { return charge <= kBudget - reserved_; });
                --large_waiters_;
            } else {
                ready_.wait(lock, [&] {
                    return !large_waiters_ && charge <= kBudget - reserved_;
                });
            }
            reserved_ += charge;
            buffer = available_.back();
            available_.pop_back();
        }
        return {buffer,
                [this, charge](Staging* slot) { Release(slot, charge); }};
    }

   private:
    void Release(Staging* slot, size_t charge) {
        if (slot->capacity > kMaxCachedBytes) {
            *slot = {};
        }
        bool wake_all;
        {
            std::lock_guard lock(mutex_);
            available_.push_back(slot);
            reserved_ -= charge;
            wake_all = large_waiters_ || charge > kMaxCachedBytes;
        }
        // One returned small slot can satisfy only one ordinary waiter.
        if (wake_all) {
            ready_.notify_all();
        } else {
            ready_.notify_one();
        }
    }

    static constexpr size_t kMaxCachedBytes = 4 * 1024 * 1024;
    static constexpr size_t kSlots = 64;
    static constexpr size_t kBudget = kSlots * kMaxCachedBytes;
    std::array<Staging, kSlots> buffers_;
    // Protects the free list and in-flight budget, never allocation or I/O.
    std::mutex mutex_;
    std::condition_variable ready_;
    std::vector<Staging*> available_;
    size_t reserved_ = 0;
    size_t large_waiters_ = 0;
};

struct IoPlan {
    std::vector<iovec> iovs;
    std::vector<device::CopyRange> copies;
    std::shared_ptr<Staging> staging;
    size_t bytes = 0;
    bool direct = true;
    const device::AcceleratorDevice* accelerator = nullptr;
    int32_t device_id = -1;

    Status Inspect(const Request& request, bool writing, size_t limit,
                   const device::RuntimeAccelerator& runtime);
    Status Prepare(const Request& request, bool writing, size_t limit,
                   const device::RuntimeAccelerator& runtime,
                   StagingPool* pool);
    Status Copy(bool writing) const;
};

Status IoPlan::Inspect(const Request& request, bool writing, size_t limit,
                       const device::RuntimeAccelerator& runtime) {
    const auto& slices = request.slices;
    const auto& offsets = request.offsets;
    if (slices.empty() ||
        (!offsets.empty() && offsets.size() != slices.size())) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (size_t i = 0; i < slices.size(); ++i) {
        const auto& slice = slices[i];
        const auto offset = offsets.empty() ? bytes : offsets[i];
        if (!writing && !offsets.empty() && !slice.size) {
            continue;
        }
        if (!slice.ptr || !slice.size || offset > limit ||
            slice.size > limit - offset ||
            slice.size > std::numeric_limits<int64_t>::max() - bytes) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        device::PointerInfo info;
        const auto* dev = runtime.FindDeviceForPointer(slice.ptr, &info);
        if (!bytes) {
            accelerator = dev;
            if (dev) {
                device_id = info.device_id;
            }
        }
        if (dev != accelerator || (dev && info.device_id != device_id)) {
            return tl::unexpected(ErrorCode::NOT_SUPPORTED);
        }
        direct &= Aligned(offset) && Aligned(slice.size) &&
                  (dev || Aligned(reinterpret_cast<uintptr_t>(slice.ptr)));
        bytes += slice.size;
    }
    return {};
}

Status IoPlan::Prepare(const Request& request, bool writing, size_t limit,
                       const device::RuntimeAccelerator& runtime,
                       StagingPool* pool) {
    if (auto status = Inspect(request, writing, limit, runtime); !status) {
        return status;
    }
    const auto& slices = request.slices;
    char* host = nullptr;
    if (accelerator) {
        staging = pool ? pool->Acquire(bytes) : std::make_shared<Staging>();
        host = static_cast<char*>(
            staging->Allocate(accelerator, device_id, bytes));
        if (!host) {
            return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
        }
        direct &= staging->supports_direct;
        copies.reserve(slices.size());
    }
    iovs.reserve(slices.size());
    for (const auto& slice : slices) {
        iovs.push_back({host ? host : slice.ptr, slice.size});
        if (!host || !slice.size) {
            continue;
        }
        copies.push_back({writing ? host : slice.ptr,
                          writing ? slice.ptr : host, slice.size});
        host += slice.size;
    }
    return {};
}

Status IoPlan::Copy(bool writing) const {
    if (!accelerator) {
        return {};
    }
    if (accelerator->CurrentDeviceId() != device_id) {
        accelerator->SetContext(device_id);
    }
    const auto direction = writing ? device::CopyDirection::kDeviceToHost
                                   : device::CopyDirection::kHostToDevice;
    if (!accelerator->CopyBatch(copies, direction)) {
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// Adjacent layer ranges share a syscall. No reads across gaps or keys.
Status Transfer(int fd, IoPlan& plan, std::span<const size_t> offsets,
                bool writing) {
    size_t i = 0;
    size_t offset = 0;
    while (i < plan.iovs.size()) {
        if (!plan.iovs[i].iov_len) {
            ++i;
            continue;
        }
        if (!offsets.empty()) {
            offset = offsets[i];
        }
        size_t end = i + 1;
        size_t remaining = plan.iovs[i].iov_len;
        while (end < plan.iovs.size() && end - i < IOV_MAX &&
               (offsets.empty() || offsets[end] == offset + remaining)) {
            remaining += plan.iovs[end++].iov_len;
        }
        while (remaining) {
            auto* v = plan.iovs.data() + i;
            const int count = static_cast<int>(end - i);
            const auto pos = static_cast<off_t>(offset);
            auto rc = writing ? ::pwritev(fd, v, count, pos)
                              : ::preadv(fd, v, count, pos);
            if (rc < 0 && errno == EINTR) {
                continue;
            }
            // A caller can also supply a pinned host mapping directly. The
            // kernel may reject it for direct I/O even when it is aligned.
            // Retry only the unfinished part, once, on the same open file.
            if (rc < 0 && errno == EFAULT && plan.direct &&
                ::fcntl(fd, F_SETFL, 0) == 0) {
                plan.direct = false;
                continue;
            }
            if (rc <= 0) {
                return tl::unexpected(FileError(writing
                                                    ? ErrorCode::FILE_WRITE_FAIL
                                                    : ErrorCode::FILE_READ_FAIL,
                                                rc == 0 ? EIO : errno));
            }
            auto done = static_cast<size_t>(rc);
            offset += done;
            remaining -= done;
            while (i < end && done >= plan.iovs[i].iov_len) {
                done -= plan.iovs[i++].iov_len;
            }
            if (done) {
                auto& tail = plan.iovs[i];
                tail.iov_base = static_cast<char*>(tail.iov_base) + done;
                tail.iov_len -= done;
            }
        }
    }
    return {};
}

Bytes Read(const std::string& root, const Request& request, IoPlan& plan) {
    const auto path = Path(root, request.key);
    if (!path) {
        return tl::unexpected(path.error());
    }
    File file;
    file.fd = ::open(path->c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW |
                                        (plan.direct ? O_DIRECT : 0));
    if (file.fd < 0) {
        return tl::unexpected(FileError(ErrorCode::FILE_OPEN_FAIL, errno));
    }
    if (request.offsets.empty()) {
        struct stat st{};
        if (::fstat(file.fd, &st)) {
            return tl::unexpected(FileError(ErrorCode::FILE_READ_FAIL, errno));
        }
        if (st.st_size <= 0 || static_cast<size_t>(st.st_size) > plan.bytes) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (static_cast<size_t>(st.st_size) < plan.bytes) {
            size_t left = static_cast<size_t>(st.st_size);
            size_t count = 0;
            while (left) {
                auto& v = plan.iovs[count];
                v.iov_len = std::min(v.iov_len, left);
                if (plan.accelerator) {
                    plan.copies[count].size = v.iov_len;
                }
                left -= v.iov_len;
                ++count;
            }
            plan.iovs.resize(count);
            if (plan.accelerator) {
                plan.copies.resize(count);
            }
            plan.bytes = static_cast<size_t>(st.st_size);
            if (plan.direct && !Aligned(plan.bytes)) {
                if (::fcntl(file.fd, F_SETFL, 0) < 0) {
                    return tl::unexpected(
                        FileError(ErrorCode::FILE_READ_FAIL, errno));
                }
                plan.direct = false;
            }
        }
    }
    if (auto io = Transfer(file.fd, plan, request.offsets, false); !io) {
        return tl::unexpected(io.error());
    }
    return static_cast<int64_t>(plan.bytes);
}

Status Write(const std::string& root, const Request& request, IoPlan& plan) {
    auto path = Path(root, request.key);
    if (!path) {
        return tl::unexpected(path.error());
    }
    Publication publication(std::move(*path));
    File file;
    if (auto open = publication.Create(file, plan.direct ? O_DIRECT : 0);
        !open) {
        return open;
    }
    if (auto write = Transfer(file.fd, plan, {}, true); !write) {
        return write;
    }
    if (auto close = file.Close(); !close) {
        return close;
    }
    return publication.Finish(true);
}

class RangeWrite final : public RemoteSharedKVWrite {
   public:
    RangeWrite(std::string path, size_t size)
        : publication_(std::move(path)), size_(size) {}

    Status Start() {
        File file;
        auto result = publication_.Create(file, 0);
        return result ? file.Close() : result;
    }

    size_t Size() const { return size_; }

    Status Write(const Request& request) override {
        if (request.offsets.empty()) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        IoPlan plan;
        const auto runtime =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        if (auto status = plan.Prepare(request, true, size_, runtime, nullptr);
            !status) {
            return status;
        }
        if (auto copy = plan.Copy(true); !copy) {
            return copy;
        }
        return WritePrepared(request, plan);
    }

    Status WritePrepared(const Request& request, IoPlan& plan) {
        File file;
        file.fd = ::open(
            publication_.pending.c_str(),
            O_WRONLY | O_CLOEXEC | O_NOFOLLOW | (plan.direct ? O_DIRECT : 0));
        if (file.fd < 0) {
            return tl::unexpected(FileError(ErrorCode::FILE_OPEN_FAIL, errno));
        }
        if (auto result = Transfer(file.fd, plan, request.offsets, true);
            !result) {
            return result;
        }
        if (auto close = file.Close(); !close) {
            return close;
        }

        std::lock_guard lock(mutex_);
        for (size_t i = 0; i < request.offsets.size(); ++i) {
            const auto begin = request.offsets[i];
            const auto end = begin + request.slices[i].size;
            if (!ranges_.empty() && ranges_.back().second == begin) {
                ranges_.back().second = end;
            } else {
                ranges_.emplace_back(begin, end);
            }
        }
        return {};
    }

    // The session owner seals and drains all range calls before finalizing.
    Status Finish(bool publish) override {
        if (publish) {
            std::sort(ranges_.begin(), ranges_.end());
            size_t covered = 0;
            for (const auto& [begin, end] : ranges_) {
                if (begin > covered) {
                    return tl::unexpected(ErrorCode::INVALID_WRITE);
                }
                covered = std::max(covered, end);
            }
            if (covered != size_) {
                return tl::unexpected(ErrorCode::INVALID_WRITE);
            }
        }
        return publication_.Finish(publish);
    }

   private:
    Publication publication_;
    const size_t size_;
    std::mutex mutex_;
    std::vector<std::pair<size_t, size_t>> ranges_;
};

Status PrepareWrite(const Request& request, const RangeWrite* writer,
                    const device::RuntimeAccelerator& runtime,
                    StagingPool& pool, IoPlan& plan) {
    if (request.write && !writer) {
        // A different handle implementation owns its own Write path.
        return {};
    }
    const bool ranged = !request.offsets.empty();
    if (ranged != (writer != nullptr)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const size_t limit = writer ? writer->Size() : kMaxFileBytes;
    if (auto status = plan.Prepare(request, true, limit, runtime, &pool);
        !status) {
        return status;
    }
    return plan.Copy(true);
}

// A valid write has at least one slice and all slices use the same device.
// Inspect still checks every slice before touching the source data.
bool NeedsDeviceCopy(Backend::Requests requests,
                     const device::RuntimeAccelerator& runtime) {
    if (runtime.Devices().empty()) {
        return false;
    }
    return std::any_of(
        requests.begin(), requests.end(), [&](const Request& request) {
            return !request.slices.empty() &&
                   runtime.FindDeviceForPointer(request.slices.front().ptr);
        });
}

}  // namespace

struct FilePerKeyBackend::StagingPools {
    StagingPool read;
    StagingPool write;
};

RemoteSharedKVReads::~RemoteSharedKVReads() {
    if (pending_.valid()) {
        pending_.wait();
    }
}

void RemoteSharedKVReads::Add(size_t index, std::string_view key,
                              std::vector<Slice> slices,
                              std::span<const size_t> offsets) {
    indices_.push_back(index);
    slices_.push_back(std::move(slices));
    requests_.push_back({key, slices_.back(), offsets});
}

void RemoteSharedKVReads::Submit(RemoteSharedKVBackend* backend) {
    if (!requests_.empty()) {
        pending_ = backend->BatchGetAsync(requests_);
    }
}

FilePerKeyBackend::FilePerKeyBackend(std::string root)
    : root_(std::move(root)),
      staging_(std::make_unique<StagingPools>()),
      write_pool_(kWriteThreads),
      d2h_pool_(kD2HThreads),
      h2d_pool_(kH2DThreads),
      read_pool_(kReadThreads),
      query_pool_(kQueryThreads) {}

FilePerKeyBackend::~FilePerKeyBackend() = default;

auto FilePerKeyBackend::BatchPut(Requests requests) -> std::vector<Status> {
    return BatchPutAsync(requests).get();
}

auto FilePerKeyBackend::BatchGet(Requests requests) -> std::vector<Bytes> {
    return BatchGetAsync(requests).get();
}

auto FilePerKeyBackend::BatchGetSize(Keys keys) -> std::vector<Bytes> {
    return BatchGetSizeAsync(keys).get();
}

auto FilePerKeyBackend::BatchIsExist(Keys keys) -> std::vector<Exists> {
    return BatchIsExistAsync(keys).get();
}

auto FilePerKeyBackend::BatchPutAsync(Requests requests)
    -> std::future<std::vector<Status>> {
    const auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    const bool staged = NeedsDeviceCopy(requests, runtime);
    return DispatchAsync<Status>(
        staged ? d2h_pool_ : write_pool_, requests.size(),
        [this, requests, runtime, staged](size_t i, const auto& batch) {
            const auto request = requests[i];
            auto* writer = dynamic_cast<RangeWrite*>(request.write);
            IoPlan plan;
            const auto status =
                PrepareWrite(request, writer, runtime, staging_->write, plan);
            if (!status) {
                batch->Complete(i, status);
                return;
            }

            auto write = [this, request, writer,
                          plan = std::move(plan)]() mutable {
                if (writer) {
                    return writer->WritePrepared(request, plan);
                }
                return request.write ? request.write->Write(request)
                                     : Write(root_, request, plan);
            };
            if (staged) {
                SubmitNext(write_pool_, batch, i, std::move(write));
            } else {
                batch->Complete(i, write());
            }
        });
}

auto FilePerKeyBackend::BatchGetAsync(Requests requests)
    -> std::future<std::vector<Bytes>> {
    const auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    return DispatchAsync<Bytes>(
        read_pool_, requests.size(),
        [this, requests, runtime](size_t i, const auto& batch) {
            const auto& request = requests[i];
            IoPlan plan;
            const auto status = plan.Prepare(request, false, kMaxFileBytes,
                                             runtime, &staging_->read);
            if (!status) {
                batch->Complete(i, tl::unexpected(status.error()));
                return;
            }
            const auto result = Read(root_, request, plan);
            if (!result || !plan.accelerator) {
                batch->Complete(i, result);
                return;
            }

            SubmitNext(h2d_pool_, batch, i,
                       [plan = std::move(plan)]() -> Bytes {
                           if (auto copy = plan.Copy(false); !copy) {
                               return tl::unexpected(copy.error());
                           }
                           return static_cast<int64_t>(plan.bytes);
                       });
        });
}

auto FilePerKeyBackend::BatchGetSizeAsync(Keys keys)
    -> std::future<std::vector<Bytes>> {
    return Dispatch<Bytes>(query_pool_, keys.size(), [this, keys](size_t i) {
        return FileSize(root_, keys[i]);
    });
}

auto FilePerKeyBackend::BatchIsExistAsync(Keys keys)
    -> std::future<std::vector<Exists>> {
    return Dispatch<Exists>(query_pool_, keys.size(),
                            [this, keys](size_t i) -> Exists {
                                const auto size = FileSize(root_, keys[i]);
                                if (size) {
                                    return true;
                                }
                                if (size.error() ==
                                    ErrorCode::OBJECT_NOT_FOUND) {
                                    return false;
                                }
                                return tl::unexpected(size.error());
                            });
}

auto FilePerKeyBackend::BatchStart(Keys keys, std::span<const size_t> sizes)
    -> std::vector<Started> {
    if (keys.size() != sizes.size()) {
        return std::vector<Started>(keys.size(),
                                    tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    return Dispatch<Started>(
               write_pool_, keys.size(),
               [this, keys, sizes](size_t i) -> Started {
                   if (!sizes[i] ||
                       sizes[i] > std::numeric_limits<int64_t>::max()) {
                       return tl::unexpected(ErrorCode::INVALID_PARAMS);
                   }
                   auto path = Path(root_, keys[i]);
                   if (!path) {
                       return tl::unexpected(path.error());
                   }
                   auto writer =
                       std::make_shared<RangeWrite>(std::move(*path), sizes[i]);
                   if (auto status = writer->Start(); !status) {
                       return tl::unexpected(status.error());
                   }
                   return WriteHandle(std::move(writer));
               })
        .get();
}

auto FilePerKeyBackend::BatchFinish(std::span<const WriteHandle> writes,
                                    bool publish) -> std::vector<Status> {
    return Dispatch<Status>(
               write_pool_, writes.size(),
               [writes, publish](size_t i) -> Status {
                   if (!writes[i]) {
                       return tl::unexpected(ErrorCode::INVALID_PARAMS);
                   }
                   return writes[i]->Finish(publish);
               })
        .get();
}

auto FilePerKeyBackend::BatchRemove(Keys keys) -> std::vector<Status> {
    return Dispatch<Status>(write_pool_, keys.size(),
                            [this, keys](size_t i) -> Status {
                                const auto path = Path(root_, keys[i]);
                                if (!path) {
                                    return tl::unexpected(path.error());
                                }
                                if (::unlink(path->c_str()) != 0) {
                                    return tl::unexpected(FileError(
                                        ErrorCode::FILE_WRITE_FAIL, errno));
                                }
                                return {};
                            })
        .get();
}

}  // namespace mooncake
