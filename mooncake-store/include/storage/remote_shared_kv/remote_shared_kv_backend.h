#pragma once

#include <cstdint>
#include <future>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "thread_pool.h"
#include "types.h"

namespace mooncake {

class RemoteSharedKVWrite;

// Empty offsets describe a whole object in slice order. Otherwise each
// slice has an explicit object offset. Caller owns inputs until completion.
struct RemoteSharedKVRequest {
    std::string_view key;
    std::span<const Slice> slices;
    std::span<const size_t> offsets{};
    RemoteSharedKVWrite* write = nullptr;
};

// A range writer owns unpublished data until commit or revoke.
class RemoteSharedKVWrite {
   public:
    virtual ~RemoteSharedKVWrite() = default;
    virtual tl::expected<void, ErrorCode> Write(
        const RemoteSharedKVRequest& request) = 0;
    virtual tl::expected<void, ErrorCode> Finish(bool publish) = 0;
};

class RemoteSharedKVBackend {
   public:
    using Status = tl::expected<void, ErrorCode>;
    using Bytes = tl::expected<int64_t, ErrorCode>;
    using Exists = tl::expected<bool, ErrorCode>;
    using Requests = std::span<const RemoteSharedKVRequest>;
    using Keys = std::span<const ObjectKey>;

    using WriteHandle = std::shared_ptr<RemoteSharedKVWrite>;
    using Started = tl::expected<WriteHandle, ErrorCode>;

    virtual std::vector<Started> BatchStart(Keys keys,
                                            std::span<const size_t> sizes) = 0;
    virtual std::vector<Status> BatchFinish(std::span<const WriteHandle> writes,
                                            bool publish) = 0;
    virtual std::vector<Status> BatchRemove(Keys keys) = 0;
    virtual ~RemoteSharedKVBackend() = default;

    // A single key is a batch of one. Return one result per input in order.
    // BatchGet returns bytes copied. Missing keys yield OBJECT_NOT_FOUND
    // for BatchGet and BatchGetSize, and false for BatchIsExist.
    virtual std::vector<Status> BatchPut(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGet(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGetSize(Keys keys) = 0;
    virtual std::vector<Exists> BatchIsExist(Keys keys) = 0;

    // A ready future guarantees the backend has finished accessing the buffers.
    virtual std::future<std::vector<Status>> BatchPutAsync(
        Requests requests) = 0;
    virtual std::future<std::vector<Bytes>> BatchGetAsync(
        Requests requests) = 0;
    virtual std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) = 0;
    virtual std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) = 0;
};

// Owns descriptors until the remote workers finish, including early returns.
// Caller can run DRAM transfers between Submit and Complete.
class RemoteSharedKVReads {
   public:
    ~RemoteSharedKVReads();
    void Add(size_t index, std::string_view key, std::vector<Slice> slices,
             std::span<const size_t> offsets = {});
    void Submit(RemoteSharedKVBackend* backend);
    template <typename Callback>
    void Complete(Callback callback) {
        if (!pending_.valid()) {
            return;
        }
        const auto results = pending_.get();
        for (size_t i = 0; i < indices_.size(); ++i) {
            callback(indices_[i], results[i]);
        }
    }

   private:
    std::vector<size_t> indices_;
    std::vector<std::vector<Slice>> slices_;
    std::vector<RemoteSharedKVRequest> requests_;
    std::future<std::vector<RemoteSharedKVBackend::Bytes>> pending_;
};

// One batch owns its request descriptors. The caller keeps keys, slices and
// source buffers alive until Complete or destruction.
class RemoteSharedKVWrites {
   public:
    ~RemoteSharedKVWrites();
    void Reserve(size_t count);
    void Add(size_t index, std::string_view key,
             std::span<const Slice> slices) {
        indices_.push_back(index);
        requests_.push_back({key, slices});
    }
    void Submit(RemoteSharedKVBackend* backend);
    template <typename Callback>
    void Complete(Callback callback) {
        const auto results = WaitForResults();
        for (size_t i = 0; i < results.size(); ++i) {
            callback(indices_[i], results[i]);
        }
    }

   private:
    std::vector<RemoteSharedKVBackend::Status> WaitForResults();
    std::vector<size_t> indices_;
    std::vector<RemoteSharedKVRequest> requests_;
    std::future<std::vector<RemoteSharedKVBackend::Status>> pending_;
};

class FilePerKeyBackend final : public RemoteSharedKVBackend {
   public:
    explicit FilePerKeyBackend(std::string root);
    ~FilePerKeyBackend() override;
    std::vector<Started> BatchStart(Keys keys,
                                    std::span<const size_t> sizes) override;
    std::vector<Status> BatchFinish(std::span<const WriteHandle> writes,
                                    bool publish) override;
    std::vector<Status> BatchRemove(Keys keys) override;
    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;

    std::future<std::vector<Status>> BatchPutAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) override;
    std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) override;

   private:
    struct StagingPools;
    const std::string root_;
    std::unique_ptr<StagingPools> staging_;
    // Reverse destruction drains each producer before its consumer.
    ThreadPool write_pool_;
    ThreadPool d2h_pool_;
    ThreadPool h2d_pool_;
    ThreadPool read_pool_;
    ThreadPool query_pool_;
};

}  // namespace mooncake
