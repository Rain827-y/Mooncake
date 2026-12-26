#pragma once

#include <cstdint>
#include <future>
#include <span>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// One whole value in slice order. The backend owns placement and metadata.
// Keep keys, slice descriptors and buffers alive until completion.
struct RemoteSharedKVRequest {
    std::string_view key;
    std::span<const Slice> slices;
};

class RemoteSharedKVBackend {
   public:
    using Status = tl::expected<void, ErrorCode>;
    using Bytes = tl::expected<int64_t, ErrorCode>;
    using Exists = tl::expected<bool, ErrorCode>;
    using Requests = std::span<const RemoteSharedKVRequest>;
    using Keys = std::span<const ObjectKey>;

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

class FilePerKeyBackend final : public RemoteSharedKVBackend {
   public:
    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;

    std::future<std::vector<Status>> BatchPutAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) override;
    std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) override;
};

class BucketKeyValueBackend final : public RemoteSharedKVBackend {
   public:
    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;

    std::future<std::vector<Status>> BatchPutAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) override;
    std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) override;
};

}  // namespace mooncake
