#pragma once

#include <cstdint>
#include <future>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// One whole value in slice order. The backend owns placement and metadata.
// Keep keys, slice descriptors and buffers alive until completion.
struct KeyValueRequest {
    std::string_view key;
    std::span<const Slice> slices;
};

class KeyValueStorageBackend {
   public:
    using Status = tl::expected<void, ErrorCode>;
    using Bytes = tl::expected<int64_t, ErrorCode>;
    using Exists = tl::expected<bool, ErrorCode>;
    using Requests = std::span<const KeyValueRequest>;
    using Keys = std::span<const ObjectKey>;

    virtual ~KeyValueStorageBackend() = default;
    static tl::expected<std::unique_ptr<KeyValueStorageBackend>, ErrorCode>
    CreateFromEnvironment();

    Status Put(const KeyValueRequest& request);
    Bytes Get(const KeyValueRequest& request);
    Bytes GetSize(const ObjectKey& key);
    Exists IsExist(const ObjectKey& key);
    Status Remove(const ObjectKey& key);

    // One result per input, in order. Get returns the number of bytes copied.
    // Missing keys yield OBJECT_NOT_FOUND for Get/GetSize and false for
    // IsExist.
    virtual std::vector<Status> BatchPut(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGet(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGetSize(Keys keys) = 0;
    virtual std::vector<Exists> BatchIsExist(Keys keys) = 0;
    virtual std::vector<Status> BatchRemove(Keys keys) = 0;

    // The mocks complete inline. Backends with queued I/O override these
    // submission points and complete the futures after the last buffer access.
    virtual std::future<Status> PutAsync(const KeyValueRequest& request);
    virtual std::future<Bytes> GetAsync(const KeyValueRequest& request);
    virtual std::future<Bytes> GetSizeAsync(const ObjectKey& key);
    virtual std::future<Exists> IsExistAsync(const ObjectKey& key);
    virtual std::future<Status> RemoveAsync(const ObjectKey& key);
    virtual std::future<std::vector<Status>> BatchPutAsync(Requests requests);
    virtual std::future<std::vector<Bytes>> BatchGetAsync(Requests requests);
    virtual std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys);
    virtual std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys);
    virtual std::future<std::vector<Status>> BatchRemoveAsync(Keys keys);
};

class FilePerKeyBackend final : public KeyValueStorageBackend {
   public:
    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;
    std::vector<Status> BatchRemove(Keys keys) override;
};

class BucketKeyValueBackend final : public KeyValueStorageBackend {
   public:
    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;
    std::vector<Status> BatchRemove(Keys keys) override;
};

}  // namespace mooncake
