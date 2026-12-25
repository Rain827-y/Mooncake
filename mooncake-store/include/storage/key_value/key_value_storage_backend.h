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

    virtual Status Put(const KeyValueRequest& request) = 0;
    virtual Bytes Get(const KeyValueRequest& request) = 0;
    virtual Bytes GetSize(const ObjectKey& key) = 0;
    virtual Exists IsExist(const ObjectKey& key) = 0;
    virtual Status Remove(const ObjectKey& key) = 0;

    // Return one result per input in order. Reads return the bytes copied.
    // Missing keys yield OBJECT_NOT_FOUND for Get/GetSize and false for
    // IsExist.
    virtual std::vector<Status> BatchPut(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGet(Requests requests) = 0;
    virtual std::vector<Bytes> BatchGetSize(Keys keys) = 0;
    virtual std::vector<Exists> BatchIsExist(Keys keys) = 0;
    virtual std::vector<Status> BatchRemove(Keys keys) = 0;

    // A ready future guarantees the backend has finished accessing the buffers.
    virtual std::future<Status> PutAsync(const KeyValueRequest& request) = 0;
    virtual std::future<Bytes> GetAsync(const KeyValueRequest& request) = 0;
    virtual std::future<Bytes> GetSizeAsync(const ObjectKey& key) = 0;
    virtual std::future<Exists> IsExistAsync(const ObjectKey& key) = 0;
    virtual std::future<Status> RemoveAsync(const ObjectKey& key) = 0;
    virtual std::future<std::vector<Status>> BatchPutAsync(
        Requests requests) = 0;
    virtual std::future<std::vector<Bytes>> BatchGetAsync(
        Requests requests) = 0;
    virtual std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) = 0;
    virtual std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) = 0;
    virtual std::future<std::vector<Status>> BatchRemoveAsync(Keys keys) = 0;
};

class FilePerKeyBackend final : public KeyValueStorageBackend {
   public:
    Status Put(const KeyValueRequest& request) override;
    Bytes Get(const KeyValueRequest& request) override;
    Bytes GetSize(const ObjectKey& key) override;
    Exists IsExist(const ObjectKey& key) override;
    Status Remove(const ObjectKey& key) override;

    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;
    std::vector<Status> BatchRemove(Keys keys) override;

    std::future<Status> PutAsync(const KeyValueRequest& request) override;
    std::future<Bytes> GetAsync(const KeyValueRequest& request) override;
    std::future<Bytes> GetSizeAsync(const ObjectKey& key) override;
    std::future<Exists> IsExistAsync(const ObjectKey& key) override;
    std::future<Status> RemoveAsync(const ObjectKey& key) override;
    std::future<std::vector<Status>> BatchPutAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) override;
    std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) override;
    std::future<std::vector<Status>> BatchRemoveAsync(Keys keys) override;
};

class BucketKeyValueBackend final : public KeyValueStorageBackend {
   public:
    Status Put(const KeyValueRequest& request) override;
    Bytes Get(const KeyValueRequest& request) override;
    Bytes GetSize(const ObjectKey& key) override;
    Exists IsExist(const ObjectKey& key) override;
    Status Remove(const ObjectKey& key) override;

    std::vector<Status> BatchPut(Requests requests) override;
    std::vector<Bytes> BatchGet(Requests requests) override;
    std::vector<Bytes> BatchGetSize(Keys keys) override;
    std::vector<Exists> BatchIsExist(Keys keys) override;
    std::vector<Status> BatchRemove(Keys keys) override;

    std::future<Status> PutAsync(const KeyValueRequest& request) override;
    std::future<Bytes> GetAsync(const KeyValueRequest& request) override;
    std::future<Bytes> GetSizeAsync(const ObjectKey& key) override;
    std::future<Exists> IsExistAsync(const ObjectKey& key) override;
    std::future<Status> RemoveAsync(const ObjectKey& key) override;
    std::future<std::vector<Status>> BatchPutAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetAsync(Requests requests) override;
    std::future<std::vector<Bytes>> BatchGetSizeAsync(Keys keys) override;
    std::future<std::vector<Exists>> BatchIsExistAsync(Keys keys) override;
    std::future<std::vector<Status>> BatchRemoveAsync(Keys keys) override;
};

}  // namespace mooncake
