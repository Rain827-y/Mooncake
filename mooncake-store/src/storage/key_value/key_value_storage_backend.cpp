#include "storage/key_value/key_value_storage_backend.h"

#include <utility>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

template <typename T>
std::future<T> ReadyFuture(T value) {
    std::promise<T> promise;
    promise.set_value(std::move(value));
    return promise.get_future();
}

template <typename T>
T SingleResult(const std::vector<T>& results) {
    if (results.size() != 1) {
        LOG(ERROR) << "Unexpected KV result count, got " << results.size()
                   << ".";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return results.front();
}

}  // namespace

tl::expected<std::unique_ptr<KeyValueStorageBackend>, ErrorCode>
KeyValueStorageBackend::CreateFromEnvironment() {
    const auto name = Environ::ReadOr(
        KeyValueStorageEnvironmentVariables::MC_STORE_KV_BACKEND,
        std::string{});
    std::unique_ptr<KeyValueStorageBackend> backend;
    if (name.empty()) return backend;
    if (name == "mock_file_per_key") {
        backend = std::make_unique<FilePerKeyBackend>();
    } else if (name == "mock_bucket") {
        backend = std::make_unique<BucketKeyValueBackend>();
    } else {
        LOG(ERROR) << "Unknown MC_STORE_KV_BACKEND=" << name << ".";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    LOG(WARNING) << "Mock KV backend " << name
                 << " discards writes and always reports misses.";
    return backend;
}

auto KeyValueStorageBackend::Put(const KeyValueRequest& request) -> Status {
    return SingleResult(BatchPut({&request, 1}));
}

auto KeyValueStorageBackend::Get(const KeyValueRequest& request) -> Bytes {
    return SingleResult(BatchGet({&request, 1}));
}

auto KeyValueStorageBackend::GetSize(const ObjectKey& key) -> Bytes {
    return SingleResult(BatchGetSize({&key, 1}));
}

auto KeyValueStorageBackend::IsExist(const ObjectKey& key) -> Exists {
    return SingleResult(BatchIsExist({&key, 1}));
}

auto KeyValueStorageBackend::Remove(const ObjectKey& key) -> Status {
    return SingleResult(BatchRemove({&key, 1}));
}

auto KeyValueStorageBackend::PutAsync(const KeyValueRequest& request)
    -> std::future<Status> {
    return ReadyFuture(Put(request));
}

auto KeyValueStorageBackend::GetAsync(const KeyValueRequest& request)
    -> std::future<Bytes> {
    return ReadyFuture(Get(request));
}

auto KeyValueStorageBackend::GetSizeAsync(const ObjectKey& key)
    -> std::future<Bytes> {
    return ReadyFuture(GetSize(key));
}

auto KeyValueStorageBackend::IsExistAsync(const ObjectKey& key)
    -> std::future<Exists> {
    return ReadyFuture(IsExist(key));
}

auto KeyValueStorageBackend::RemoveAsync(const ObjectKey& key)
    -> std::future<Status> {
    return ReadyFuture(Remove(key));
}

auto KeyValueStorageBackend::BatchPutAsync(Requests requests)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchPut(requests));
}

auto KeyValueStorageBackend::BatchGetAsync(Requests requests)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGet(requests));
}

auto KeyValueStorageBackend::BatchGetSizeAsync(Keys keys)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGetSize(keys));
}

auto KeyValueStorageBackend::BatchIsExistAsync(Keys keys)
    -> std::future<std::vector<Exists>> {
    return ReadyFuture(BatchIsExist(keys));
}

auto KeyValueStorageBackend::BatchRemoveAsync(Keys keys)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchRemove(keys));
}

}  // namespace mooncake
