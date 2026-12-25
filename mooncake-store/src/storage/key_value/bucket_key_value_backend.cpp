#include "storage/key_value/key_value_storage_backend.h"

#include <utility>

namespace mooncake {
namespace {

template <typename T>
std::future<T> ReadyFuture(T value) {
    std::promise<T> promise;
    promise.set_value(std::move(value));
    return promise.get_future();
}

}  // namespace

// Stateless mock. Never report a successful read without filling the buffer.
auto BucketKeyValueBackend::Put(const KeyValueRequest&) -> Status { return {}; }

auto BucketKeyValueBackend::Get(const KeyValueRequest&) -> Bytes {
    return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
}

auto BucketKeyValueBackend::GetSize(const ObjectKey&) -> Bytes {
    return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
}

auto BucketKeyValueBackend::IsExist(const ObjectKey&) -> Exists {
    return false;
}

auto BucketKeyValueBackend::Remove(const ObjectKey&) -> Status { return {}; }

auto BucketKeyValueBackend::BatchPut(Requests requests) -> std::vector<Status> {
    return std::vector<Status>(requests.size());
}

auto BucketKeyValueBackend::BatchGet(Requests requests) -> std::vector<Bytes> {
    return std::vector<Bytes>(requests.size(),
                              tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
}

auto BucketKeyValueBackend::BatchGetSize(Keys keys) -> std::vector<Bytes> {
    return std::vector<Bytes>(keys.size(),
                              tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
}

auto BucketKeyValueBackend::BatchIsExist(Keys keys) -> std::vector<Exists> {
    return std::vector<Exists>(keys.size(), false);
}

auto BucketKeyValueBackend::BatchRemove(Keys keys) -> std::vector<Status> {
    return std::vector<Status>(keys.size());
}

auto BucketKeyValueBackend::PutAsync(const KeyValueRequest& request)
    -> std::future<Status> {
    return ReadyFuture(Put(request));
}

auto BucketKeyValueBackend::GetAsync(const KeyValueRequest& request)
    -> std::future<Bytes> {
    return ReadyFuture(Get(request));
}

auto BucketKeyValueBackend::GetSizeAsync(const ObjectKey& key)
    -> std::future<Bytes> {
    return ReadyFuture(GetSize(key));
}

auto BucketKeyValueBackend::IsExistAsync(const ObjectKey& key)
    -> std::future<Exists> {
    return ReadyFuture(IsExist(key));
}

auto BucketKeyValueBackend::RemoveAsync(const ObjectKey& key)
    -> std::future<Status> {
    return ReadyFuture(Remove(key));
}

auto BucketKeyValueBackend::BatchPutAsync(Requests requests)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchPut(requests));
}

auto BucketKeyValueBackend::BatchGetAsync(Requests requests)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGet(requests));
}

auto BucketKeyValueBackend::BatchGetSizeAsync(Keys keys)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGetSize(keys));
}

auto BucketKeyValueBackend::BatchIsExistAsync(Keys keys)
    -> std::future<std::vector<Exists>> {
    return ReadyFuture(BatchIsExist(keys));
}

auto BucketKeyValueBackend::BatchRemoveAsync(Keys keys)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchRemove(keys));
}

}  // namespace mooncake
