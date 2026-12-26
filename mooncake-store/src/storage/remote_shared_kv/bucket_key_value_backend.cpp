#include "storage/remote_shared_kv/remote_shared_kv_backend.h"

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

}  // namespace mooncake
