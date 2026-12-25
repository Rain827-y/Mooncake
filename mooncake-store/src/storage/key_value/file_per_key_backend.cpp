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
auto FilePerKeyBackend::Put(const KeyValueRequest&) -> Status { return {}; }

auto FilePerKeyBackend::Get(const KeyValueRequest&) -> Bytes {
    return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
}

auto FilePerKeyBackend::GetSize(const ObjectKey&) -> Bytes {
    return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
}

auto FilePerKeyBackend::IsExist(const ObjectKey&) -> Exists { return false; }

auto FilePerKeyBackend::Remove(const ObjectKey&) -> Status { return {}; }

auto FilePerKeyBackend::BatchPut(Requests requests) -> std::vector<Status> {
    return std::vector<Status>(requests.size());
}

auto FilePerKeyBackend::BatchGet(Requests requests) -> std::vector<Bytes> {
    return std::vector<Bytes>(requests.size(),
                              tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
}

auto FilePerKeyBackend::BatchGetSize(Keys keys) -> std::vector<Bytes> {
    return std::vector<Bytes>(keys.size(),
                              tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
}

auto FilePerKeyBackend::BatchIsExist(Keys keys) -> std::vector<Exists> {
    return std::vector<Exists>(keys.size(), false);
}

auto FilePerKeyBackend::BatchRemove(Keys keys) -> std::vector<Status> {
    return std::vector<Status>(keys.size());
}

auto FilePerKeyBackend::PutAsync(const KeyValueRequest& request)
    -> std::future<Status> {
    return ReadyFuture(Put(request));
}

auto FilePerKeyBackend::GetAsync(const KeyValueRequest& request)
    -> std::future<Bytes> {
    return ReadyFuture(Get(request));
}

auto FilePerKeyBackend::GetSizeAsync(const ObjectKey& key)
    -> std::future<Bytes> {
    return ReadyFuture(GetSize(key));
}

auto FilePerKeyBackend::IsExistAsync(const ObjectKey& key)
    -> std::future<Exists> {
    return ReadyFuture(IsExist(key));
}

auto FilePerKeyBackend::RemoveAsync(const ObjectKey& key)
    -> std::future<Status> {
    return ReadyFuture(Remove(key));
}

auto FilePerKeyBackend::BatchPutAsync(Requests requests)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchPut(requests));
}

auto FilePerKeyBackend::BatchGetAsync(Requests requests)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGet(requests));
}

auto FilePerKeyBackend::BatchGetSizeAsync(Keys keys)
    -> std::future<std::vector<Bytes>> {
    return ReadyFuture(BatchGetSize(keys));
}

auto FilePerKeyBackend::BatchIsExistAsync(Keys keys)
    -> std::future<std::vector<Exists>> {
    return ReadyFuture(BatchIsExist(keys));
}

auto FilePerKeyBackend::BatchRemoveAsync(Keys keys)
    -> std::future<std::vector<Status>> {
    return ReadyFuture(BatchRemove(keys));
}

}  // namespace mooncake
