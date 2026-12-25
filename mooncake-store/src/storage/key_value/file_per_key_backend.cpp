#include "storage/key_value/key_value_storage_backend.h"

namespace mooncake {

// Stateless mock. Never report a successful read without filling the buffer.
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

}  // namespace mooncake
