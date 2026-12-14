// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <algorithm>
#include <atomic>
#include <cstring>
#include <new>
#include <utility>

#include <glog/logging.h>

#include "big_memory.h"
#include "bm_api.h"

namespace mooncake::bm {
namespace {

// smem_bm_init succeeds on repeated calls, but smem_bm_uninit destroys
// every entry in the process. Only the runtime owner may tear it down.
std::atomic_flag gRuntimeOwned = ATOMIC_FLAG_INIT;

constexpr size_t LEADER_IP_SIZE = 64;
constexpr uint32_t ROLE_MASK = SMEM_BM_FLAG_PROXY | SMEM_BM_FLAG_PROVIDER;

bool ValidStoreUrl(const std::string &storeUrl) {
    return !storeUrl.empty() && storeUrl.find('\0') == std::string::npos;
}

bool ValidWorldSize(uint32_t worldSize) {
    return worldSize > 0 && worldSize <= SMEM_WORLD_SIZE_MAX;
}

bool IsGlobalMemory(smem_bm_mem_type_t memType) {
    return memType == SMEM_MEM_TYPE_HOST || memType == SMEM_MEM_TYPE_DEVICE;
}

bool ValidTls(const smem_tls_config_t &tls) {
    for (const auto *path :
         {tls.caPath, tls.crlPath, tls.certPath, tls.keyPath, tls.keyPassPath,
          tls.packagePath, tls.decrypterLibPath}) {
        if (!std::memchr(path, '\0', SMEM_TLS_PATH_SIZE)) {
            return false;
        }
    }
    return true;
}

template <size_t N>
bool CopyOption(const std::string &value, char (&field)[N]) {
    if (value.size() >= N || value.find('\0') != std::string::npos) {
        return false;
    }
    std::copy_n(value.c_str(), value.size() + 1, field);
    return true;
}

bool SetInitOptions(const BigMemoryConfig &config, uint32_t role,
                    BmConfig &options) {
    options.initTimeout = config.initTimeout.value_or(options.initTimeout);
    options.createTimeout =
        config.createTimeout.value_or(options.createTimeout);
    options.controlOperationTimeout = config.controlOperationTimeout.value_or(
        options.controlOperationTimeout);
    options.startConfigStoreServer = config.startConfigStoreServer;
    options.startConfigStoreOnly = config.startConfigStoreOnly;
    options.dynamicWorldSize = config.dynamicWorldSize;
    options.unifiedAddressSpace = config.unifiedAddressSpace;
    options.autoRanking =
        config.autoRanking.value_or(!config.rankId.has_value());
    options.rankId = config.rankId.value_or(options.rankId);
    if (!options.autoRanking && options.rankId >= config.worldSize) {
        return false;
    }
    options.flags = config.initFlags | role;
    options.hcomTlsConfig = config.hcomTlsConfig;
    options.storeTlsConfig = config.storeTlsConfig;
    return CopyOption(config.hcomUrl, options.hcomUrl);
}

int32_t InitializeRuntime(BmApi &api, const BigMemoryConfig &config,
                          uint32_t role) {
    if (!api.Load()) {
        return SMEM_ERROR;
    }
    BmConfig options{};
    auto ret = api.ConfigInit(&options);
    if (ret != SMEM_OK) {
        return ret;
    }
    if (!SetInitOptions(config, role, options)) {
        return SMEM_INVALID_PARAM;
    }

    ret = api.Init(0);
    if (ret != SMEM_OK) {
        return ret;
    }
    ret = api.BmInit(config.storeUrl.c_str(), config.worldSize, config.deviceId,
                     &options);
    if (ret != SMEM_OK) {
        api.Uninit();
    }
    return ret;
}

void ReleaseRuntime(std::unique_ptr<BmApi> &api) {
    api->BmUninit(0);
    api->Uninit();
    api.reset();
    gRuntimeOwned.clear();
}

bool ValidConfig(const BigMemoryConfig &config) {
    if (!ValidStoreUrl(config.storeUrl) || !ValidWorldSize(config.worldSize) ||
        !ValidTls(config.storeTlsConfig) || !ValidTls(config.hcomTlsConfig)) {
        return false;
    }
    return (config.maxDramSize > 0 || config.maxHbmSize > 0) &&
           config.localDramSize <= config.maxDramSize &&
           config.localHbmSize <= config.maxHbmSize &&
           static_cast<uint32_t>(config.dataOpType) != 0;
}

bool SetCreateOptions(const BigMemoryConfig &config, BmCreateOptions &options) {
    uint32_t role = 0;
    if (config.deploymentMode == SMEM_BM_DEPLOYMENT_MODE_STANDALONE) {
        role = config.localDramSize == 0 ? SMEM_BM_FLAG_PROXY
                                         : SMEM_BM_FLAG_PROVIDER;
        if (role == SMEM_BM_FLAG_PROXY && config.localHbmSize != 0) {
            return false;
        }
    } else if (config.deploymentMode != SMEM_BM_DEPLOYMENT_MODE_IN_PROCESS) {
        return false;
    }
    if (((config.initFlags | config.createFlags) & ROLE_MASK & ~role) != 0) {
        return false;
    }

    options.deploymentMode = config.deploymentMode;
    options.flags = config.createFlags | role;
    options.maxDramSize = config.maxDramSize;
    options.maxHbmSize = config.maxHbmSize;
    options.localDRAMSize = config.localDramSize;
    options.localHBMSize = config.localHbmSize;
    options.dataOpType = config.dataOpType;
    options.enable56BitsGva = config.enable56BitsGva;
    options.dramShmFd = config.dramShmFd;
    return CopyOption(config.tag, options.tag) &&
           CopyOption(config.tagOpInfo, options.tagOpInfo);
}

}  // namespace

BigMemory::BigMemory() = default;

BigMemory::~BigMemory() { Destroy(); }

int32_t BigMemory::Create(const BigMemoryConfig &config) {
    BmCreateOptions options{};
    if (!ValidConfig(config) || !SetCreateOptions(config, options)) {
        return SMEM_INVALID_PARAM;
    }
    std::unique_ptr<BmApi> api(new (std::nothrow) BmApi);
    if (!api) {
        return SMEM_MALLOC_FAILED;
    }
    if (gRuntimeOwned.test_and_set()) {
        return SMEM_RES_IN_USE;
    }

    const auto ret = InitializeRuntime(*api, config, options.flags & ROLE_MASK);
    if (ret != SMEM_OK) {
        api.reset();
        gRuntimeOwned.clear();
        LOG(ERROR) << "BM initialization failed, device: " << config.deviceId
                   << ", world size: " << config.worldSize << ", ret: " << ret
                   << ".";
        return ret;
    }

    mHandle = api->Create(config.id, &options);
    if (!mHandle) {
        const auto error = api->GetLastError();
        LOG(ERROR) << "BM creation failed, id: " << config.id
                   << ", device: " << config.deviceId << ", ret: " << error
                   << ".";
        ReleaseRuntime(api);
        return error == SMEM_OK ? SMEM_ERROR : error;
    }
    mApi = std::move(api);
    return SMEM_OK;
}

int32_t BigMemory::Join() {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (mJoined) {
        return SMEM_OK;
    }
    const auto ret = mApi->Join(mHandle, 0);
    mJoined = ret == SMEM_OK;
    return ret;
}

int32_t BigMemory::Leave() {
    if (!mJoined) {
        return SMEM_OK;
    }
    const auto ret = mApi->Leave(mHandle, 0);
    if (ret == SMEM_OK) {
        mJoined = false;
    }
    return ret;
}

void BigMemory::Destroy() {
    if (!mHandle) {
        return;
    }
    const auto ret = Leave();
    if (ret != SMEM_OK) {
        LOG(ERROR) << "BM leave failed during teardown, rank: " << GetRankId()
                   << ", ret: " << ret << ".";
    }
    ReleaseLeaderAddressStore();
    mApi->Destroy(mHandle);
    mHandle = nullptr;
    mJoined = false;
    ReleaseRuntime(mApi);
}

uint32_t BigMemory::GetRankId() const {
    return mHandle ? mApi->GetRankId() : UINT32_MAX;
}

int32_t BigMemory::ExtendLocalMem(smem_bm_mem_type_t memType, uint64_t size) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (!IsGlobalMemory(memType) || size == 0) {
        return SMEM_INVALID_PARAM;
    }
    return mApi->ExtendLocalMem(mHandle, memType, size);
}

uint64_t BigMemory::GetLocalMemSize(smem_bm_mem_type_t memType) const {
    return mHandle ? mApi->GetLocalMemSize(mHandle, memType) : 0;
}

void *BigMemory::GetGva(smem_bm_mem_type_t memType, uint32_t peerRankId) const {
    if (!mHandle || !IsGlobalMemory(memType) ||
        peerRankId >= SMEM_WORLD_SIZE_MAX) {
        return nullptr;
    }
    return mApi->GetGva(mHandle, memType, static_cast<uint16_t>(peerRankId));
}

uint32_t BigMemory::GetRankIdByGva(void *gva) const {
    if (!mHandle || !gva) {
        return UINT32_MAX;
    }
    return mApi->GetRankIdByGva(mHandle, gva);
}

int32_t BigMemory::GvaToVa(void *gva, smem_bm_mem_type_t localType,
                           void *&va) const {
    va = nullptr;
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    return mApi->GvaToVa(mHandle, gva, localType, &va);
}

int32_t BigMemory::RegisterMemory(void *address, uint64_t size) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (size == 0) {
        return SMEM_INVALID_PARAM;
    }
    return mApi->RegisterMemory(mHandle, reinterpret_cast<uint64_t>(address),
                                size);
}

int32_t BigMemory::UnregisterMemory(void *address) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    return mApi->UnregisterMemory(mHandle, reinterpret_cast<uint64_t>(address));
}

int32_t BigMemory::Copy(smem_copy_params_t params, smem_bm_copy_type_t type,
                        uint32_t flags) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (params.stream) {
        flags |= SMEM_BM_FLAG_USE_EXTERNAL_STREAM;
    }
    return mApi->Copy(mHandle, &params, type, flags);
}

int32_t BigMemory::CopyBatch(smem_batch_copy_params_t params,
                             smem_bm_copy_type_t type, uint32_t flags) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (params.stream) {
        flags |= SMEM_BM_FLAG_USE_EXTERNAL_STREAM;
    }
    return mApi->CopyBatch(mHandle, &params, type, flags);
}

int32_t BigMemory::Wait() {
    return mHandle ? mApi->Wait(mHandle) : SMEM_NOT_INIT;
}

int32_t BigMemory::UpdateStoreUrl(const std::string &storeUrl) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (!ValidStoreUrl(storeUrl)) {
        return SMEM_INVALID_PARAM;
    }
    return mApi->UpdateStoreUrl(storeUrl.c_str());
}

int32_t BigMemory::GetBindableLeaderAddress(std::string &ip,
                                            uint16_t &port) const {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    char address[LEADER_IP_SIZE]{};
    const auto ret =
        mApi->GetBindableLeaderAddress(address, sizeof(address), &port);
    if (ret == SMEM_OK) {
        ip = address;
    }
    return ret;
}

int32_t BigMemory::RegisterLeaderChangeCallback(
    smem_bm_leader_change_cb callback, void *userData) {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    return mApi->RegisterLeaderChangeCallback(callback, userData);
}

int32_t BigMemory::GetBindableLeaderAddressByStoreUrl(
    const std::string &storeUrl, const smem_tls_config_t *tlsOption,
    uint32_t worldSize, std::string &ip, uint16_t &port) const {
    if (!mHandle) {
        return SMEM_NOT_INIT;
    }
    if (!ValidStoreUrl(storeUrl) || !ValidWorldSize(worldSize) ||
        (tlsOption && !ValidTls(*tlsOption))) {
        return SMEM_INVALID_PARAM;
    }
    char address[LEADER_IP_SIZE]{};
    const auto ret = mApi->GetBindableLeaderAddressByStoreUrl(
        storeUrl.c_str(), tlsOption, worldSize, address, sizeof(address),
        &port);
    if (ret == SMEM_OK) {
        ip = address;
    }
    return ret;
}

void BigMemory::ReleaseLeaderAddressStore() {
    if (mHandle) {
        mApi->ReleaseLeaderAddressStore();
    }
}

}  // namespace mooncake::bm
