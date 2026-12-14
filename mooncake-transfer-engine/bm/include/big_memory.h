// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "bm_types.h"

namespace mooncake::bm {

struct BmApi;

struct BigMemoryConfig {
    std::string storeUrl;
    uint32_t worldSize = 0;
    uint16_t deviceId = 0;
    // By default, providing a rank disables automatic rank assignment.
    std::optional<uint32_t> rankId;
    bool startConfigStoreServer = false;
    uint32_t id = 0;
    // SMEMB_DATA_OP_BUTT overlaps the SDMA | DEVICE_URMA bitmask.
    smem_bm_data_op_type_t dataOpType{};
    // Per-rank window in bytes, identical on providers and proxies.
    uint64_t maxDramSize = 0;
    uint64_t localDramSize = 0;

    // Omitted timeouts use smem_bm_config_init defaults (seconds).
    std::optional<uint32_t> initTimeout;
    std::optional<uint32_t> createTimeout;
    std::optional<uint32_t> controlOperationTimeout;
    bool startConfigStoreOnly = false;
    bool dynamicWorldSize = false;
    bool unifiedAddressSpace = true;
    std::optional<bool> autoRanking;
    uint32_t initFlags = 0;
    std::string hcomUrl;
    smem_tls_config_t hcomTlsConfig{};
    smem_tls_config_t storeTlsConfig{};

    uint64_t maxHbmSize = 0;
    uint64_t localHbmSize = 0;
    bool enable56BitsGva = true;
    uint32_t createFlags = 0;
    std::string tag;
    std::string tagOpInfo;
    int dramShmFd = -1;
    // Standalone providers contribute DRAM. Proxies contribute no memory.
    smem_bm_deployment_mode_t deploymentMode =
        SMEM_BM_DEPLOYMENT_MODE_STANDALONE;
};

// Owns the process-wide BM runtime and one memory pool.
// Serialize lifecycle changes and drain outstanding copies before Leave.
class BigMemory {
   public:
    BigMemory();
    ~BigMemory();
    BigMemory(const BigMemory &) = delete;
    BigMemory &operator=(const BigMemory &) = delete;

    int32_t Create(const BigMemoryConfig &config);
    int32_t Join();
    int32_t Leave();
    void Destroy();

    uint32_t GetRankId() const;
    int32_t ExtendLocalMem(smem_bm_mem_type_t memType, uint64_t size);
    uint64_t GetLocalMemSize(smem_bm_mem_type_t memType) const;
    void *GetGva(smem_bm_mem_type_t memType, uint32_t peerRankId) const;
    uint32_t GetRankIdByGva(void *gva) const;
    int32_t GvaToVa(void *gva, smem_bm_mem_type_t localType, void *&va) const;

    int32_t RegisterMemory(void *address, uint64_t size);
    int32_t UnregisterMemory(void *address);
    int32_t Copy(smem_copy_params_t params, smem_bm_copy_type_t type,
                 uint32_t flags = 0);
    int32_t CopyBatch(smem_batch_copy_params_t params, smem_bm_copy_type_t type,
                      uint32_t flags = 0);
    int32_t Wait();

    int32_t UpdateStoreUrl(const std::string &storeUrl);
    int32_t GetBindableLeaderAddress(std::string &ip, uint16_t &port) const;
    // Pass nullptr to unregister the callback.
    int32_t RegisterLeaderChangeCallback(smem_bm_leader_change_cb callback,
                                         void *userData);

    // Release the cached discovery store before switching URLs.
    int32_t GetBindableLeaderAddressByStoreUrl(
        const std::string &storeUrl, const smem_tls_config_t *tlsOption,
        uint32_t worldSize, std::string &ip, uint16_t &port) const;
    void ReleaseLeaderAddressStore();

   private:
    std::unique_ptr<BmApi> mApi;
    smem_bm_t mHandle = nullptr;
    bool mJoined = false;
};

}  // namespace mooncake::bm
