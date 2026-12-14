// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>

#include "bm_types.h"

namespace mooncake::bm {

// Layouts from memfabric_hybrid 1.5 smem_bm_def.h.
struct BmConfig {
    uint32_t initTimeout;
    uint32_t createTimeout;
    uint32_t controlOperationTimeout;
    bool startConfigStoreServer;
    bool startConfigStoreOnly;
    bool dynamicWorldSize;
    bool unifiedAddressSpace;
    bool autoRanking;
    uint32_t rankId;
    uint32_t flags;
    char hcomUrl[64];
    smem_tls_config_t hcomTlsConfig;
    smem_tls_config_t storeTlsConfig;
};

struct BmCreateOptions {
    uint64_t maxDramSize;
    uint64_t maxHbmSize;
    uint64_t localDRAMSize;
    uint64_t localHBMSize;
    smem_bm_data_op_type_t dataOpType;
    bool enable56BitsGva;
    uint32_t flags;
    char tag[32];
    char tagOpInfo[256];
    int dramShmFd;
    smem_bm_deployment_mode_t deploymentMode;
};

struct BmApi {
    BmApi() = default;
    ~BmApi();
    BmApi(const BmApi &) = delete;
    BmApi &operator=(const BmApi &) = delete;

    bool Load();

    int32_t (*Init)(uint32_t) = nullptr;
    void (*Uninit)() = nullptr;
    int32_t (*GetLastError)() = nullptr;
    int32_t (*ConfigInit)(BmConfig *) = nullptr;
    int32_t (*BmInit)(const char *, uint32_t, uint16_t,
                      const BmConfig *) = nullptr;
    void (*BmUninit)(uint32_t) = nullptr;
    smem_bm_t (*Create)(uint32_t, const BmCreateOptions *) = nullptr;
    void (*Destroy)(smem_bm_t) = nullptr;
    int32_t (*Join)(smem_bm_t, uint32_t) = nullptr;
    int32_t (*Leave)(smem_bm_t, uint32_t) = nullptr;
    uint32_t (*GetRankId)() = nullptr;
    int32_t (*ExtendLocalMem)(smem_bm_t, smem_bm_mem_type_t,
                              uint64_t) = nullptr;
    uint64_t (*GetLocalMemSize)(smem_bm_t, smem_bm_mem_type_t) = nullptr;
    void *(*GetGva)(smem_bm_t, smem_bm_mem_type_t, uint16_t) = nullptr;
    uint32_t (*GetRankIdByGva)(smem_bm_t, void *) = nullptr;
    int32_t (*GvaToVa)(smem_bm_t, void *, smem_bm_mem_type_t,
                       void **) = nullptr;
    int32_t (*RegisterMemory)(smem_bm_t, uint64_t, uint64_t) = nullptr;
    int32_t (*UnregisterMemory)(smem_bm_t, uint64_t) = nullptr;
    int32_t (*Copy)(smem_bm_t, smem_copy_params_t *, smem_bm_copy_type_t,
                    uint32_t) = nullptr;
    int32_t (*CopyBatch)(smem_bm_t, smem_batch_copy_params_t *,
                         smem_bm_copy_type_t, uint32_t) = nullptr;
    int32_t (*Wait)(smem_bm_t) = nullptr;
    int32_t (*UpdateStoreUrl)(const char *) = nullptr;
    int32_t (*GetBindableLeaderAddress)(char *, size_t, uint16_t *) = nullptr;
    int32_t (*GetBindableLeaderAddressByStoreUrl)(const char *,
                                                  const smem_tls_config_t *,
                                                  uint32_t, char *, size_t,
                                                  uint16_t *) = nullptr;
    void (*ReleaseLeaderAddressStore)() = nullptr;
    int32_t (*RegisterLeaderChangeCallback)(smem_bm_leader_change_cb,
                                            void *) = nullptr;

   private:
    void *mLibrary = nullptr;
};

}  // namespace mooncake::bm
