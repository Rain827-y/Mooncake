// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <cstddef>

#include <dlfcn.h>
#include <glog/logging.h>

#include "bm_api.h"

namespace mooncake::bm {
namespace {

constexpr uint32_t ABI_MAJOR = 1;
constexpr uint32_t ABI_MINOR = 5;
constexpr uint32_t ABI_MAJOR_SHIFT = 16;
constexpr uint32_t EXPECTED_ABI = (ABI_MAJOR << ABI_MAJOR_SHIFT) | ABI_MINOR;

static_assert(sizeof(BmConfig) == 3680 && offsetof(BmConfig, rankId) == 20);
static_assert(sizeof(BmCreateOptions) == 344 &&
              offsetof(BmCreateOptions, deploymentMode) == 336);
static_assert(sizeof(smem_copy_params_t) == 32);
static_assert(sizeof(smem_batch_copy_params_t) == 40);

template <typename Function>
bool Resolve(void *library, const char *name, Function &function) {
    function = reinterpret_cast<Function>(dlsym(library, name));
    if (function) {
        return true;
    }
    LOG(ERROR) << "Failed to resolve " << name
               << " in libmf_smem.so: " << dlerror() << ".";
    return false;
}

bool CheckAbi(void *library) {
    uint32_t (*getVersion)() = nullptr;
    if (!Resolve(library, "smem_get_abi_version", getVersion)) {
        return false;
    }
    const auto version = getVersion();
    if (version != EXPECTED_ABI) {
        LOG(ERROR) << "Incompatible libmf_smem.so ABI, expected: "
                   << EXPECTED_ABI << ", actual: " << version << ".";
        return false;
    }
    return true;
}

}  // namespace

BmApi::~BmApi() {
    if (mLibrary && dlclose(mLibrary) != 0) {
        LOG(WARNING) << "Failed to close libmf_smem.so: " << dlerror() << ".";
    }
}

bool BmApi::Load() {
    mLibrary = dlopen("libmf_smem.so", RTLD_NOW | RTLD_GLOBAL);
    if (!mLibrary) {
        LOG(ERROR) << "Failed to open libmf_smem.so: " << dlerror() << ".";
        return false;
    }
    if (!CheckAbi(mLibrary)) {
        return false;
    }

    bool loaded = true;
    auto bind = [&](const char *name, auto &function) {
        if (!Resolve(mLibrary, name, function)) {
            loaded = false;
        }
    };
    bind("smem_init", Init);
    bind("smem_uninit", Uninit);
    bind("smem_get_last_err_code", GetLastError);
    bind("smem_bm_config_init", ConfigInit);
    bind("smem_bm_init", BmInit);
    bind("smem_bm_uninit", BmUninit);
    bind("smem_bm_create2", Create);
    bind("smem_bm_destroy", Destroy);
    bind("smem_bm_join", Join);
    bind("smem_bm_leave", Leave);
    bind("smem_bm_get_rank_id", GetRankId);
    bind("smem_bm_extend_local_mem", ExtendLocalMem);
    bind("smem_bm_get_local_mem_size_by_mem_type", GetLocalMemSize);
    bind("smem_bm_ptr_by_mem_type", GetGva);
    bind("smem_bm_get_rank_id_by_gva", GetRankIdByGva);
    bind("smem_bm_gva_to_va", GvaToVa);
    bind("smem_bm_register_user_mem", RegisterMemory);
    bind("smem_bm_unregister_user_mem", UnregisterMemory);
    bind("smem_bm_copy", Copy);
    bind("smem_bm_copy_batch", CopyBatch);
    bind("smem_bm_wait", Wait);
    bind("smem_bm_update_store_url", UpdateStoreUrl);
    bind("smem_bm_get_bindable_leader_address", GetBindableLeaderAddress);
    bind("smem_bm_get_bindable_leader_address_by_store_url",
         GetBindableLeaderAddressByStoreUrl);
    bind("smem_bm_release_leader_address_store", ReleaseLeaderAddressStore);
    bind("smem_bm_register_leader_change_callback",
         RegisterLeaderChangeCallback);
    return loaded;
}

}  // namespace mooncake::bm
