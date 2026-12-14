// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

// Public C types used by the MemFabric 1.5 Big Memory ABI.
typedef void *smem_bm_t;
typedef void (*smem_bm_leader_change_cb)(void *userData);

#define SMEM_BM_TIMEOUT_MAX UINT32_MAX
#define SMEM_TLS_PATH_SIZE 256
#define SMEM_BM_BIND_NUMA_FLAG_INDEX 0
#define SMEM_BM_BIND_NUMA_FLAG_LEN 7
#define SMEM_BM_PERFORMANCE_MODE_FLAG_INDEX 7
#define SMEM_BM_PERFORMANCE_MODE_FLAG_LEN 1
#define SMEM_BM_BIND_NUMA_AUTO_AFFINITY_FLAG \
    ((1U << SMEM_BM_BIND_NUMA_FLAG_LEN) - 1U)
#define SMEM_BM_FLAG_CREATE_WITH_SHM (1U << 8)
#define SMEM_BM_FLAG_DRAM_MAP_HOST_VA (1U << 9)
#define SMEM_BM_FLAG_DRAM_BEST_EFFORT (1U << 10)
#define SMEM_BM_FLAG_PROXY (1U << 11)
#define SMEM_BM_FLAG_PROVIDER (1U << 12)

#define ASYNC_COPY_FLAG (1UL << 0)
#define COPY_EXTEND_FLAG (1UL << 1)
#define SMEM_BM_FLAG_USE_EXTERNAL_STREAM (1UL << 2)
#define COPY_AIV_DIRECT_SDMA_FLAG (1UL << 3)
#define SMEM_WORLD_SIZE_MAX 1024U

#define SMEM_OK (0)
#define SMEM_ERROR (-1)
#define SMEM_INVALID_PARAM (-2000)
#define SMEM_MALLOC_FAILED (-2001)
#define SMEM_NO_RESOURCES (-2002)
#define SMEM_NOT_STARTED (-2003)
#define SMEM_TIMEOUT (-2004)
#define SMEM_REPEAT_INVOKE (-2005)
#define SMEM_DUPLICATED (-2006)
#define SMEM_NOT_EXIST (-2007)
#define SMEM_NOT_INIT (-2008)
#define SMEM_RES_IN_USE (-2009)
#define SMEM_PARTIAL_FAILED (-2012)
#define SMEM_NOT_CONNECTED (-2014)
#define SMEM_NEED_RETRY (-2015)
#define SMEM_BUFFER_TOO_SMALL (-2016)
#define SMEM_GVA_NOT_FOUND (-2017)

typedef enum {
    SMEM_MEM_TYPE_LOCAL_DEVICE = 0,
    SMEM_MEM_TYPE_LOCAL_HOST,
    SMEM_MEM_TYPE_DEVICE,
    SMEM_MEM_TYPE_HOST,
    SMEM_MEM_TYPE_BUTT
} smem_bm_mem_type;
typedef smem_bm_mem_type smem_bm_mem_type_t;

typedef enum {
    SMEMB_DATA_OP_SDMA = 1U << 0,
    SMEMB_DATA_OP_HOST_RDMA = 1U << 1,
    SMEMB_DATA_OP_HOST_TCP = 1U << 2,
    SMEMB_DATA_OP_DEVICE_RDMA = 1U << 3,
    SMEMB_DATA_OP_HOST_URMA = 1U << 4,
    SMEMB_DATA_OP_HOST_SHM = 1U << 5,
    SMEMB_DATA_OP_DEVICE_URMA = 1U << 6,
    SMEMB_DATA_OP_BUTT
} smem_bm_data_op_type;
typedef smem_bm_data_op_type smem_bm_data_op_type_t;

typedef enum {
    SMEMB_COPY_L2G = 0,
    SMEMB_COPY_G2L = 1,
    SMEMB_COPY_G2H = 2,
    SMEMB_COPY_H2G = 3,
    SMEMB_COPY_L2GH = 4,
    SMEMB_COPY_GH2L = 5,
    SMEMB_COPY_GH2H = 6,
    SMEMB_COPY_H2GH = 7,
    SMEMB_COPY_G2G = 8,
    SMEMB_COPY_AUTO = 9,
    SMEMB_COPY_BUTT
} smem_bm_copy_type;
typedef smem_bm_copy_type smem_bm_copy_type_t;

typedef struct {
    bool tlsEnable;
    char caPath[SMEM_TLS_PATH_SIZE];
    char crlPath[SMEM_TLS_PATH_SIZE];
    char certPath[SMEM_TLS_PATH_SIZE];
    char keyPath[SMEM_TLS_PATH_SIZE];
    char keyPassPath[SMEM_TLS_PATH_SIZE];
    char packagePath[SMEM_TLS_PATH_SIZE];
    char decrypterLibPath[SMEM_TLS_PATH_SIZE];
} smem_tls_config;
typedef smem_tls_config smem_tls_config_t;

typedef enum {
    SMEM_BM_DEPLOYMENT_MODE_IN_PROCESS = 0,
    SMEM_BM_DEPLOYMENT_MODE_STANDALONE,
    SMEM_BM_DEPLOYMENT_MODE_BUTT
} smem_bm_deployment_mode;
typedef smem_bm_deployment_mode smem_bm_deployment_mode_t;

typedef struct {
    const void *src;
    void *dest;
    size_t dataSize;
    void *stream;
} smem_copy_params;
typedef smem_copy_params smem_copy_params_t;

typedef struct {
    void **sources;
    void **destinations;
    const uint64_t *dataSizes;
    uint32_t batchSize;
    void *stream;
} smem_batch_copy_params;
typedef smem_batch_copy_params smem_batch_copy_params_t;
