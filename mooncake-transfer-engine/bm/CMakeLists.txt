add_library(memfabric_bm SHARED src/big_memory.cpp src/bm_api.cpp)
target_include_directories(
  memfabric_bm PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
                      $<INSTALL_INTERFACE:include>)
target_link_libraries(memfabric_bm PRIVATE glog::glog ${CMAKE_DL_LIBS})

install(TARGETS memfabric_bm DESTINATION lib)
install(FILES include/big_memory.h include/bm_types.h DESTINATION include)
