cmake_minimum_required(VERSION 3.22)

option(AVEVA_ROCKSDB_BUILD_DB_BENCH
    "Build the aveva_db_bench wrapper around RocksDB's db_bench tool. \
Requires the vcpkg overlay port in infrastructure/vcpkg-overlays/rocksdb to \
be active; it installs RocksDB's db_bench_tool as a static library (via \
0004-install-db-bench-tool-lib.patch) that the wrapper links against." OFF)

set(_aveva_rocksdb_overlay "${CMAKE_CURRENT_SOURCE_DIR}/infrastructure/vcpkg-overlays/rocksdb")
if(AVEVA_ROCKSDB_BUILD_DB_BENCH)
    list(APPEND VCPKG_MANIFEST_FEATURES "db-bench")
    # The patched RocksDB port is only needed for db_bench; ordinary builds use the baseline port. This must be set
    # before project(), where the vcpkg toolchain reads it.
    if(NOT _aveva_rocksdb_overlay IN_LIST VCPKG_OVERLAY_PORTS)
        list(APPEND VCPKG_OVERLAY_PORTS "${_aveva_rocksdb_overlay}")
    endif()
else()
    # The vcpkg toolchain caches VCPKG_OVERLAY_PORTS, so drop the overlay left behind by an earlier db_bench configure.
    list(REMOVE_ITEM VCPKG_OVERLAY_PORTS "${_aveva_rocksdb_overlay}")
endif()

# Cachelib is off by default. Consumers must also provide the cachelib-navy port (see README).
option(AVEVA_ROCKSDB_WITH_CACHELIB "Build the CacheLib (Navy) secondary cache backend (Linux x64 only)" OFF)
if(AVEVA_ROCKSDB_WITH_CACHELIB)
    list(APPEND VCPKG_MANIFEST_FEATURES "cachelib")
endif()

project(aveva-rocksdb-plugin LANGUAGES CXX VERSION 0.2.0)
option(AVEVA_ROCKSDB_TESTS "Build tests for the plugins and the vendored AzureClient/HttpClient libraries" ON)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
    set(_aveva_linux_x64 TRUE)
else()
    set(_aveva_linux_x64 FALSE)
endif()
if(AVEVA_ROCKSDB_WITH_CACHELIB AND NOT _aveva_linux_x64)
    message(FATAL_ERROR "AVEVA_ROCKSDB_WITH_CACHELIB is only supported on Linux x64")
endif()
list(APPEND CMAKE_PREFIX_PATH "${CMAKE_CURRENT_SOURCE_DIR}/infrastructure/cmake")

# nanoarrow (via azure-storage-blobs-cpp) links a bare "flatccrt" that vcpkg's flatcc has no CMake config for, so Linux
# fails with "cannot find -lflatccrt". Define the target so CMake links it by full path. Windows doesn't need this.
# Build-only workaround; see https://github.com/apache/arrow-nanoarrow/issues/922.
if(UNIX AND NOT TARGET flatccrt)
    find_library(AVEVA_FLATCCRT_LIBRARY NAMES flatccrt flatccrt_d)
    if(AVEVA_FLATCCRT_LIBRARY)
        add_library(flatccrt STATIC IMPORTED GLOBAL)
        set_target_properties(flatccrt PROPERTIES IMPORTED_LOCATION "${AVEVA_FLATCCRT_LIBRARY}")
    else()
        message(WARNING "flatccrt library not found; linking nanoarrow (via azure-storage-blobs-cpp) may fail")
    endif()
endif()

# Sanitizers instrument the plugin and both vendored libraries (not vcpkg dependencies). Values: "address",
# "undefined", "address;undefined" or "thread" (thread cannot be combined with address).
set(AVEVA_ROCKSDB_SANITIZER "" CACHE STRING "Sanitizers to build the plugin and in-tree libraries with")
if(AVEVA_ROCKSDB_SANITIZER)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        message(FATAL_ERROR "AVEVA_ROCKSDB_SANITIZER is only supported with Clang or GCC.")
    endif()
    if("thread" IN_LIST AVEVA_ROCKSDB_SANITIZER AND "address" IN_LIST AVEVA_ROCKSDB_SANITIZER)
        message(FATAL_ERROR "AVEVA_ROCKSDB_SANITIZER cannot combine thread with address.")
    endif()
    list(JOIN AVEVA_ROCKSDB_SANITIZER "," _aveva_sanitizer_list)
    add_compile_options(-fsanitize=${_aveva_sanitizer_list} -fno-omit-frame-pointer)
    add_link_options(-fsanitize=${_aveva_sanitizer_list})
    # Without this UBSan reports and continues, so undefined behavior would leave CI green.
    if("undefined" IN_LIST AVEVA_ROCKSDB_SANITIZER)
        add_compile_options(-fno-sanitize-recover=undefined)
        add_link_options(-fno-sanitize-recover=undefined)
    endif()
endif()

# Under LTO GCC runs its optimizer at link time with -Werror, and the whole-program view makes it report false
# null-dereference and stringop-overflow positives inside Boost and libstdc++ inlines. Keep them as warnings there.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_link_options(-Wno-error=null-dereference -Wno-error=stringop-overflow)
endif()

# The global flags above already instrument the in-tree AzureClient targets; forcing its own switches off (also clearing
# values cached by earlier configures) keeps each -fsanitize= on the command line once.
set(AVEVA_AZURE_CLIENT_ENABLE_ASAN OFF CACHE BOOL "" FORCE)
set(AVEVA_AZURE_CLIENT_ENABLE_UBSAN OFF CACHE BOOL "" FORCE)
set(AVEVA_AZURE_CLIENT_ENABLE_TSAN OFF CACHE BOOL "" FORCE)

# In-tree Azure Blob Storage client libraries (libs/). Their own tests are built together with the plugin
# tests (AVEVA_ROCKSDB_TESTS); examples and benchmarks never are.
include(infrastructure/cmake/AvevaClientLibraries.cmake)

add_subdirectory(src)
if (AVEVA_ROCKSDB_TESTS)
    include(CTest)
    enable_testing()
    add_subdirectory(tests)
endif()
if(AVEVA_ROCKSDB_BUILD_DB_BENCH)
    add_subdirectory(tools)
endif()
