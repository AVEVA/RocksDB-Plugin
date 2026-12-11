add_subdirectory(Mocks)
add_executable(aveva-rocksdb-plugin-core-tests
    CoreTests.cpp
    FileCacheTests.cpp
    AllocationFailureHook.cpp
    LocalFileTests.cpp
)

target_link_libraries(aveva-rocksdb-plugin-core-tests PRIVATE GTest::gtest GTest::gmock aveva-rocksdb-plugin-core aveva-rocksdb-plugin-core-mocks)
if(MSVC)
    target_compile_options(aveva-rocksdb-plugin-core-tests PRIVATE /bigobj)
endif()
include(GoogleTest)
gtest_discover_tests(aveva-rocksdb-plugin-core-tests DISCOVERY_TIMEOUT 60 PROPERTIES TIMEOUT 300 LABELS "unit;core")
target_include_directories(aveva-rocksdb-plugin-core-tests PRIVATE ${PROJECT_SOURCE_DIR}/src/Core)
