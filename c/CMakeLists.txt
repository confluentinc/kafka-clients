cmake_minimum_required(VERSION 3.15)
project(confluent-kafka-c VERSION 1.0.0 LANGUAGES C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

# Path to the Rust project root (the cargo workspace, rust/ in the repository)
set(RUST_PROJECT_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../rust" CACHE PATH "Path to Rust project root")

# Rust FFI header directory
set(RUST_INCLUDE_DIR "${RUST_PROJECT_ROOT}/target/include")

# The cargo profile directory to link from: target/${RUST_PROFILE}. Only that
# directory is searched, so a library of another profile is never picked up.
set(RUST_PROFILE "debug" CACHE STRING "Cargo profile directory of the Rust library: debug, release or release-cdylib")

# Link type: "static" or "shared"
set(LINK_TYPE "static" CACHE STRING "Link type: static or shared")

# Searched again on every configure, so a change of RUST_PROFILE or LINK_TYPE
# takes effect in an existing build directory.
unset(CONFLUENT_KAFKA_RUST CACHE)
if(LINK_TYPE STREQUAL "shared")
    find_library(CONFLUENT_KAFKA_RUST
        NAMES confluent_kafka
        PATHS "${RUST_PROJECT_ROOT}/target/${RUST_PROFILE}"
        NO_DEFAULT_PATH
    )
else()
    # For static linking, look for the .a file explicitly
    find_library(CONFLUENT_KAFKA_RUST
        NAMES libconfluent_kafka.a confluent_kafka
        PATHS "${RUST_PROJECT_ROOT}/target/${RUST_PROFILE}"
        NO_DEFAULT_PATH
    )
endif()

if(NOT CONFLUENT_KAFKA_RUST)
    message(FATAL_ERROR
        "Could not find libconfluent_kafka in ${RUST_PROJECT_ROOT}/target/${RUST_PROFILE}. "
        "Run 'make -C rust devel-build-all-features' (debug), 'make -C rust build-all-features' "
        "(release) or 'make -C rust build-cdylib' (release-cdylib) from the repository root "
        "first; c/Makefile's build does it.")
endif()

message(STATUS "Using Rust library: ${CONFLUENT_KAFKA_RUST}")
message(STATUS "Using Rust headers: ${RUST_INCLUDE_DIR}")

# Unity test framework
add_subdirectory(tests/unity)

# System libraries for static linking. On macOS the platform certificate
# verifier (the `platform-verifier` feature of the library `build-cdylib`
# builds) calls the Security and CoreFoundation frameworks, which the shared
# library links itself but a static archive leaves to its user.
if(LINK_TYPE STREQUAL "shared")
    set(SYSTEM_LIBS "")
else()
    set(SYSTEM_LIBS pthread dl m)
    if(APPLE)
        list(APPEND SYSTEM_LIBS "-framework Security" "-framework CoreFoundation")
    endif()
endif()

# Enable CTest
enable_testing()

# Test executables
add_executable(test_mock_producer tests/test_mock_producer.c)
target_include_directories(test_mock_producer PRIVATE ${RUST_INCLUDE_DIR})
# The callback pump (test_support.h) waits on a pthread condition variable and
# one test pumps from a helper thread, so pthread is needed explicitly in
# addition to ${SYSTEM_LIBS} (which is empty under shared linking).
target_link_libraries(test_mock_producer unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_kafka_producer tests/test_kafka_producer.c)
target_include_directories(test_kafka_producer PRIVATE ${RUST_INCLUDE_DIR})
# The transaction-control guard test spawns a helper thread, so it needs pthread
# explicitly in addition to ${SYSTEM_LIBS} (which is empty under shared linking).
target_link_libraries(test_kafka_producer unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_mock_consumer tests/test_mock_consumer.c)
target_include_directories(test_mock_consumer PRIVATE ${RUST_INCLUDE_DIR})
# The `_cb` tests pump the callbacks vector through the condvar helper in
# tests/test_support.h, so pthread is needed explicitly in addition to
# ${SYSTEM_LIBS} (which is empty under shared linking).
target_link_libraries(test_mock_consumer unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_kafka_consumer tests/test_kafka_consumer.c)
target_include_directories(test_kafka_consumer PRIVATE ${RUST_INCLUDE_DIR})
# This test spawns a wakeup helper thread, so it needs pthread explicitly in
# addition to ${SYSTEM_LIBS} (which is empty under shared linking).
target_link_libraries(test_kafka_consumer unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_consumer_callbacks tests/test_consumer_callbacks.c)
target_include_directories(test_consumer_callbacks PRIVATE ${RUST_INCLUDE_DIR})
# This test compares callback / caller thread ids, so it needs pthread
# explicitly in addition to ${SYSTEM_LIBS} (which is empty under shared linking).
target_link_libraries(test_consumer_callbacks unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_mock_admin tests/test_mock_admin.c)
target_include_directories(test_mock_admin PRIVATE ${RUST_INCLUDE_DIR})
target_link_libraries(test_mock_admin unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS})

add_executable(test_kafka_admin tests/test_kafka_admin.c)
target_include_directories(test_kafka_admin PRIVATE ${RUST_INCLUDE_DIR})
target_link_libraries(test_kafka_admin unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS})

add_executable(test_serialization tests/test_serialization.c)
target_include_directories(test_serialization PRIVATE ${RUST_INCLUDE_DIR})
# The asynchronous serde tests report from a helper thread, so pthread is
# needed explicitly in addition to ${SYSTEM_LIBS}.
target_link_libraries(test_serialization unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread)

add_executable(test_kafka_future tests/test_kafka_future.c)
target_include_directories(test_kafka_future PRIVATE ${RUST_INCLUDE_DIR})
target_link_libraries(test_kafka_future unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS})

# Forks a child per case and expects it to abort on a NULL mandatory argument.
add_executable(test_abort_on_null tests/test_abort_on_null.c)
target_include_directories(test_abort_on_null PRIVATE ${RUST_INCLUDE_DIR})
target_link_libraries(test_abort_on_null unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS})

# Includes confluent_kafka_bindings.h alone, as a language binding does, so it
# cannot use test_support.h (which includes confluent_kafka.h).
add_executable(test_bindings_header tests/test_bindings_header.c)
target_include_directories(test_bindings_header PRIVATE ${RUST_INCLUDE_DIR})
target_link_libraries(test_bindings_header unity::framework ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS})

# examples/debug_string.h, which the examples print strings with as Rust's
# `{:?}` does; header-only, so the library is not linked.
add_executable(test_debug_string tests/test_debug_string.c)
target_include_directories(test_debug_string PRIVATE examples)
target_link_libraries(test_debug_string unity::framework)

# The examples (examples/README.md).
add_subdirectory(examples)

# Register tests with CTest
add_test(NAME mock_producer COMMAND test_mock_producer)
add_test(NAME kafka_producer COMMAND test_kafka_producer)
add_test(NAME mock_consumer COMMAND test_mock_consumer)
add_test(NAME kafka_consumer COMMAND test_kafka_consumer)
add_test(NAME consumer_callbacks COMMAND test_consumer_callbacks)
add_test(NAME mock_admin COMMAND test_mock_admin)
add_test(NAME kafka_admin COMMAND test_kafka_admin)
add_test(NAME serialization COMMAND test_serialization)
add_test(NAME kafka_future COMMAND test_kafka_future)
add_test(NAME bindings_header COMMAND test_bindings_header)
add_test(NAME abort_on_null COMMAND test_abort_on_null)
add_test(NAME debug_string COMMAND test_debug_string)

# ---------------------------------------------------------------------------
# Performance tests (opt-in; intentionally NOT registered with CTest).
#
# producer_perf_test mirrors rust/tests/performance/producer_perf_test.rs and
# consumer_perf_test rust/consumer-perf. Both drive two backends selected by the
# CLIENT_VERSION env var: the Rust client C bindings (v3, default) and
# librdkafka (v2, reference baseline). They need a broker (c/Makefile's
# test-performance, producer-perf-test and consumer-perf-test start one with
# docker compose when none is given), so they are launched manually or by
# those targets, not under `ctest`/`make -C c test`. They are not in the default
# build (EXCLUDE_FROM_ALL): those targets, `cargo xtask perf-cloud build` and
# deploy_and_run_perf.py build them with an explicit `--target`.
#
# librdkafka is an optional dependency: the v3 backend always builds, the v2
# one only when pkg-config finds librdkafka (HAVE_RDKAFKA); without it
# CLIENT_VERSION=2 fails with a message. The transactional producer test is
# librdkafka only, so it is skipped without it.
# ---------------------------------------------------------------------------
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(RDKAFKA QUIET rdkafka)
endif()

foreach(perf_test producer_perf_test consumer_perf_test)
    add_executable(${perf_test} EXCLUDE_FROM_ALL tests/${perf_test}.c tests/perf_common.c)
    target_include_directories(${perf_test} PRIVATE ${RUST_INCLUDE_DIR})
    # pthread/m are needed by the test's own code (threads, isinf) regardless
    # of LINK_TYPE, so link them explicitly in addition to ${SYSTEM_LIBS}.
    target_link_libraries(${perf_test} ${CONFLUENT_KAFKA_RUST} ${SYSTEM_LIBS} pthread m)
    if(RDKAFKA_FOUND)
        target_compile_definitions(${perf_test} PRIVATE HAVE_RDKAFKA)
        target_include_directories(${perf_test} PRIVATE ${RDKAFKA_INCLUDE_DIRS})
        target_link_directories(${perf_test} PRIVATE ${RDKAFKA_LIBRARY_DIRS})
        target_link_libraries(${perf_test} ${RDKAFKA_LIBRARIES})
    endif()
endforeach()

if(RDKAFKA_FOUND)
    message(STATUS "producer_perf_test, consumer_perf_test: v3 and v2 (librdkafka ${RDKAFKA_VERSION}) backends")

    # Transactional producer performance test (librdkafka backend only; see the
    # file header). Same opt-in convention as producer_perf_test (not
    # registered with CTest).
    add_executable(transactional_producer_perf_test tests/transactional_producer_perf_test.c)
    target_include_directories(transactional_producer_perf_test
        PRIVATE ${RUST_INCLUDE_DIR} ${RDKAFKA_INCLUDE_DIRS})
    target_link_directories(transactional_producer_perf_test PRIVATE ${RDKAFKA_LIBRARY_DIRS})
    target_link_libraries(transactional_producer_perf_test
        ${CONFLUENT_KAFKA_RUST} ${RDKAFKA_LIBRARIES} ${SYSTEM_LIBS} pthread m)
    message(STATUS "transactional_producer_perf_test enabled (librdkafka ${RDKAFKA_VERSION})")
else()
    message(STATUS "producer_perf_test, consumer_perf_test: v3 backend only (librdkafka not found)")
    message(STATUS "transactional_producer_perf_test skipped: librdkafka not found")
endif()
