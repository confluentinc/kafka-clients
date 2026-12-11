# The examples (README.md in this directory): one program per example of
# rust/examples, built into ${CMAKE_BINARY_DIR}/examples.

set(EXAMPLES_OUTPUT_DIR "${CMAKE_BINARY_DIR}/examples")
# debug_string.h, which the client, admin and Schema Registry examples include.
set(EXAMPLES_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")

# The examples link the shared library, whatever LINK_TYPE says: a static link
# copies the whole library into each of the ~50 programs (about 200 MB each in
# a debug build). CMake sets the build tree's RPATH to its directory.
unset(CONFLUENT_KAFKA_RUST_SHARED CACHE)
find_library(CONFLUENT_KAFKA_RUST_SHARED
    NAMES libconfluent_kafka.so libconfluent_kafka.dylib
    PATHS "${RUST_PROJECT_ROOT}/target/${RUST_PROFILE}"
    NO_DEFAULT_PATH
)
if(NOT CONFLUENT_KAFKA_RUST_SHARED)
    message(FATAL_ERROR "Could not find the shared libconfluent_kafka in ${RUST_PROJECT_ROOT}/target/${RUST_PROFILE}.")
endif()

# $(c/Makefile) passes -DCMAKE_C_FLAGS; the examples also build warning-free.
set(EXAMPLE_WARNINGS -Wall -Wextra)

function(add_c_example name)
    add_executable(${name} ${ARGN})
    target_include_directories(${name} PRIVATE ${RUST_INCLUDE_DIR} ${EXAMPLES_SOURCE_DIR})
    target_compile_options(${name} PRIVATE ${EXAMPLE_WARNINGS})
    # pthread: the consumer example wakes the consumer from a signal-watching
    # thread.
    target_link_libraries(${name} PRIVATE ${CONFLUENT_KAFKA_RUST_SHARED} pthread)
    set_target_properties(${name} PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${EXAMPLES_OUTPUT_DIR}")
endfunction()

# The client examples.
foreach(example producer producer_callback consumer transactional_producer)
    add_c_example(${example} ${example}.c)
endforeach()

# The admin examples, admin_<name> from admin/<name>.c, each linked with the
# shared helpers of admin/common.c.
add_library(admin_examples_common STATIC admin/common.c)
target_include_directories(admin_examples_common PUBLIC ${RUST_INCLUDE_DIR} admin PRIVATE ${EXAMPLES_SOURCE_DIR})
target_compile_options(admin_examples_common PRIVATE ${EXAMPLE_WARNINGS})
file(GLOB ADMIN_EXAMPLE_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/admin/*.c")
list(REMOVE_ITEM ADMIN_EXAMPLE_SOURCES "${CMAKE_CURRENT_SOURCE_DIR}/admin/common.c")
foreach(source ${ADMIN_EXAMPLE_SOURCES})
    get_filename_component(name ${source} NAME_WE)
    add_c_example(admin_${name} ${source})
    target_link_libraries(admin_${name} PRIVATE admin_examples_common)
endforeach()

# The Schema Registry examples, when libschemaregistry is found (c/Makefile's
# `schemaregistry-deps` builds it): C programs over a C++ shim,
# schemaregistry/sr_serde.{h,cpp}, which wraps libschemaregistry's serdes in
# the C client's serializer and deserializer interfaces.
option(REQUIRE_SCHEMAREGISTRY "Fail when libschemaregistry is not found instead of skipping the Schema Registry examples" OFF)
if(REQUIRE_SCHEMAREGISTRY)
    find_package(schemaregistry CONFIG REQUIRED)
else()
    find_package(schemaregistry CONFIG QUIET)
endif()
if(schemaregistry_FOUND)
    add_subdirectory(schemaregistry)
else()
    message(STATUS "Schema Registry examples skipped: libschemaregistry not found (make -C c schemaregistry-deps)")
endif()
