# The Schema Registry examples: C programs linked with sr_serde.cpp, a C++
# shim over libschemaregistry. Included by ../CMakeLists.txt only when
# find_package(schemaregistry) succeeded.

enable_language(CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# The installed libschemaregistry package links its private dependencies
# (OpenSSL, cpr, abseil) by target name without finding them, and leaves the
# ones its headers use (Avro, Protobuf, nlohmann/json) and jsoncons to its
# user, so they are found here; c/Makefile's `schemaregistry-deps` installs
# them all.
find_package(OpenSSL REQUIRED)
find_package(cpr CONFIG REQUIRED)
find_package(absl CONFIG REQUIRED)
find_package(avro-cpp CONFIG REQUIRED)
find_package(protobuf CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(jsoncons CONFIG REQUIRED)

# The installed target exports no include directory (libschemaregistry sets
# its INSTALL_INTERFACE before GNUInstallDirs defines CMAKE_INSTALL_INCLUDEDIR),
# so the headers are found from the package's own location:
# <prefix>/lib/cmake/schemaregistry -> <prefix>/include.
get_filename_component(SCHEMAREGISTRY_INCLUDE_DIR "${schemaregistry_DIR}/../../../include" ABSOLUTE)

add_library(sr_serde STATIC sr_serde.cpp)
target_include_directories(sr_serde PUBLIC ${RUST_INCLUDE_DIR} ${CMAKE_CURRENT_SOURCE_DIR})
target_include_directories(sr_serde SYSTEM PRIVATE ${SCHEMAREGISTRY_INCLUDE_DIR})
target_compile_options(sr_serde PRIVATE ${EXAMPLE_WARNINGS})
target_link_libraries(sr_serde
    PUBLIC
        schemaregistry::schemaregistry
        avro-cpp::avrocpp
        protobuf::libprotobuf
        nlohmann_json::nlohmann_json
        jsoncons
        cpr::cpr
        OpenSSL::SSL
        OpenSSL::Crypto)

foreach(example avro_producer avro_consumer protobuf_producer protobuf_consumer json_schema_producer
                json_schema_consumer)
    add_c_example(${example} ${example}.c)
    target_link_libraries(${example} PRIVATE sr_serde)
    # libschemaregistry is C++: the C++ driver links its runtime.
    set_target_properties(${example} PROPERTIES LINKER_LANGUAGE CXX)
endforeach()
