cmake_minimum_required(VERSION 3.16)
project(ha_parquet_iceberg VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ==============================================================================
# Build mode: IN-TREE (inside MariaDB source) or STANDALONE
# ==============================================================================
# To build in-tree, place this directory under mariadb-server/storage/parquet_iceberg
# and add add_subdirectory(storage/parquet_iceberg) to the top-level CMakeLists.txt.
#
# To build standalone, set -DMARIADB_SOURCE_DIR=<path> -DMARIADB_BUILD_DIR=<path>
# ==============================================================================

option(BUILD_STANDALONE "Build as standalone plugin (not in-tree)" OFF)

if(BUILD_STANDALONE)
    # ------------------------------------------------------------------
    # Standalone build: user must provide MariaDB source + build dirs
    # ------------------------------------------------------------------
    if(NOT DEFINED MARIADB_SOURCE_DIR)
        message(FATAL_ERROR "Set -DMARIADB_SOURCE_DIR=<path-to-mariadb-source>")
    endif()
    if(NOT DEFINED MARIADB_BUILD_DIR)
        set(MARIADB_BUILD_DIR "${MARIADB_SOURCE_DIR}/build")
    endif()

    include_directories(
        ${MARIADB_SOURCE_DIR}/include
        ${MARIADB_SOURCE_DIR}/sql
        ${MARIADB_SOURCE_DIR}/regex
        ${MARIADB_BUILD_DIR}/include
    )
endif()

# ==============================================================================
# Dependencies: Apache Arrow, Parquet, AWS SDK
# ==============================================================================
find_package(Arrow REQUIRED)
find_package(Parquet REQUIRED)
find_package(AWSSDK REQUIRED COMPONENTS s3)

# ==============================================================================
# Plugin sources
# ==============================================================================
set(PARQUET_ICEBERG_SOURCES
    src/ha_parquet.cc
    src/arrow_builder.cc
    src/parquet_writer.cc
    src/s3_manager.cc
    src/iceberg_metadata.cc
    src/iceberg_avro.cc
)

set(PARQUET_ICEBERG_HEADERS
    src/ha_parquet.h
    src/type_mapping.h
    src/arrow_builder.h
    src/parquet_writer.h
    src/s3_manager.h
    src/iceberg_metadata.h
    src/iceberg_avro.h
)

if(BUILD_STANDALONE)
    # Build as a shared library that MariaDB can load via INSTALL PLUGIN
    add_library(ha_parquet_iceberg MODULE ${PARQUET_ICEBERG_SOURCES})
else()
    # In-tree build using MariaDB's MYSQL_ADD_PLUGIN macro
    MYSQL_ADD_PLUGIN(ha_parquet_iceberg
        ${PARQUET_ICEBERG_SOURCES}
        STORAGE_ENGINE
        MODULE_ONLY
    )
endif()

target_include_directories(ha_parquet_iceberg PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(ha_parquet_iceberg PRIVATE
    Arrow::arrow_shared
    Parquet::parquet_shared
    ${AWSSDK_LINK_LIBRARIES}
)

# Install target (standalone only)
if(BUILD_STANDALONE)
    install(TARGETS ha_parquet_iceberg
        LIBRARY DESTINATION lib/plugin
    )
endif()

# [PR#43]: sources moved to src/ to match storage/example/ convention
