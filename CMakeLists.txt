cmake_minimum_required(VERSION 3.20)
project(chronovec LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(CHRONOVEC_BUILD_PYTHON "Build pybind11 Python extension" ON)

add_library(chronovec_core STATIC
    core/storage/cvec_writer.cpp
    core/storage/cvec_reader.cpp
    core/storage/catalog.cpp
)
target_include_directories(chronovec_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_options(chronovec_core PRIVATE
    -Wall -Wextra -Wpedantic -fPIC
    $<$<CONFIG:Release>:-O3 -march=native>
)

add_library(chronovec_exec STATIC
    exec/operators/scan.cpp
    exec/operators/filter.cpp
    exec/operators/project.cpp
    exec/operators/hash_agg.cpp
    exec/operators/radix_join.cpp
    exec/operators/asof_join.cpp
    exec/operators/topn.cpp
    exec/planner/sql_adapter.cpp
    exec/planner/physical_planner.cpp
    exec/engine.cpp
)
target_link_libraries(chronovec_exec PUBLIC chronovec_core)
target_compile_options(chronovec_exec PRIVATE
    -Wall -Wextra -Wpedantic -fPIC
    $<$<CONFIG:Release>:-O3 -march=native>
)

find_package(Threads REQUIRED)
target_link_libraries(chronovec_exec PUBLIC Threads::Threads)

if(CHRONOVEC_BUILD_PYTHON)
    set(PYBIND11_FINDPYTHON ON)
    find_package(pybind11 CONFIG REQUIRED)
    pybind11_add_module(_chronovec bindings/py_chronovec.cpp)
    target_link_libraries(_chronovec PRIVATE chronovec_exec)
    target_compile_options(_chronovec PRIVATE
        -Wall -Wextra -Wpedantic
        $<$<CONFIG:Release>:-O3 -march=native>
    )
    set_target_properties(_chronovec PROPERTIES
        LIBRARY_OUTPUT_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/python/chronovec"
    )
endif()
