cmake_minimum_required(VERSION 3.16)
project(edge_ipc_bus VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(EDGE_IPC_ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(EDGE_IPC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(EDGE_IPC_BUILD_TESTS "Build unit and integration tests" ON)

if(EDGE_IPC_ENABLE_ASAN AND EDGE_IPC_ENABLE_TSAN)
    message(FATAL_ERROR "Cannot enable both ASan and TSan simultaneously")
endif()

find_package(Threads REQUIRED)

add_library(edge_ipc_options INTERFACE)
target_compile_features(edge_ipc_options INTERFACE cxx_std_17)
target_compile_options(edge_ipc_options INTERFACE
    -Wall
    -Wextra
    -Werror
    -Wpedantic
    -Wshadow
    -Wnon-virtual-dtor
)

if(EDGE_IPC_ENABLE_ASAN)
    target_compile_options(edge_ipc_options INTERFACE
        -fsanitize=address,undefined
        -fno-omit-frame-pointer
        -O1
        -g
    )
    target_link_options(edge_ipc_options INTERFACE
        -fsanitize=address,undefined
    )
endif()

if(EDGE_IPC_ENABLE_TSAN)
    target_compile_options(edge_ipc_options INTERFACE
        -fsanitize=thread
        -fno-omit-frame-pointer
        -O1
        -g
    )
    target_link_options(edge_ipc_options INTERFACE
        -fsanitize=thread
    )
endif()

# ---- Common library ----
add_library(edge_common STATIC
    src/common/crc32.cpp
    src/common/logger.cpp
)
target_include_directories(edge_common PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(edge_common PUBLIC
    edge_ipc_options
    Threads::Threads
)

# ---- Reactor library (libedge_reactor) ----
add_library(edge_reactor STATIC
    src/reactor/byte_buffer.cpp
    src/reactor/protocol.cpp
    src/reactor/timer_wheel.cpp
    src/reactor/event_loop.cpp
    src/reactor/transport.cpp
)
target_include_directories(edge_reactor PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(edge_reactor PUBLIC
    edge_common
)

if(EDGE_IPC_BUILD_TESTS)
    enable_testing()

    add_executable(test_protocol tests/test_protocol.cpp)
    target_link_libraries(test_protocol PRIVATE edge_reactor)
    add_test(NAME test_protocol COMMAND test_protocol)
    set_tests_properties(test_protocol PROPERTIES LABELS "unit;tsan_safe")

    add_executable(test_reactor tests/test_reactor.cpp)
    target_link_libraries(test_reactor PRIVATE edge_reactor)
    add_test(NAME test_reactor COMMAND test_reactor)
    set_tests_properties(test_reactor PROPERTIES LABELS "unit;tsan_safe")
endif()
