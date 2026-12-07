cmake_minimum_required(VERSION 3.16)

if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)    
endif()

include(FetchContent)

project(packet_processing_engine
    VERSION 0.1.0
    DESCRIPTION "High-Performance Packet Processing Engine"
    LANGUAGES CXX
)

find_package(Threads REQUIRED)

add_library(packet_core
    src/packet_queue.cpp
    src/processor.cpp
    src/serialization.cpp
)

target_compile_features(packet_core PUBLIC cxx_std_20)

target_compile_options(packet_core PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_include_directories(packet_core PUBLIC
    ${PROJECT_SOURCE_DIR}/include
)

target_link_libraries(packet_core PUBLIC Threads::Threads)

add_executable(packet_processing_engine
    src/main.cpp
)

target_compile_features(packet_processing_engine PRIVATE cxx_std_20)

target_compile_options(packet_processing_engine PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_include_directories(packet_processing_engine PRIVATE
    ${PROJECT_SOURCE_DIR}/include
)

add_executable(udp_receiver
    src/udp_receiver.cpp
)

target_compile_features(udp_receiver PRIVATE cxx_std_20)

target_compile_options(udp_receiver PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_link_libraries(udp_receiver PRIVATE packet_core)

add_executable(udp_sender
    src/udp_sender.cpp
)

target_compile_features(udp_sender PRIVATE cxx_std_20)

target_compile_options(udp_sender PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_link_libraries(udp_sender PRIVATE packet_core)

add_executable(thread_demo
    examples/thread_demo.cpp
)

target_compile_features(thread_demo PRIVATE cxx_std_20)

target_compile_options(thread_demo PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_link_libraries(thread_demo PRIVATE Threads::Threads)

FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
)

set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()

add_executable(packet_tests
    tests/packet_test.cpp
    tests/packet_queue_test.cpp
    tests/processor_test.cpp
    tests/serialization_test.cpp
)

target_compile_features(packet_tests PRIVATE cxx_std_20)

target_compile_options(packet_tests PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>
)

target_link_libraries(packet_tests PRIVATE
    packet_core
    GTest::gtest_main
)

include(GoogleTest)
gtest_discover_tests(packet_tests PROPERTIES TIMEOUT 10)
