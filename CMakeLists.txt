cmake_minimum_required(VERSION 3.20)
project(lock_free_queue LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(lock_free_queue INTERFACE)
target_include_directories(lock_free_queue INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

add_executable(lock_free_queue_tests
    tests/test_main.cpp
)
target_link_libraries(lock_free_queue_tests PRIVATE lock_free_queue)

enable_testing()
add_test(NAME lock_free_queue_tests COMMAND lock_free_queue_tests)
