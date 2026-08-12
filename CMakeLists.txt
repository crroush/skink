cmake_minimum_required(VERSION 3.20 FATAL_ERROR)

project(skink LANGUAGES C CXX ASM)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Use distribution-provided build dependencies.
find_package(benchmark REQUIRED)
find_package(CLI11 CONFIG REQUIRED)
find_package(GTest REQUIRED)
find_package(spdlog REQUIRED)

enable_testing()

# Default compile options and warnings. Clang supports the smaller line-tables-
# only debug format; GCC does not, so use a portable debug level there.
add_compile_options(-Wall -Wextra -Wpedantic -Werror)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  add_compile_options(-gline-tables-only)
elseif (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  add_compile_options(-g1)
endif()

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
   add_compile_options(-g)

   if (CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
     # Enable thread annotation checking in clang.
     add_compile_options("-Wthread-safety")
   endif()
endif()

# Define configuration options.
set(OPT_NATIVE false CACHE BOOL "Enable -march=native")
if (OPT_NATIVE)
   add_compile_options(-march=native)
endif()

include_directories(inc)
add_subdirectory(lib)
add_subdirectory(src)
add_subdirectory(test)
