cmake_minimum_required(VERSION 3.20)
project(torrentd LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(PkgConfig REQUIRED)
pkg_check_modules(LIBTORRENT REQUIRED IMPORTED_TARGET libtorrent-rasterbar)
find_package(Threads REQUIRED)
find_package(nlohmann_json REQUIRED)

add_executable(torrentd src/main.cpp)
target_link_libraries(torrentd PRIVATE PkgConfig::LIBTORRENT Threads::Threads nlohmann_json::nlohmann_json)
target_compile_options(torrentd PRIVATE -O2 -Wall -Wextra -Wno-unused-parameter)
