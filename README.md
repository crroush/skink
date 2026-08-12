# skink
Fastest Zero Copy Buffer in the West

## Building

Skink requires a C++20 compiler, CMake 3.20 or newer, and the distribution
development packages for Google Benchmark, CLI11, GoogleTest, and spdlog. On
Ubuntu, install them with:

```sh
sudo apt-get install cmake libbenchmark-dev libcli11-dev libgmock-dev libgtest-dev libspdlog-dev
```

Then configure, build, and test with:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```
