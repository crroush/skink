add_executable(zstream-bench zstream_bench.cc)
target_link_libraries(
  zstream-bench
  libskink
  CLI11::CLI11
  spdlog::spdlog
)

add_executable(random-bench random_bench.cc)
target_link_libraries(
  random-bench
  benchmark::benchmark_main
)
