cmake_minimum_required(VERSION 3.24)

project(KinopioHubPackageSmoke LANGUAGES CXX)

option(KINOPIO_EXPECT_LEAF_TARGET "Expect the optional leaf runtime target to be exported" OFF)

find_package(KinopioHub CONFIG REQUIRED)

add_executable(kinopiohub_core_package_smoke core_smoke.cpp)
target_link_libraries(kinopiohub_core_package_smoke PRIVATE KinopioHub::kinopiohub)
target_compile_features(kinopiohub_core_package_smoke PRIVATE cxx_std_20)

if(KINOPIO_EXPECT_LEAF_TARGET)
  if(NOT TARGET KinopioHub::kinopiohub_leaf)
    message(FATAL_ERROR "Expected KinopioHub::kinopiohub_leaf to be exported when KINOPIO_EXPECT_LEAF_TARGET=ON")
  endif()

  add_executable(kinopiohub_leaf_package_smoke leaf_smoke.cpp)
  target_link_libraries(kinopiohub_leaf_package_smoke PRIVATE KinopioHub::kinopiohub_leaf)
  target_compile_features(kinopiohub_leaf_package_smoke PRIVATE cxx_std_20)
elseif(TARGET KinopioHub::kinopiohub_leaf)
  message(FATAL_ERROR "KinopioHub::kinopiohub_leaf should not be exported when KINOPIO_EXPECT_LEAF_TARGET=OFF")
endif()
