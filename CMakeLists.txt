cmake_minimum_required(VERSION 3.24)

project(
  KinopioHub
  VERSION 0.2.0
  DESCRIPTION "Modern C++20 SDK for KinopioHub on top of NATS"
  LANGUAGES C CXX
)

include(CMakeDependentOption)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(FetchContent)

option(BUILD_TESTING "Build tests" ON)
option(BUILD_INTEGRATION_TESTS "Build integration tests" OFF)
option(KINOPIO_BUILD_EXAMPLES "Build examples" ON)
option(KINOPIO_ENABLE_INSTALL "Enable install and package export rules" ON)
option(KINOPIO_BUILD_LEAF_RUNTIME "Build the optional local leaf runtime target" OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(OpenSSL QUIET)
find_package(cnats CONFIG QUIET)
find_package(nlohmann_json CONFIG QUIET)

if(NOT cnats_FOUND)
  set(KINOPIO_SAVED_BUILD_TESTING ${BUILD_TESTING})
  FetchContent_Declare(
    cnats
    GIT_REPOSITORY https://github.com/nats-io/nats.c.git
    GIT_TAG v3.12.0
  )
  set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_STREAMING OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_LIB_SHARED OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_LIB_STATIC ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(cnats)
  set(BUILD_TESTING ${KINOPIO_SAVED_BUILD_TESTING} CACHE BOOL "" FORCE)
  unset(KINOPIO_SAVED_BUILD_TESTING)
  if(TARGET nats AND NOT TARGET cnats::nats)
    add_library(cnats::nats ALIAS nats)
  endif()
  if(TARGET nats_static AND NOT TARGET cnats::nats_static)
    add_library(cnats::nats_static ALIAS nats_static)
  endif()
endif()

set(KINOPIO_CNATS_COMPAT_INCLUDE_DIR "")
if(NOT cnats_FOUND
   AND DEFINED cnats_SOURCE_DIR
   AND EXISTS "${cnats_SOURCE_DIR}/src/nats.h"
   AND NOT EXISTS "${cnats_SOURCE_DIR}/src/nats/nats.h")
  set(KINOPIO_CNATS_COMPAT_INCLUDE_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated/cnats-include")
  set(KINOPIO_CNATS_LEGACY_HEADER "nats.h")
  file(MAKE_DIRECTORY "${KINOPIO_CNATS_COMPAT_INCLUDE_DIR}/nats")
  file(WRITE "${KINOPIO_CNATS_COMPAT_INCLUDE_DIR}/nats/nats.h" "#pragma once\n#include <${KINOPIO_CNATS_LEGACY_HEADER}>\n")
endif()

if(NOT nlohmann_json_FOUND)
  FetchContent_Declare(
    nlohmann_json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG v3.12.0
  )
  FetchContent_MakeAvailable(nlohmann_json)
endif()

if(TARGET cnats::nats)
  set(KINOPIO_CNATS_TARGET cnats::nats)
elseif(TARGET cnats::nats_static)
  set(KINOPIO_CNATS_TARGET cnats::nats_static)
else()
  message(FATAL_ERROR "Unable to find an exported cnats target (expected cnats::nats or cnats::nats_static).")
endif()

add_library(kinopiohub
  src/detail/default_json_codec.cpp
  src/detail/hub_impl.cpp
  src/detail/scope_impl.cpp
  src/detail/variable_impl.cpp
  src/kinopio.cpp
  src/transport/fake_connection.cpp
  src/transport/nats_c_connection.cpp
)
add_library(KinopioHub::kinopiohub ALIAS kinopiohub)

target_include_directories(kinopiohub
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE
    ${KINOPIO_CNATS_COMPAT_INCLUDE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(kinopiohub PUBLIC cxx_std_20)
if(NOT KINOPIO_ENABLE_INSTALL)
  target_link_libraries(kinopiohub
    PUBLIC
      ${KINOPIO_CNATS_TARGET}
      nlohmann_json::nlohmann_json
    PRIVATE
      Threads::Threads
  )
elseif(cnats_FOUND AND nlohmann_json_FOUND)
  target_link_libraries(kinopiohub
    PUBLIC
      ${KINOPIO_CNATS_TARGET}
      nlohmann_json::nlohmann_json
    PRIVATE
      Threads::Threads
  )
else()
  message(WARNING "Install exports are intended for preinstalled cnats/nlohmann_json packages. Use -DKINOPIO_ENABLE_INSTALL=OFF for FetchContent-only development builds.")
  target_link_libraries(kinopiohub
    PRIVATE
      ${KINOPIO_CNATS_TARGET}
      nlohmann_json::nlohmann_json
      Threads::Threads
  )
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(kinopiohub PRIVATE -Wall -Wextra -Wpedantic)
endif()

set_target_properties(kinopiohub PROPERTIES
  OUTPUT_NAME kinopiohub
  EXPORT_NAME kinopiohub
)

if(KINOPIO_BUILD_LEAF_RUNTIME)
  add_library(kinopiohub_leaf
    src/leaf/auto_leaf.cpp
    src/leaf/leaf_runtime.cpp
  )
  add_library(KinopioHub::kinopiohub_leaf ALIAS kinopiohub_leaf)

  target_include_directories(kinopiohub_leaf
    PUBLIC
      $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
      $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}/src
  )

  target_compile_features(kinopiohub_leaf PUBLIC cxx_std_20)
  target_link_libraries(kinopiohub_leaf
    PUBLIC
      KinopioHub::kinopiohub
  )
  if(WIN32)
    target_link_libraries(kinopiohub_leaf PUBLIC ws2_32)
  endif()

  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(kinopiohub_leaf PRIVATE -Wall -Wextra -Wpedantic)
  endif()

  set_target_properties(kinopiohub_leaf PROPERTIES
    OUTPUT_NAME kinopiohub_leaf
    EXPORT_NAME kinopiohub_leaf
  )
endif()

if(KINOPIO_BUILD_EXAMPLES)
  add_executable(connection_example examples/connection.cpp)
  target_link_libraries(connection_example PRIVATE KinopioHub::kinopiohub)

  add_executable(publish_example examples/publish.cpp)
  target_link_libraries(publish_example PRIVATE KinopioHub::kinopiohub)

  add_executable(subscribe_example examples/subscribe.cpp)
  target_link_libraries(subscribe_example PRIVATE KinopioHub::kinopiohub)

  add_executable(request_reply_example examples/request_reply.cpp)
  target_link_libraries(request_reply_example PRIVATE KinopioHub::kinopiohub)

  add_executable(scope_example examples/scope.cpp)
  target_link_libraries(scope_example PRIVATE KinopioHub::kinopiohub)

  add_executable(interop_fixture_example examples/interop_fixture.cpp)
  target_link_libraries(interop_fixture_example PRIVATE KinopioHub::kinopiohub)

  if(KINOPIO_BUILD_LEAF_RUNTIME)
    add_executable(leaf_runtime_example examples/leaf_runtime.cpp)
    target_link_libraries(leaf_runtime_example PRIVATE KinopioHub::kinopiohub_leaf)

    add_executable(auto_leaf_example examples/auto_leaf.cpp)
    target_link_libraries(auto_leaf_example PRIVATE KinopioHub::kinopiohub_leaf)
  endif()
endif()

if(BUILD_TESTING)
  enable_testing()
  find_package(Catch2 3 CONFIG QUIET)
  if(NOT Catch2_FOUND)
    FetchContent_Declare(
      Catch2
      GIT_REPOSITORY https://github.com/catchorg/Catch2.git
      GIT_TAG v3.8.1
    )
    FetchContent_MakeAvailable(Catch2)
    list(APPEND CMAKE_MODULE_PATH ${catch2_SOURCE_DIR}/extras)
  endif()
  include(Catch)

  add_executable(kinopiohub_unit_tests
    tests/unit/test_codec.cpp
    tests/unit/test_hub.cpp
    tests/unit/test_variable.cpp
    tests/unit/test_critical_bugs.cpp
  )
  target_link_libraries(kinopiohub_unit_tests
    PRIVATE
      KinopioHub::kinopiohub
      Catch2::Catch2WithMain
  )
  target_include_directories(kinopiohub_unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  catch_discover_tests(kinopiohub_unit_tests)

  if(KINOPIO_BUILD_LEAF_RUNTIME)
    add_executable(kinopiohub_leaf_unit_tests
      tests/unit/test_auto_leaf.cpp
      tests/unit/test_leaf.cpp
    )
    target_link_libraries(kinopiohub_leaf_unit_tests
      PRIVATE
        KinopioHub::kinopiohub_leaf
        Catch2::Catch2WithMain
    )
    target_include_directories(kinopiohub_leaf_unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    catch_discover_tests(kinopiohub_leaf_unit_tests)
  endif()

  if(KINOPIO_ENABLE_INSTALL AND cnats_FOUND AND nlohmann_json_FOUND)
    configure_file(
      tests/package_smoke/run_package_smoke.cmake.in
      ${CMAKE_CURRENT_BINARY_DIR}/run_package_smoke.cmake
      @ONLY
    )
    add_test(
      NAME kinopiohub_package_smoke
      COMMAND ${CMAKE_COMMAND} -P ${CMAKE_CURRENT_BINARY_DIR}/run_package_smoke.cmake
    )
  endif()

  if(BUILD_INTEGRATION_TESTS)
    add_executable(kinopiohub_integration_tests tests/integration/test_integration.cpp)
    target_link_libraries(kinopiohub_integration_tests
      PRIVATE
        KinopioHub::kinopiohub
        Catch2::Catch2WithMain
    )
    catch_discover_tests(kinopiohub_integration_tests)
  endif()
endif()

if(KINOPIO_ENABLE_INSTALL)
  install(
    TARGETS kinopiohub
    EXPORT KinopioHubTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
  )

  if(KINOPIO_BUILD_LEAF_RUNTIME)
    install(
      TARGETS kinopiohub_leaf
      EXPORT KinopioHubTargets
      ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
      LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
      RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    )
  endif()

  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(FILES README.md README_CN.md docs/capabilities.md DESTINATION ${CMAKE_INSTALL_DATADIR}/KinopioHub)

  install(
    EXPORT KinopioHubTargets
    FILE KinopioHubTargets.cmake
    NAMESPACE KinopioHub::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KinopioHub
  )

  set(KINOPIO_PACKAGE_LEAF_DEPENDENCIES "")

  configure_package_config_file(
    cmake/KinopioHubConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/KinopioHubConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KinopioHub
  )

  write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/KinopioHubConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
  )

  install(
    FILES
      ${CMAKE_CURRENT_BINARY_DIR}/KinopioHubConfig.cmake
      ${CMAKE_CURRENT_BINARY_DIR}/KinopioHubConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/KinopioHub
  )
endif()
