# Prefer an installed official client with the same stable minor API.
find_package(cnats 3.13.0 CONFIG QUIET)
if(TARGET cnats::nats_static)
  set(KINOPIO_NATS_TARGET cnats::nats_static)
elseif(TARGET cnats::nats)
  set(KINOPIO_NATS_TARGET cnats::nats)
else()
  include(FetchContent)
  set(NATS_BUILD_LIB_STATIC ON CACHE BOOL "" FORCE)
  set(NATS_BUILD_LIB_SHARED OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_WITH_TLS ON CACHE BOOL "" FORCE)
  set(NATS_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_STREAMING OFF CACHE BOOL "" FORCE)
  # Do not register upstream's developer tests in the SDK test suite.
  set(kinopio_saved_testing ${BUILD_TESTING})
  set(BUILD_TESTING OFF)
  FetchContent_Declare(cnats
    GIT_REPOSITORY https://github.com/nats-io/nats.c.git
    GIT_TAG 78981ed569a35b1b4db867ddaba7bd4b57abe86c
    GIT_PROGRESS TRUE)
  FetchContent_MakeAvailable(cnats)
  set(BUILD_TESTING ${kinopio_saved_testing})
  set_target_properties(nats_static PROPERTIES POSITION_INDEPENDENT_CODE ON)
  set(KINOPIO_NATS_TARGET nats_static)
endif()
