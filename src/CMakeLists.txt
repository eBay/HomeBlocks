cmake_minimum_required (VERSION 3.11)

add_flags("-Wall -Wextra -Werror -Wpedantic")
include_directories (BEFORE include/)
include_directories (BEFORE lib)
include_directories (AFTER .)

find_package(Threads QUIET REQUIRED)
find_package(homestore QUIET REQUIRED)
find_package(sisl QUIET REQUIRED)
find_package(craft_client QUIET REQUIRED) # the extracted CRAFT wire + client + reference

# HomeBlocks is the CRAFT *backend*: the wire vocabulary (craft_types) plus the peer-plane codec its replicas talk to
# each other with, which is built into the craft_client component.
list(APPEND COMMON_DEPS homestore::homestore sisl::sisl craft_client::craft_client)

list(APPEND COMMON_TEST_DEPS
    ${COMMON_DEPS}
    GTest::gmock
)

add_subdirectory(lib)
add_subdirectory(test)
