cmake_minimum_required (VERSION 3.11)

# These tests exercise the legacy byte-based async_read/async_write, now [[deprecated]] in favor of
# the CRAFT overloads. Demote (not silence) the warning so it stays visible without failing -Werror.
add_flags("-Wno-error=deprecated-declarations")

add_executable(test_volume)
target_sources(test_volume PRIVATE
    test_volume.cpp
)

target_link_libraries(test_volume
    ${PROJECT_NAME}
    ${COMMON_TEST_DEPS}
    -rdynamic
)

add_executable(test_volume_io)
target_sources(test_volume_io PRIVATE
    test_volume_io.cpp
)

target_link_libraries(test_volume_io
    ${PROJECT_NAME}
    ${COMMON_TEST_DEPS}
    -rdynamic
)

add_executable(test_volume_chunk_selector)
target_sources(test_volume_chunk_selector PRIVATE
test_volume_chunk_selector.cpp
)
target_link_libraries(test_volume_chunk_selector
    ${PROJECT_NAME}
    ${COMMON_TEST_DEPS}
    -rdynamic
)

add_executable(test_craft_volume)
target_sources(test_craft_volume PRIVATE
    test_craft_volume.cpp
)
target_link_libraries(test_craft_volume
    ${PROJECT_NAME}
    ${COMMON_TEST_DEPS}
    -rdynamic
)

add_executable(test_craft_volume_multi)
target_sources(test_craft_volume_multi PRIVATE
    test_craft_volume_multi.cpp
)
target_link_libraries(test_craft_volume_multi
    ${PROJECT_NAME}
    ${COMMON_TEST_DEPS}
    -rdynamic
)

add_test(NAME VolumeTest COMMAND test_volume --gc_timer_nsecs=3 --index_chunk_size_mb=128 --data_chunk_size_mb=128)
# The same cases in CRAFT mode, every volume a one-member RAFT group, but those whose IO is the legacy byte API.
# HomeStore's repl dev reaper, which removes a deleted CRAFT volume, runs every second instead of every minute.
add_test(NAME VolumeCraftTest COMMAND test_volume --craft=true --repl_port=47452 --index_chunk_size_mb=128
         --data_chunk_size_mb=128 --config_path=volume_craft_cfg
         --override_config homestore_config.generic.repl_dev_cleanup_interval_sec:1)
# HomeStore's repl dev reaper (which runs a destroyed group's on_destroy) every second instead of every minute, and so
# does HomeBlocks' volume reaper instead of every two: a removal that finds a request in flight (a status poll) leaves
# the volume to it, and a test waits a minute at most. Small
# index chunks on 8 GB devices (sparse files): each volume takes at least one, and these tests keep most of the volumes
# they create, more than the 18 chunks of 4 GB devices. The crash case runs the binary twice more, as child processes
# on devices of their own and RAFT port 47453.
add_test(NAME CraftVolumeTest COMMAND test_craft_volume --dev_size_mb=8192 --index_chunk_size_mb=32
         --data_chunk_size_mb=128 --repl_port=47451 --crash_repl_port=47453 --gc_timer_nsecs=1 --config_path=craft_volume_cfg
         --override_config homestore_config.generic.repl_dev_cleanup_interval_sec:1)
# Three processes, one per member of each RAFT group; RAFT ports 47460..47462. Small index chunks, as above. A leader
# keeps leadership without a quorum (standard Raft): a case stops two members and proposes on the third, however long
# their stop takes.
add_test(NAME CraftVolumeMultiTest COMMAND test_craft_volume_multi --index_chunk_size_mb=32
         --data_chunk_size_mb=128 --base_port=47460 --config_path=craft_volume_multi_cfg
         --override_config homestore_config.generic.repl_dev_cleanup_interval_sec:1
         --override_config homestore_config.consensus.leadership_expiry_ms:-1)
# A partition move (Case 7) needs a member outside the partition: a fourth, and only the tests that use it. HomeStore
# checks a move for completion every second instead of every minute.
add_test(NAME CraftVolumeMultiReplaceTest COMMAND test_craft_volume_multi --num_replicas=4 --index_chunk_size_mb=32
         --data_chunk_size_mb=128 --base_port=47470 --config_path=craft_volume_multi_replace_cfg
         --gtest_filter=*AReplaceMovesAPartitionsMember*:*AMoveThatCantAddItsMember*:*AJoinerAfterTheReclaimGetsASnapshot*:*AJoinerKeepsItsTransfersPin*
         --override_config homestore_config.generic.repl_dev_cleanup_interval_sec:1
         --override_config homestore_config.consensus.leadership_expiry_ms:-1
         --override_config homestore_config.consensus.replace_member_sync_check_interval_ms:1000)
# Both runs write the same members' files in this directory: never at once.
set_tests_properties(CraftVolumeMultiTest CraftVolumeMultiReplaceTest PROPERTIES RESOURCE_LOCK craft_volume_multi_files)
add_test(NAME VolumeIOTest COMMAND test_volume_io --index_chunk_size_mb=128 --data_chunk_size_mb=128)
add_test(NAME VolumeChunkSelectorTest COMMAND test_volume_chunk_selector)
