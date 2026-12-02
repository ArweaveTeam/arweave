-module(ar_disk_pool_chunk_processing_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("arweave_storage/include/arweave_storage.hrl").

-include_lib("arweave_config/include/arweave_config.hrl").

-include("ar.hrl").
-include("ar_data_sync.hrl").


%% -------------------------------------------------------------------
%% Test descriptors
%% -------------------------------------------------------------------

orphaned_chunk_cleanup_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_orphaned_chunk_cleanup/0}.

immature_chunk_indexing_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_immature_chunk_indexing/0}.

blacklisted_byte_skipped_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_blacklisted_byte_skipped/0}.

chunk_cache_full_defers_processing_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_chunk_cache_full_defers_processing/0}.

chunk_data_not_found_resilience_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_chunk_data_not_found_resilience/0}.

may_conclude_accumulation_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_may_conclude_accumulation/0}.

multi_module_chunk_cache_accounting_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_multi_module_chunk_cache_accounting/0}.

concurrent_duplicate_chunk_stored_once_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_concurrent_duplicate_chunk_stored_once/0}.

concurrent_duplicate_chunk_stored_after_failed_write_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
        fun test_concurrent_duplicate_chunk_stored_after_failed_write/0}.

duplicate_chunk_admitted_before_first_write_stored_once_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
        fun test_duplicate_chunk_admitted_before_first_write_stored_once/0}.

mature_chunk_kept_on_reply_without_packing_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
        fun test_mature_chunk_kept_on_reply_without_packing/0}.

overlapping_modules_stored_after_reply_without_packing_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
        fun test_overlapping_modules_stored_after_reply_without_packing/0}.

chunk_copies_stored_once_per_offset_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
        fun test_chunk_copies_stored_once_per_offset/0}.

%% -------------------------------------------------------------------
%% Helpers
%% -------------------------------------------------------------------

post_chunk_proof(DataRoot, DataTree, Chunks) ->
    [{_ChunkEndOffset, Proof}] = ar_test_data_sync:build_proofs(
        DataRoot,
        DataTree,
        Chunks,
        #{ proof_offset => end_offset }
    ),
    ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
        ar_test_node:post_chunk(main, ar_serialize:jsonify(Proof))).

wait_until_disk_pool_not_empty() ->
    ok = ar_test_await:disk_pool_chunk_count(fun(C) -> C > 0 end),
    true.

wait_until_disk_pool_size(ExpectedSize) ->
    ok = ar_test_await:disk_pool_chunk_count(fun(C) -> C == ExpectedSize end),
    true.


%% -------------------------------------------------------------------
%% When a chunk's data root is not on chain AND not in the disk pool
%% data roots ETS table, the chunk should be deleted from the disk pool
%% index during the scan.
%% -------------------------------------------------------------------
test_orphaned_chunk_cleanup() ->
    Wallet = ar_test_data_sync:setup_main_node(),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% Chunk should now be in the disk pool.
    true = wait_until_disk_pool_not_empty(),
    %% Simulate orphaning: remove the data root from the disk pool data roots ETS.
    %% Since we haven't mined, the data root is NOT in the data root index either.
    DataRootID = ar_data_roots:id(DataRoot, ?DATA_CHUNK_SIZE),
    ar_disk_pool:delete_data_root_state(DataRootID),
    %% The disk pool scan should pick up the orphaned chunk and delete it.
    true = wait_until_disk_pool_size(0),
    ?assertEqual([], ar_disk_pool:debug_get_chunks()).

%% -------------------------------------------------------------------
%% A chunk whose data root is on chain but whose absolute offset is
%% still above the disk pool threshold (fewer than
%% SEARCH_SPACE_UPPER_BOUND_DEPTH confirmations) should be indexed as
%% unpacked but remain in the disk pool.
%% -------------------------------------------------------------------
test_immature_chunk_indexing() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% Mine 1 block — the TX is now on chain but with only 1 confirmation,
    %% well within SEARCH_SPACE_UPPER_BOUND_DEPTH = 3.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    %% The chunk should be indexed as unpacked at its immature offset
    %% (process_immature_chunk_offset path) but remain in the disk pool
    %% since CanRemoveFromDiskPool is forced to false for immature offsets.
    true = wait_until_disk_pool_not_empty(),
    %% Now mine enough blocks to push the chunk past the disk pool threshold.
    %% SEARCH_SPACE_UPPER_BOUND_DEPTH = 3, so we need the chunk's offset
    %% to be at or below the weave size at (current_height - 3).
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
    %% The chunk should eventually be moved out of the disk pool
    %% (matured and packed into storage, then deleted from disk pool).
    true = wait_until_disk_pool_size(0).

%% -------------------------------------------------------------------
%% When a chunk's absolute offset is blacklisted, the matured chunk
%% offset processing should skip that offset. The chunk should still
%% be cleaned from the disk pool (CanRemoveFromDiskPool is preserved), but
%% should NOT appear in the sync record at the blacklisted offset.
%% -------------------------------------------------------------------
test_blacklisted_byte_skipped() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% Mine and confirm the chunk.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    %% Compute the absolute end offset of the chunk. The genesis weave is 3 chunks
    %% (3 * DATA_CHUNK_SIZE = 786432 bytes). Our TX adds DATA_CHUNK_SIZE more.
    %% The TX data starts at the weave size at the start of the block it was mined in.
    %% Get the actual end offset from the TX index.
    {ok, {TXOffset, _}} = ar_test_await:tx_offset_known(TX#tx.id),
    AbsoluteEndOffset = TXOffset,
    %% Blacklist this byte offset before the chunk matures.
    arweave_lib_ets_intervals:add(ar_tx_blacklist_offsets, AbsoluteEndOffset,
        AbsoluteEndOffset - 1),
    %% Mine enough blocks to push past the disk pool threshold.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
    %% The chunk should be cleaned from the disk pool (CanRemoveFromDiskPool preserved
    %% for blacklisted offsets) but NOT stored at the blacklisted offset.
    true = wait_until_disk_pool_size(0),
    #store_info{id = StoreID} = arweave_storage:store_info(hd(StorageModules)),
    ?assertEqual(
        false,
        arweave_storage:is_recorded(
            AbsoluteEndOffset,
            any_packing,
            {ar_data_sync, byte},
            StoreID
        )
    ),
    %% Clean up the blacklist entry.
    arweave_lib_ets_intervals:delete(ar_tx_blacklist_offsets,
        AbsoluteEndOffset, AbsoluteEndOffset - 1).

%% -------------------------------------------------------------------
%% When the chunk cache is full, the matured chunk offset processing
%% should defer (CanRemoveFromDiskPool set to false) and retry later. Once the
%% cache drains, the chunk should be processed normally.
%% -------------------------------------------------------------------
test_chunk_cache_full_defers_processing() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% Mine blocks to confirm the chunk.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    %% Saturate the chunk cache to prevent processing.
    Limit = ar_chunk_cache:limit(),
    {ok, CacheRef} = ar_chunk_cache:reserve(test_store, Limit),
    try
        %% Mine the remaining blocks to push past the threshold.
        ar_test_node:mine(main),
        ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
        ar_test_node:mine(main),
        ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
        %% Observe a five-second full-cache period before allowing it to drain.
        timer:sleep(5_000),
        ?assertNotEqual([], ar_disk_pool:debug_get_chunks())
    after
        ar_chunk_cache:release(CacheRef)
    end,
    %% The chunk should now process and leave the disk pool.
    true = wait_until_disk_pool_size(0).

%% -------------------------------------------------------------------
%% When the chunk data file is missing from the default store during
%% matured chunk processing, an error is logged but the scan continues
%% without crashing. The chunk stays in the disk pool for retry.
%% -------------------------------------------------------------------
test_chunk_data_not_found_resilience() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE, ar_test_node:storage_module_packing(Addr, 0)}],
    #store_info{id = StoreID} = arweave_storage:store_info(hd(StorageModules)),
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := MissingTX, data_root := MissingDataRoot,
        data_tree := MissingDataTree, chunks := MissingChunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, MissingTX),
    post_chunk_proof(MissingDataRoot, MissingDataTree, MissingChunks),
    #{ tx := HealthyTX, data_root := HealthyDataRoot,
        data_tree := HealthyDataTree, chunks := HealthyChunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, HealthyTX),
    post_chunk_proof(HealthyDataRoot, HealthyDataTree, HealthyChunks),
    %% Wait for both chunks to appear in the disk pool.
    true = wait_until_disk_pool_size(2),
    %% Delete the chunk data for the missing-data chunk only.
    {_MissingKey, MissingValue} =
        hd([Entry || {_Key, Value} = Entry <- ar_disk_pool:debug_get_chunks(),
                element(3, parse_disk_pool_chunk(Value)) == MissingDataRoot]),
    {_MissingOffset, _MissingChunkSize, _MissingDataRoot2, _MissingTXSize,
        MissingChunkDataKey, _MissingPB, _MissingPS, _MissingPR} =
            parse_disk_pool_chunk(MissingValue),
    ok = ar_data_sync:delete_chunk_data(MissingChunkDataKey, "default"),
    %% Mine blocks to confirm and mature both chunks.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
    %% The healthy chunk should still be processed even though the first one failed,
    %% proving the scan keeps moving forward.
    {ok, {HealthyTXOffset, _}} = ar_test_await:tx_offset_known(HealthyTX#tx.id),
    HealthyAbsoluteEndOffset = HealthyTXOffset,
    ok = ar_test_await:chunk_recorded(main, HealthyAbsoluteEndOffset, #{store_id => StoreID}),
    %% Both chunks should be removed from the disk pool: the healthy one because it was
    %% successfully processed, and the missing one because its data is gone (keeping a
    %% dead entry would block re-ingestion and cause repeated errors every scan cycle).
    %% The data root is on-chain so byte peer sync can recover the missing chunk.
    true = wait_until_disk_pool_size(0).

%% -------------------------------------------------------------------
%% When the same data root appears at multiple weave offsets (same
%% data uploaded in different TXs), and one offset is immature while
%% another is mature, CanRemoveFromDiskPool should be false. The chunk stays
%% in the disk pool until all offsets are processed. After all offsets
%% mature, the chunk should be cleaned from the disk pool.
%% -------------------------------------------------------------------
test_may_conclude_accumulation() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE, ar_test_node:storage_module_packing(Addr, 0)}],
    #store_info{id = StoreID} = arweave_storage:store_info(hd(StorageModules)),
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    Chunks = [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)],
    {DataRoot, DataTree} = ar_merkle:generate_tree(
        ar_tx:sized_chunks_to_sized_chunk_ids(
            ar_tx:chunks_to_size_tagged_chunks(Chunks))),
    %% Post first TX with this data root — will mine in block 1.
    {TX1, _} = ar_test_data_sync:tx(Wallet, {fixed_data, DataRoot, Chunks}),
    ar_test_node:assert_post_tx_to_peer(main, TX1),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    %% Mine an empty block 2 to create separation.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    %% Post second TX with the same data root — will mine in block 3.
    %% This creates more offset separation between TX1 and TX2.
    %% Use a high reward to avoid tx_too_cheap after fee recalculation.
    {TX2, _} = ar_test_data_sync:tx(Wallet, {fixed_data, DataRoot, Chunks}, v2, ?AR(10)),
    ar_test_node:assert_post_tx_to_peer(main, TX2),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
    %% Mine block 4. SEARCH_SPACE_UPPER_BOUND_DEPTH = 3 means:
    %% - threshold = weave_size at height (4 - 3) = height 1
    %% - TX1 data starts at genesis weave size, ends within height 1 → mature
    %% - TX2 data starts at weave_size at height 2, ends within height 3 → immature
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
    %% Wait until the mature offset from TX1 is processed, then verify the
    %% chunk still remains in the disk pool because TX2's offset is still immature.
    {ok, {TX1Offset, _}} = ar_test_await:tx_offset_known(TX1#tx.id),
    TX1AbsoluteEndOffset = TX1Offset,
    ok = ar_test_await:chunk_recorded(main, TX1AbsoluteEndOffset, #{store_id => StoreID}),
    DiskPoolChunks = ar_disk_pool:debug_get_chunks(),
    ?assert(
        lists:any(
            fun({_Key, Value}) ->
                element(3, parse_disk_pool_chunk(Value)) == DataRoot
            end,
            DiskPoolChunks
        )
    ),
    %% Mine more blocks so TX2's offset also matures.
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 5)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 6)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 7)),
    %% Now both offsets should be mature. After the next scan cycle,
    %% the chunk should be cleaned from the disk pool.
    true = wait_until_disk_pool_size(0).

%% -------------------------------------------------------------------
%% The disk pool hands chunks to sync ingestion for every storage module
%% covering a matured chunk and must increment chunk_cache_size once per
%% cast, because each ar_data_sync worker decrements it once.
%% -------------------------------------------------------------------
test_multi_module_chunk_cache_accounting() ->
    Addr = ar_test_node:generate_address(main),
    %% Two same-packing modules covering the test chunk.
    Packing = ar_test_node:storage_module_packing(Addr, 0),
    StorageModules = [
        {0, 4 * ?DATA_CHUNK_SIZE, Packing},
        {3 * ?DATA_CHUNK_SIZE, 4 * ?DATA_CHUNK_SIZE, Packing}
    ],
    #store_info{id = StoreID1} =
        arweave_storage:store_info(lists:nth(1, StorageModules)),
    #store_info{id = StoreID2} =
        arweave_storage:store_info(lists:nth(2, StorageModules)),
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] =>
            StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% Mine past the disk pool threshold (SEARCH_SPACE_UPPER_BOUND_DEPTH = 3).
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 2)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 3)),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 4)),
    {ok, {AbsoluteEndOffset, _}} = ar_test_await:tx_offset_known(TX#tx.id),
    %% This chunk ends up stored in both storage modules.
    ?assertEqual(4 * ?DATA_CHUNK_SIZE, AbsoluteEndOffset),
    ok = ar_test_await:chunk_recorded(main, AbsoluteEndOffset, #{store_id => StoreID1}),
    ok = ar_test_await:chunk_recorded(main, AbsoluteEndOffset, #{store_id => StoreID2}),
    true = wait_until_disk_pool_size(0),
    %% Assert chunk cache is cleaned up. Everything async has completed by
    %% this point, so the short timeout is safe.
    ok = ar_test_await:until(
        chunk_cache_settled,
        fun() -> ar_chunk_cache:reserved_size() =:= 0 end,
        10_000
    ),
    ?assertEqual(0, ar_chunk_cache:reserved_size()).

%% -------------------------------------------------------------------
%% Internal
%% -------------------------------------------------------------------

parse_disk_pool_chunk(Bin) ->
    case binary_to_term(Bin, [safe]) of
        {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey} ->
            {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, true, false, false};
        {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, PassesStrict} ->
            {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, true, PassesStrict, false};
        R ->
            R
    end.

%% -------------------------------------------------------------------
%% A chunk submitted again while its first submission is still being
%% stored should be refused as in flight, without being written. A retry
%% after the first write completes should be accepted without writing the
%% chunk again. Every write adds the chunk to disk_pool_size, which only
%% the removal of the indexed copy gives back.
%% -------------------------------------------------------------------
test_concurrent_duplicate_chunk_stored_once() ->
    JSON = post_tx_and_build_chunk_json(),
    Test = self(),
    Calls = atomics:new(1, []),
    Mocks = [hold_first_put_chunk_data(Test, Calls, passthrough)],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        post_chunk_async(first_reply, JSON),
        Writer = receive {holding_first_write, Pid} -> Pid end,
        ?assertMatch(
            {ok, {{<<"409">>, _}, _, <<"{\"error\":\"chunk_in_flight\"}">>, _, _}},
            ar_test_node:post_chunk(main, JSON)),
        Writer ! release_first_write,
        receive {first_reply, FirstReply} ->
            ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}}, FirstReply)
        end,
        ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
            ar_test_node:post_chunk(main, JSON)),
        ?assertEqual(1, atomics:get(Calls, 1))
    end).

%% -------------------------------------------------------------------
%% When the first submission of a chunk fails to store it, a retry of a
%% submission refused as in flight should store the chunk.
%% -------------------------------------------------------------------
test_concurrent_duplicate_chunk_stored_after_failed_write() ->
    JSON = post_tx_and_build_chunk_json(),
    Test = self(),
    Calls = atomics:new(1, []),
    Mocks = [hold_first_put_chunk_data(Test, Calls, {error, injected})],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        post_chunk_async(first_reply, JSON),
        Writer = receive {holding_first_write, Pid} -> Pid end,
        ?assertMatch({ok, {{<<"409">>, _}, _, _, _, _}},
            ar_test_node:post_chunk(main, JSON)),
        Writer ! release_first_write,
        receive {first_reply, FirstReply} ->
            ?assertMatch({ok, {{<<"500">>, _}, _, _, _, _}}, FirstReply)
        end,
        ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
            ar_test_node:post_chunk(main, JSON)),
        ?assertEqual(2, atomics:get(Calls, 1))
    end).

%% -------------------------------------------------------------------
%% A submission admitted before a concurrent submission of the same chunk
%% stored it, and given the claim only after that, should find the stored
%% chunk rather than write it again. The data root is confirmed and has
%% no disk pool state, so each submission would otherwise derive its own
%% data root timestamp and with it its own disk pool index key.
%% -------------------------------------------------------------------
test_duplicate_chunk_admitted_before_first_write_stored_once() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    {ok, _} = ar_test_await:tx_offset_known(TX#tx.id),
    %% Simulate the expiry of the disk pool state of the confirmed data root.
    DataRootID = ar_data_roots:id(DataRoot, ?DATA_CHUNK_SIZE),
    ar_disk_pool:delete_data_root_state(DataRootID),
    JSON = build_chunk_json(DataRoot, DataTree, Chunks),
    Test = self(),
    Validations = atomics:new(1, []),
    Writes = atomics:new(1, []),
    Mocks = [
        %% Hold the first submission after its admission, before the claim.
        {ar_poa, validate_data_path,
            fun(Root, Offset, TXSize, DataPath, Chunk, Peer) ->
                case atomics:add_get(Validations, 1, 1) of
                    1 ->
                        Test ! {holding_first_validation, self()},
                        receive release_first_validation -> ok end;
                    _ ->
                        ok
                end,
                meck:passthrough([Root, Offset, TXSize, DataPath, Chunk, Peer])
            end},
        {ar_data_sync, put_chunk_data, fun(Key, StoreID, Value) ->
            atomics:add(Writes, 1, 1),
            meck:passthrough([Key, StoreID, Value])
        end}
    ],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        post_chunk_async(first_reply, JSON),
        Validator = receive {holding_first_validation, Pid} -> Pid end,
        ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
            ar_test_node:post_chunk(main, JSON)),
        Validator ! release_first_validation,
        receive {first_reply, FirstReply} ->
            ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}}, FirstReply)
        end,
        ?assertEqual(1, atomics:get(Writes, 1))
    end).

%% -------------------------------------------------------------------
%% When the storage module replies that a matured offset is recorded
%% without naming a packing, the chunk should stay in the disk pool and
%% reach the module on a later scan.
%% -------------------------------------------------------------------
test_mature_chunk_kept_on_reply_without_packing() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    #store_info{id = StoreID} = arweave_storage:store_info(hd(StorageModules)),
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    {ok, {AbsoluteEndOffset, _}} = ar_test_await:tx_offset_known(TX#tx.id),
    Mocks = [reply_without_packing_once(self(), AbsoluteEndOffset, StoreID)],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        %% SEARCH_SPACE_UPPER_BOUND_DEPTH = 3. The transaction is in block 1
        %% and matures at height 4.
        lists:foreach(
            fun(Height) ->
                ar_test_node:mine(main),
                ?assertMatch({ok, _}, ar_test_await:node_height(main, Height))
            end,
            [2, 3, 4]
        ),
        receive reply_without_packing -> ok end,
        ?assertEqual(ok, ar_test_await:chunk_recorded(main, AbsoluteEndOffset,
            #{store_id => StoreID})),
        true = wait_until_disk_pool_size(0)
    end).

%% -------------------------------------------------------------------
%% When one of two storage modules covering a matured offset replies that
%% it is recorded without naming a packing, both modules should receive
%% the chunk on the following scans.
%% -------------------------------------------------------------------
test_overlapping_modules_stored_after_reply_without_packing() ->
    Addr = ar_test_node:generate_address(main),
    %% Two same-packing modules covering the test chunk.
    Packing = ar_test_node:storage_module_packing(Addr, 0),
    StorageModules = [
        {0, 4 * ?DATA_CHUNK_SIZE, Packing},
        {3 * ?DATA_CHUNK_SIZE, 4 * ?DATA_CHUNK_SIZE, Packing}
    ],
    #store_info{id = StoreID1} =
        arweave_storage:store_info(lists:nth(1, StorageModules)),
    #store_info{id = StoreID2} =
        arweave_storage:store_info(lists:nth(2, StorageModules)),
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    {ok, {AbsoluteEndOffset, _}} = ar_test_await:tx_offset_known(TX#tx.id),
    %% The genesis weave is 3 chunks, so the chunk is the fourth one and both
    %% modules cover it.
    ?assertEqual(4 * ?DATA_CHUNK_SIZE, AbsoluteEndOffset),
    Mocks = [reply_without_packing_once(self(), AbsoluteEndOffset, StoreID2)],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        %% SEARCH_SPACE_UPPER_BOUND_DEPTH = 3. The transaction is in block 1
        %% and matures at height 4.
        lists:foreach(
            fun(Height) ->
                ar_test_node:mine(main),
                ?assertMatch({ok, _}, ar_test_await:node_height(main, Height))
            end,
            [2, 3, 4]
        ),
        receive reply_without_packing -> ok end,
        ?assertEqual(ok, ar_test_await:chunk_recorded(main, AbsoluteEndOffset,
            #{store_id => StoreID1})),
        ?assertEqual(ok, ar_test_await:chunk_recorded(main, AbsoluteEndOffset,
            #{store_id => StoreID2})),
        true = wait_until_disk_pool_size(0)
    end).

%% @doc Mock arweave_storage:is_recorded/4 to reply true to the first lookup
%% of Offset the disk pool makes in the store, and tell Test about it.
reply_without_packing_once(Test, Offset, StoreID) ->
    Replies = atomics:new(1, []),
    {arweave_storage, is_recorded, fun(Offset2, Packing, Record, ID) ->
        IsFirst = Offset2 == Offset
            andalso ID == StoreID
            andalso Packing == any_packing
            andalso self() == whereis(ar_disk_pool)
            andalso atomics:add_get(Replies, 1, 1) == 1,
        case IsFirst of
            true ->
                Test ! reply_without_packing,
                true;
            false ->
                meck:passthrough([Offset2, Packing, Record, ID])
        end
    end}.

%% -------------------------------------------------------------------
%% When the disk pool holds two copies of one chunk, each weave offset of
%% the chunk should be handed to the storage module once. The copies come
%% from two submissions keyed by different data root timestamps.
%% -------------------------------------------------------------------
test_chunk_copies_stored_once_per_offset() ->
    Addr = ar_test_node:generate_address(main),
    StorageModules = [{0, 10 * ?PARTITION_SIZE,
        ar_test_node:storage_module_packing(Addr, 0)}],
    Wallet = ar_test_data_sync:setup_main_node(
        #{ addr => Addr, [storage_modules] => StorageModules }),
    Chunks = [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)],
    {DataRoot, DataTree} = ar_merkle:generate_tree(
        ar_tx:sized_chunks_to_sized_chunk_ids(
            ar_tx:chunks_to_size_tagged_chunks(Chunks))),
    {TX1, _} = ar_test_data_sync:tx(Wallet, {fixed_data, DataRoot, Chunks}),
    ar_test_node:assert_post_tx_to_peer(main, TX1),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    ar_test_node:mine(main),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    {ok, {TX1Offset, _}} = ar_test_await:tx_offset_known(TX1#tx.id),
    %% Simulate the expiry of the disk pool state of the confirmed data root.
    %% The second transaction gives the data root a new timestamp.
    DataRootID = ar_data_roots:id(DataRoot, ?DATA_CHUNK_SIZE),
    ar_disk_pool:delete_data_root_state(DataRootID),
    %% Use a high reward to avoid tx_too_cheap after fee recalculation.
    {TX2, _} = ar_test_data_sync:tx(Wallet, {fixed_data, DataRoot, Chunks},
        v2, ?AR(10)),
    ar_test_node:assert_post_tx_to_peer(main, TX2),
    ok = ar_test_await:until(data_root_pending, fun() ->
        case ar_disk_pool:get_data_root_state(DataRootID) of
            {_Size, _Timestamp, TXIDSet} ->
                sets:is_element(TX2#tx.id, TXIDSet);
            not_found ->
                false
        end
    end),
    post_chunk_proof(DataRoot, DataTree, Chunks),
    %% One copy per submission.
    true = wait_until_disk_pool_size(2),
    Test = self(),
    Mocks = [
        {ar_data_sync, store_chunk, fun(Name, Args, ReplyTo, CacheRef) ->
            %% The second element is the absolute end offset.
            Test ! {store_request, element(2, Args)},
            meck:passthrough([Name, Args, ReplyTo, CacheRef])
        end}
    ],
    ar_test_node:run_with_mocked([main], Mocks, fun() ->
        %% SEARCH_SPACE_UPPER_BOUND_DEPTH = 3. TX1 is in block 1 and matures
        %% at height 4, TX2 is in block 2 and matures at height 5.
        lists:foreach(
            fun(Height) ->
                ar_test_node:mine(main),
                ?assertMatch({ok, _}, ar_test_await:node_height(main, Height))
            end,
            [2, 3, 4, 5]
        ),
        {ok, {TX2Offset, _}} = ar_test_await:tx_offset_known(TX2#tx.id),
        %% Both copies have gone through both offsets by now.
        true = wait_until_disk_pool_size(0),
        Requests = collect_store_requests([]),
        ?assertEqual([TX1Offset], [O || O <- Requests, O == TX1Offset]),
        ?assertEqual([TX2Offset], [O || O <- Requests, O == TX2Offset])
    end).

collect_store_requests(Offsets) ->
    receive
        {store_request, Offset} ->
            collect_store_requests([Offset | Offsets])
    after 0 ->
        Offsets
    end.

post_tx_and_build_chunk_json() ->
    Wallet = ar_test_data_sync:setup_main_node(),
    #{ tx := TX, data_root := DataRoot, data_tree := DataTree, chunks := Chunks } =
        ar_test_data_sync:make_fixed_data_tx(
            Wallet,
            [crypto:strong_rand_bytes(?DATA_CHUNK_SIZE)]
        ),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    build_chunk_json(DataRoot, DataTree, Chunks).

build_chunk_json(DataRoot, DataTree, Chunks) ->
    [{_ChunkEndOffset, Proof}] = ar_test_data_sync:build_proofs(
        DataRoot,
        DataTree,
        Chunks,
        #{ proof_offset => end_offset }
    ),
    ar_serialize:jsonify(Proof).

post_chunk_async(Tag, JSON) ->
    Test = self(),
    spawn_link(fun() -> Test ! {Tag, ar_test_node:post_chunk(main, JSON)} end).

%% @doc Mock ar_data_sync:put_chunk_data/3 to hold the first write, between
%% the duplicate check and the write, until released, and then either write
%% the chunk or return FirstResult.
hold_first_put_chunk_data(Test, Calls, FirstResult) ->
    {ar_data_sync, put_chunk_data, fun(Key, StoreID, Value) ->
        case atomics:add_get(Calls, 1, 1) of
            1 ->
                Test ! {holding_first_write, self()},
                receive release_first_write -> ok end,
                case FirstResult of
                    passthrough ->
                        meck:passthrough([Key, StoreID, Value]);
                    _ ->
                        FirstResult
                end;
            _ ->
                meck:passthrough([Key, StoreID, Value])
        end
    end}.
