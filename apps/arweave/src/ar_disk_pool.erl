%%% @doc Singleton disk-pool subsystem. Owns the pending-chunk queue, the
%%% periodic scan/admission loop, and the bridge to per-module storage via
%%% pack_and_store_chunk casts.
%%%
%%% Hosts both:
%%%   1. A gen_server (`ar_disk_pool') that owns the scan cursor / pause
%%%      flag / recently-processed-offsets cache, runs the periodic scan
%%%      job loop, and listens for node_state threshold updates.
%%%   2. A library of stateless functions (chunk admission, data-root
%%%      bookkeeping, KV helpers) callable from any process.
%%%
%%% The disk pool is single-instance — only the default storage module
%%% participates in pending-chunk processing.
%%%
%%% Supervision ordering: ar_disk_pool is started LAST in ar_data_sync_sup
%%% so that ar_data_sync_default has already opened the disk-pool KV
%%% (`disk_pool_chunks_index` DB) by the time ar_disk_pool's init runs.
-module(ar_disk_pool).

-behaviour(gen_server).

-export([start_link/0, init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

-export([add_chunk/5, add_chunk/6, get_unconfirmed_chunk/2,
         add_data_root/3, maybe_drop_data_root/3, has_data_root/1,
         get_data_roots/0, remove_expired_data_roots/0,
         get_threshold/0, set_threshold/1, update_threshold/1]).

-export([init_state/0, populate_data_roots/2,
         add_block_data_roots/1, reset_orphaned_data_roots_timestamps/1,
         move_index/1, column_family/1, open_index_db/3,
         process_next_chunk/2, process_chunk/4, process_chunk_offsets/5,
         pause_scan/1, remove_recently_processed_offset/3,
         index_db/1, old_index_db/1, record_chunks_count/0]).

-ifdef(AR_TEST).
-export([debug_get_chunks/0, debug_get_chunks/1,
         get_data_root_state/1, delete_data_root_state/1]).
-endif.

-include("ar.hrl").
-include_lib("arweave_storage/include/arweave_storage.hrl").

-include_lib("arweave_config/include/arweave_config.hrl").

-ifdef(AR_TEST).
-define(MIN_CHUNK_PERSISTENCE_ESTIMATION_VICINITY, (262144 div 2)).
-else.
-define(MIN_CHUNK_PERSISTENCE_ESTIMATION_VICINITY, (10 * ?GiB)).
-endif.

%% The time to wait until the next full disk pool scan.
-ifdef(AR_TEST).
-define(DISK_POOL_SCAN_DELAY_MS, 2000).
-else.
-define(DISK_POOL_SCAN_DELAY_MS, 10000).
-endif.

%% How often to measure the number of chunks in the disk pool index.
-ifdef(AR_TEST).
-define(RECORD_DISK_POOL_CHUNKS_COUNT_FREQUENCY_MS, 1000).
-else.
-define(RECORD_DISK_POOL_CHUNKS_COUNT_FREQUENCY_MS, 5000).
-endif.

%% How long to keep the offsets of the recently processed "matured" chunks in a cache.
%% We use the cache to quickly skip matured chunks when scanning the disk pool.
-define(CACHE_RECENTLY_PROCESSED_DISK_POOL_OFFSET_LIFETIME_MS, 30 * 60 * 1000).

%% The frequency of removing expired data roots from the disk pool.
-define(REMOVE_EXPIRED_DATA_ROOTS_FREQUENCY_MS, 60000).

-record(disk_pool_state, {
                          %% One of the keys from disk_pool_chunks_index or the atom "first".
                          %% The disk pool is processed chunk by chunk going from the oldest entry to the newest,
                          %% trying not to block the syncing process if the disk pool accumulates a lot of orphaned
                          %% and pending chunks. The cursor remembers the key after the last processed on the
                          %% previous iteration. After reaching the last key in the storage, we go back to
                          %% the first one. Not stored.
                          cursor = first,
                          %% A key marking the beginning of a full disk pool scan.
                          full_scan_start_key = none,
                          %% The timestamp of the beginning of a full disk pool scan. Used to measure
                          %% the time it takes to scan the current disk pool - if it is too short, we postpone
                          %% the next scan to save some disk IO.
                          full_scan_start_timestamp,
                          %% A cache of the offsets of the recently "matured" chunks. We use it to quickly
                          %% skip matured chunks when scanning the disk pool. The reason the chunk is still
                          %% in the disk pool is some of its offsets have not matured yet (the same data can be
                          %% submitted several times).
                          recently_processed_offsets = #{},
                          %% A registry of the disk pool chunks in process consulted by different
                          %% disk pool jobs to avoid double-processing.
                          keys_in_process = sets:new(),
                          %% Temporarily pauses scan jobs after a full pass finishes too quickly.
                          %% While true, process_disk_pool_item waits for resume_disk_pool_scan.
                          scan_pause = false
                         }).

%%%===================================================================
%%% Chunk ingestion (POST /chunk).
%%%===================================================================

%% @doc Store the given chunk if the proof is valid.
%% Called when a chunk is pushed to the node via POST /chunk.
%% The chunk is placed in the disk pool. The periodic process
%% scanning the disk pool will later record it as synced.
%% The item is removed from the disk pool when the chunk's offset
%% drops below the disk pool threshold.
add_chunk(DataRoot, DataPath, Chunk, Offset, TXSize) ->
    add_chunk(DataRoot, DataPath, Chunk, Offset, TXSize, not_set).

add_chunk(DataRoot, DataPath, Chunk, Offset, TXSize, Peer) ->
    Metadata = #chunk_metadata{
                  data_root = DataRoot,
                  data_path = DataPath,
                  chunk_size = byte_size(Chunk)
                 },
    DataRootID = ar_data_roots:id(DataRoot, TXSize),
    DataRootEntry = ar_data_roots:get_entry(DataRootID, ?DEFAULT_MODULE),
    maybe
        {ok, _} ?= check_admission(Metadata, Offset, DataRootEntry,
                                   get_data_root_state(DataRootID)),
        {ok, RelativeEndOffset, Validation} ?=
            validate_proof(Metadata, Offset, TXSize, Chunk, Peer),
        DataPathHash = crypto:hash(sha256, DataPath),
        ok ?= with_chunk_claim({DataRootID, DataPathHash}, fun() ->
                  maybe
                      ok = init_data_root_state(DataRootID, DataRootEntry),
                      %% Admit the chunk again: a concurrent submission of
                      %% it may have stored it, changing the data root
                      %% state, since this one was admitted.
                      {ok, DiskPoolDataRootValue} ?=
                          check_admission(Metadata, Offset, DataRootEntry,
                                          get_data_root_state(DataRootID)),
                      {ok, DiskPoolChunkKey} ?=
                          check_not_already_synced(Metadata, DataRootID, DataRootEntry,
                                                   RelativeEndOffset, DataPathHash,
                                                   DiskPoolDataRootValue),
                      ok ?=
                          persist_chunk(Metadata, Chunk, TXSize, DataRootID,
                                        RelativeEndOffset, Validation, DataPathHash,
                                        DiskPoolChunkKey, DiskPoolDataRootValue)
                  end
              end),
        case is_estimated_long_term_chunk(DataRootEntry, RelativeEndOffset) of
            false ->
                temporary;
            true ->
                ok
        end
    end.

check_admission(Metadata, Offset, DataRootEntry, DataRootInDiskPool) ->
    #chunk_metadata{ data_root = DataRoot, chunk_size = ChunkSize } = Metadata,
    [{_, DiskPoolSize}] = ets:lookup(ar_data_sync_state, disk_pool_size),
    MaxDataRootBufferMb = arweave_config:get(
                            [disk_pool, max_data_root_buffer_size]),
    MaxBufferMb = arweave_config:get([disk_pool, max_buffer_size]),
    DataRootLimit = MaxDataRootBufferMb * ?MiB,
    DiskPoolLimit = MaxBufferMb * ?MiB,
    case {DataRootEntry, DataRootInDiskPool} of
        {not_found, not_found} ->
            ?LOG_INFO([{event, failed_to_add_chunk_to_disk_pool},
                       {reason, data_root_not_found}, {offset, Offset},
                       {data_root, arweave_lib_util:encode(DataRoot)}]),
            {error, data_root_not_found};
        {not_found, {Size, Timestamp, TXIDSet}} ->
            case Size + ?DATA_CHUNK_SIZE > DataRootLimit
                orelse DiskPoolSize + ?DATA_CHUNK_SIZE > DiskPoolLimit of
                true ->
                    ?LOG_INFO([{event, failed_to_add_chunk_to_disk_pool},
                               {reason, exceeds_disk_pool_size_limit1}, {offset, Offset},
                               {data_root_size, Size}, {chunk_size, ChunkSize},
                               {accounted_size, ?DATA_CHUNK_SIZE},
                               {data_root_limit, DataRootLimit}, {disk_pool_size, DiskPoolSize},
                               {disk_pool_limit, DiskPoolLimit}]),
                    {error, exceeds_disk_pool_size_limit};
                false ->
                    {ok, {Size + ?DATA_CHUNK_SIZE, Timestamp, TXIDSet}}
            end;
        _ ->
            case DiskPoolSize + ?DATA_CHUNK_SIZE > DiskPoolLimit of
                true ->
                    ?LOG_INFO([{event, failed_to_add_chunk_to_disk_pool},
                               {reason, exceeds_disk_pool_size_limit2}, {offset, Offset},
                               {chunk_size, ChunkSize}, {accounted_size, ?DATA_CHUNK_SIZE},
                               {disk_pool_size, DiskPoolSize},
                               {disk_pool_limit, DiskPoolLimit}]),
                    {error, exceeds_disk_pool_size_limit};
                false ->
                    {Size, Timestamp, TXIDSet} =
                        case DataRootInDiskPool of
                            not_found ->
                                {0, os:system_time(microsecond), sets:new()};
                            _ ->
                                DataRootInDiskPool
                        end,
                    {ok, {Size + ?DATA_CHUNK_SIZE, Timestamp, TXIDSet}}
            end
    end.

validate_proof(Metadata, Offset, TXSize, Chunk, Peer) ->
    #chunk_metadata{ data_root = DataRoot, data_path = DataPath } = Metadata,
    case ar_poa:validate_data_path(DataRoot, Offset, TXSize, DataPath, Chunk, Peer) of
        false ->
            ?LOG_INFO([{event, failed_to_add_chunk_to_disk_pool},
                       {reason, invalid_proof}, {offset, Offset}]),
            {error, invalid_proof};
        {true, PassesBase, PassesStrict, PassesRebase, EndOffset} ->
            {ok, EndOffset, {PassesBase, PassesStrict, PassesRebase}}
    end.

%% @doc Run Fun while holding the claim on storing the chunk with the given
%% key, so that concurrent submissions of one chunk store and count it once.
%% Return {error, chunk_in_flight} without running Fun when another process
%% holds the claim.
with_chunk_claim(Key, Fun) ->
    case claim_chunk(Key) of
        false ->
            {error, chunk_in_flight};
        true ->
            try
                Fun()
            after
                ets:delete_object(ar_disk_pool_chunks_in_flight, {Key, self()})
            end
    end.

claim_chunk(Key) ->
    case ets:insert_new(ar_disk_pool_chunks_in_flight, {Key, self()}) of
        true ->
            true;
        false ->
            case ets:lookup(ar_disk_pool_chunks_in_flight, Key) of
                [] ->
                    claim_chunk(Key);
                [{_, Pid} = Claim] ->
                    case is_process_alive(Pid) of
                        true ->
                            false;
                        false ->
                            %% A process killed while holding the claim
                            %% did not release it.
                            ets:delete_object(ar_disk_pool_chunks_in_flight, Claim),
                            claim_chunk(Key)
                    end
            end
    end.

%% @doc Give a data root known from the data root index a disk pool state if it
%% has none, so that concurrent submissions of its chunks key them by the same
%% timestamp.
init_data_root_state(DataRootID, {ok, _DataRootEntry}) ->
    ets:insert_new(ar_disk_pool_data_roots,
                   {DataRootID, {0, os:system_time(microsecond), sets:new()}}),
    ok;
init_data_root_state(_DataRootID, _DataRootEntry) ->
    ok.

check_not_already_synced(Metadata, DataRootID, DataRootEntry, EndOffset,
                         DataPathHash, DiskPoolDataRootValue = {_, Timestamp, _}) ->
    #chunk_metadata{ data_root = DataRoot } = Metadata,
    DiskPoolChunkKey = << Timestamp:256, DataPathHash/binary >>,
    case ar_kv:get(index_db(?DEFAULT_MODULE), DiskPoolChunkKey) of
        {ok, _DiskPoolChunk} ->
            cache_chunk(DiskPoolDataRootValue, EndOffset, DiskPoolChunkKey, DataPathHash),
            ok;
        not_found ->
            case DataRootEntry of
                not_found ->
                    {ok, DiskPoolChunkKey};
                {ok, {_DataRoot, _TXSize, TXStartOffset, _TXPath}} ->
                    {_, _, TXIDSet} = DiskPoolDataRootValue,
                    HasPendingTXs = not sets:is_empty(TXIDSet),
                    case HasPendingTXs
                        orelse not chunk_offsets_synced(
                                     DataRootID, EndOffset, TXStartOffset) of
                        true ->
                            {ok, DiskPoolChunkKey};
                        false ->
                            ok
                    end
            end;
        {error, Reason} ->
            ?LOG_WARNING([
                {event, failed_to_read_chunk_from_disk_pool},
                {reason, io_lib:format("~p", [Reason])},
                {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                {data_root, arweave_lib_util:encode(DataRoot)},
                {relative_offset, EndOffset}
            ]),
            {error, failed_to_store_chunk}
    end.

persist_chunk(Metadata, Chunk, TXSize, DataRootID, EndOffset, Validation, DataPathHash,
              DiskPoolChunkKey, DiskPoolDataRootValue) ->
    #chunk_metadata{
       data_root = DataRoot,
       data_path = DataPath,
       chunk_size = ChunkSize
      } = Metadata,
    {PassesBase, PassesStrict, PassesRebase} = Validation,
    ChunkDataKey = get_chunk_data_key(DataPathHash),
    case ar_data_sync:put_chunk_data(ChunkDataKey, ?DEFAULT_MODULE, {Chunk, DataPath}) of
        {error, Reason} ->
            ?LOG_WARNING([
                {event, failed_to_store_chunk_in_disk_pool},
                {reason, io_lib:format("~p", [Reason])},
                {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                {data_root, arweave_lib_util:encode(DataRoot)},
                {relative_offset, EndOffset}
            ]),
            {error, failed_to_store_chunk};
        ok ->
            DiskPoolChunkValue = term_to_binary({EndOffset, ChunkSize, DataRoot, TXSize,
                                                 ChunkDataKey, PassesBase, PassesStrict, PassesRebase}),
            case ar_kv:put(index_db(?DEFAULT_MODULE), DiskPoolChunkKey,
                           DiskPoolChunkValue) of
                {error, Reason2} ->
                    ?LOG_WARNING([{event, failed_to_record_chunk_in_disk_pool},
                                  {reason, io_lib:format("~p", [Reason2])},
                                  {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                                  {data_root, arweave_lib_util:encode(DataRoot)},
                                  {relative_offset, EndOffset}]),
                    {error, failed_to_store_chunk};
                ok ->
                    put_data_root_state(DataRootID, DiskPoolDataRootValue),
                    ets:update_counter(ar_data_sync_state, disk_pool_size, {2, ?DATA_CHUNK_SIZE}),
                    arweave_metrics:gauge_inc(pending_chunks_size, ?DATA_CHUNK_SIZE),
                    cache_chunk(DiskPoolDataRootValue, EndOffset, DiskPoolChunkKey, DataPathHash),
                    ok
            end
    end.

%%%===================================================================
%%% Data root lifecycle.
%%%===================================================================

%% @doc Notify the server about the new pending data root (added to mempool).
%% The server may accept pending chunks and store them in the disk pool.
add_data_root(_, 0, _) ->
    ok;
add_data_root(DataRoot, _, _) when byte_size(DataRoot) < 32 ->
    ok;
add_data_root(DataRoot, TXSize, TXID) ->
    DataRootID = ar_data_roots:id(DataRoot, TXSize),
    case get_data_root_state(DataRootID) of
        not_found ->
            put_data_root_state(DataRootID,
                                {0, os:system_time(microsecond), sets:from_list([TXID])});
        {Size, Timestamp, TXIDSet} ->
            put_data_root_state(DataRootID, {Size, Timestamp, sets:add_element(TXID, TXIDSet)})
    end,
    ok.

%% @doc Notify the server the given data root has been removed from the mempool.
maybe_drop_data_root(_, 0, _) ->
    ok;
maybe_drop_data_root(DataRoot, _, _) when byte_size(DataRoot) < 32 ->
    ok;
maybe_drop_data_root(DataRoot, TXSize, TXID) ->
    DataRootID = ar_data_roots:id(DataRoot, TXSize),
    case get_data_root_state(DataRootID) of
        not_found ->
            ok;
        {Size, Timestamp, TXIDs} ->
            case sets:is_element(TXID, TXIDs) of
                false ->
                    ok;
                true ->
                    update_data_root_state(DataRootID,
                                           {Size, Timestamp, sets:del_element(TXID, TXIDs)})
            end
    end,
    ok.

has_data_root(DataRootID) ->
    ets:member(ar_disk_pool_data_roots, DataRootID).

get_data_roots() ->
    ets:foldl(
      fun({DataRootID, DataRootState}, Acc) ->
              maps:put(DataRootID, DataRootState, Acc)
      end,
      #{},
      ar_disk_pool_data_roots
     ).

remove_expired_data_roots() ->
    Now = os:system_time(microsecond),
    ExpirationSeconds = arweave_config:get(
                          [disk_pool, data_root_expiration_time]),
    ExpirationTime = ExpirationSeconds * 1000000,
    ets:foldl(
      fun({Key, {_Size, Timestamp, _TXIDSet}}, _Acc) ->
              case Timestamp + ExpirationTime > Now of
                  true ->
                      ok;
                  false ->
                      delete_data_root_state(Key),
                      ok
              end
      end,
      ok,
      ar_disk_pool_data_roots
     ).

%%%===================================================================
%%% Chunk retrieval (unconfirmed chunks).
%%%===================================================================

get_unconfirmed_chunk(TXID, RelativeEndOffset) ->
    case ets:lookup(ar_disk_pool_chunks_cache, {TXID, RelativeEndOffset}) of
        [{_, DiskPoolChunkKey}] ->
            get_unconfirmed_chunk_from_disk_pool(TXID, RelativeEndOffset,
                                                 DiskPoolChunkKey);
        [] ->
            get_unconfirmed_chunk_from_tx_index(TXID, RelativeEndOffset)
    end.

get_unconfirmed_chunk_from_disk_pool(TXID, RelativeEndOffset, DiskPoolChunkKey) ->
    case ar_kv:get(index_db(?DEFAULT_MODULE), DiskPoolChunkKey) of
        not_found ->
            get_unconfirmed_chunk_from_tx_index(TXID, RelativeEndOffset);
        {error, _} = Error ->
            Error;
        {ok, DiskPoolValue} ->
            DiskPoolChunk = parse_chunk(DiskPoolValue),
            {RelativeEndOffset, _ChunkSize, DataRoot, TXSize, ChunkDataKey,
             _PassesBase, _PassesStrict, _PassesRebase} = DiskPoolChunk,
            case ar_data_sync:read_chunk_with_datapath(ChunkDataKey, ?DEFAULT_MODULE) of
                {ok, Chunk, DataPath} ->
                    DataRootID = ar_data_roots:id(DataRoot, TXSize),
                    DataRootOffsetReply = ar_data_roots:get_entry(DataRootID,
                                                                  ?DEFAULT_MODULE),
                    IsStoredLongTerm = is_estimated_long_term_chunk(
                                         DataRootOffsetReply, RelativeEndOffset),
                    {ok, {Chunk, DataPath, IsStoredLongTerm}};
                {error, _} = Error ->
                    Error;
                _ ->
                    %% not_found, or the bytes live in chunk_storage with no inline
                    %% chunk for this pending key — fall back to the tx index.
                    get_unconfirmed_chunk_from_tx_index(TXID, RelativeEndOffset)
            end
    end.

get_unconfirmed_chunk_from_tx_index(TXID, RelativeEndOffset) ->
    TXIndex = {tx_index, ?DEFAULT_MODULE},
    case ar_data_sync:get_tx_offset(TXIndex, TXID) of
        {error, _} ->
            {error, not_found};
        {ok, {_AbsTXEndOffset, TXSize}} when RelativeEndOffset > TXSize ->
            {error, invalid_offset};
        {ok, {AbsTXEndOffset, TXSize}} ->
            TXStartOffset = AbsTXEndOffset - TXSize,
            AbsoluteChunkEndOffset = TXStartOffset + RelativeEndOffset,
            case ar_data_sync:read_chunk_with_full_metadata(AbsoluteChunkEndOffset,
                                                            ?DEFAULT_MODULE) of
                {ok, #chunk_metadata{ data_path = DataPath }, _Offsets, Chunk} ->
                    WeaveSize = ar_node:get_current_weave_size(),
                    IsStoredLongTerm = is_estimated_long_term_chunk(
                                         TXStartOffset, RelativeEndOffset, WeaveSize),
                    {ok, {Chunk, DataPath, IsStoredLongTerm}};
                _ ->
                    {error, not_found}
            end
    end.

is_estimated_long_term_chunk(DataRootEntry, RelativeEndOffset) ->
    WeaveSize = ar_node:get_current_weave_size(),
    case DataRootEntry of
        not_found ->
            %% A chunk from a pending transaction.
            is_offset_vicinity_covered(WeaveSize);
        {ok, {_DataRoot, _TXSize, TXStartOffset, _TXPath}} ->
            is_estimated_long_term_chunk(TXStartOffset, RelativeEndOffset, WeaveSize)
    end.

is_estimated_long_term_chunk(TXStartOffset, RelativeEndOffset, WeaveSize) ->
    Size = ar_node:get_recent_max_block_size(),
    AbsoluteEndOffset = TXStartOffset + RelativeEndOffset,
    case AbsoluteEndOffset > WeaveSize - Size * 4 of
        true ->
            %% A relatively recent offset - do not expect this chunk to be
            %% persisted unless we have some storage modules configured for
            %% the space ahead (the data may be rearranged during after a reorg).
            is_offset_vicinity_covered(AbsoluteEndOffset);
        false ->
            arweave_storage:covers_offset(AbsoluteEndOffset, any_packing, any_store)
    end.

is_offset_vicinity_covered(Offset) ->
    Size = max(?MIN_CHUNK_PERSISTENCE_ESTIMATION_VICINITY,
               ar_node:get_recent_max_block_size()),
    arweave_storage:covers_range(
        max(0, Offset - Size * 2), Offset + Size * 2, any_packing, any_store
    ).

chunk_offsets_synced(DataRootID, ChunkOffset, TXStartOffset) ->
    case arweave_storage:is_recorded(
        TXStartOffset + ChunkOffset,
        any_packing,
        {ar_data_sync, byte},
        any_store
    ) of
        {{true, _}, _StoreID} ->
            Iterator = ar_data_roots:iterator(DataRootID, TXStartOffset, ?DEFAULT_MODULE),
            chunk_offsets_synced2(ChunkOffset, Iterator);
        _ ->
            %% false, or {true, StoreID} when the record is being updated.
            false
    end.

chunk_offsets_synced2(ChunkOffset, Iterator) ->
    case ar_data_roots:next(Iterator) of
        {ok, {_, _, TXStartOffset, _}, Iterator2} ->
            case arweave_storage:is_recorded(
                TXStartOffset + ChunkOffset,
                any_packing,
                {ar_data_sync, byte},
                any_store
            ) of
                {{true, _}, _StoreID} ->
                    chunk_offsets_synced2(ChunkOffset, Iterator2);
                _ ->
                    false
            end;
        {error, _} ->
            false;
        none ->
            true
    end.

%%%===================================================================
%%% Disk pool threshold.
%%%===================================================================

%% @doc Return the disk pool threshold, a byte offset where
%% the disk pool begins - the data above this offset is considered
%% to belong to the disk pool. For example, we do not store the
%% disk pool data in the storage modules due to the risk of orphans.
get_threshold() ->
    ets:lookup_element(ar_data_sync_state, disk_pool_threshold, 2, 0).

set_threshold(DiskPoolThreshold) ->
    ets:insert(ar_data_sync_state, {disk_pool_threshold, DiskPoolThreshold}),
    DiskPoolThreshold.

%% @doc Compute the current disk pool threshold from the block index,
%% cache it in ETS, and return it.
update_threshold(BI) ->
    case ar_node:get_partition_upper_bound(ar_node:get_height(), BI) of
        not_initialized ->
            %% This should only occur near genesis when the block index is
            %% shorter than ?SEARCH_SPACE_UPPER_BOUND_DEPTH. No longer
            %% relevant on mainnet, but still possible in tests.
            %%
            %% In this situation we'll just return the cached disk_pool_threshold
            %% (which is likely not exist and default to 0). As blocks
            %% are mined up to ?SEARCH_SPACE_UPPER_BOUND_DEPTH and beyond,
            %% this branch will no longer be taken, and a proper threshold
            %% will be set.
            ?LOG_DEBUG([{event, disk_pool_threshold_not_updated},
                        {height, ar_node:get_height()}, {block_index_len, length(BI)}]),
            get_threshold();
        DiskPoolThreshold ->
            set_threshold(DiskPoolThreshold)
    end.

%%%===================================================================
%%% Initialization and index management.
%%%===================================================================

init_state() ->
    #disk_pool_state{}.

%% @doc Rebuild the ar_disk_pool_data_roots map.
populate_data_roots(DataRootMap, StoreID) ->
    Index = index_db(StoreID),
    DataRootMap2 = maps:map(fun(_DataRootID, {_Size, Timestamp, TXIDSet}) ->
                                    {0, Timestamp, TXIDSet} end, DataRootMap),
    populate_data_roots2(Index, DataRootMap2, first, 0).

populate_data_roots2(Index, DataRootMap, Cursor, Sum) ->
    case ar_kv:get_next(Index, Cursor) of
        none ->
            arweave_metrics:gauge_set(pending_chunks_size, Sum),
            maps:map(
              fun(DataRootID, DataRootTuple = {_Size, _Timestamp, _TXIDSet}) ->
                      put_data_root_state(DataRootID, DataRootTuple)
              end,
              DataRootMap
             ),
            ets:insert(ar_data_sync_state, {disk_pool_size, Sum});
        {ok, DiskPoolKey, DiskPoolValue} ->
            DecodedValue = binary_to_term(DiskPoolValue, [safe]),
            DataRoot = element(3, DecodedValue),
            TXSize = element(4, DecodedValue),
            DataRootID = ar_data_roots:id(DataRoot, TXSize),
            DataRootMap2 =
                case maps:get(DataRootID, DataRootMap, not_found) of
                    not_found ->
                        DataRootMap;
                    {Size, Timestamp, TXIDSet} ->
                        maps:put(DataRootID, {Size + ?DATA_CHUNK_SIZE, Timestamp, TXIDSet},
                                 DataRootMap)
                end,
            Cursor2 = << DiskPoolKey/binary, <<"a">>/binary >>,
            populate_data_roots2(Index, DataRootMap2, Cursor2, Sum + ?DATA_CHUNK_SIZE)
    end.

add_block_data_roots(DataRootIDSet) ->
    update_data_roots(DataRootIDSet,
                      fun
                          (not_found, Timestamp) ->
                             {0, Timestamp, sets:new()};
                          ({Size, Timestamp2, TXIDSet}, _Timestamp) ->
                             {Size, Timestamp2, TXIDSet}
                     end).

reset_orphaned_data_roots_timestamps(DataRootIDSet) ->
    update_data_roots(DataRootIDSet,
                      fun
                          (not_found, Timestamp) ->
                             {0, Timestamp, sets:new()};
                          ({Size, _Timestamp, TXIDSet}, Timestamp) ->
                             {Size, Timestamp, TXIDSet}
                     end).

update_data_roots(DataRootIDSet, UpdateFun) ->
    sets:fold(
      fun(DataRootID, Timestamp) ->
              Entry =
                  case get_data_root_state(DataRootID) of
                      not_found ->
                          not_found;
                      DataRootState ->
                          DataRootState
                  end,
              put_data_root_state(DataRootID, UpdateFun(Entry, Timestamp)),
              Timestamp + 1
      end,
      os:system_time(microsecond),
      DataRootIDSet
     ).

move_index(StoreID) ->
    move_index2(first, StoreID).

move_index2(Cursor, StoreID) ->
    Old = old_index_db(StoreID),
    New = index_db(StoreID),
    case ar_kv:get_next(Old, Cursor) of
        none ->
            ok;
        {ok, DiskPoolKey, DiskPoolValue} ->
            ok = ar_kv:put(New, DiskPoolKey, DiskPoolValue),
            ok = ar_kv:delete(Old, DiskPoolKey),
            move_index2(DiskPoolKey, StoreID)
    end.

open_index_db(Dir, StoreID, BloomFilterOpts) ->
    ar_kv:open(#{
                 path => filename:join(Dir, "ar_data_sync_disk_pool_chunks_index_db"),
                 name => index_db(StoreID),
                 options => ar_kv:db_options(1000) ++ BloomFilterOpts
                }).

column_family(Opts) ->
    {"disk_pool_chunks_index", Opts}.

%%%===================================================================
%%% Disk pool scan (called from ar_data_sync).
%%%===================================================================
%% `process_next_chunk/2` advances the scan and either pauses, selects the next
%% chunk to inspect, or reports that the full scan wrapped.
%% `process_chunk/4` then decides whether to skip the data root for now, remove
%% the chunk as orphaned, or continue with offset checks.

process_next_chunk(
  #disk_pool_state{
     cursor = Cursor,
     full_scan_start_key = FullScanStartKey,
     full_scan_start_timestamp = Timestamp,
     keys_in_process = KeysInProcess
    } = DiskPool,
  StoreID) ->
    NextDiskPoolEntry = get_next(StoreID, Cursor, KeysInProcess),
    case NextDiskPoolEntry of
        none ->
            {none, pause_scan(DiskPool)};
        {ok, DiskPoolKey, DiskPoolValue} ->
            case FullScanStartKey of
                none ->
                    process_chunk(
                      DiskPool#disk_pool_state{
                        full_scan_start_key = DiskPoolKey,
                        full_scan_start_timestamp = erlang:timestamp()
                       },
                      StoreID,
                      DiskPoolKey,
                      DiskPoolValue
                     );
                DiskPoolKey ->
                    {wrapped, Timestamp, DiskPoolKey, DiskPoolValue, DiskPool};
                _ ->
                    process_chunk(DiskPool, StoreID, DiskPoolKey, DiskPoolValue)
            end
    end.

process_chunk(DiskPool, StoreID, DiskPoolKey, DiskPoolValue) ->
    arweave_metrics:counter_inc(disk_pool_processed_chunks),
    << Timestamp:256, _DataPathHash/binary >> = DiskPoolKey,
    DiskPoolChunk = parse_chunk(DiskPoolValue),
    {_Offset, _ChunkSize, DataRoot, TXSize, ChunkDataKey,
     _PassedBaseValidation, _PassedStrictValidation,
     _PassedRebaseValidation} = DiskPoolChunk,
    DataRootID = ar_data_roots:id(DataRoot, TXSize),
    DataRootEntry = ar_data_roots:get_entry(DataRootID, StoreID),
    InDiskPool = has_data_root(DataRootID),
    case {DataRootEntry, InDiskPool} of
        {not_found, true} ->
            %% Data root is not yet on chain, so we can skip all remaining chunks in this
            %% data root for now.
            %%
            %% Increment the timestamp by one (microsecond), so that the new cursor is
            %% a prefix of the first key of the next data root. We want to quickly skip
            %% all chunks belonging to the same data root because the data root is not
            %% yet on chain.
            NextCursor = {seek, << (Timestamp + 1):256 >>},
            {next_chunk, DiskPool#disk_pool_state{ cursor = NextCursor }};
        {not_found, false} ->
            %% The chunk was either orphaned or never made it to the chain.
            remove_chunk(StoreID, DiskPoolKey, ChunkDataKey, DataRootID),
            NextCursor = << DiskPoolKey/binary, <<"a">>/binary >>,
            DiskPool2 = maybe_reset_full_scan_key(DiskPoolKey, DiskPool),
            {next_chunk, DiskPool2#disk_pool_state{ cursor = NextCursor }};
        {{ok, {_DataRoot, _TXSize, TXStartOffset, _TXPath}}, _} ->
            %% Chunk's data root is on chain, so we'll consider all the offsets at which this
            %% chunk has been placed and decide whether we need to store it again.
            NextCursor = << DiskPoolKey/binary, <<"a">>/binary >>,
            DiskPool2 = DiskPool#disk_pool_state{ cursor = NextCursor },
            {next_offset, DiskPoolKey, DiskPoolValue, TXStartOffset, DiskPool2}
    end.

%% @doc Place each chunk under its last configured offset in the weave (the same data
%% may be uploaded several times).
process_chunk_offsets(DiskPoolKey, DiskPoolValue, TXStartOffset, StoreID, DiskPool)
  when is_binary(DiskPoolKey), is_binary(DiskPoolValue), is_integer(TXStartOffset) ->
    DiskPoolChunk = parse_chunk(DiskPoolValue),
    {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey,
     PassedBaseValidation, PassedStrictValidation,
     PassedRebaseValidation} = DiskPoolChunk,
    DataRootID = ar_data_roots:id(DataRoot, TXSize),
    DataRootIndexIterator = ar_data_roots:iterator(DataRootID, TXStartOffset + 1,
                                                   StoreID),
    Metadata = #chunk_metadata{
                  chunk_data_key = ChunkDataKey,
                  data_root = DataRoot,
                  chunk_size = ChunkSize
                 },
    Validation = {PassedBaseValidation, PassedStrictValidation,
                  PassedRebaseValidation},
    Args = {Offset, DiskPoolKey, Metadata, Validation},
    process_chunk_offsets(DataRootIndexIterator, true, Args, StoreID, DiskPool);

process_chunk_offsets(Iterator, CanRemoveFromDiskPool, Args, StoreID, DiskPool) ->
    {Offset, DiskPoolKey, Metadata, Validation} = Args,
    case ar_data_roots:next(Iterator) of
        {ok, DataRootEntry, Iterator2} ->
            %% This chunk has another on-chain weave offset to inspect, so enrich the
            %% metadata for that offset and continue processing.
            DiskPool2 = mark_key_in_process(DiskPoolKey, DiskPool),
            {_DataRoot, _TXSize, TXStartOffset, TXPath} = DataRootEntry,
            {ok, TXRoot} = ar_merkle:extract_root(TXPath),
            AbsoluteEndOffset = TXStartOffset + Offset,
            Metadata2 = Metadata#chunk_metadata{ tx_path = TXPath, tx_root = TXRoot },
            route_chunk_by_maturity(Iterator2, AbsoluteEndOffset,
                                    CanRemoveFromDiskPool,
                                    {Offset, DiskPoolKey, Metadata2, Validation},
                                    StoreID, DiskPool2);
        _ ->
            %% We have finished scanning all known offsets for this chunk, so either
            %% remove it from the disk pool or keep it there if some offset required that.
            DiskPool2 =
                case CanRemoveFromDiskPool of
                    true ->
                        Iterator2 = ar_data_roots:reset(Iterator),
                        delete_chunk(Iterator2, Args, StoreID, DiskPool),
                        maybe_reset_full_scan_key(DiskPoolKey, DiskPool);
                    false ->
                        DiskPool
                end,
            {next_chunk, unmark_key_in_process(DiskPoolKey, DiskPool2)}
    end.

%% A chunk offset is "mature" when it belongs to a sufficiently confirmed part
%% of the weave, so the chunk may be moved out of the disk pool into long-term
%% storage. Otherwise it is still "immature" and remains tracked in the disk pool.
route_chunk_by_maturity(Iterator, AbsoluteEndOffset, CanRemoveFromDiskPool, Args,
                        StoreID, DiskPool) ->
    DiskPoolThreshold = get_threshold(),
    {Offset, DiskPoolKey, Metadata, ValidationTuple} = Args,
    #chunk_metadata{ data_root = DataRoot } = Metadata,
    << _Timestamp:256, DataPathHash/binary >> = DiskPoolKey,
    PassedValidation = validate_for_final_offset(AbsoluteEndOffset, ValidationTuple),
    case PassedValidation of
        false ->
            %% When we accept chunks into the disk pool, we do not know where they will
            %% end up on the weave. Therefore, we cannot require all Merkle proofs pass
            %% the strict validation rules taking effect only after
            %% arweave_lib_constants:strict_data_split_threshold() or allow the merkle tree offset rebases
            %% supported after the yet another special weave threshold.
            %% Instead we note down whether the chunk passes the strict and rebase validations
            %% and take it into account here where the chunk is associated with a global weave
            %% offset.
            ?LOG_INFO([{event, disk_pool_chunk_from_bad_split},
                       {absolute_end_offset, AbsoluteEndOffset},
                       {relative_offset, Offset},
                       {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                       {data_root, arweave_lib_util:encode(DataRoot)}
                      | validation_logs(AbsoluteEndOffset, ValidationTuple)]),
            {next_offset, Iterator, CanRemoveFromDiskPool, Args, DiskPool};
        true ->
            case AbsoluteEndOffset > DiskPoolThreshold of
                true ->
                    process_immature_chunk(Iterator, AbsoluteEndOffset, Args, StoreID,
                                           DiskPool);
                false ->
                    process_mature_chunk(Iterator,
                                         AbsoluteEndOffset, CanRemoveFromDiskPool, Args, StoreID,
                                         DiskPool)
            end
    end.

%% We have now determined the chunk's final global weave offset and now know
%% which validation rules apply. Apply the appropriate ruleset to determine if
%% the chunk passes validation.
validate_for_final_offset(AbsoluteEndOffset, ValidationTuple) ->
    ValidateDataPathRuleset = ar_poa:get_data_path_validation_ruleset(
                                AbsoluteEndOffset,
                                ar_data_sync:get_merkle_rebase_threshold(),
                                arweave_lib_constants:strict_data_split_threshold()),
    {PassedBase, PassedStrictValidation, PassedRebaseValidation} = ValidationTuple,
    PassedValidation =
        case {ValidateDataPathRuleset, PassedBase, PassedStrictValidation,
              PassedRebaseValidation} of
            %% At the rebase threshold we relax some of the validation rules so the strict
            %% validation may fail.
            {offset_rebase_support_ruleset, _, _, true} ->
                true;
            %% Between the "strict" and "rebase" thresholds the "base" and "strict split"
            %% rules must be followed.
            {strict_data_split_ruleset, true, true, _} ->
                true;
            %% Before the strict threshold only the base (most relaxed) validation must
            %% pass.
            {strict_borders_ruleset, true, _, _} ->
                true;
            _ ->
                false
        end,
    PassedValidation.

validation_logs(AbsoluteEndOffset, ValidationTuple) ->
    {PassedBase, PassedStrictValidation, PassedRebaseValidation} = ValidationTuple,
    [{merkle_rebase_threshold, ar_data_sync:get_merkle_rebase_threshold()},
     {strict_data_split_threshold, arweave_lib_constants:strict_data_split_threshold()},
     {validation_ruleset, ar_poa:get_data_path_validation_ruleset(
         AbsoluteEndOffset,
         ar_data_sync:get_merkle_rebase_threshold(),
         arweave_lib_constants:strict_data_split_threshold())},
     {passed_base, PassedBase},
     {passed_strict, PassedStrictValidation},
     {passed_rebase, PassedRebaseValidation}].

process_immature_chunk(Iterator, AbsoluteEndOffset, Args,
                       StoreID, DiskPool) ->
    case arweave_storage:is_recorded(
        AbsoluteEndOffset,
        any_packing,
        {ar_data_sync, byte},
        StoreID
    ) of
        Reply when Reply /= false ->
            %% {true, unpacked}, or true when the record is being updated.
            %% Set CanRemoveFromDiskPool to false because we have encountered an
            %% offset above the disk pool threshold => we need to keep the chunk
            %% in the disk pool for now and not pack and move to the offset-based
            %% storage. The motivation is to keep chain reorganisations cheap.
            {next_offset, Iterator, false, Args, DiskPool};
        false ->
            {Offset, DiskPoolKey, Metadata, _} = Args,
            #chunk_metadata{
               chunk_data_key = ChunkDataKey,
               data_root = DataRoot,
               chunk_size = ChunkSize,
               tx_root = TXRoot,
               tx_path = TXPath
              } = Metadata,
            << _Timestamp:256, DataPathHash/binary >> = DiskPoolKey,
            case ar_data_sync:update_chunks_index({AbsoluteEndOffset, Offset, ChunkDataKey,
                                                   TXRoot, DataRoot, TXPath, ChunkSize, unpacked}, false, StoreID) of
                ok ->
                    {next_offset, Iterator, false, Args, DiskPool};
                {error, Reason} ->
                    ?LOG_WARNING([{event, failed_to_index_disk_pool_chunk},
                                  {reason, io_lib:format("~p", [Reason])},
                                  {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                                  {data_root, arweave_lib_util:encode(DataRoot)},
                                  {absolute_end_offset, AbsoluteEndOffset},
                                  {relative_offset, Offset},
                                  {chunk_data_key, arweave_lib_util:encode(ChunkDataKey)}]),
                    {next_chunk, unmark_key_in_process(DiskPoolKey, DiskPool)}
            end
    end.

process_mature_chunk(
    Iterator,
    AbsoluteEndOffset,
    CanRemoveFromDiskPool,
    ChunkArgs,
    DefaultStoreID,
    DiskPool
) ->
    %% The chunk has received a decent number of confirmations so we put it in storage
    %% module(s). If we have no storage modules configured covering this offset, proceed to
    %% the next offset. If there are several suitable storage modules, send the chunk
    %% to those modules who have not have it synced yet.
    {_, _, Metadata, _} = ChunkArgs,
    #chunk_metadata{
        chunk_data_key = ChunkDataKey,
        chunk_size = ChunkSize
    } = Metadata,
    MaybeStoreIDs =
        maybe
            {store_ids, StoreIDs1} ?=
                case
                    arweave_storage:intersecting_stores(
                        AbsoluteEndOffset - ChunkSize, AbsoluteEndOffset, any_packing
                    )
                of
                    [] ->
                        {next_offset, Iterator, CanRemoveFromDiskPool, ChunkArgs, DiskPool};
                    Modules ->
                        {store_ids, [(arweave_storage:store_info(Module))#store_info.id || Module <- Modules]}
                end,
            {store_ids, StoreIDs2} ?=
                case ar_tx_blacklist:is_byte_blacklisted(AbsoluteEndOffset) of
                    true ->
                        {next_offset, Iterator, CanRemoveFromDiskPool, ChunkArgs,
                            remove_recently_processed_offset(
                                AbsoluteEndOffset, ChunkDataKey, DiskPool
                            )};
                    false ->
                        {store_ids, StoreIDs1}
                end,
            {store_ids, StoreIDs3} ?=
                case filter_storage_modules_by_synced_offset(AbsoluteEndOffset, StoreIDs2) of
                    {[], true} ->
                        {next_offset, Iterator, CanRemoveFromDiskPool, ChunkArgs,
                            remove_recently_processed_offset(
                                AbsoluteEndOffset, ChunkDataKey, DiskPool
                            )};
                    {[], false} ->
                        %% Keep the chunk and check the offset on the next scan.
                        {next_offset, Iterator, false, ChunkArgs, DiskPool};
                    {FilteredStoreIDs, _} ->
                        {store_ids, FilteredStoreIDs}
                end,
            case
                is_recently_processed_offset(AbsoluteEndOffset, ChunkDataKey, DiskPool) orelse
                    ar_chunk_cache:is_full()
            of
                true ->
                    %% This chunk/offset was recently processed, or the data_sync cache is full, so
                    %% skip storing it for now and advance to the next offset.
                    {next_offset, Iterator, false, ChunkArgs, DiskPool};
                false ->
                    {store_ids, StoreIDs3}
            end
        end,
    case MaybeStoreIDs of
        {store_ids, StoreIDs6} ->
            CacheRefs = reserve_stores(StoreIDs6),
            case CacheRefs of
                [] ->
                    {next_offset, Iterator, false, ChunkArgs, DiskPool};
                _ ->
                    read_for_storage(
                        CacheRefs,
                        StoreIDs6,
                        Iterator,
                        AbsoluteEndOffset,
                        CanRemoveFromDiskPool,
                        ChunkArgs,
                        DefaultStoreID,
                        DiskPool
                    )
            end;
        Else ->
            Else
    end.

read_for_storage(
    CacheRefs,
    StoreIDs,
    Iterator,
    AbsoluteEndOffset,
    CanRemoveFromDiskPool,
    {Offset, DiskPoolKey, Metadata, _} = ChunkArgs,
    DefaultStoreID,
    DiskPool
) ->
    #chunk_metadata{
        chunk_data_key = ChunkDataKey,
        data_root = DataRoot,
        chunk_size = ChunkSize,
        tx_root = TXRoot,
        tx_path = TXPath
    } = Metadata,
    <<_Timestamp:256, DataPathHash/binary>> = DiskPoolKey,
    case ar_data_sync:read_chunk_with_datapath(ChunkDataKey, DefaultStoreID) of
        {ok, Chunk, DataPath} ->
            StorageArgs =
                {DataRoot, AbsoluteEndOffset, TXPath, TXRoot, DataPath, unpacked, Offset, ChunkSize,
                    Chunk, Chunk, none, none},
            {DiskPool7, CacheHint} =
                case length(CacheRefs) =:= length(StoreIDs) of
                    true ->
                        cache_recently_processed_offset(
                            AbsoluteEndOffset, ChunkDataKey, DiskPool
                        );
                    false ->
                        {DiskPool, no_cache_update}
                end,
            {store_chunk, CacheRefs, StorageArgs, Iterator, ChunkArgs, CacheHint, DiskPool7};
        {error, Reason2} ->
            release_cache_refs(CacheRefs),
            ?LOG_ERROR([
                {event, failed_to_read_disk_pool_chunk},
                {reason, io_lib:format("~p", [Reason2])},
                {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                {data_root, arweave_lib_util:encode(DataRoot)},
                {absolute_end_offset, AbsoluteEndOffset},
                {relative_offset, Offset},
                {chunk_data_key, arweave_lib_util:encode(ChunkDataKey)}
            ]),
            {next_chunk, unmark_key_in_process(DiskPoolKey, DiskPool)};
        _ ->
            release_cache_refs(CacheRefs),
            %% not_found, or no inline chunk for this key.
            ?LOG_ERROR([
                {event, disk_pool_chunk_not_found},
                {data_path_hash, arweave_lib_util:encode(DataPathHash)},
                {data_root, arweave_lib_util:encode(DataRoot)},
                {absolute_end_offset, AbsoluteEndOffset},
                {relative_offset, Offset},
                {chunk_data_key, arweave_lib_util:encode(ChunkDataKey)}
            ]),
            {next_offset, Iterator, CanRemoveFromDiskPool, ChunkArgs, DiskPool}
    end.

reserve_stores([]) -> [];
reserve_stores([StoreID | Rest]) ->
    case ar_chunk_cache:reserve(StoreID) of
        full -> [];
        {ok, CacheRef} -> [{StoreID, CacheRef} | reserve_stores(Rest)]
    end.

release_cache_refs(CacheRefs) ->
    lists:foreach(fun({_, CacheRef}) -> ar_chunk_cache:release(CacheRef) end,
        CacheRefs).

%% @doc Return the stores where the offset is not recorded and whether every
%% other store reported the packing of its record.
filter_storage_modules_by_synced_offset(AbsoluteEndOffset, [StoreID | StoreIDs]) ->
    {Unsynced, HasPackings} =
        filter_storage_modules_by_synced_offset(AbsoluteEndOffset, StoreIDs),
    case arweave_storage:is_recorded(
        AbsoluteEndOffset,
        any_packing,
        {ar_data_sync, byte},
        StoreID
    ) of
        false ->
            {[StoreID | Unsynced], HasPackings};
        {true, _Packing} ->
            {Unsynced, HasPackings};
        _ ->
            %% true, when the record is being updated.
            {Unsynced, false}
    end;
filter_storage_modules_by_synced_offset(_, []) ->
    {[], true}.

delete_chunk(Iterator, Args, StoreID, DiskPool) ->
    {Offset, DiskPoolKey, Metadata, _} = Args,
    #chunk_metadata{ chunk_data_key = ChunkDataKey, chunk_size = ChunkSize } = Metadata,
    case ar_data_roots:next(Iterator) of
        {ok, DataRootEntry, Iterator2} ->
            {_, _, TXStartOffset, _} = DataRootEntry,
            AbsoluteEndOffset = TXStartOffset + Offset,
            case ar_data_sync:get_chunk_metadata(AbsoluteEndOffset, StoreID) of
                not_found ->
                    ok;
                {ok, ChunkMetadata} ->
                    case ChunkMetadata#chunk_metadata.chunk_data_key of
                        ChunkDataKey ->
                            PaddedOffset = arweave_lib_constants:get_chunk_padded_offset(AbsoluteEndOffset),
                            StartOffset = arweave_lib_constants:get_chunk_padded_offset(
                                            AbsoluteEndOffset - ChunkSize),
                            ok = arweave_storage:delete_chunk_records(
                                PaddedOffset, StartOffset, StoreID),
                            case arweave_storage:is_recorded(
                                PaddedOffset,
                                any_packing,
                                {ar_data_sync, byte},
                                any_store
                            ) of
                                false ->
                                    ar_events:send(sync_record,
                                                   {global_remove_range, StartOffset, PaddedOffset});
                                {{true, {replica_2_9, _}}, _StoreID} ->
                                    ar_events:send(sync_record,
                                                   {global_remove_range, StartOffset, PaddedOffset});
                                _ ->
                                    ok
                            end,
                            ok = ar_data_sync:delete_chunk_metadata(AbsoluteEndOffset, StoreID);
                        _ ->
                            ok
                    end
            end,
            delete_chunk(Iterator2, Args, StoreID, DiskPool);
        _ ->
            DataRootID = ar_data_roots:id(Iterator),
            remove_chunk(StoreID, DiskPoolKey, ChunkDataKey, DataRootID)
    end.

pause_scan(DiskPool) ->
    DiskPool#disk_pool_state{
      cursor = first,
      full_scan_start_key = none
     }.

mark_key_in_process(DiskPoolKey, DiskPool) ->
    #disk_pool_state{ keys_in_process = Keys } = DiskPool,
    Keys2 = sets:add_element(DiskPoolKey, Keys),
    DiskPool#disk_pool_state{ keys_in_process = Keys2 }.

unmark_key_in_process(DiskPoolKey, DiskPool) ->
    #disk_pool_state{ keys_in_process = Keys } = DiskPool,
    Keys2 = sets:del_element(DiskPoolKey, Keys),
    DiskPool#disk_pool_state{ keys_in_process = Keys2 }.

maybe_reset_full_scan_key(DiskPoolKey,
                          #disk_pool_state{ full_scan_start_key = DiskPoolKey } = DiskPool) ->
    DiskPool#disk_pool_state{ full_scan_start_key = none };
maybe_reset_full_scan_key(_DiskPoolKey, DiskPool) ->
    DiskPool.

get_next(StoreID, Cursor, KeysInProcess) ->
    NextDiskPoolEntry =
        case ar_kv:get_next(index_db(StoreID), Cursor) of
            none ->
                %% Wrap around to the start when the cursor reaches the end of the index.
                ar_kv:get_next(index_db(StoreID), first);
            DiskPoolEntry ->
                DiskPoolEntry
        end,
    case NextDiskPoolEntry of
        {ok, DiskPoolKey, _DiskPoolValue} ->
            %% Do not return an item that is already being processed.
            case sets:is_element(DiskPoolKey, KeysInProcess) of
                true ->
                    none;
                false ->
                    NextDiskPoolEntry
            end;
        none ->
            none
    end.

remove_recently_processed_offset(Offset, ChunkDataKey, DiskPool) ->
    #disk_pool_state{ recently_processed_offsets = Map } = DiskPool,
    case maps:get(Offset, Map, not_found) of
        not_found ->
            DiskPool;
        Set ->
            Set2 = sets:del_element(ChunkDataKey, Set),
            Map2 =
                case sets:is_empty(Set2) of
                    true ->
                        maps:remove(Offset, Map);
                    false ->
                        maps:put(Offset, Set2, Map)
                end,
            DiskPool#disk_pool_state{ recently_processed_offsets = Map2 }
    end.

is_recently_processed_offset(Offset, ChunkDataKey, DiskPool) ->
    #disk_pool_state{ recently_processed_offsets = Map } = DiskPool,
    Set = maps:get(Offset, Map, sets:new()),
    sets:is_element(ChunkDataKey, Set).

cache_recently_processed_offset(Offset, ChunkDataKey, DiskPool) ->
    #disk_pool_state{ recently_processed_offsets = Map } = DiskPool,
    Set = maps:get(Offset, Map, sets:new()),
    case sets:is_element(ChunkDataKey, Set) of
        false ->
            {DiskPool#disk_pool_state{
               recently_processed_offsets =
                   maps:put(Offset, sets:add_element(ChunkDataKey, Set), Map)
              },
             {cache_offset, Offset, ChunkDataKey}};
        true ->
            {DiskPool, no_cache_update}
    end.

%%%===================================================================
%%% Low-level storage helpers.
%%%===================================================================

index_db(StoreID) ->
    {disk_pool_chunks_index, StoreID}.

old_index_db(StoreID) ->
    {disk_pool_chunks_index_old, StoreID}.

get_chunk_data_key(DataPathHash) ->
    Timestamp = os:system_time(microsecond),
    << Timestamp:256, DataPathHash/binary >>.

parse_chunk(Bin) ->
    case binary_to_term(Bin, [safe]) of
        {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey} ->
            {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, true, false, false};
        {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, PassesStrict} ->
            {Offset, ChunkSize, DataRoot, TXSize, ChunkDataKey, true, PassesStrict, false};
        R ->
            R
    end.

cache_chunk({_, _, TXIDSet}, RelativeEndOffset, DiskPoolChunkKey, DataPathHash) ->
    sets:fold(
      fun(TXID, ok) ->
              ets:insert(ar_disk_pool_chunks_cache,
                         {{TXID, RelativeEndOffset}, DiskPoolChunkKey}),
              ets:insert(ar_disk_pool_chunks_cache_reverse,
                         {DataPathHash, {TXID, RelativeEndOffset}}),
              ok
      end,
      ok,
      TXIDSet
     ).

remove_chunk_from_cache(DataPathHash) ->
    Entries = ets:lookup(ar_disk_pool_chunks_cache_reverse, DataPathHash),
    lists:foreach(
      fun({_, {TXID, RelativeEndOffset}}) ->
              ets:delete(ar_disk_pool_chunks_cache, {TXID, RelativeEndOffset})
      end,
      Entries
     ),
    ets:delete(ar_disk_pool_chunks_cache_reverse, DataPathHash).

remove_chunk(StoreID, DiskPoolKey, ChunkDataKey, DataRootID) ->
    ok = ar_kv:delete(index_db(StoreID), DiskPoolKey),
    ok = ar_data_sync:delete_chunk_data(ChunkDataKey, StoreID),
    << _Timestamp:256, DataPathHash/binary >> = DiskPoolKey,
    remove_chunk_from_cache(DataPathHash),
    decrease_occupied_size(?DATA_CHUNK_SIZE, DataRootID).

decrease_occupied_size(Size, DataRootID) ->
    ets:update_counter(ar_data_sync_state, disk_pool_size, {2, -Size}),
    arweave_metrics:gauge_dec(pending_chunks_size, Size),
    case get_data_root_state(DataRootID) of
        not_found ->
            ok;
        {Size2, Timestamp, TXIDSet} ->
            update_data_root_state(DataRootID, {Size2 - Size, Timestamp, TXIDSet}),
            ok
    end.

get_data_root_state(DataRootID) ->
    case ets:lookup(ar_disk_pool_data_roots, DataRootID) of
        [] ->
            not_found;
        [{_, DataRootTuple = {_Size, _Timestamp, _TXIDSet}}] ->
            DataRootTuple
    end.

put_data_root_state(DataRootID, DataRootTuple = {_Size, _Timestamp, _TXIDSet}) ->
    ets:insert(ar_disk_pool_data_roots, {DataRootID, DataRootTuple}).

delete_data_root_state(DataRootID) ->
    ets:delete(ar_disk_pool_data_roots, DataRootID).

update_data_root_state(DataRootID, {0, _Timestamp, TXIDSet}) ->
    case sets:is_empty(TXIDSet) of
        true ->
            %% No chunks (size = 0) or TXIDs (empty set) exist, so we can delete the state.
            delete_data_root_state(DataRootID);
        false ->
            %% A TX is pending but no chunks for it are in the disk pool, so we stil need
            %% to track the state.
            put_data_root_state(DataRootID, {0, _Timestamp, TXIDSet})
    end;
update_data_root_state(DataRootID, DataRootState = {_Size, _Timestamp, _TXIDSet}) ->
    put_data_root_state(DataRootID, DataRootState).

%%%===================================================================
%%% Debug and metrics.
%%%===================================================================

record_chunks_count() ->
    DB = index_db(?DEFAULT_MODULE),
    case ar_kv:count(DB) of
        Count when is_integer(Count) ->
            arweave_metrics:gauge_set(disk_pool_chunks_count, Count);
        Error ->
            ?LOG_WARNING([{event, failed_to_read_disk_pool_chunks_count},
                          {error, io_lib:format("~p", [Error])}])
    end.

debug_get_chunks() ->
    debug_get_chunks(first).

debug_get_chunks(Cursor) ->
    case ar_kv:get_next(index_db(?DEFAULT_MODULE), Cursor) of
        none ->
            [];
        {ok, K, V} ->
            K2 = << K/binary, <<"a">>/binary >>,
            [{K, V} | debug_get_chunks(K2)]
    end.

%%%===================================================================
%%% gen_server lifecycle.
%%%===================================================================

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% ar_disk_pool must be started last in ar_data_sync_sup, after
%% ar_data_sync_default has opened the disk-pool rocksdb tables.
init([]) ->
    ?LOG_INFO([{event, ar_disk_pool_start}]),
    DiskPoolJobs = arweave_config:get([disk_pool, workers]),
    [ok] = ar_events:subscribe([node_state]),
    %% Shared ETS state (ar_disk_pool_data_roots, disk_pool_threshold) is owned by
    %% ar_data_sync_default. ar_disk_pool manipulates them, but they have to be initialized
    %% by ar_data_sync_default.
    {ok, _} = ar_timer:apply_interval(
                ?RECORD_DISK_POOL_CHUNKS_COUNT_FREQUENCY_MS,
                ?MODULE, record_chunks_count, [],
                #{ skip_on_shutdown => false }
               ),
    {ok, _} = ar_timer:apply_interval(
                ?REMOVE_EXPIRED_DATA_ROOTS_FREQUENCY_MS,
                ?MODULE, remove_expired_data_roots, [],
                #{ skip_on_shutdown => false }
               ),
    lists:foreach(
      fun(_) -> gen_server:cast(?MODULE, process_disk_pool_item) end,
      lists:seq(1, DiskPoolJobs)
     ),
    {ok, init_state()}.

handle_call(Request, _From, State) ->
    ?LOG_WARNING([{event, unhandled_call}, {module, ?MODULE}, {request, Request}]),
    {reply, ok, State}.

%%%===================================================================
%%% Scan-loop cast handlers.
%%%===================================================================

handle_cast(process_disk_pool_item, #disk_pool_state{ scan_pause = true } = State) ->
    ar_util:cast_after(?DISK_POOL_SCAN_DELAY_MS, ?MODULE, process_disk_pool_item),
    {noreply, State};
handle_cast(process_disk_pool_item, State) ->
    handle_disk_pool_actions(process_next_chunk(State, ?DEFAULT_MODULE), State);

handle_cast(resume_disk_pool_scan, State) ->
    {noreply, State#disk_pool_state{ scan_pause = false }};

handle_cast({process_disk_pool_chunk_offsets, Key, Value, TXStartOffset}, State)
  when is_binary(Key), is_binary(Value), is_integer(TXStartOffset) ->
    handle_disk_pool_actions(
      process_chunk_offsets(Key, Value, TXStartOffset, ?DEFAULT_MODULE, State),
      State);
handle_cast({process_disk_pool_chunk_offsets, Iterator, CanRemoveFromDiskPool, Args}, State) ->
    handle_disk_pool_actions(
      process_chunk_offsets(Iterator, CanRemoveFromDiskPool, Args, ?DEFAULT_MODULE, State),
      State);

handle_cast({remove_recently_processed_disk_pool_offset, Offset, ChunkDataKey}, State) ->
    {noreply, remove_recently_processed_offset(Offset, ChunkDataKey, State)};

handle_cast(Cast, State) ->
    ?LOG_WARNING([{event, unhandled_cast}, {module, ?MODULE}, {cast, Cast}]),
    {noreply, State}.

handle_info({event, node_state, {search_space_upper_bound, Bound}}, State) ->
    set_threshold(Bound),
    {noreply, State};
handle_info({event, node_state, _}, State) ->
    {noreply, State};
handle_info(Message, State) ->
    ?LOG_WARNING([{event, unhandled_info}, {module, ?MODULE}, {message, Message}]),
    {noreply, State}.

terminate(Reason, _State) ->
    ?LOG_DEBUG([{event, terminate}, {module, ?MODULE},
                {reason, io_lib:format("~p", [Reason])}]),
    ok.

%%%===================================================================
%%% Scan action dispatcher.
%%%===================================================================

handle_disk_pool_actions({next_chunk, DiskPool}, _OldState) ->
    gen_server:cast(?MODULE, process_disk_pool_item),
    {noreply, DiskPool};
handle_disk_pool_actions({wrapped, Timestamp, Key, Value, DiskPool}, _OldState)
  when is_binary(Key), is_binary(Value) ->
    TimePassed = timer:now_diff(erlang:timestamp(), Timestamp),
    case TimePassed < (?DISK_POOL_SCAN_DELAY_MS) * 1000 of
        true ->
            handle_disk_pool_actions({none, pause_scan(DiskPool)}, DiskPool);
        false ->
            handle_disk_pool_actions(
              process_chunk(DiskPool, ?DEFAULT_MODULE, Key, Value), DiskPool)
    end;
handle_disk_pool_actions({none, DiskPool}, _OldState) ->
    ar_util:cast_after(?DISK_POOL_SCAN_DELAY_MS, ?MODULE, resume_disk_pool_scan),
    ar_util:cast_after(?DISK_POOL_SCAN_DELAY_MS, ?MODULE, process_disk_pool_item),
    {noreply, DiskPool#disk_pool_state{ scan_pause = true }};
handle_disk_pool_actions({next_offset, Key, Value, TXStartOffset, DiskPool}, _OldState)
  when is_binary(Key), is_binary(Value), is_integer(TXStartOffset) ->
    gen_server:cast(?MODULE,
                    {process_disk_pool_chunk_offsets, Key, Value, TXStartOffset}),
    {noreply, DiskPool};
handle_disk_pool_actions({next_offset, Iterator, CanRemoveFromDiskPool, Args, DiskPool},
                         _OldState) ->
    gen_server:cast(?MODULE,
                    {process_disk_pool_chunk_offsets, Iterator, CanRemoveFromDiskPool, Args}),
    {noreply, DiskPool};
handle_disk_pool_actions(
  {store_chunk, StoreIDs, PackArgs, Iterator, ContinueArgs, CacheHint, DiskPool},
  _OldState) ->
    lists:foreach(
        fun({StoreID, CacheRef}) ->
            try
                ar_data_sync:store_chunk(ar_data_sync:name(StoreID),
                    PackArgs, {none, make_ref()}, CacheRef)
            after
                ar_chunk_cache:release(CacheRef)
            end
        end,
        StoreIDs
    ),
    gen_server:cast(?MODULE,
                    {process_disk_pool_chunk_offsets, Iterator, false, ContinueArgs}),
    case CacheHint of
        {cache_offset, Offset, ChunkDataKey} ->
            ar_util:cast_after(
              ?CACHE_RECENTLY_PROCESSED_DISK_POOL_OFFSET_LIFETIME_MS,
              ?MODULE,
              {remove_recently_processed_disk_pool_offset, Offset, ChunkDataKey}
             );
        no_cache_update ->
            ok
    end,
    {noreply, DiskPool}.
