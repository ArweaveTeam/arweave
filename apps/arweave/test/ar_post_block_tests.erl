-module(ar_post_block_tests).
-test_peers([peer1]).

-include_lib("arweave_config/include/arweave_config.hrl").

-include_lib("arweave_lib/include/arweave_lib_constants.hrl").

-include_lib("eunit/include/eunit.hrl").

-import(ar_test_node, [
        post_block/2,
        send_new_block/2, sign_block/3,
        test_with_all_nodes_mocked/2]).

start_node() ->
    [B0] = ar_weave:init([], 0), %% Set difficulty to 0 to speed up tests
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:connect_to_peer(peer1).

reset_node() ->
    ar_blacklist_middleware:reset(),
    ar_test_node:remote_call(peer1, ar_blacklist_middleware, reset, []),
    ar_test_node:connect_to_peer(peer1),

    Height = height(peer1),
    {ok, [{PrevH, _, _} | _]} = ar_test_await:node_height(main, Height),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(peer1),
    {ok, [{H, _, _} | _]} = ar_test_await:node_height(peer1, Height + 1),
    B = ar_test_node:remote_call(peer1, ar_block_cache, get, [block_cache, H]),
    PrevB = ar_test_node:remote_call(peer1, ar_block_cache, get, [block_cache, PrevH]),
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get, [[mining, address]]),
    Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    {Key, B, PrevB}.

setup_all_post_2_7() ->
    {Setup, Cleanup} = ar_test_node:mock_all_nodes([
        {arweave_lib_constants, height_2_7, fun() -> 0 end}
        ]),
    Functions = Setup(),
    start_node(),
    {Cleanup, Functions}.

setup_all_post_2_8() ->
    {Setup, Cleanup} = ar_test_node:mock_all_nodes([
        {arweave_lib_constants, height_2_8, fun() -> 0 end}
        ]),
    Functions = Setup(),
    start_node(),
    {Cleanup, Functions}.

cleanup_all_post_fork({Cleanup, Functions}) ->
    Cleanup(Functions).

instantiator(TestFun) ->
    fun (Fixture) -> {timeout, 120, {with, Fixture, [TestFun]}} end.

post_2_7_test_() ->
    {setup, fun setup_all_post_2_7/0, fun cleanup_all_post_fork/1,
        {foreach, fun reset_node/0, [
            instantiator(fun test_reject_block_invalid_miner_reward/1),
            instantiator(fun test_reject_block_invalid_denomination/1),
            instantiator(fun test_reject_block_invalid_kryder_plus_rate_multiplier/1),
            instantiator(fun test_reject_block_invalid_kryder_plus_rate_multiplier_latch/1),
            instantiator(fun test_reject_block_invalid_endowment_pool/1),
            instantiator(fun test_reject_block_invalid_debt_supply/1),
            instantiator(fun test_reject_block_invalid_wallet_list/1),
            instantiator(fun test_mitm_poa_chunk_tamper_warn/1),
            instantiator(fun test_mitm_poa2_chunk_tamper_warn/1),
            instantiator(fun test_reject_block_invalid_proof_size/1),
            instantiator(fun test_cached_poa/1)
        ]}
    }.

post_2_8_test_() ->
    {setup, fun setup_all_post_2_8/0, fun cleanup_all_post_fork/1,
        {foreach, fun reset_node/0, [
            instantiator(fun test_malformed_usd_to_ar_rate/1),
            instantiator(fun test_malformed_scheduled_usd_to_ar_rate/1),
            instantiator(fun test_reject_block_invalid_packing_difficulty/1),
            instantiator(fun test_reject_block_invalid_replica_format/1),
            instantiator(fun test_reject_block_invalid_denomination/1),
            instantiator(fun test_reject_block_invalid_kryder_plus_rate_multiplier/1),
            instantiator(fun test_reject_block_invalid_kryder_plus_rate_multiplier_latch/1),
            instantiator(fun test_reject_block_invalid_endowment_pool/1),
            instantiator(fun test_reject_block_invalid_debt_supply/1),
            instantiator(fun test_reject_block_invalid_wallet_list/1),
            instantiator(fun test_mitm_poa_chunk_tamper_warn/1),
            instantiator(fun test_mitm_poa2_chunk_tamper_warn/1),
            instantiator(fun test_reject_block_invalid_proof_size/1),
            instantiator(fun test_cached_poa/1)
        ]}
    }.

recall_byte_out_of_bounds_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_recall_byte_out_of_bounds/0}.

missing_txids_reported_in_block_order_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT,
     fun test_missing_txids_reported_in_block_order/0}.

binary_block_body_limit_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_binary_block_body_limit/0}.

test_binary_block_body_limit() ->
    Key = ar_wallet:new(),
    [B0] = ar_weave:init([{ar_wallet:to_address(Key), ?AR(1000), <<>>}]),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    with_peer_disconnected(peer1, fun() ->
        do_test_binary_block_body_limit(Key, B0)
    end).

%% @doc Run Fun with the requests between this node and Node blocked, and
%% leave both nodes blocked or not as they were before.
with_peer_disconnected(Node, Fun) ->
    IsBlocked = fun(Entries) -> Entries /= [] end,
    WasBlocked = IsBlocked(ets:lookup(ar_http, block_peer_connections)),
    WasNodeBlocked = IsBlocked(ar_test_node:remote_call(Node, ets, lookup,
        [ar_http, block_peer_connections])),
    ar_test_node:disconnect_from(Node),
    try
        Fun()
    after
        WasBlocked orelse ar_http:unblock_peer_connections(),
        WasNodeBlocked orelse ar_test_node:remote_call(Node, ar_http,
            unblock_peer_connections, [])
    end.

do_test_binary_block_body_limit(Key, B0) ->
    Peer = ar_test_node:peer_ip(main),
    %% Pin the historical HTTP limit separately from the production constant.
    Limit = 15 * ?MiB,
    %% Format 2 permits each transaction to travel with or without its data.
    %% These sizes let the test choose the wire size after mining determines
    %% the proof and header sizes. A block tag supplies the remaining bytes.
    Unit = 2048,
    Sizes = [Limit - ?MiB | [Unit bsl Bit || Bit <- lists:seq(0, 8)]],
    TXs = [ar_test_node:sign_tx(peer1, Key, #{ last_tx => B0#block.indep_hash,
        data => crypto:strong_rand_bytes(Size) }) || Size <- Sizes],
    lists:foreach(fun(TX) ->
        ar_test_node:assert_post_tx_to_peer(peer1, TX#tx{ data = <<>> }, false)
    end, TXs),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(peer1, TXs)),
    ar_test_node:mine(peer1),
    {ok, [{MinedHash, _, _} | _]} = ar_test_await:node_height(peer1, 1),
    Mined = ar_test_node:remote_call(peer1, ar_block_cache, get,
        [block_cache, MinedHash]),
    ?assertEqual(length(TXs), length(Mined#block.txs)),
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get,
        [[mining, address]]),
    MiningKey = ar_test_node:remote_call(peer1, ar_wallet, load_key,
        [MiningAddr]),
    [Large | Small] = TXs,
    Template = Mined#block{tags = [<<>>]},
    Stripped = [TX#tx{ data = <<>> } || TX <- Mined#block.txs],
    BaseSize = byte_size(ar_serialize:block_to_binary(
        Template#block{txs = Stripped})),
    Remaining = Limit - BaseSize - Large#tx.data_size,
    ?assert(Remaining >= 0 andalso Remaining div Unit < 512),
    Inline = maps:from_list([{TX#tx.id, TX} || TX <- [Large |
        [T || T <- Small, Remaining band T#tx.data_size =/= 0]]]),
    WireTXs = [maps:get(TX#tx.id, Inline, TX) || TX <- Stripped],
    MakeBlock = fun(Extra) ->
        Tag = binary:copy(<<0>>, (Remaining rem Unit) + Extra),
        sign_block(Template#block{txs = WireTXs, tags = [Tag]}, B0, MiningKey)
    end,
    Exact = MakeBlock(0),
    Over = MakeBlock(1),
    ?assertEqual(Limit + 1, byte_size(ar_serialize:block_to_binary(Over))),
    ?assertMatch({ok, {{<<"413">>, _}, _, _, _, _}},
        send_new_block(Peer, Over)),
    ?assertEqual(Limit, byte_size(ar_serialize:block_to_binary(Exact))),
    ?assertMatch({ok, {{<<"200">>, _}, _, <<"OK">>, _, _}},
        send_new_block(Peer, Exact)),
    {ok, [{Tip, _, _} | _]} = ar_test_await:node_height(main, 1),
    ?assertEqual(Exact#block.indep_hash, Tip).

block_announcement_size_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_block_announcement_size/0}.

test_block_announcement_size() ->
    [B0] = ar_weave:init([]),
    ar_test_node:start(B0),
    %% Production allows 1000 transactions. Include both optional fields
    %% and use the 27-byte recall offsets in the endpoint's size calculation.
    RecallByte = 1 bsl (26 * 8),
    Announcement = #block_announcement{
        indep_hash = crypto:strong_rand_bytes(48),
        previous_block = B0#block.indep_hash,
        recall_byte = RecallByte, recall_byte2 = RecallByte,
        solution_hash = crypto:strong_rand_bytes(32),
        tx_prefixes = [<<Index:64>> || Index <- lists:seq(1, 1000)]
    },
    ?assertEqual(8186,
        byte_size(ar_serialize:block_announcement_to_binary(Announcement))),
    ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
        ar_http_iface_client:send_block_announcement(
            ar_test_node:peer_ip(main), Announcement)).

%% ------------------------------------------------------------------------------------------
%% post_2_7_test_
%% ------------------------------------------------------------------------------------------

test_mitm_poa_chunk_tamper_warn({_Key, B, _PrevB}) ->
    %% Verify that, in 2.7, we don't ban a peer if the poa.chunk is tampered with.
    ok = ar_events:subscribe(block),
    assert_not_banned(ar_test_node:peer_ip(main)),
    B2 = B#block{ poa = #poa{ chunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE) } },
    post_block(B2, invalid_first_chunk),
    assert_not_banned(ar_test_node:peer_ip(main)).

test_mitm_poa2_chunk_tamper_warn({Key, B, PrevB}) ->
    %% Verify that, in 2.7, we don't ban a peer if the poa2.chunk is tampered with.
    %% For this test we have to re-sign the block with the new poa2.chunk - but that's just a
    %% test limitation. In the wild the poa2 chunk could be modified without resigning.
    ok = ar_events:subscribe(block),
    assert_not_banned(ar_test_node:peer_ip(main)),
    B2 = sign_block(B#block{
            recall_byte2 = 100000000,
            poa2 = #poa{ chunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE) } }, PrevB, Key),
    post_block(B2, invalid_second_chunk),
    assert_not_banned(ar_test_node:peer_ip(main)).

test_reject_block_invalid_proof_size({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    MaxDataPathSize = 349504,
    MaxTxPathSize = 2176,
    post_block(sign_block(
        B#block{
            poa = #poa{
                tx_path = crypto:strong_rand_bytes(MaxTxPathSize + 1)
            }
        }, PrevB, Key),
        invalid_proof_size),
    post_block(sign_block(
        B#block{
            poa = #poa{
                data_path = crypto:strong_rand_bytes(MaxDataPathSize + 1)
            }
        }, PrevB, Key),
        invalid_proof_size),
    post_block(sign_block(
        B#block{
            poa = #poa{
                chunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE+1)
            }
        }, PrevB, Key),
        invalid_proof_size),
    post_block(sign_block(
        B#block{
            poa2 = #poa{
                tx_path = crypto:strong_rand_bytes(MaxTxPathSize + 1)
            }
        }, PrevB, Key),
        invalid_proof_size),
    post_block(sign_block(
        B#block{
            poa2 = #poa{
                data_path = crypto:strong_rand_bytes(MaxDataPathSize + 1)
            }
        }, PrevB, Key),
        invalid_proof_size),
    post_block(sign_block(
        B#block{
            poa2 = #poa{
                chunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE+1)
            }
        }, PrevB, Key),
        invalid_proof_size).

test_cached_poa({Key, B, PrevB}) ->
    %% Verify that comparing against a cached poa works
    ok = ar_events:subscribe(block),
    B2 = sign_block(B, PrevB, Key),
    post_block(B2, valid),
    B3 = sign_block(B, PrevB, Key),
    post_block(B3, valid).

test_malformed_usd_to_ar_rate({_Key, B, _PrevB}) ->
    assert_malformed_block_rejected(B#block{ usd_to_ar_rate = undefined }).

test_malformed_scheduled_usd_to_ar_rate({_Key, B, _PrevB}) ->
    assert_malformed_block_rejected(B#block{ scheduled_usd_to_ar_rate = undefined }).

assert_malformed_block_rejected(B) ->
    Peer = ar_test_node:peer_ip(main),
    Bin = ar_serialize:block_to_binary(B),
    ?assertMatch({ok, {{<<"400">>, _}, _, <<"Invalid block.">>, _, _}},
            ar_http_iface_client:send_block_binary(Peer, B#block.indep_hash, Bin)).

%% The banning process is asynchronous now so we may have to wait a little until
%% the peer gets banned.
assert_banned(Peer) ->
    case ar_test_await:until(peer_banned,
        fun() ->
            banned == ar_blacklist_middleware:is_peer_banned(Peer)
        end,
        2000
    ) of
        ok ->
            true;
        {error, _} ->
            ?assert(false, "Expected the peer to be banned but the peer was not banned.")
    end.

%% The banning process is asynchronous now so we should wait a little to gain some
%% confidence the peer is not banned.
assert_not_banned(Peer) ->
    timer:sleep(2000),
    ?assertEqual(not_banned, ar_blacklist_middleware:is_peer_banned(Peer)).

test_missing_txids_reported_in_block_order() ->
    %% POST /block2 replies 418 with the identifiers of the transactions
    %% the node does not have. The sender inlines them on retry assuming
    %% they are listed in the order they appear in the block
    %% (ar_bridge:determine_included_transactions/2).
    {_, Pub} = Wallet = ar_wallet:new(),
    [B0] = ar_weave:init([{ar_wallet:to_address(Pub), ?AR(1000), <<>>}]),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:disconnect_from(peer1),
    Anchor = ar_test_node:get_tx_anchor(peer1),
    TXs = [ar_test_node:sign_tx(peer1, Wallet, #{ last_tx => Anchor })
           || _ <- lists:seq(1, 3)],
    lists:foreach(fun(TX) ->
        ar_test_node:assert_post_tx_to_peer(peer1, TX)
    end, TXs),
    ar_test_node:mine(peer1),
    {ok, [{H, _, _} | _]} = ar_test_await:node_height(peer1, 1),
    B = ar_test_node:remote_call(peer1, ar_block_cache, get, [block_cache, H]),
    TXIDs = [TX#tx.id || TX <- B#block.txs],
    ?assertEqual(3, length(TXIDs)),
    {ok, {{<<"418">>, _}, _, Body, _, _}} =
        send_new_block(ar_test_node:peer_ip(main), B#block{ txs = TXIDs }),
    ?assertEqual(TXIDs, [TXID || <<TXID:32/binary>> <= Body]).

test_recall_byte_out_of_bounds() ->
    start_node(),
    {Key, B, PrevB} = reset_node(),
    {Setup, Cleanup} = ar_test_node:mock_all_nodes([
        {arweave_lib_constants, get_recall_range_size,
            fun
                (0) -> ?LEGACY_RECALL_RANGE_SIZE;
                (PackingDifficulty) -> (768 * 1024) div PackingDifficulty
            end}
    ]),
    Mocked = Setup(),
    try
        test_recall_byte_out_of_bounds({Key, B, PrevB})
    after
        Cleanup(Mocked)
    end.

test_recall_byte_out_of_bounds({Key, B, PrevB}) ->
    %% Craft a block whose computed RecallByte exceeds the block index range.
    %%
    %% Uses replica 2.9 packing (packing_difficulty=REPLICA_2_9_PACKING_DIFFICULTY,
    %% replica_format=1). Nonce 32 is the smallest nonce that produces ChunkNumber=1,
    %% pushing the recall byte one DATA_CHUNK_SIZE beyond RecallRangeStart.
    %%
    %% The VDF output field is validated AFTER pre_validate_poa (in
    %% pre_validate_nonce_limiter), so we can vary it freely to brute-force an H0
    %% that produces RecallByte >= WeaveSize.
    %%
    %% We mock get_recall_range_size/1 so that nonce 32 is within the
    %% allowed range (max_nonce = 47) while still producing an out-of-bounds recall byte.
    ok = ar_events:subscribe(block),
    PackingDifficulty = ?REPLICA_2_9_PACKING_DIFFICULTY,
    B29 = B#block{ packing_difficulty = PackingDifficulty, replica_format = 1 },
    WeaveSize = B29#block.weave_size,
    PartitionUpperBound =
        (B29#block.nonce_limiter_info)#nonce_limiter_info.partition_upper_bound,
    Nonce = 32,
    {Output, _H0, Chunk, H1, Preimage} =
        find_oob_output(B29, PrevB, PartitionUpperBound, WeaveSize, Nonce),
    UnpackedChunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE),
    Info = B29#block.nonce_limiter_info,
    B2 = sign_block(B29#block{
        nonce_limiter_info = Info#nonce_limiter_info{ output = Output },
        nonce = Nonce,
        recall_byte = 0,
        recall_byte2 = undefined,
        hash = H1,
        hash_preimage = Preimage,
        chunk_hash = crypto:hash(sha256, Chunk),
        chunk2_hash = undefined,
        unpacked_chunk_hash = crypto:hash(sha256, UnpackedChunk),
        unpacked_chunk2_hash = undefined,
        poa = #poa{ chunk = Chunk, unpacked_chunk = UnpackedChunk },
        poa2 = #poa{}
    }, PrevB, Key),
    Pid = whereis(ar_block_pre_validator),
    MonRef = monitor(process, Pid),
    {ok, {{<<"200">>, _}, _, _, _, _}} =
        send_new_block(ar_test_node:peer_ip(main), B2),
    receive
        {'DOWN', MonRef, process, Pid, Reason} ->
            demonitor(MonRef, [flush]),
            ?assert(false, iolist_to_binary(io_lib:format(
                "ar_block_pre_validator crashed: ~p", [Reason])));
        {event, block, {rejected, invalid_recall_byte, _, _}} ->
            demonitor(MonRef, [flush]),
            ok;
        {event, block, {rejected, UnexpectedReason, _, _}} ->
            demonitor(MonRef, [flush]),
            ?assert(false, iolist_to_binary(io_lib:format(
                "Block rejected for unexpected reason: ~p", [UnexpectedReason])))
    after 10000 ->
        demonitor(MonRef, [flush]),
        ?assert(false, "Timed out waiting for block validation result")
    end.

%% ------------------------------------------------------------------------------------------
%% post_2_6_test_
%% ------------------------------------------------------------------------------------------

test_reject_block_invalid_miner_reward({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ reward = 0 }, PrevB, Key),
    post_block(B2, invalid_reward_history_hash),
    HashRate = ar_difficulty:get_hash_rate_fixed_ratio(B2),
    RewardHistory = tl(B2#block.reward_history),
    Addr = B2#block.reward_addr,
    B3 = sign_block(B2#block{
            reward_history_hash = ar_rewards:reward_history_hash(
                    B2#block.height,
                    PrevB#block.reward_history_hash,
                    [{Addr, HashRate, 0, 1} | RewardHistory])
            }, PrevB, Key),
    post_block(B3, invalid_miner_reward).

test_reject_block_invalid_denomination({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ denomination = 0 }, PrevB, Key),
    post_block(B2, invalid_denomination).

test_reject_block_invalid_kryder_plus_rate_multiplier({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ kryder_plus_rate_multiplier = 0 }, PrevB, Key),
    post_block(B2, invalid_kryder_plus_rate_multiplier).

test_reject_block_invalid_kryder_plus_rate_multiplier_latch({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ kryder_plus_rate_multiplier_latch = 2 }, PrevB, Key),
    post_block(B2, invalid_kryder_plus_rate_multiplier_latch).

test_reject_block_invalid_endowment_pool({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ reward_pool = 2 }, PrevB, Key),
    post_block(B2, invalid_reward_pool).

test_reject_block_invalid_debt_supply({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ debt_supply = 100000000 }, PrevB, Key),
    post_block(B2, invalid_debt_supply).

test_reject_block_invalid_wallet_list({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ wallet_list = crypto:strong_rand_bytes(32) }, PrevB, Key),
    post_block(B2, invalid_wallet_list).

%% ------------------------------------------------------------------------------------------
%% post_2_8_test_
%% ------------------------------------------------------------------------------------------

test_reject_block_invalid_packing_difficulty({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    assert_not_banned(ar_test_node:peer_ip(main)),
    B2 = sign_block(B#block{ unpacked_chunk_hash = <<>>,
            packing_difficulty = 33 }, PrevB, Key),
    post_block(B2, invalid_first_unpacked_chunk),
    assert_not_banned(ar_test_node:peer_ip(main)),
    C = crypto:strong_rand_bytes(262144),
    PackedC = crypto:strong_rand_bytes(262144 div 32),
    UH = crypto:hash(sha256, C),
    H = crypto:hash(sha256, PackedC),
    PoA = B#block.poa,
    B3 = sign_block(B#block{ packing_difficulty = 33,
        poa = PoA#poa{ unpacked_chunk = C, chunk = PackedC }, unpacked_chunk_hash = UH,
                chunk_hash = H }, PrevB, Key),
    post_block(B3, invalid_packing_difficulty),
    assert_banned(ar_test_node:peer_ip(main)).

test_reject_block_invalid_replica_format({Key, B, PrevB}) ->
    ok = ar_events:subscribe(block),
    assert_not_banned(ar_test_node:peer_ip(main)),
    C = crypto:strong_rand_bytes(262144),
    PackedC = crypto:strong_rand_bytes(262144 div 32),
    UH = crypto:hash(sha256, C),
    H = crypto:hash(sha256, PackedC),
    PoA = B#block.poa,
    B2 = sign_block(B#block{ replica_format = 2,
        poa = PoA#poa{ unpacked_chunk = C, chunk = PackedC }, unpacked_chunk_hash = UH,
                chunk_hash = H }, PrevB, Key),
    post_block(B2, invalid_packing_difficulty),
    assert_banned(ar_test_node:peer_ip(main)).

%% ------------------------------------------------------------------------------------------
%% Others tests
%% ------------------------------------------------------------------------------------------

add_external_block_with_invalid_timestamp_test_() ->
    ar_test_node:test_with_all_nodes_mocked([{arweave_lib_constants, height_2_7, fun() -> 0 end}],
        fun test_add_external_block_with_invalid_timestamp/0).

test_add_external_block_with_invalid_timestamp() ->
    start_node(),
    {Key, B, PrevB} = reset_node(),

    %% Expect the timestamp too far from the future to be rejected.
    FutureTimestampTolerance = ?JOIN_CLOCK_TOLERANCE * 2 + ?CLOCK_DRIFT_MAX,
    TooFarFutureTimestamp = os:system_time(second) + FutureTimestampTolerance + 3,
    B2 = sign_block(B#block{ timestamp = TooFarFutureTimestamp }, PrevB, Key),
    ok = ar_events:subscribe(block),
    post_block(B2, invalid_timestamp),
    %% Expect the timestamp from the future within the tolerance interval to be accepted.
    OkFutureTimestamp = os:system_time(second) + FutureTimestampTolerance - 3,
    B3 = sign_block(B#block{ timestamp = OkFutureTimestamp }, PrevB, Key),
    post_block(B3, valid),
    %% Expect the timestamp smaller than the previous timestamp to be rejected
    %% without banning the peer.
    B4 = sign_block(B#block{ timestamp = PrevB#block.timestamp - 1 }, PrevB,
            Key),
    post_block(B4, invalid_timestamp),
    assert_not_banned(ar_test_node:peer_ip(main)),
    B5 = sign_block(B#block{ timestamp = PrevB#block.timestamp }, PrevB, Key),
    post_block(B5, valid).

resigned_solution_prev_block_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_resigned_solution_prev_block/0}.

test_resigned_solution_prev_block() ->
    [B0] = ar_weave:init([], ar_retarget:switch_to_linear_diff(2)),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(peer1),
    {ok, BI} = ar_test_await:node_height(peer1, 1),
    B1 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI)]),
    ok = ar_events:subscribe(block),
    post_block(B1, valid),
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get,
            [[mining, address]]),
    Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    Peer = ar_test_node:peer_ip(main),
    B2 = sign_block(B1#block{ timestamp = B1#block.timestamp + 1 }, B0, Key),
    post_block(B2, valid),
    B3 = sign_block(B1#block{ timestamp = B1#block.timestamp + 2 }, B0, Key),
    H3 = B3#block.indep_hash,
    meck:new(ar_block, [passthrough]),
    meck:expect(ar_block, compute_h0,
        fun(#block{ indep_hash = H }, _PrevB) when H == H3 ->
                crypto:strong_rand_bytes(32);
           (B, PrevB) ->
                meck:passthrough([B, PrevB])
        end),
    try
        post_block(B3, invalid_hash_preimage_relative),
        assert_banned(Peer)
    after
        meck:unload(ar_block)
    end,
    ar_blacklist_middleware:reset(),
    B4 = sign_block(B1#block{ timestamp = B1#block.timestamp + 3 }, B0, Key),
    meck:new(ar_block, [passthrough]),
    meck:expect(ar_block, get_block_bounds,
        fun(_RecallByte, _PrevB) -> {error, invalid_recall_byte} end),
    try
        post_block(B4, invalid_hash_preimage_relative),
        assert_banned(Peer)
    after
        meck:unload(ar_block)
    end,
    ar_blacklist_middleware:reset(),
    B4b = sign_block(B1#block{ timestamp = B1#block.timestamp + 4 }, B0, Key),
    meck:new(ar_block, [passthrough]),
    meck:expect(ar_block, get_block_bounds,
        fun(_RecallByte, _PrevB) ->
                {16#FFFFFFFFFF, 16#FFFFFFFFFF, crypto:strong_rand_bytes(32)}
        end),
    try
        post_block(B4b, invalid_hash_preimage_relative),
        assert_banned(Peer)
    after
        meck:unload(ar_block)
    end,
    ar_blacklist_middleware:reset(),
    B4c = sign_block(B1#block{ timestamp = B1#block.timestamp + 6 }, B0, Key),
    meck:new(ar_block, [passthrough]),
    meck:expect(ar_block, get_block_bounds,
        fun(_RecallByte, _PrevB) -> not_found end),
    try
        post_block(B4c, invalid_hash_preimage_relative),
        assert_banned(Peer)
    after
        meck:unload(ar_block)
    end,
    ar_blacklist_middleware:reset(),
    B5 = sign_block(B1#block{ timestamp = B1#block.timestamp + 5 }, B0, Key),
    H5 = B5#block.indep_hash,
    meck:new(ar_block, [passthrough]),
    meck:expect(ar_block, compute_h0,
        fun(#block{ indep_hash = H }, _PrevB) when H == H5 ->
                crypto:strong_rand_bytes(32);
           (B, PrevB) ->
                meck:passthrough([B, PrevB])
        end),
    meck:new(ar_block_cache, [passthrough]),
    meck:expect(ar_block_cache, rejects_resigned_relative_solution,
        fun(_Height) -> true end),
    try
        post_block(B5, invalid_hash_preimage),
        assert_banned(Peer)
    after
        meck:unload(ar_block_cache),
        meck:unload(ar_block)
    end,
    ar_blacklist_middleware:reset(),
    B6 = sign_block(B1#block{ timestamp = B1#block.timestamp + 7,
            hash = crypto:strong_rand_bytes(32) }, B0, Key),
    H6 = B6#block.indep_hash,
    meck:new(ar_node_utils, [passthrough]),
    meck:expect(ar_node_utils, block_passes_diff_check,
        fun(_SolutionHash, #block{ indep_hash = H }) when H == H6 ->
                false;
           (SolutionHash, B) ->
                meck:passthrough([SolutionHash, B])
        end),
    meck:new(ar_block_cache, [passthrough]),
    meck:expect(ar_block_cache, rejects_resigned_relative_solution,
        fun(_Height) -> true end),
    try
        post_block(B6, invalid_hash_preimage),
        assert_banned(Peer)
    after
        meck:unload(ar_block_cache),
        meck:unload(ar_node_utils)
    end.

resigned_solution_other_proof_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_resigned_solution_other_proof/0}.

test_resigned_solution_other_proof() ->
    [B0] = ar_weave:init([], ar_retarget:switch_to_linear_diff(2)),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(peer1),
    {ok, BI} = ar_test_await:node_height(peer1, 1),
    B1 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI)]),
    ok = ar_events:subscribe(block),
    post_block(B1, valid),
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get,
            [[mining, address]]),
    Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    Peer = ar_test_node:peer_ip(main),
    B2 = sign_block(B1#block{ timestamp = B1#block.timestamp + 1 }, B0, Key),
    post_block(B2, valid),
    %% The node has the solution cached, yet validates the other proof in full.
    PoA = B1#block.poa,
    B3 = sign_block(B1#block{ timestamp = B1#block.timestamp + 2,
            poa = PoA#poa{ data_path = <<>> } }, B0, Key),
    post_block(B3, invalid_poa_relative),
    assert_banned(Peer),
    ar_blacklist_middleware:reset(),
    B4 = sign_block(B1#block{ timestamp = B1#block.timestamp + 3,
            poa = PoA#poa{ data_path = <<>> } }, B0, Key),
    meck:new(ar_block_cache, [passthrough]),
    meck:expect(ar_block_cache, rejects_resigned_relative_solution,
        fun(_Height) -> true end),
    try
        post_block(B4, invalid_poa),
        assert_banned(Peer)
    after
        meck:unload(ar_block_cache)
    end,
    ar_blacklist_middleware:reset(),
    %% A local validation failure drops the block without blaming the peer.
    B5 = sign_block(B1#block{ timestamp = B1#block.timestamp + 4,
            poa = PoA#poa{ data_path = <<>> } }, B0, Key),
    H5 = B5#block.indep_hash,
    meck:new(ar_poa, [passthrough]),
    meck:expect(ar_poa, validate, fun(_Args) -> error end),
    try
        ?assertMatch({ok, {{<<"200">>, _}, _, _, _, _}},
                ar_test_node:send_new_block(Peer, B5)),
        meck:wait(ar_poa, validate, '_', 60_000),
        assert_not_banned(Peer)
    after
        meck:unload(ar_poa)
    end,
    receive
        {event, block, {rejected, Reason, H5, _}} ->
            ?assert(false,
                    io_lib:format("Unexpected rejection: ~p.", [Reason]));
        {event, block, {new, #block{ indep_hash = H5 }, _}} ->
            ?assert(false, "Unexpected acceptance.")
    after 0 ->
        ok
    end.

rejects_invalid_blocks_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_rejects_invalid_blocks/0}.

test_rejects_invalid_blocks() ->
    [B0] = ar_weave:init([], ar_retarget:switch_to_linear_diff(2)),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(peer1),
    {ok, BI} = ar_test_await:node_height(peer1, 1),
    B1 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI)]),
    %% Try to post an invalid block.
    InvalidH = crypto:strong_rand_bytes(48),
    ok = ar_events:subscribe(block),
    post_block(B1#block{ indep_hash = InvalidH }, invalid_hash),
    %% Verify the IP address of self is NOT banned in ar_blacklist_middleware.
    InvalidH2 = crypto:strong_rand_bytes(48),
    post_block(B1#block{ indep_hash = InvalidH2 }, invalid_hash),
    %% The valid block with the ID from the failed attempt can still go through.
    post_block(B1, valid),
    %% Try to post the same block again.
    Peer = ar_test_node:peer_ip(main),
    ?assertMatch({ok, {{<<"208">>, _}, _, _, _, _}}, send_new_block(Peer, B1)),
    %% Correct hash, but invalid signature.
    B2Preimage = B1#block{ signature = <<>> },
    B2 = B2Preimage#block{ indep_hash = ar_block:indep_hash(B2Preimage) },
    post_block(B2, invalid_signature),
    %% Nonce limiter output too far in the future.
    Info1 = B1#block.nonce_limiter_info,
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get, [[mining, address]]),
    Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    B3 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            nonce_limiter_info = Info1#nonce_limiter_info{
                global_step_number = 100000 } }, B0, Key),
    post_block(B3, invalid_nonce_limiter_global_step_number),
    %% Nonce limiter output lower than that of the previous block.
    B4 = sign_block(B1#block{ previous_block = B1#block.indep_hash,
            previous_cumulative_diff = B1#block.cumulative_diff,
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            height = B1#block.height + 1,
            nonce_limiter_info = Info1#nonce_limiter_info{ global_step_number = 1 } },
            B1, Key),
    post_block(B4, invalid_nonce_limiter_global_step_number),
    B1SolutionH = B1#block.hash,
    B1SolutionNum = binary:decode_unsigned(B1SolutionH),
    B5 = sign_block(B1#block{ previous_block = B1#block.indep_hash,
            previous_cumulative_diff = B1#block.cumulative_diff,
            height = B1#block.height + 1,
            hash = binary:encode_unsigned(B1SolutionNum - 1) }, B1, Key),
    post_block(B5, invalid_nonce_limiter_global_step_number),
    %% Correct hash, but invalid PoW.
    InvalidKey = ar_wallet:new(),
    InvalidAddr = ar_wallet:to_address(InvalidKey),
    B6 = sign_block(B1#block{ reward_addr = InvalidAddr,
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            reward_key = element(2, InvalidKey) }, B0, InvalidKey),
    timer:sleep(100 * 2), % ?THROTTLE_BY_IP_INTERVAL_MS * 2
    post_block(B6, [invalid_hash_preimage_relative, invalid_hash_preimage,
            invalid_pow]),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B7 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            %% Also, here it changes the block hash (the previous one would be ignored),
            %% because the poa field does not explicitly go in there (the motivation is to
            %% have a "quick pow" step which is quick to validate and somewhat expensive to
            %% forge).
            hash = crypto:strong_rand_bytes(32),
            poa = (B1#block.poa)#poa{ chunk = <<"a">> } }, B0, Key),
    post_block(B7, invalid_first_chunk),
    B7_1 = sign_block(B7#block{ chunk_hash = crypto:hash(sha256, <<"a">>) }, B0, Key),
    post_block(B7_1, invalid_pow),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B8 = sign_block(B1#block{ last_retarget = 100000 }, B0, Key),
    post_block(B8, invalid_last_retarget),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B9 = sign_block(B1#block{ diff = 100000 }, B0, Key),
    post_block(B9, invalid_difficulty),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B10 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            nonce = 100 }, B0, Key),
    post_block(B10, invalid_nonce),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B11_1 = sign_block(B1#block{ partition_number = 1 }, B0, Key),
    %% We might get invalid_hash_preimage occasionally, because the partition number
    %% changes H0 which changes the solution hash which may happen to be lower than
    %% the difficulty.
    post_block(B11_1, [invalid_resigned_solution_hash,
            invalid_hash_preimage_relative, invalid_hash_preimage]),
    B11 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            partition_number = 1 }, B0, Key),
    post_block(B11, [invalid_partition_number, invalid_hash_preimage_relative,
            invalid_hash_preimage]),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B12 = sign_block(B1#block{
            nonce_limiter_info = (B1#block.nonce_limiter_info)#nonce_limiter_info{
                    last_step_checkpoints = [crypto:strong_rand_bytes(32)] } }, B0, Key),
    %% Reset the node to the genesis block.
    ar_test_node:start(B0),
    ok = ar_events:subscribe(block),
    post_block(B12, invalid_nonce_limiter),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B13 = sign_block(B1#block{ poa = (B1#block.poa)#poa{ data_path = <<>> } }, B0, Key),
    post_block(B13, invalid_poa),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B14 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            nonce_limiter_info = (B1#block.nonce_limiter_info)#nonce_limiter_info{
                    next_seed = crypto:strong_rand_bytes(48) } }, B0, Key),
    post_block(B14, invalid_nonce_limiter_seed_data),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B15 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            nonce_limiter_info = (B1#block.nonce_limiter_info)#nonce_limiter_info{
                    partition_upper_bound = 10000000 } }, B0, Key),
    post_block(B15, invalid_nonce_limiter_seed_data),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset(),
    B16 = sign_block(B1#block{
            %% Change the solution hash so that the validator does not go down
            %% the comparing the resigned solution with the cached solution path.
            hash = crypto:strong_rand_bytes(32),
            nonce_limiter_info = (B1#block.nonce_limiter_info)#nonce_limiter_info{
                    next_partition_upper_bound = 10000000 } }, B0, Key),
    post_block(B16, invalid_nonce_limiter_seed_data),
    assert_banned(Peer),
    ?assertMatch({ok, {{<<"403">>, _}, _,
            <<"IP address blocked due to previous request.">>, _, _}},
            send_new_block(Peer, B1#block{ indep_hash = crypto:strong_rand_bytes(48) })),
    ar_blacklist_middleware:reset().

rejects_blocks_with_invalid_double_signing_proof_test_() ->
    test_with_all_nodes_mocked([{arweave_lib_constants, height_2_9, fun() -> 0 end}],
        fun test_reject_block_invalid_double_signing_proof/0).

rejects_blocks_with_small_rsa_keys_test_() ->
    {timeout, ?TEST_NODE_TIMEOUT, fun test_rejects_blocks_with_small_rsa_keys/0}.

test_rejects_blocks_with_small_rsa_keys() ->
    [B0] = ar_weave:init(),
    ar_test_node:start(B0),
    ok = ar_events:subscribe(block),
    ar_test_node:mine(main),
    {ok, BI} = ar_test_await:node_height(main, 1),
    B1 = ar_test_await:block_stored(hd(BI)),
    Key2 = ar_test_node:new_custom_size_rsa_wallet(512), % normal 512-byte key
    B2 = sign_block(B1, B0, Key2),
    post_block(B2, invalid_resigned_solution_hash), % because reward_addr changed
    Key3 = ar_test_node:new_custom_size_rsa_wallet(66), % 66-byte key
    B3 = sign_block(B1, B0, Key3),
    post_block(B3, invalid_signature),
    Key4 = ar_test_node:new_custom_size_rsa_wallet(511),
    B4 = sign_block(B1, B0, Key4),
    post_block(B4, invalid_signature).

test_reject_block_invalid_double_signing_proof() ->
    [test_reject_block_invalid_double_signing_proof(KeyType)
        || KeyType <- [?RSA_KEY_TYPE, ?ECDSA_KEY_TYPE]].

test_reject_block_invalid_double_signing_proof(KeyType) ->
    ?debugFmt("KeyType: ~p~n", [KeyType]),
    FullKey = ar_test_node:remote_call(peer1, ar_wallet, new_keyfile, [KeyType]),
    MiningAddr = ar_wallet:to_address(FullKey),
    Key0 = ar_wallet:new(),
    Addr0 = ar_wallet:to_address(Key0),
    [B0] = ar_weave:init([{Addr0, ?AR(1000), <<>>}], ar_retarget:switch_to_linear_diff(2)),
    ?debugFmt("Genesis address: ~s, initial balance: ~B AR.~n", [arweave_lib_util:encode(Addr0), 1000]),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0, MiningAddr),
    ar_test_node:disconnect_from(peer1),
    ok = ar_events:subscribe(block),
    {Priv, _} = Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    TX0 = ar_test_node:sign_tx(Key0, #{ target => ar_wallet:to_address(Key), quantity => ?AR(10) }),
    ar_test_node:assert_post_tx_to_peer(peer1, TX0),
    ar_test_node:assert_post_tx_to_peer(main, TX0),
    ar_test_node:mine(peer1),
    {ok, BI} = ar_test_await:node_height(peer1, 1),
    B1 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI)]),
    Random512 = crypto:strong_rand_bytes(512),
    Random64 = crypto:strong_rand_bytes(64),
    InvalidProof = {Random512, Random512, 2, 1, Random64, Random512, 3, 2, Random64},
    B2 = sign_block(B1#block{ double_signing_proof = InvalidProof }, B0, Key),
    post_block(B2, invalid_double_signing_proof_same_signature),
    Random512_2 = crypto:strong_rand_bytes(512),
    InvalidProof_2 = {Random512, Random512, 2, 1, Random64, Random512_2, 3, 2, Random64},
    B2_2 = sign_block(B1#block{ double_signing_proof = InvalidProof_2 }, B0, Key),
    post_block(B2_2, invalid_double_signing_proof_cdiff),
    CDiff = B1#block.cumulative_diff,
    PrevCDiff = B0#block.cumulative_diff,
    SignedH = ar_block:generate_signed_hash(B1),
    Preimage1 = << (B0#block.hash)/binary, SignedH/binary >>,
    Preimage2 = << (B0#block.hash)/binary, (crypto:strong_rand_bytes(32))/binary >>,
    SignaturePreimage = ar_block:get_block_signature_preimage(CDiff, PrevCDiff,
            Preimage2, 0),
    Signature2 = ar_wallet:sign(Priv, SignaturePreimage),
    %% We cannot ban ourselves.
    InvalidProof2 = {element(3, Priv), B1#block.signature, CDiff, PrevCDiff, Preimage1,
            Signature2, CDiff, PrevCDiff, Preimage2},
    B3 = sign_block(B1#block{ double_signing_proof = InvalidProof2 }, B0, Key),
    post_block(B3, invalid_double_signing_proof_same_address),
    ar_test_node:mine(peer1),
    {ok, BI2} = ar_test_await:node_height(peer1, 2),
    MainMiningAddr = arweave_config:get([mining, address]),
    Key2 = element(1, ar_wallet:load_key(MainMiningAddr)),
    Preimage3 = << (B0#block.hash)/binary, (crypto:strong_rand_bytes(32))/binary >>,
    Preimage4 = << (B0#block.hash)/binary, (crypto:strong_rand_bytes(32))/binary >>,
    SignaturePreimage3 = ar_block:get_block_signature_preimage(CDiff, PrevCDiff,
            Preimage3, 0),
    SignaturePreimage4 = ar_block:get_block_signature_preimage(CDiff, PrevCDiff,
            Preimage4, 0),
    Signature3 = ar_wallet:sign(Key2, SignaturePreimage3),
    Signature4 = ar_wallet:sign(Key2, SignaturePreimage4),
    %% The account address is not in the reward history.
    InvalidProof3 = {element(3, Key2), Signature3, CDiff, PrevCDiff, Preimage3,
            Signature4, CDiff, PrevCDiff, Preimage4},
    B5 = sign_block(B1#block{ double_signing_proof = InvalidProof3 }, B0, Key),
    post_block(B5, invalid_double_signing_proof_not_in_reward_history),
    B6 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [lists:nth(2, BI2)]),
    B7 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI2)]),
    %% ECDSA signatures are deterministic - we add a new tag to get a new signature here.
    B7_2 = sign_block(B7#block{ tags = [<<"new_tag">>] }, B6, Key),
    post_block(B6, valid),
    %% Wait until B6 is cached: its new-block event can arrive before
    %% pre-validation of the child can find it as the previous block.
    wait_until_block_shadow_cached(B6#block.indep_hash),
    post_block(B7, valid),
    post_block(B7_2, valid),
    %% Wait until the node records conflicting proofs.
    ok = ar_test_await:until(double_signing_proofs_recorded,
        fun() ->
            map_size(maps:get(double_signing_proofs,
                    sys:get_state(ar_node_worker), #{})) > 0
        end,
        30000
    ),
    ar_test_node:connect_to_peer(peer1),
    ar_test_node:mine(),
    {ok, BI3} = ar_test_await:node_height(peer1, 3),
    B8 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI3)]),
    ?assertNotEqual(undefined, B8#block.double_signing_proof),
    RewardAddr = B8#block.reward_addr,
    BannedAddr = ar_wallet:to_address(Key),
    Accounts = ar_account_tree:get(B8#block.wallet_list, [BannedAddr, RewardAddr]),
    ?assertMatch(#{ BannedAddr := {_, _, 1, false}, RewardAddr := {_, _} }, Accounts),
    %% The banned address may still use their accounts for transfers/uploads.
    Key3 = ar_wallet:new(),
    Target = ar_wallet:to_address(Key3),
    TX1 = ar_test_node:sign_tx(FullKey, #{ last_tx => <<>>, quantity => 1, target => Target }),
    TX2 = ar_test_node:sign_tx(FullKey, #{ last_tx => ar_test_node:get_tx_anchor(peer1), data => <<"a">> }),
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, [TX1, TX2]),
    ar_test_node:mine(),
    {ok, BI4} = ar_test_await:node_height(peer1, 4),
    B9 = ar_test_node:remote_call(peer1, ar_test_await, block_stored, [hd(BI4)]),
    Accounts2 = ar_account_tree:get(B9#block.wallet_list, [BannedAddr, Target]),
    TXID = TX2#tx.id,
    ?assertEqual(2, length(B9#block.txs)),
    ?assertMatch(#{ Target := {1, <<>>}, BannedAddr := {_, TXID, 1, false} }, Accounts2).

send_block2_test_() ->
    test_with_all_nodes_mocked([{arweave_lib_constants, height_2_6, fun() -> 0 end}],
        fun() -> test_send_block2() end).

test_send_block2() ->
    {_, Pub} = Wallet = ar_wallet:new(),
    [B0] = ar_weave:init([{ar_wallet:to_address(Pub), ?AR(100), <<>>}]),
    MainWallet = ar_wallet:new_keyfile(),
    MainAddress = ar_wallet:to_address(MainWallet),
    PeerWallet = ar_test_node:remote_call(peer1, ar_wallet, new_keyfile, []),
    PeerAddress = ar_wallet:to_address(PeerWallet),
    ar_test_node:start(B0, MainAddress),
    ar_test_node:start_peer(peer1, B0, PeerAddress),
    ar_test_node:disconnect_from(peer1),
    TXs = [ar_test_node:sign_tx(Wallet, #{ last_tx => ar_test_node:get_tx_anchor(peer1) }) || _ <- lists:seq(1, 10)],
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, TXs),
    ar_test_node:mine(),
    {ok, [{H, _, _}, _]} = ar_test_await:node_height(main, 1),
    B = ar_test_await:block_stored(H),
    TXs2 = sort_txs_by_block_order(TXs, B),
    EverySecondTX = element(2, lists:foldl(fun(TX, {N, Acc}) when N rem 2 /= 0 ->
            {N + 1, [TX | Acc]}; (_TX, {N, Acc}) -> {N + 1, Acc} end, {0, []}, TXs2)),
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(peer1, TX) end, EverySecondTX),
    Announcement = #block_announcement{ indep_hash = B#block.indep_hash,
            previous_block = B0#block.indep_hash,
            tx_prefixes = [binary:part(TX#tx.id, 0, 8) || TX <- TXs2] },
    {ok, {{<<"200">>, _}, _, Body, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(Announcement) }),
    Response = ar_serialize:binary_to_block_announcement_response(Body),
    ?assertEqual({ok, #block_announcement_response{ missing_chunk = true,
            missing_tx_indices = [0, 2, 4, 6, 8] }}, Response),
    Announcement2 = Announcement#block_announcement{ recall_byte = 0 },
    {ok, {{<<"200">>, _}, _, Body2, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(Announcement2) }),
    Response2 = ar_serialize:binary_to_block_announcement_response(Body2),
    %% We always report missing chunk currently.
    ?assertEqual({ok, #block_announcement_response{ missing_chunk = true,
            missing_tx_indices = [0, 2, 4, 6, 8] }}, Response2),
    Announcement3 = Announcement#block_announcement{ recall_byte = 100000000000000 },
    {ok, {{<<"200">>, _}, _, Body, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(Announcement3) }),
    {ok, {{<<"418">>, _}, _, Body3, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block2",
            body => ar_serialize:block_to_binary(B) }),
    ?assertEqual(iolist_to_binary([TXID || #tx{ id = TXID } <- TXs2 -- EverySecondTX]),
            Body3),
    B2 = B#block{ txs = [lists:nth(1, TXs2) | tl(B#block.txs)] },
    {ok, {{<<"418">>, _}, _, Body4, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block2",
            body => ar_serialize:block_to_binary(B2) }),
    ?assertEqual(iolist_to_binary([TXID
            || #tx{ id = TXID } <- (TXs2 -- EverySecondTX) -- [lists:nth(1, TXs2)]]), Body4),
    TXs3 = [ar_test_node:sign_tx(main, Wallet, #{ last_tx => ar_test_node:get_tx_anchor(peer1),
            data => crypto:strong_rand_bytes(10 * 1024) }) || _ <- lists:seq(1, 10)],
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, TXs3),
    ar_test_node:mine(),
    {ok, [{H2, _, _}, _, _]} = ar_test_await:node_height(main, 2),
    {ok, {{<<"412">>, _}, _, <<>>, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(#block_announcement{
                    indep_hash = H2, previous_block = B#block.indep_hash }) }),
    BTXs = ar_storage:read_tx(B#block.txs),
    B3 = B#block{ txs = BTXs },
    {ok, {{<<"200">>, _}, _, <<"OK">>, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block2",
            body => ar_serialize:block_to_binary(B3) }),
    {ok, {{<<"200">>, _}, _, SerializedB, _, _}} = ar_http:req(#{ method => get,
            peer => ar_test_node:peer_ip(main), path => "/block2/height/1" }),
    ?assertEqual({ok, B}, ar_serialize:binary_to_block(SerializedB)),
    Map = element(2, lists:foldl(fun(TX, {N, M}) -> {N + 1, maps:put(TX#tx.id, N, M)} end,
            {0, #{}}, TXs2)),
    {ok, {{<<"200">>, _}, _, Serialized2B, _, _}} = ar_http:req(#{ method => get,
            peer => ar_test_node:peer_ip(main), path => "/block2/height/1",
            body => << 1:1, 0:(8 * 125 - 1) >> }),
    ?assertEqual({ok, B#block{ txs = [case maps:get(TX#tx.id, Map) == 0 of true -> TX;
            _ -> TX#tx.id end || TX <- BTXs] }}, ar_serialize:binary_to_block(Serialized2B)),
    {ok, {{<<"200">>, _}, _, Serialized2B, _, _}} = ar_http:req(#{ method => get,
            peer => ar_test_node:peer_ip(main), path => "/block2/height/1",
            body => << 1:1, 0:7 >> }),
    {ok, {{<<"200">>, _}, _, Serialized3B, _, _}} = ar_http:req(#{ method => get,
            peer => ar_test_node:peer_ip(main), path => "/block2/height/1",
            body => << 0:1, 1:1, 0:1, 1:1, 0:4 >> }),
    ?assertEqual({ok, B#block{ txs = [case lists:member(maps:get(TX#tx.id, Map), [1, 3]) of
            true -> TX; _ -> TX#tx.id end || TX <- BTXs] }},
                    ar_serialize:binary_to_block(Serialized3B)),
    B4 = ar_test_await:block_stored(H2, true),
    timer:sleep(500),
    {ok, {{<<"200">>, _}, _, <<"OK">>, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block2",
            body => ar_serialize:block_to_binary(B4) }),
    ar_test_node:connect_to_peer(peer1),
    lists:foreach(
        fun(Height) ->
            ar_test_node:mine(),
            ?assertMatch({ok, _}, ar_test_await:node_height(peer1, Height))
        end,
        lists:seq(3, 3 + ?SEARCH_SPACE_UPPER_BOUND_DEPTH)
    ),
    B5 = ar_test_await:block_stored(ar_node:get_current_block_hash()),
    {ok, {{<<"208">>, _}, _, _, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(#block_announcement{
                    indep_hash = B5#block.indep_hash,
                    previous_block = B5#block.previous_block }) }),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(),
    {ok, [_ | _]} = ar_test_await:node_height(main, 3 + ?SEARCH_SPACE_UPPER_BOUND_DEPTH + 1),
    B6 = ar_test_await:block_stored(ar_node:get_current_block_hash()),
    {ok, {{<<"200">>, _}, _, Body5, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(#block_announcement{
                    indep_hash = B6#block.indep_hash,
                    previous_block = B6#block.previous_block,
                    recall_byte = 0 }) }),
    %% We always report missing chunk currently.
    ?assertEqual({ok, #block_announcement_response{ missing_chunk = true,
            missing_tx_indices = [] }},
            ar_serialize:binary_to_block_announcement_response(Body5)),
    {ok, {{<<"200">>, _}, _, Body6, _, _}} = ar_http:req(#{ method => post,
            peer => ar_test_node:peer_ip(peer1), path => "/block_announcement",
            body => ar_serialize:block_announcement_to_binary(#block_announcement{
                    indep_hash = B6#block.indep_hash,
                    previous_block = B6#block.previous_block,
                    recall_byte = 1024 }) }),
    %% We always report missing chunk currently.
    ?assertEqual({ok, #block_announcement_response{ missing_chunk = true,
            missing_tx_indices = [] }},
            ar_serialize:binary_to_block_announcement_response(Body6)).

resigned_solution_test_() ->
    test_with_all_nodes_mocked([{arweave_lib_constants, height_2_6, fun() -> 0 end}],
        fun() -> test_resigned_solution() end).

test_resigned_solution() ->
    [B0] = ar_weave:init(),
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:connect_to_peer(peer1),
    ar_test_node:mine(peer1),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    ar_test_node:disconnect_from(peer1),
    ar_test_node:mine(peer1),
    B = ar_node:get_current_block(),
    MiningAddr = ar_test_node:remote_call(peer1, arweave_config, get, [[mining, address]]),
    Key = ar_test_node:remote_call(peer1, ar_wallet, load_key, [MiningAddr]),
    ok = ar_events:subscribe(block),
    B2 = sign_block(B#block{ tags = [<<"tag1">>] }, B0, Key),
    post_block(B2, [valid]),
    B3 = sign_block(B#block{ tags = [<<"tag2">>] }, B0, Key),
    post_block(B3, [valid]),
    %% A resigned solution keeps the VDF difficulty.
    Info = B#block.nonce_limiter_info,
    OtherVDFB = sign_block(B#block{ tags = [<<"tag3">>],
            nonce_limiter_info = Info#nonce_limiter_info{
                vdf_difficulty = Info#nonce_limiter_info.vdf_difficulty + 1 } },
            B0, Key),
    post_block(OtherVDFB, invalid_resigned_solution_hash),
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, 2)),
    B4 = ar_test_node:remote_call(peer1, ar_node, get_current_block, []),
    ?assertEqual(B#block.indep_hash, B4#block.previous_block),
    B2H = B2#block.indep_hash,
    ?assertNotEqual(B2#block.indep_hash, B4#block.previous_block),
    PrevStepNumber = ar_block:vdf_step_number(B),
    PrevInterval = PrevStepNumber div ar_nonce_limiter:get_reset_frequency(),
    Info4 = B4#block.nonce_limiter_info,
    StepNumber = Info4#nonce_limiter_info.global_step_number,
    Interval = StepNumber div ar_nonce_limiter:get_reset_frequency(),
    B5 =
        case Interval == PrevInterval of
            true ->
                sign_block(B4#block{
                        hash_list_merkle = ar_block:compute_hash_list_merkle(B2),
                        previous_block = B2H }, B2, Key);
            false ->
                sign_block(B4#block{ previous_block = B2H,
                        hash_list_merkle = ar_block:compute_hash_list_merkle(B2),
                        nonce_limiter_info = Info4#nonce_limiter_info{ next_seed = B2H } },
                        B2, Key)
        end,
    B5H = B5#block.indep_hash,
    post_block(B5, [valid]),
    {ok, [{B5H, _, _}, {B2H, _, _}, _]} = ar_test_await:node_height(main, 2),
    ar_test_node:mine(),
    {ok, [{B6H, _, _}, _, _, _]} = ar_test_await:node_height(main, 3),
    ar_test_node:connect_to_peer(peer1),
    {ok, [{B6H, _, _}, {B5H, _, _}, {B2H, _, _}, _]} = ar_test_await:node_height(peer1, 3).

%% ------------------------------------------------------------------------------------------
%% Helper functions
%% ------------------------------------------------------------------------------------------

sort_txs_by_block_order(TXs, B) ->
    TXByID = lists:foldl(fun(TX, Acc) -> maps:put(tx_id(TX), TX, Acc) end, #{}, TXs),
    lists:foldr(fun(TX, Acc) -> [maps:get(tx_id(TX), TXByID) | Acc] end, [], B#block.txs).

tx_id(#tx{ id = ID }) ->
    ID;
tx_id(ID) ->
    ID.

height(Node) ->
    ar_test_node:remote_call(Node, ar_node, get_height, []).

wait_until_block_shadow_cached(H) ->
    ok = ar_test_await:until(block_shadow_cached,
        fun() -> ar_node:get_block_shadow_from_cache(H) =/= not_found end).

find_oob_output(B, PrevB, PartitionUpperBound, WeaveSize, Nonce) ->
    find_oob_output(B, PrevB, PartitionUpperBound, WeaveSize, Nonce, 1).

find_oob_output(B, PrevB, PartitionUpperBound, WeaveSize, Nonce, Attempt) ->
    Output = crypto:strong_rand_bytes(32),
    Seed = (PrevB#block.nonce_limiter_info)#nonce_limiter_info.seed,
    H0 = ar_block:compute_h0(Output, B#block.partition_number, Seed,
        B#block.reward_addr, B#block.packing_difficulty),
    {RecallRange1Start, _} = ar_block:get_recall_range(H0,
        B#block.partition_number, PartitionUpperBound),
    RecallByte = ar_block:get_recall_byte(RecallRange1Start, Nonce,
        B#block.packing_difficulty),
    Chunk = crypto:strong_rand_bytes(?DATA_CHUNK_SIZE),
    {H1, Preimage} = ar_block:compute_h1(H0, Nonce, Chunk),
    SolutionHash = ar_block:compute_solution_h(H0, Preimage),
    DiffPair = ar_difficulty:diff_pair(B),
    PassesDiff = ar_node_utils:passes_diff_check(
        SolutionHash, true, DiffPair, B#block.packing_difficulty),
    ?debugFmt("find_oob_output attempt ~B: partition_number=~B "
        "partition_upper_bound=~B weave_size=~B "
        "recall_range1_start=~B recall_byte=~B nonce=~B "
        "passes_diff=~p (need >= ~B)~n",
        [Attempt, B#block.partition_number, PartitionUpperBound,
         WeaveSize, RecallRange1Start, RecallByte, Nonce,
         PassesDiff, WeaveSize]),
    case RecallByte >= WeaveSize andalso PassesDiff of
        true ->
            {Output, H0, Chunk, H1, Preimage};
        false ->
            find_oob_output(B, PrevB, PartitionUpperBound, WeaveSize, Nonce, Attempt + 1)
    end.
