-module(ar_http_iface_tests).
-test_peers([peer1]).

-include_lib("arweave/include/ar.hrl").
-include_lib("arweave_config/include/arweave_config.hrl").
-include_lib("eunit/include/eunit.hrl").

start_node() ->
    %% Starting a node is slow so we'll run it once for the whole test module
    Wallet1 = {_, Pub1} = ar_wallet:new(),
    Wallet2 = {_, Pub2} = ar_wallet:new(),
    %% This wallet is never spent from or deposited to, so the balance is predictable
    StaticWallet = {_, Pub3} = ar_wallet:new(),
    [B0] = ar_weave:init([
        {ar_wallet:to_address(Pub1), ?AR(10000), <<>>},
        {ar_wallet:to_address(Pub2), ?AR(10000), <<>>},
        {ar_wallet:to_address(Pub3), ?AR(10), <<"TEST_ID">>}
    ], 0), %% Set difficulty to 0 to speed up tests
    ar_test_node:start(B0),
    ar_test_node:start_peer(peer1, B0),
    ar_test_node:connect_to_peer(peer1),
    {B0, Wallet1, Wallet2, StaticWallet}.

reset_node() ->
    ar_blacklist_middleware:reset(),
    arweave_limiter_sup:reset_all(),
    arweave_throttling_sup:reset_all(),
    ar_test_node:remote_call(peer1, ar_blacklist_middleware, reset, []),
    ar_test_node:connect_to_peer(peer1).

setup_all_batch() ->
    %% Never retarget the difficulty - this ensures the tests are always
    %% run against difficulty 0. Because of this we also have to hardcode
    %% the TX fee, otherwise it can jump pretty high.
    {Setup, Cleanup} = ar_test_node:mock_all_nodes([
        {ar_retarget, is_retarget_height, fun(_Height) -> false end},
        {ar_retarget, is_retarget_block, fun(_Block) -> false end},
        {ar_tx, get_tx_fee, fun(_Args) -> ?AR(1) end}
        ]),
    Functions = Setup(),
    GenesisData = start_node(),
    {GenesisData, {Cleanup, Functions}}.

cleanup_all_batch({_GenesisData, {Cleanup, Functions}}) ->
    Cleanup(Functions).

test_register(TestFun, Fixture) ->
    {timeout, 120, {with, Fixture, [TestFun]}}.

%% -------------------------------------------------------------------
%% The spammer tests must run first. All the other tests will call
%% ar_blacklist_middleware:reset() periodically and this will restart
%% the 30-second throttle counter using timer:apply_after(30000, ...).
%% However since most tests are less than 30 seconds, we end up with
%% several pending timer:apply_after that can hit, and reset the
%% throttle counter at any moment. This has caused these spammer tests
%% to fail randomly in the past depending on whether or not the
%% throttle counter was reset before the test finished.
%% -------------------------------------------------------------------

%% @doc Test that nodes sending too many requests are temporarily blocked: (a) GET.
node_blacklisting_get_spammer_test_() ->
    {timeout, 30, fun test_node_blacklisting_get_spammer/0}.

% @doc Test that nodes sending too many requests are temporarily blocked: (b) POST.
node_blacklisting_post_spammer_test_() ->
    {timeout, 30, fun test_node_blacklisting_post_spammer/0}.

batch_test_() ->
    {setup, fun setup_all_batch/0, fun cleanup_all_batch/1,
        fun ({GenesisData, _MockData}) ->
            {foreach, fun reset_node/0, [
                %% ---------------------------------------------------------
                %% The following tests must be run at a block height of 0.
                %% ---------------------------------------------------------
                test_register(fun test_get_total_supply/1, GenesisData),
                test_register(fun test_get_current_block/1, GenesisData),
                test_register(fun test_get_height/1, GenesisData),
                %% ---------------------------------------------------------
                %% The following tests are read-only and will not modify
                %% state. They assume that the blockchain state
                %% is fixed (and set by start_node and test_get_height).
                %% ---------------------------------------------------------
                test_register(fun test_get_wallet_list_in_chunks/1, GenesisData),
                test_register(fun test_get_info/1, GenesisData),
                test_register(fun test_get_last_tx_single/1, GenesisData),
                test_register(fun test_get_block_by_hash/1, GenesisData),
                test_register(fun test_get_block_by_height/1, GenesisData),
                test_register(fun test_get_non_existent_block/1, GenesisData),
                test_register(fun test_price_endpoints/1, GenesisData),
                %% ---------------------------------------------------------
                %% The following tests are *not* read-only and may modify
                %% state. They can *not* assume a fixed blockchain state.
                %% ---------------------------------------------------------
                test_register(fun test_addresses_with_checksum/1, GenesisData),
                test_register(fun test_single_regossip/1, GenesisData),
                test_register(fun test_get_balance/1, GenesisData),
                test_register(fun test_get_format_2_tx/1, GenesisData),
                test_register(fun test_add_external_tx_with_tags/1, GenesisData),
                test_register(fun test_find_external_tx/1, GenesisData),
                test_register(fun test_add_tx_and_get_last/1, GenesisData),
                test_register(fun test_get_subfields_of_tx/1, GenesisData),
                test_register(fun test_tx_field_semaphores/1, GenesisData),
                test_register(fun test_get_ecdsa_owner_of_tx/1, GenesisData),
                test_register(fun test_get_pending_tx/1, GenesisData),
                test_register(fun test_get_tx_body/1, GenesisData),
                test_register(fun test_get_tx_status/1, GenesisData),
                test_register(fun test_post_unsigned_tx/1, GenesisData),
                test_register(fun test_get_error_of_data_limit/1, GenesisData),
                test_register(fun test_send_missing_tx_with_the_block/1, GenesisData),
                test_register(
                    fun test_fallback_to_block_endpoint_if_cannot_send_tx/1, GenesisData),
                test_register(fun test_get_recent_hash_list_diff/1, GenesisData),
                test_register(fun test_get_total_supply/1, GenesisData)
            ]}
        end
    }.

%% @doc Check that we can qickly get the local time from the peer.
get_time_test() ->
    Now = os:system_time(second),
    {ok, {Min, Max}} = ar_http_iface_client:get_time(ar_test_node:peer_ip(main), 10 * 1000),
    ?assert(Min < Now),
    ?assert(Now < Max).

test_addresses_with_checksum({_, Wallet1, {_, Pub2}, _}) ->
    LocalHeight = ar_node:get_height(),
    RemoteHeight = height(peer1),
    Address19 = crypto:strong_rand_bytes(19),
    Address65 = crypto:strong_rand_bytes(65),
    Address20 = crypto:strong_rand_bytes(20),
    Address32 = ar_wallet:to_address(Pub2),
    TX = ar_test_node:sign_tx(Wallet1, #{ last_tx => ar_test_node:get_tx_anchor(peer1) }),
    {JSON} = ar_serialize:tx_to_json_struct(TX),
    JSON2 = proplists:delete(<<"target">>, JSON),
    TX2 = ar_test_node:sign_tx(Wallet1, #{ last_tx => ar_test_node:get_tx_anchor(peer1), target => Address32 }),
    {JSON3} = ar_serialize:tx_to_json_struct(TX2),
    InvalidPayloads = [
        [{<<"target">>, <<":">>} | JSON2],
        [{<<"target">>, << <<":">>/binary, (arweave_lib_util:encode(<< 0:32 >>))/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address19))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< (erlang:crc32(Address19)):32 >> ))/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address65))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< (erlang:crc32(Address65)):32 >>))/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address32))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< 0:32 >>))/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address20))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< 1:32 >>))/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address32))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< (erlang:crc32(Address32)):32 >>))/binary,
                <<":">>/binary >>} | JSON2],
        [{<<"target">>, << (arweave_lib_util:encode(Address32))/binary, <<":">>/binary >>} | JSON3]
    ],
    lists:foreach(
        fun(Struct) ->
            Payload = ar_serialize:jsonify({Struct}),
            ?assertMatch({ok, {{<<"400">>, _}, _, <<"Invalid JSON.">>, _, _}},
                    ar_test_node:post_tx_json(main, Payload))
        end,
        InvalidPayloads
    ),
    ValidPayloads = [
        [{<<"target">>, << (arweave_lib_util:encode(Address32))/binary, <<":">>/binary,
                (arweave_lib_util:encode(<< (erlang:crc32(Address32)):32 >>))/binary >>} | JSON3],
        JSON
    ],
    lists:foreach(
        fun(Struct) ->
            Payload = ar_serialize:jsonify({Struct}),
            ?assertMatch({ok, {{<<"200">>, _}, _, <<"OK">>, _, _}},
                    ar_test_node:post_tx_json(main, Payload))
        end,
        ValidPayloads
    ),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX, TX2])),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(peer1, [TX, TX2])),
    ar_test_node:mine(),
    {ok, [{H, _, _} | _]} = ar_test_await:node_height(main, LocalHeight + 1),
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, RemoteHeight + 1)),
    B = ar_test_await:block_stored(H, true),
    ChecksumAddr = <<
        (arweave_lib_util:encode(Address32))/binary, <<":">>/binary,
        (arweave_lib_util:encode(<< (erlang:crc32(Address32)):32 >>))/binary
    >>,
    ?assertEqual(2, length(B#block.txs)),
    Balance = get_balance(arweave_lib_util:encode(Address32)),
    ?assertEqual(Balance, get_balance(ChecksumAddr)),
    LastTX = get_last_tx(arweave_lib_util:encode(Address32)),
    ?assertEqual(LastTX, get_last_tx(ChecksumAddr)),
    Price = get_price(arweave_lib_util:encode(Address32)),
    ?assertEqual(Price, get_price(ChecksumAddr)),
    ServeTXTarget = maps:get(<<"target">>, jiffy:decode(get_tx(TX2#tx.id), [return_maps])),
    ?assertEqual(arweave_lib_util:encode(TX2#tx.target), ServeTXTarget).

get_balance(EncodedAddr) ->
    Peer = ar_test_node:peer_ip(main),
    {_, _, _, _, Port} = Peer,
    {ok, {{<<"200">>, _}, _, Reply, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => "/wallet/" ++ binary_to_list(EncodedAddr) ++ "/balance",
            headers => [{<<"x-p2p-port">>, integer_to_binary(Port)}]
        }),
    binary_to_integer(Reply).

get_last_tx(EncodedAddr) ->
    Peer = ar_test_node:peer_ip(main),
    {_, _, _, _, Port} = Peer,
    {ok, {{<<"200">>, _}, _, Reply, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => "/wallet/" ++ binary_to_list(EncodedAddr) ++ "/last_tx",
            headers => [{<<"x-p2p-port">>, integer_to_binary(Port)}]
        }),
    Reply.

get_price(EncodedAddr) ->
    Peer = ar_test_node:peer_ip(main),
    {_, _, _, _, Port} = Peer,
    {ok, {{<<"200">>, _}, _, Reply, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => "/price/0/" ++ binary_to_list(EncodedAddr),
            headers => [{<<"x-p2p-port">>, integer_to_binary(Port)}]
        }),
    binary_to_integer(Reply).

test_price_endpoints({_B0, _Wallet1, _Wallet2, {_, StaticPub}}) ->
    Peer = ar_test_node:peer_ip(main),
    Addr = binary_to_list(
        arweave_lib_util:encode(ar_wallet:to_address(StaticPub))),
    ExpectedFee = ?AR(1),
    ExpectedDenomination = 1,
    assert_price_endpoint(Peer, "/price/100", [], binary,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/price/100/" ++ Addr, [], binary,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/price/100",
        [{<<"accept">>, <<"application/json">>}], json,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/price/100/" ++ Addr,
        [{<<"accept">>, <<"application/json">>}], json,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/price2/100", [], json,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/price2/100/" ++ Addr, [], json,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/optimistic_price/100", [], json,
        ExpectedFee, ExpectedDenomination),
    assert_price_endpoint(Peer, "/optimistic_price/100/" ++ Addr, [], json,
        ExpectedFee, ExpectedDenomination).

assert_price_endpoint(Peer, Path, Headers, binary, ExpectedFee, ExpectedDenomination) ->
    {ok, {{<<"200">>, _}, ResponseHeaders, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => Path,
            headers => Headers
        }),
    ?assertEqual(expected_denomination_header(ExpectedDenomination),
        proplists:lookup_all(<<"arweave-denomination">>, ResponseHeaders)),
    ?assertEqual(ExpectedFee, binary_to_integer(Body)),
    ok;
assert_price_endpoint(Peer, Path, Headers, json, ExpectedFee, ExpectedDenomination) ->
    {ok, {{<<"200">>, _}, ResponseHeaders, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => Path,
            headers => Headers
        }),
    ?assertEqual(expected_denomination_header(ExpectedDenomination),
        proplists:lookup_all(<<"arweave-denomination">>, ResponseHeaders)),
    Json = jiffy:decode(Body, [return_maps]),
    ?assertEqual(expected_price_json(ExpectedFee, ExpectedDenomination), Json),
    ok.

expected_denomination_header(ExpectedDenomination) ->
    [{<<"arweave-denomination">>, integer_to_binary(ExpectedDenomination)}].

expected_price_json(ExpectedFee, ExpectedDenomination) ->
    #{<<"fee">> => integer_to_binary(ExpectedFee),
        <<"denomination">> => ExpectedDenomination}.

get_tx(ID) ->
    Peer = ar_test_node:peer_ip(main),
    {_, _, _, _, Port} = Peer,
    {ok, {{<<"200">>, _}, _, Reply, _, _}} =
        ar_http:req(#{
            method => get,
            peer => Peer,
            path => "/tx/" ++ binary_to_list(arweave_lib_util:encode(ID)),
            headers => [{<<"x-p2p-port">>, integer_to_binary(Port)}]
        }),
    Reply.

%% @doc Ensure that server info can be retreived via the HTTP interface.
test_get_info(_) ->
    ?assertEqual(info_unavailable,
        ar_http_iface_client:get_info(ar_test_node:peer_ip(main), bad_key)),
    ?assertEqual(<<?NETWORK_NAME>>,
            ar_http_iface_client:get_info(ar_test_node:peer_ip(main), network)),
    ?assertEqual(?RELEASE_NUMBER,
            ar_http_iface_client:get_info(ar_test_node:peer_ip(main), release)),
    ?assertEqual(
        ?CLIENT_VERSION,
        ar_http_iface_client:get_info(ar_test_node:peer_ip(main), version)),
    ?assertEqual(1, ar_http_iface_client:get_info(ar_test_node:peer_ip(main), peers)),
    ok = ar_test_await:until(http_info_blocks_count,
        fun() ->
            case ar_http_iface_client:get_info(ar_test_node:peer_ip(main), blocks) of
                Blocks when is_integer(Blocks), Blocks >= 1 -> true;
                _ -> false
            end
        end,
        30000
    ),
    ?assertEqual(1, ar_http_iface_client:get_info(ar_test_node:peer_ip(main), height)).

%% @doc Ensure that transactions are only accepted once.
test_single_regossip({_, Wallet1, _, _}) ->
    ar_test_node:disconnect_from(peer1),
    TX = ar_test_node:sign_tx(Wallet1, #{}),
    ?assertMatch(
        {ok, {{<<"200">>, _}, _, _, _, _}},
        ar_http_iface_client:send_tx_json(ar_test_node:peer_ip(main), TX#tx.id,
                ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TX)))
    ),
    ?assertMatch(
        {ok, {{<<"200">>, _}, _, _, _, _}},
        ar_test_node:remote_call(peer1, ar_http_iface_client, send_tx_binary, [ar_test_node:peer_ip(peer1), TX#tx.id,
                ar_serialize:tx_to_binary(TX)])
    ),
    ?assertMatch(
        {ok, {{<<"208">>, _}, _, _, _, _}},
        ar_test_node:remote_call(peer1, ar_http_iface_client, send_tx_binary, [ar_test_node:peer_ip(peer1), TX#tx.id,
                ar_serialize:tx_to_binary(TX)])
    ),
    ?assertMatch(
        {ok, {{<<"208">>, _}, _, _, _, _}},
        ar_test_node:remote_call(peer1, ar_http_iface_client, send_tx_json, [ar_test_node:peer_ip(peer1), TX#tx.id,
                ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TX))])
    ).

test_node_blacklisting_get_spammer() ->
    {RequestFun, ErrorResponse} = get_fun_msg_pair(get_info),
    LimitWithBursts = arweave_config:get([limiter, general, sliding_window_limit])
        + arweave_config:get([limiter, general, leaky_rate_limit]),
    TickReduction = arweave_config:get([limiter, general, tick_reduction]),
    node_blacklisting_test_frame(
        RequestFun,
        ErrorResponse,
        LimitWithBursts + TickReduction + 1,
        {1, TickReduction + 1}
    ).

test_node_blacklisting_post_spammer() ->
    LimitWithBursts = arweave_config:get([limiter, general, sliding_window_limit])
        + arweave_config:get([limiter, general, leaky_rate_limit]),
    {RequestFun, ErrorResponse} = get_fun_msg_pair(send_tx_binary),
    NErrors = 11,
    TickReduction = arweave_config:get([limiter, general, tick_reduction]),
    NRequests = LimitWithBursts + TickReduction + NErrors,
    node_blacklisting_test_frame(
        RequestFun,
        ErrorResponse,
        NRequests,
        {NErrors, TickReduction + NErrors}
    ).

%% @doc Given a label, return a fun and a message.
-spec get_fun_msg_pair(atom()) -> {fun(), any()}.
get_fun_msg_pair(get_info) ->
    { fun(_) ->
            ar_http_iface_client:get_info(ar_test_node:peer_ip(main))
        end
    , info_unavailable};
get_fun_msg_pair(send_tx_binary) ->
    { fun(Index) ->
            InvalidTX = (ar_tx:new())#tx{ owner = <<"key">>,
                                         signature = <<"invalid">> },
            send_tx_binary(Index, InvalidTX)
        end
    , too_many_requests}.

send_tx_binary(Index, InvalidTX) ->
    case ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main),
            InvalidTX#tx.id, ar_serialize:tx_to_binary(InvalidTX)) of
        {ok,
            {{<<"429">>, <<"Too Many Requests">>}, _,
                <<"Too Many Requests">>, _, _}} ->
            too_many_requests;
        {ok, _} ->
            ok;
        {error, Error} ->
            ?debugFmt("Unexpected response on call ~p: ~p. Trying again...~n", [Index, Error]),
            send_tx_binary(Index, InvalidTX)
    end.


%% @doc Frame to test spamming an endpoint.
-spec node_blacklisting_test_frame(
    fun(), any(), non_neg_integer(), non_neg_integer() | {non_neg_integer(), non_neg_integer()}
) -> ok.
node_blacklisting_test_frame(RequestFun, ErrorResponse, NRequests, ExpectedErrors) ->
    ar_blacklist_middleware:reset(),
    arweave_limiter_sup:reset_all(),
    arweave_throttling_sup:all_off(),
    %% Over HTTP/2 the spam sends more frames per second than the server
    %% accepts on a connection; the closed connections make the client retry
    %% requests the server has already counted.
    ok = arweave_config:set([network, client, http, protocol], http),
    Responses =
        try
            arweave_lib_util:batch_pmap(
                RequestFun,
                lists:seq(1, NRequests),
                50,
                60_000
            )
        after
            ok = arweave_config:set([network, client, http, protocol], http2)
        end,
    ?assertEqual(length(Responses), NRequests),
    ar_blacklist_middleware:reset(),
    arweave_limiter_sup:reset_all(),
    Got = count_by_response_type(ErrorResponse, Responses),
    %% Other test nodes may occasionally make some requests in the background disturbing the stats.
    Tolerance = 5,
    ErrorResponses = maps:get(error_responses, Got, 0),
    {MinErrors, MaxErrors} = expected_error_range(ExpectedErrors, Tolerance),
    ?debugFmt("Requests sent: ~p, ExpectedErrors: ~p, Tolerance: ~p, Got: ~p~n",
        [NRequests, ExpectedErrors, Tolerance, ErrorResponses]),
    ?assert(ErrorResponses =< MaxErrors),
    ?assert(ErrorResponses >= MinErrors),
    ?assertEqual(NRequests - ErrorResponses, maps:get(ok_responses, Got, 0)),
    arweave_throttling_sup:all_on(),
    ok.

expected_error_range(ExpectedErrors, Tolerance) when is_integer(ExpectedErrors) ->
    {max(0, ExpectedErrors - Tolerance), ExpectedErrors + Tolerance};
expected_error_range({MinErrors, MaxErrors}, Tolerance) ->
    {max(0, MinErrors - Tolerance), MaxErrors + Tolerance}.

%% @doc Count the number of successful and error responses.
count_by_response_type(ErrorResponse, Responses) ->
    count_by(
        fun
            (Response) when Response == ErrorResponse -> error_responses;
            (_) -> ok_responses
        end,
        Responses
    ).

%% @doc Count the occurances in the list based on the predicate.
count_by(Pred, List) ->
    maps:map(fun (_, Value) -> length(Value) end, group(Pred, List)).

%% @doc Group the list based on the key generated by Grouper.
group(Grouper, Values) ->
    group(Grouper, Values, maps:new()).

group(_, [], Acc) ->
    Acc;
group(Grouper, [Item | List], Acc) ->
    Key = Grouper(Item),
    Updater = fun (Old) -> [Item | Old] end,
    NewAcc = maps:update_with(Key, Updater, [Item], Acc),
    group(Grouper, List, NewAcc).

%% @doc Check that balances can be retreived over the network.
test_get_balance({B0, _, _, {_, Pub1}}) ->
    LocalHeight = ar_node:get_height(),
    Addr = binary_to_list(arweave_lib_util:encode(ar_wallet:to_address(Pub1))),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet/" ++ Addr ++ "/balance"
        }),
    ?assertEqual(?AR(10), binary_to_integer(Body)),
    RootHash = binary_to_list(arweave_lib_util:encode(B0#block.wallet_list)),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet_list/" ++ RootHash ++ "/" ++ Addr ++ "/balance"
        }),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet_list/" ++ RootHash ++ "/" ++ Addr ++ "/balance"
        }).

test_get_wallet_list_in_chunks({B0, {_, Pub1}, {_, Pub2}, {_, StaticPub}}) ->
    Addr1 = ar_wallet:to_address(Pub1),
    Addr2 = ar_wallet:to_address(Pub2),
    StaticAddr = ar_wallet:to_address(StaticPub),
    NonExistentRootHash = binary_to_list(arweave_lib_util:encode(crypto:strong_rand_bytes(32))),
    {ok, {{<<"404">>, _}, _, <<"Root hash not found.">>, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet_list/" ++ NonExistentRootHash
        }),

    [TX] = B0#block.txs,
    GenesisAddr = ar_wallet:to_address(TX#tx.owner, {?RSA_SIGN_ALG, 65537}),
    TXID = TX#tx.id,
    ExpectedWallets = lists:sort([
            {Addr1, {?AR(10000), <<>>}},
            {Addr2, {?AR(10000), <<>>}},
            {StaticAddr, {?AR(10), <<"TEST_ID">>}},
            {GenesisAddr, {0, TXID}}]),
    {ExpectedWallets1, ExpectedWallets2} = lists:split(2, ExpectedWallets),
    RootHash = binary_to_list(arweave_lib_util:encode(B0#block.wallet_list)),
    {ok, {{<<"200">>, _}, _, Body1, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet_list/" ++ RootHash
        }),
    Cursor = maps:get(next_cursor, binary_to_term(Body1)),
    ?assertEqual(#{
            next_cursor => Cursor,
            wallets => lists:reverse(ExpectedWallets1)
        }, binary_to_term(Body1)),

    {ok, {{<<"200">>, _}, _, Body2, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet_list/" ++ RootHash ++ "/" ++ arweave_lib_util:encode(Cursor)
        }),
    ?assertEqual(#{
            next_cursor => last,
            wallets => lists:reverse(ExpectedWallets2)
        }, binary_to_term(Body2)).

%% @doc Test that heights are returned correctly.
test_get_height(_) ->
    0 = ar_http_iface_client:get_height(ar_test_node:peer_ip(main)),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, 1)),
    1 = ar_http_iface_client:get_height(ar_test_node:peer_ip(main)).

%% @doc Test that last tx associated with a wallet can be fetched.
test_get_last_tx_single({_, _, _, {_, StaticPub}}) ->
    Addr = binary_to_list(
        arweave_lib_util:encode(ar_wallet:to_address(StaticPub))),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet/" ++ Addr ++ "/last_tx"
        }),
    ?assertEqual(<<"TEST_ID">>, arweave_lib_util:decode(Body)).

%% @doc Ensure that blocks can be received via a hash.
test_get_block_by_hash({B0, _, _, _}) ->
    {_Peer, B1, _Time, _Size} = ar_http_iface_client:get_block_shadow(B0#block.indep_hash,
            ar_test_node:peer_ip(main), binary, #{}),
    TXIDs = [TX#tx.id || TX <- B0#block.txs],
    ?assertEqual(B0#block{ size_tagged_txs = unset, account_tree = undefined, txs = TXIDs,
            reward_history = [], block_time_history = [] }, B1).

%% @doc Ensure that blocks can be received via a height.
test_get_block_by_height({B0, _, _, _}) ->
    {_Peer, B1, _Time, _Size} = ar_http_iface_client:get_block_shadow(0, ar_test_node:peer_ip(main), binary, #{}),
    TXIDs = [TX#tx.id || TX <- B0#block.txs],
    ?assertEqual(B0#block{ size_tagged_txs = unset, account_tree = undefined, txs = TXIDs,
            reward_history = [], block_time_history = [] }, B1).

test_get_current_block({B0, _, _, _}) ->
    Peer = ar_test_node:peer_ip(main),
    {ok, BI} = ar_http_iface_client:get_block_index(Peer, 0, 100),
    {_Peer, B1, _Time, _Size} =
    ar_http_iface_client:get_block_shadow(hd(BI), Peer, binary, #{}),
    TXIDs = [TX#tx.id || TX <- B0#block.txs],
    ?assertEqual(B0#block{ size_tagged_txs = unset, txs = TXIDs, reward_history = [],
            block_time_history = [], account_tree = undefined }, B1),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/block/current" }),
    {JSONStruct} = jiffy:decode(Body),
    ?assertEqual(arweave_lib_util:encode(B0#block.indep_hash),
            proplists:get_value(<<"indep_hash">>, JSONStruct)).

%% @doc Test that the various different methods of GETing a block all perform
%% correctly if the block cannot be found.
test_get_non_existent_block(_) ->
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/block/height/100" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/block2/height/100" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/block/hash/abcd" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/block2/hash/abcd" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
                path => "/block/height/101/wallet_list" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
                path => "/block/hash/abcd/wallet_list" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
                path => "/block/height/101/hash_list" }),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
                path => "/block/hash/abcd/hash_list" }).

%% @doc A test for retrieving format=2 transactions from HTTP API.
test_get_format_2_tx({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    ValidTX = #tx{ id = TXID } =
        ar_test_node:sign_tx(main, Wallet1, #{ data => <<"DATA">> }),
    InvalidDataRootTX = #tx{ id = InvalidTXID } =
        (ar_test_node:sign_tx(main, Wallet1, #{ data_size => 4,
            data_root => crypto:strong_rand_bytes(32) }))#tx{ data = <<"DATA">> },
    EmptyTX = #tx{ id = EmptyTXID } = ar_test_node:sign_tx(main, Wallet1, #{}),
    EncodedTXID = binary_to_list(arweave_lib_util:encode(TXID)),
    EncodedInvalidTXID = binary_to_list(arweave_lib_util:encode(InvalidTXID)),
    EncodedEmptyTXID = binary_to_list(arweave_lib_util:encode(EmptyTXID)),
    ar_http_iface_client:send_tx_json(ar_test_node:peer_ip(main), ValidTX#tx.id,
            ar_serialize:jsonify(ar_serialize:tx_to_json_struct(ValidTX))),
    {ok, {{<<"400">>, _}, _, <<"The attached data is split in an unknown way.">>, _, _}} =
        ar_http:req(#{
            method => post,
            peer => ar_test_node:peer_ip(main),
            path => "/tx",
            body => ar_serialize:jsonify(ar_serialize:tx_to_json_struct(InvalidDataRootTX))
        }),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main),
            InvalidDataRootTX#tx.id,
            ar_serialize:tx_to_binary(InvalidDataRootTX#tx{ data = <<>> })),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), EmptyTX#tx.id,
            ar_serialize:tx_to_binary(EmptyTX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [ValidTX, EmptyTX, InvalidDataRootTX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    %% Ensure format=2 transactions can be retrieved over the HTTP
    %% interface with no populated data, while retaining info on all other fields.
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ EncodedTXID
        }),
    ?assertEqual(ValidTX#tx{ data = <<>>, owner_address = not_set },
        (ar_serialize:json_struct_to_tx(Body))#tx{ owner_address = not_set }),
    %% Ensure data can be fetched for format=2 transactions via /tx/[ID]/data.
    {ok, Data} = ar_test_await:http_tx_data(main, TXID),
    ?assertEqual(arweave_lib_util:encode(<<"DATA">>), Data),
    {ok, {{<<"404">>, _}, _, _, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ EncodedInvalidTXID ++ "/data"
        }),
    %% Ensure /tx/[ID]/data works for format=2 transactions when the data is empty.
    {ok, {{<<"200">>, _}, _, <<>>, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ EncodedEmptyTXID ++ "/data"
        }),
    %% Ensure data can be fetched for format=2 transactions via /tx/[ID]/data.html.
    {ok, {{<<"200">>, _}, Headers, HTMLData, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ EncodedTXID ++ "/data.html"
        }),
    ?assertEqual(<<"DATA">>, HTMLData),
    ?assertEqual(
        [{<<"content-type">>, <<"text/html">>}],
        proplists:lookup_all(<<"content-type">>, Headers)
    ).

%% @doc Test adding transactions to a block.
test_add_external_tx_with_tags({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    TaggedTX = ar_test_node:sign_tx(main, Wallet1, #{
        tags => [{<<"TEST_TAG1">>, <<"TEST_VAL1">>},
                 {<<"TEST_TAG2">>, <<"TEST_VAL2">>}] }),
    ar_http_iface_client:send_tx_json(ar_test_node:peer_ip(main), TaggedTX#tx.id,
            ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TaggedTX))),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TaggedTX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    [B1Hash | _] = ar_node:get_blocks(),
    B1 = ar_test_await:block_stored(B1Hash, true),
    TXID = TaggedTX#tx.id,
    ?assertEqual([TXID], [TX2#tx.id || TX2 <- B1#block.txs]),
    ?assertEqual(TaggedTX#tx{ owner_address = not_set },
        (ar_storage:read_tx(hd(B1#block.txs)))#tx{ owner_address = not_set }).

%% @doc Test getting transactions
test_find_external_tx({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    TX = ar_test_node:sign_tx(main, Wallet1, #{ data => <<"DATA">> }),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), TX#tx.id,
            ar_serialize:tx_to_binary(TX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    ok = ar_test_await:until(http_find_external_tx,
        fun() ->
            case ar_http_iface_client:get_tx(ar_test_node:peer_ip(main), TX#tx.id) of
                not_found -> false;
                TX2 -> TX2#tx.id == TX#tx.id
            end
        end,
        5000
    ),
    FoundTX = ar_http_iface_client:get_tx(ar_test_node:peer_ip(main), TX#tx.id),
    ?assertEqual(TX#tx.id, FoundTX#tx.id).

%% @doc Post a tx to the network and ensure that last_tx call returns the ID of last tx.
test_add_tx_and_get_last({_B0, Wallet1, Wallet2, _StaticWallet}) ->
    LocalHeight = ar_node:get_height(),
    ar_test_node:disconnect_from(peer1),
    {_Priv1, Pub1} = Wallet1,
    {_Priv2, Pub2} = Wallet2,
    SignedTX = ar_test_node:sign_tx(Wallet1, #{
        target => ar_wallet:to_address(Pub2),
        quantity => ?AR(2),
        reward => ?AR(1)}),
    ID = SignedTX#tx.id,
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), SignedTX#tx.id,
            ar_serialize:tx_to_binary(SignedTX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [SignedTX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    {ok, {{<<"200">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet/"
                    ++ binary_to_list(arweave_lib_util:encode(ar_wallet:to_address(Pub1)))
                    ++ "/last_tx"
        }),
    ?assertEqual(ID, arweave_lib_util:decode(Body)).

%% @doc Post a tx to the network and ensure that its subfields can be gathered
test_get_subfields_of_tx({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    TX = ar_test_node:sign_tx(main, Wallet1, #{ data => <<"DATA">> }),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), TX#tx.id,
            ar_serialize:tx_to_binary(TX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    {ok, Body} = ar_test_await:http_tx_data(main, TX#tx.id),
    Orig = TX#tx.data,
    ?assertEqual(Orig, arweave_lib_util:decode(Body)),
    EncodedTXID = binary_to_list(arweave_lib_util:encode(TX#tx.id)),
    GetField =
        fun(Field) ->
            {ok, {{Status, _}, _, FieldBody, _, _}} = ar_http:req(#{
                method => get,
                peer => ar_test_node:peer_ip(main),
                path => "/tx/" ++ EncodedTXID ++ "/" ++ Field
            }),
            {Status, FieldBody}
        end,
    %% format is an integer in the transaction JSON.
    ?assertEqual({<<"200">>, <<"2">>}, GetField("format")),
    ?assertEqual({<<"200">>, integer_to_binary(TX#tx.reward)},
        GetField("reward")),
    %% owner_address is an existing atom but not a field of the
    %% transaction JSON.
    ?assertEqual({<<"400">>, <<"{\"error\":\"invalid_field\"}">>},
        GetField("owner_address")).

%% @doc Check which semaphores the requests for a field or the data of a
%% transaction take.
test_tx_field_semaphores({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    TX = ar_test_node:sign_tx(main, Wallet1, #{ data => <<"DATA">> }),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), TX#tx.id,
            ar_serialize:tx_to_binary(TX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    ?assertMatch({ok, _}, ar_test_await:http_tx_data(main, TX#tx.id)),
    EncodedTXID = binary_to_list(arweave_lib_util:encode(TX#tx.id)),
    Paths = [
        "/tx/" ++ EncodedTXID ++ "/format",
        "/tx/" ++ EncodedTXID ++ "/data",
        "/tx/" ++ EncodedTXID ++ "/data.html",
        "/" ++ EncodedTXID
    ],
    GetStatus =
        fun(Path) ->
            {ok, {{Status, _}, _, _, _, _}} = ar_http:req(#{
                method => get,
                peer => ar_test_node:peer_ip(main),
                path => Path
            }),
            Status
        end,
    ?assertEqual([<<"200">> || _ <- Paths], lists:map(GetStatus, Paths)),
    %% The transaction semaphore has no room.
    NoRoom = {ar_semaphore, acquire, fun
        (get_tx, _Timeout) -> {error, queue_full};
        (Name, Timeout) -> meck:passthrough([Name, Timeout])
    end},
    ar_test_node:run_with_mocked([main], [NoRoom], fun() ->
        ?assertEqual([<<"503">> || _ <- Paths], lists:map(GetStatus, Paths))
    end),
    %% The data has no file of its own and comes from the chunk storage,
    %% under the transaction data semaphore. The request gives the
    %% transaction semaphore back before it takes that one.
    ?assertNot(filelib:is_file(ar_storage:tx_data_filepath(TX))),
    TestPid = self(),
    Record = [
        {ar_semaphore, acquire, fun(Name, Timeout) ->
            TestPid ! {semaphore, self(), {acquire, Name, Timeout}},
            meck:passthrough([Name, Timeout])
        end},
        {ar_semaphore, release, fun(Name) ->
            TestPid ! {semaphore, self(), {release, Name}},
            meck:passthrough([Name])
        end}
    ],
    ar_test_node:run_with_mocked([main], Record, fun() ->
        GetStatus("/tx/" ++ EncodedTXID ++ "/data")
    end),
    Events = semaphore_events(),
    [Handler] = [Pid || {Pid, {release, get_tx}} <- Events],
    ?assertMatch(
        [{acquire, get_tx, _}, {release, get_tx}, {acquire, get_tx_data, _}],
        [Event || {Pid, Event} <- Events, Pid == Handler]),
    %% The two waits together fit in the handler timeout.
    Waits = [Timeout || {Pid, {acquire, _Name, Timeout}} <- Events,
            Pid == Handler],
    ?assert(lists:sum(Waits) < ?DEFAULT_HTTP_HANDLER_TIMEOUT_MS).

%% @doc Return the semaphore calls the mocks of test_tx_field_semaphores/1
%% reported, with the calling processes, in the order of arrival.
semaphore_events() ->
    receive
        {semaphore, Pid, Event} ->
            [{Pid, Event} | semaphore_events()]
    after 0 ->
        []
    end.

%% @doc Fund an ECDSA wallet from an RSA wallet, spend from it, and check the
%% owner and ecdsa_owner fields of both transactions.
test_get_ecdsa_owner_of_tx({_, Wallet1, _, _}) ->
    {_, {_, RSAPub}} = Wallet1,
    {_, {_, ECDSAPub}} = ECDSAWallet = ar_wallet:new(?ECDSA_KEY_TYPE),
    LocalHeight = ar_node:get_height(),
    %% 10 AR covers the fee of the ECDSA transaction, which the mocked
    %% ar_tx:get_tx_fee/1 sets to 1 AR.
    RSATX = ar_test_node:sign_tx(main, Wallet1, #{
        target => ar_wallet:to_address(ECDSAPub, ?ECDSA_KEY_TYPE),
        quantity => ?AR(10) }),
    ar_test_node:assert_post_tx_to_peer(main, RSATX),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    ECDSATX = ar_test_node:sign_tx(main, ECDSAWallet, #{}),
    ar_test_node:assert_post_tx_to_peer(main, ECDSATX),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 2)),
    GetField =
        fun(TX, Field) ->
            EncodedTXID = binary_to_list(arweave_lib_util:encode(TX#tx.id)),
            {ok, {{Status, _}, _, Body, _, _}} = ar_http:req(#{
                method => get,
                peer => ar_test_node:peer_ip(main),
                path => "/tx/" ++ EncodedTXID ++ "/" ++ Field
            }),
            {Status, Body}
        end,
    ?assertEqual({<<"200">>, arweave_lib_util:encode(RSAPub)},
        GetField(RSATX, "owner")),
    ?assertEqual({<<"200">>, <<>>}, GetField(RSATX, "ecdsa_owner")),
    ?assertEqual({<<"200">>, <<>>}, GetField(ECDSATX, "owner")),
    ?assertEqual({<<"200">>, arweave_lib_util:encode(ECDSAPub)},
        GetField(ECDSATX, "ecdsa_owner")).

%% @doc Correctly check the status of pending is returned for a pending transaction
test_get_pending_tx({_, Wallet1, _, _}) ->
    TX = ar_test_node:sign_tx(main, Wallet1, #{ data => <<"DATA1">> }),
    ar_http_iface_client:send_tx_json(ar_test_node:peer_ip(main), TX#tx.id,
            ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TX))),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX])),
    {ok, {{<<"202">>, _}, _, Body, _, _}} =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ binary_to_list(arweave_lib_util:encode(TX#tx.id))
        }),
    ?assertEqual(<<"Pending">>, Body).

%% @doc Ensure that get_tx works with a single peer and a list of peers.
get_tx_test_() ->
    [
        ar_test_node:test_with_all_nodes_mocked(
            [{ar_http_iface_client, get_tx_from_remote_peer,
                fun(_, _, _) -> {error, {closed, "The connection was lost."}} end}],
            fun test_get_tx/0)
    ].

test_get_tx() ->
    ?assertEqual(not_found,
        ar_http_iface_client:get_tx({127, 0, 0, 1, 1984}, <<"123">>)),
    ?assertEqual(not_found,
        ar_http_iface_client:get_tx([{127, 0, 0, 1, 1984}], <<"123">>)),
    ?assertEqual(not_found,
        ar_http_iface_client:get_tx(
            [{127, 0, 0, 1, 1984}, {127, 0, 0, 1, 1985}], <<"123">>)).

%% @doc Mine a transaction into a block and retrieve it's binary body via HTTP.
test_get_tx_body({_, Wallet1, _, _}) ->
    ar_test_node:disconnect_from(peer1),
    LocalHeight = ar_node:get_height(),
    TX = ar_test_node:sign_tx(main, Wallet1, #{ data => <<"TEST DATA">> }),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    {ok, Data} = ar_test_await:http_tx_data(main, TX#tx.id),
    ?assertEqual(<<"TEST DATA">>, arweave_lib_util:decode(Data)).

test_get_tx_status({_, Wallet1, _, _}) ->
    ar_test_node:connect_to_peer(peer1),
    Height = ar_node:get_height(),
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, Height)),
    ar_test_node:disconnect_from(peer1),
    TX = ar_test_node:sign_tx(main, Wallet1,
                              #{ tags => [{<<"TestName">>, <<"TestVal">>}] }),
    ar_test_node:assert_post_tx_to_peer(main, TX),
    FetchStatus = fun() ->
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ binary_to_list(arweave_lib_util:encode(TX#tx.id)) ++ "/status"
        })
    end,
    ?assertMatch({ok, {{<<"202">>, _}, _, <<"Pending">>, _, _}}, FetchStatus()),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, Height + 1)),
    ok = ar_test_await:until(http_tx_status_200,
        fun() ->
            case FetchStatus() of
                {ok, {{<<"200">>, _}, _, _, _, _}} -> true;
                _ -> false
            end
        end,
        5000
    ),
    {ok, {{<<"200">>, _}, _, Body, _, _}} = FetchStatus(),
    {Res} = ar_serialize:dejsonify(Body),
    BI = ar_node:get_block_index(),
    ?assertEqual(
        #{
            <<"block_height">> => length(BI) - 1,
            <<"block_indep_hash">> =>
                arweave_lib_util:encode(element(1, hd(BI))),
            <<"number_of_confirmations">> => 1
        },
        maps:from_list(Res)
    ),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, Height + 2)),
    ok = ar_test_await:until(http_tx_status_confirmations,
        fun() ->
            {ok, {{<<"200">>, _}, _, Body2, _, _}} = FetchStatus(),
            {Res2} = ar_serialize:dejsonify(Body2),
            #{
                <<"block_height">> => length(BI) - 1,
                <<"block_indep_hash">> => arweave_lib_util:encode(element(1, hd(BI))),
                <<"number_of_confirmations">> => 2
            } == maps:from_list(Res2)
        end,
        5000
    ),
    %% Create a fork which returns the TX to mempool.
    ar_test_node:mine(peer1),
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, Height + 1)),
    ar_test_node:mine(peer1),
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, Height + 2)),
    ar_test_node:connect_to_peer(peer1),
    ar_test_node:mine(peer1),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, Height + 3)),
    ?assertMatch({ok, {{<<"202">>, _}, _, _, _, _}}, FetchStatus()).

test_post_unsigned_tx({_B0, Wallet1, _Wallet2, _StaticWallet}) ->
    LocalHeight = ar_node:get_height(),
    {_, Pub} = Wallet = Wallet1,
    %% Generate a wallet and receive a wallet access code.
    {ok, {{<<"421">>, _}, _, _, _, _}} =
        ar_http:req(#{
            method => post,
            peer => ar_test_node:peer_ip(main),
            path => "/wallet"
        }),
    OrigSecret = arweave_config:get([internal_api_secret]),
    try
        ok = arweave_config:internal_force_config(#{[internal_api_secret] => <<"correct_secret">>}),
        {ok, {{<<"421">>, _}, _, _, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/wallet",
                headers => [{<<"X-Internal-Api-Secret">>, <<"incorrect_secret">>}]
            }),
        {ok, {{<<"200">>, <<"OK">>}, _, CreateWalletBody, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/wallet",
                headers => [{<<"X-Internal-Api-Secret">>, <<"correct_secret">>}]
            }),
        ok = arweave_config:internal_force_config(#{[internal_api_secret] => not_set}),
        {CreateWalletRes} = ar_serialize:dejsonify(CreateWalletBody),
        [WalletAccessCode] = proplists:get_all_values(<<"wallet_access_code">>, CreateWalletRes),
        [Address] = proplists:get_all_values(<<"wallet_address">>, CreateWalletRes),
        %% Top up the new wallet.
        TopUpTX = ar_test_node:sign_tx(Wallet, #{
            owner => Pub,
            target => arweave_lib_util:decode(Address),
            quantity => ?AR(100),
            reward => ?AR(1)
            }),
        {ok, {{<<"200">>, _}, _, _, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/tx",
                body => ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TopUpTX))
            }),
        ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TopUpTX])),
        ar_test_node:mine(),
        ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
        %% Send an unsigned transaction to be signed with the generated key.
        UnsignedTXProps = [
            {<<"last_tx">>, <<>>},
            {<<"target">>, <<>>},
            {<<"quantity">>, <<"0">>},
            {<<"data">>, <<>>},
            {<<"reward">>, integer_to_binary(?AR(1))},
            {<<"denomination">>, integer_to_binary(TopUpTX#tx.denomination)},
            {<<"wallet_access_code">>, WalletAccessCode}
        ],
        {ok, {{<<"421">>, _}, _, _, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/unsigned_tx",
                body => ar_serialize:jsonify({UnsignedTXProps})
            }),
        ok = arweave_config:internal_force_config(#{[internal_api_secret] => <<"correct_secret">>}),
        {ok, {{<<"421">>, _}, _, _, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/unsigned_tx",
                headers => [{<<"X-Internal-Api-Secret">>, <<"incorrect_secret">>}],
                body => ar_serialize:jsonify({UnsignedTXProps})
            }),
        {ok, {{<<"200">>, <<"OK">>}, _, Body, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/unsigned_tx",
                headers => [{<<"X-Internal-Api-Secret">>, <<"correct_secret">>}],
                body => ar_serialize:jsonify({UnsignedTXProps})
            }),
        %% A malformed JSON body must be rejected with 400 instead of crashing
        %% the handler.
        {ok, {{<<"400">>, _}, _, <<"Invalid JSON.">>, _, _}} =
            ar_http:req(#{
                method => post,
                peer => ar_test_node:peer_ip(main),
                path => "/unsigned_tx",
                headers => [{<<"X-Internal-Api-Secret">>, <<"correct_secret">>}],
                body => <<"{not valid json">>
            }),
        ok = arweave_config:internal_force_config(#{[internal_api_secret] => not_set}),
        {Res} = ar_serialize:dejsonify(Body),
        TXID = proplists:get_value(<<"id">>, Res),
        SignedTXID = arweave_lib_util:decode(TXID),
        ok = ar_test_await:txs_ready_for_mining(main, [#tx{ id = SignedTXID }]),
        ar_test_node:mine(),
        ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 2)),
        ok = ar_test_await:tx_confirmed(main, SignedTXID),
        {ok, {{<<"200">>, <<"OK">>}, _, GetTXBody, _, _}} =
            ar_http:req(#{
                method => get,
                peer => ar_test_node:peer_ip(main),
                path => "/tx/" ++ binary_to_list(TXID) ++ "/status"
            }),
        {GetTXRes} = ar_serialize:dejsonify(GetTXBody),
        ?assertMatch(
            #{
                <<"number_of_confirmations">> := 1
            },
            maps:from_list(GetTXRes)
        )
    after
        ok = arweave_config:internal_force_config(#{[internal_api_secret] => OrigSecret})
    end.

%% @doc Ensure the HTTP client stops fetching data from an endpoint when its data size
%% limit is exceeded.
test_get_error_of_data_limit({_, Wallet1, _, _}) ->
    LocalHeight = ar_node:get_height(),
    Limit = 1460,
    TX = ar_test_node:sign_tx(main, Wallet1,
        #{ data => << <<0>> || _ <- lists:seq(1, Limit * 2) >> }),
    ar_http_iface_client:send_tx_binary(ar_test_node:peer_ip(main), TX#tx.id,
            ar_serialize:tx_to_binary(TX)),
    ?assertEqual(ok, ar_test_await:txs_ready_for_mining(main, [TX])),
    ar_test_node:mine(),
    ?assertMatch({ok, _}, ar_test_await:node_height(main, LocalHeight + 1)),
    {ok, _} = ar_test_await:http_tx_data(main, TX#tx.id),
    Resp =
        ar_http:req(#{
            method => get,
            peer => ar_test_node:peer_ip(main),
            path => "/tx/" ++ binary_to_list(arweave_lib_util:encode(TX#tx.id)) ++ "/data",
            limit => Limit
        }),
    ?assertEqual({error, too_much_data}, Resp).

test_send_missing_tx_with_the_block({_B0, Wallet1, _Wallet2, _StaticWallet}) ->
    ar_test_node:disconnect_from(peer1),
    LocalHeight = ar_node:get_height(),
    RemoteHeight = height(peer1),
    TXs = [ar_test_node:sign_tx(Wallet1, #{ last_tx => ar_test_node:get_tx_anchor(peer1) }) || _ <- lists:seq(1, 10)],
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, TXs),
    EverySecondTX = element(2, lists:foldl(fun(TX, {N, Acc}) when N rem 2 /= 0 ->
            {N + 1, [TX | Acc]}; (_TX, {N, Acc}) -> {N + 1, Acc} end, {0, []}, TXs)),
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(peer1, TX) end, EverySecondTX),
    ar_test_node:mine(),
    {ok, BI} = ar_test_await:node_height(main, LocalHeight + 1),
    B2 = ar_test_await:block_stored(hd(BI), true),
    ar_test_node:connect_to_peer(peer1),
    ar_bridge ! {event, block, {new, B2, #{ recall_byte => undefined }}},
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, RemoteHeight + 1)).

test_fallback_to_block_endpoint_if_cannot_send_tx({_B0, Wallet1, _Wallet2, _StaticWallet}) ->
    ar_test_node:disconnect_from(peer1),
    LocalHeight = ar_node:get_height(),
    RemoteHeight = height(peer1),
    TXs = [ar_test_node:sign_tx(Wallet1, #{ last_tx => ar_test_node:get_tx_anchor(peer1) }) || _ <- lists:seq(1, 10)],
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, TXs),
    EverySecondTX = element(2, lists:foldl(fun(TX, {N, Acc}) when N rem 2 /= 0 ->
            {N + 1, [TX | Acc]}; (_TX, {N, Acc}) -> {N + 1, Acc} end, {0, []}, TXs)),
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(peer1, TX) end, EverySecondTX),
    ar_test_node:mine(),
    {ok, BI} = ar_test_await:node_height(main, LocalHeight + 1),
    B = ar_storage:read_block(hd(BI)),
    ar_test_node:connect_to_peer(peer1),
    ar_bridge ! {event, block, {new, B, #{ recall_byte => undefined }}},
    ?assertMatch({ok, _}, ar_test_await:node_height(peer1, RemoteHeight + 1)).

test_get_recent_hash_list_diff({_B0, Wallet1, _Wallet2, _StaticWallet}) ->
    LocalHeight = ar_node:get_height(),
    BTip = ar_node:get_current_block(),
    ar_test_node:disconnect_from(peer1),
    {ok, {{<<"404">>, _}, _, <<>>, _, _}} = ar_http:req(#{ method => get,
        peer => ar_test_node:peer_ip(main), path => "/recent_hash_list_diff",
        headers => [], body => <<>> }),
    {ok, {{<<"400">>, _}, _, <<>>, _, _}} = ar_http:req(#{ method => get,
        peer => ar_test_node:peer_ip(main), path => "/recent_hash_list_diff",
        headers => [], body => crypto:strong_rand_bytes(47) }),
    {ok, {{<<"404">>, _}, _, <<>>, _, _}} = ar_http:req(#{ method => get,
        peer => ar_test_node:peer_ip(main), path => "/recent_hash_list_diff",
        headers => [], body => crypto:strong_rand_bytes(48) }),
    B0H = BTip#block.indep_hash,
    {ok, {{<<"200">>, _}, _, B0H, _, _}} = ar_http:req(#{ method => get,
        peer => ar_test_node:peer_ip(main), path => "/recent_hash_list_diff",
        headers => [], body => B0H }),
    ar_test_node:mine(),
    {ok, BI1} = ar_test_await:node_height(main, LocalHeight + 1),
    {B1H, _, _} = hd(BI1),
    {ok, {{<<"200">>, _}, _, << B0H:48/binary, B1H:48/binary, 0:16 >> , _, _}} =
        ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
                path => "/recent_hash_list_diff", headers => [], body => B0H }),
    TXs = [ar_test_node:sign_tx(main, Wallet1, #{ last_tx => ar_test_node:get_tx_anchor(peer1) }) || _ <- lists:seq(1, 3)],
    lists:foreach(fun(TX) -> ar_test_node:assert_post_tx_to_peer(main, TX) end, TXs),
    ar_test_node:mine(),
    {ok, BI2} = ar_test_await:node_height(main, LocalHeight + 2),
    {B2H, _, _} = hd(BI2),
    [TXID1, TXID2, TXID3] = [TX#tx.id || TX <- (ar_node:get_current_block())#block.txs],
    {ok, {{<<"200">>, _}, _, << B0H:48/binary, B1H:48/binary, 0:16, B2H:48/binary,
            3:16, TXID1:32/binary, TXID2:32/binary, TXID3/binary >> , _, _}}
            = ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
            path => "/recent_hash_list_diff", headers => [], body => B0H }),
    {ok, {{<<"200">>, _}, _, << B0H:48/binary, B1H:48/binary, 0:16, B2H:48/binary,
            3:16, TXID1:32/binary, TXID2:32/binary, TXID3/binary >> , _, _}}
            = ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
            path => "/recent_hash_list_diff", headers => [],
            body => << B0H/binary, (crypto:strong_rand_bytes(48))/binary >>}),
    {ok, {{<<"200">>, _}, _, << B1H:48/binary, B2H:48/binary,
            3:16, TXID1:32/binary, TXID2:32/binary, TXID3/binary >> , _, _}}
            = ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main),
            path => "/recent_hash_list_diff", headers => [],
            body => << B0H/binary, B1H/binary, (crypto:strong_rand_bytes(48))/binary >>}).

test_get_total_supply(_Args) ->
    BlockDenomination = (ar_node:get_current_block())#block.denomination,
    TotalSupply =
        ar_patricia_tree_ets:foldr(
            fun (_, {B, _}, Acc) ->
                    Acc + ar_pricing:redenominate(B, 1, BlockDenomination);
                (_, {B, _, Denomination, _}, Acc) ->
                    Acc + ar_pricing:redenominate(B, Denomination, BlockDenomination)
            end,
            0,
            maps:get(tid, sys:get_state(ar_account_tree))
        ),
    TotalSupplyBin = integer_to_binary(TotalSupply),
    ?assertMatch({ok, {{<<"200">>, _}, _, TotalSupplyBin, _, _}},
            ar_http:req(#{ method => get, peer => ar_test_node:peer_ip(main), path => "/total_supply" })).

height(Node) ->
    ar_test_node:remote_call(Node, ar_node, get_height, []).
