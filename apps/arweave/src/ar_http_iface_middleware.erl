-module(ar_http_iface_middleware).

-behaviour(cowboy_middleware).

-export([execute/2, reply_body_budget_exhausted/2]).

-include_lib("arweave_config/include/arweave_config.hrl").
-include_lib("arweave_storage/include/arweave_storage.hrl").

-include("ar.hrl").
-include("ar_mining.hrl").
-include("ar_data_sync.hrl").
-include_lib("arweave_sync/include/arweave_sync.hrl").

-include("ar_pool.hrl").


-define(HANDLER_TIMEOUT, ?DEFAULT_HTTP_HANDLER_TIMEOUT_MS).
-define(GET_DATA_ROOTS_SEMAPHORE_TIMEOUT, 5 * 1000).
%% How long the request process waits for a handler it stops to exit. The
%% handler has only a reference to drop by then.
-define(STOP_HANDLER_TIMEOUT_MS, 1000).
%% A GET /chunk or /chunk2 request that cannot start within five seconds gets
%% a 503, so clients syncing from a saturated node see the overload and lower
%% their concurrency instead of queueing deeper.
-define(GET_CHUNK_SEMAPHORE_TIMEOUT, 5 * 1000).
%% How long a request for a field or the data of a transaction waits for the
%% transaction semaphore. A request that reads the data from the chunk storage
%% waits for the transaction data semaphore after it, and the two waits
%% together fit in the handler timeout.
-define(GET_TX_FIELD_SEMAPHORE_TIMEOUT, 5 * 1000).

-define(MAX_SERIALIZED_RECENT_HASH_LIST_DIFF, 2400). % 50 * 48.
-define(MAX_SERIALIZED_MISSING_TX_INDICES, 125). % Every byte encodes 8 positions.
%% Two 48-byte hashes, two recall bytes (1 + 27), a 2-byte count, 1000 8-byte
%% transaction prefixes and a 32-byte solution hash add up to 8186 bytes.
-define(MAX_SERIALIZED_BLOCK_ANNOUNCEMENT, (10 * 1024)).
%% A tx root (1 + 32), a block size (2 + 27), a 4-byte count and 1000 entries
%% of a 32-byte data root, a tx size and offset (1 + 9 each) and a tx path
%% (3 + 2176) add up to 2,231,066 bytes (2.13 MiB).
-define(MAX_SERIALIZED_DATA_ROOTS, (5 * 512 * 1024)).

-define(MAX_BLOCK_INDEX_RANGE_SIZE, 10000).

%%%===================================================================
%%% Cowboy handler callbacks.
%%%===================================================================

%% To allow prometheus_cowboy2_handler to be run when the
%% cowboy_router middleware matches on the /metrics route, this
%% middleware runs between the cowboy_router and cowboy_handler
%% middlewares. It uses the `handler` env value set by cowboy_router
%% to determine whether or not it should run, otherwise it lets
%% the cowboy_handler middleware run prometheus_cowboy2_handler.
execute(Req, #{ handler := ar_http_iface_handler }) ->
    Pid = self(),
    StartTime = erlang:monotonic_time(microsecond),
    HandlerPid = spawn_link(fun() ->
        {Duration, Response = {Code, _, _, Resp}}
            = timer:tc(fun() ->
                handle(Req, Pid)
            end),
        log(Code, Resp, #{duration => Duration}),
        Pid ! {handled, Response}
    end),
    {ok, TimeoutRef} = ar_timer:send_after(
        ?HANDLER_TIMEOUT,
        self(),
        {timeout, HandlerPid, Req},
        #{ skip_on_shutdown => false }
    ),
    loop(TimeoutRef, StartTime);
execute(Req, Env) ->
    {ok, Req, Env}.

%%--------------------------------------------------------------------
%% @doc Logs client requests. HTTP logging is done only if
%% arweave_http_api handler is started.
%% @end
%%--------------------------------------------------------------------
log(Code, Resp, Init) ->
    case ar_logger:is_started(arweave_http_api) of
        true ->
            Buffer = Init#{
                           domain => [arweave,http,api],
                           code => "undefined",
                           method => "undefined",
                           path => "undefined",
                           peer_ip => "undefined",
                           peer_port => "undefined",
                           body_length => 0,
                           version => "undefined"
                          },
            Meta = log_code(Code, Resp, Buffer),
            logger:info("", [], Meta);
        _ ->
            ok
    end.

log_code(Code, Resp, Buffer) when is_integer(Code) ->
    NewBuffer = Buffer#{code => integer_to_list(Code)},
    log_method(Code, Resp, NewBuffer);
log_code(Code, Resp, Buffer) ->
    log_method(Code, Resp, Buffer).

log_method(Code, Resp = #{method := Method}, Buffer)
  when is_binary(Method) ->
    NewBuffer = Buffer#{method => binary_to_list(Method)},
    log_path(Code, Resp, NewBuffer);
log_method(Code, Resp, Buffer) ->
    log_path(Code, Resp, Buffer).

log_path(Code, Resp = #{path := Path}, Buffer)
  when is_binary(Path) ->
    NewBuffer = Buffer#{path => binary_to_list(Path)},
    log_peer(Code, Resp, NewBuffer);
log_path(Code, Resp, Buffer) ->
    log_peer(Code, Resp, Buffer).

log_peer(Code, Resp = #{peer := {IP={A,B,C,D},Port}}, Buffer)
  when is_integer(A), is_integer(B), is_integer(C), is_integer(D),
       is_integer(Port) ->
    PeerIP = inet:ntoa(IP),
    PeerPort = integer_to_list(Port),
    NewBuffer = Buffer#{
                        peer_ip => PeerIP,
                        peer_port => PeerPort
                       },
    log_body_length(Code, Resp, NewBuffer);
log_peer(Code, Resp, Buffer) ->
    log_body_length(Code, Resp, Buffer).

log_body_length(Code, Resp = #{body_length := BodyLength}, Buffer)
  when is_integer(BodyLength) ->
    NewBuffer = Buffer#{body_length => integer_to_list(BodyLength)},
    log_version(Code, Resp, NewBuffer);
log_body_length(Code, Resp, Buffer) ->
    log_version(Code, Resp, Buffer).

log_version(_Code, _Resp = #{version := Version}, Buffer)
  when is_atom(Version) ->
    Buffer#{version => atom_to_list(Version)};
log_version(_Code, _Resp, Buffer) ->
    Buffer.

%%%===================================================================
%%% Private functions.
%%%===================================================================

%% @doc In order to be able to have a handler-side timeout, we need to
%% handle the request asynchronously. However, cowboy doesn't allow
%% reading the request's body from a process other than its handler's.
%% This following loop function allows us to work around this
%% limitation. (see https://github.com/ninenines/cowboy/issues/1374)
%% @end
loop(TimeoutRef, StartTime) ->
    receive
        {handled, {Status, Headers, Body, HandledReq}} ->
            timer:cancel(TimeoutRef),
            CowboyStatus = handle_custom_codes(Status),
            RepliedReq = cowboy_req:reply(CowboyStatus, Headers, Body, HandledReq),
            {stop, RepliedReq};
        {read_complete_body, From, Req, SizeLimit} ->
            case catch ar_http_req:body(Req, SizeLimit) of
                {'EXIT', body_budget_exhausted} ->
                    %% Answer in place of the handler, so that every endpoint
                    %% answers the same.
                    timer:cancel(TimeoutRef),
                    stop_handler(From),
                    reply_body_budget_exhausted(Req, StartTime);
                Term ->
                    From ! {read_complete_body, Term},
                    loop(TimeoutRef, StartTime)
            end;
        {timeout, HandlerPid, InitialReq} ->
            unlink(HandlerPid),
            exit(HandlerPid, handler_timeout),
            ?LOG_WARNING([{event, handler_timeout},
                          {peer, ar_http_util:arweave_peer(InitialReq)},
                          {method, cowboy_req:method(InitialReq)},
                          {path, cowboy_req:path(InitialReq)}]),
            reply_for_handler(500, <<"Handler timeout">>, InitialReq, StartTime)
    end.

%% @doc Have the handler process, which waits for its request body, give
%% up what it holds for the request, and wait until it is gone.
stop_handler(Handler) ->
    unlink(Handler),
    MonitorRef = monitor(process, Handler),
    Handler ! {read_complete_body, {'EXIT', body_budget_exhausted}},
    receive
        {'DOWN', MonitorRef, process, Handler, _Reason} ->
            ok
    after ?STOP_HANDLER_TIMEOUT_MS ->
        exit(Handler, kill),
        demonitor(MonitorRef, [flush])
    end.

%% @doc Answer a request the request body budget has no room for, which
%% arrived at StartTime in microseconds of monotonic time.
reply_body_budget_exhausted(Req, StartTime) ->
    ?LOG_DEBUG([{event, body_budget_exhausted},
                {method, cowboy_req:method(Req)},
                {path, cowboy_req:path(Req)}]),
    Body = jiffy:encode(#{ error => body_budget_exhausted }),
    reply_for_handler(503, Body, Req, StartTime).

%% @doc Reply in place of a handler process that was stopped, with the
%% headers and the access log entry its own reply would have had.
reply_for_handler(Status, Body, Req, StartTime) ->
    {Status, Headers, Body, Req} =
        add_cors_headers(Req, {Status, #{}, Body, Req}),
    Duration = erlang:monotonic_time(microsecond) - StartTime,
    log(Status, Req, #{ duration => Duration }),
    {stop, cowboy_req:reply(Status, Headers, Body, Req)}.

handle(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    handle(Peer, Req, Pid).

handle(Peer, Req, Pid) ->
    case ar_shutdown_manager:state() of
        shutdown ->
            {503, #{}, jiffy:encode(#{ error => shutdown }), Req};
        running ->
            Method = cowboy_req:method(Req),
            SplitPath = ar_http_iface_server:split_path(cowboy_req:path(Req)),
            case arweave_config:get([features, http_logging]) of
                true ->
                    ?LOG_INFO([
                               {event, http_request},
                               {method, Method},
                               {path, SplitPath},
                               {peer, arweave_lib_util:format_peer(Peer)}
                              ]);
                _ ->
                    do_nothing
            end,
            Response2 =
                case {ar_node:is_joined(), allow_before_join(Method, SplitPath)} of
                    {false, false} ->
                        not_joined(Req);
                    _ ->
                        handle4(Method, SplitPath, Req, Pid)
                end,
            add_cors_headers(Req, Response2)
    end.

add_cors_headers(Req, Response) ->
    case Response of
        {Status, Hdrs, Body, HandledReq} ->
            {Status, maps:merge(?CORS_HEADERS, Hdrs), Body, HandledReq};
        {Status, Body, HandledReq} ->
            {Status, ?CORS_HEADERS, Body, HandledReq};
        {error, timeout} ->
            {503, ?CORS_HEADERS, jiffy:encode(#{ error => timeout }), Req}
    end.

acquire_get_data_roots_semaphore() ->
    acquire_http_semaphore(get_data_roots, ?GET_DATA_ROOTS_SEMAPHORE_TIMEOUT).

acquire_http_semaphore(Name) ->
    acquire_http_semaphore(Name, ?DEFAULT_HTTP_SEMAPHORE_TIMEOUT_MS).

acquire_http_semaphore(Name, Timeout) ->
    case ar_semaphore:acquire(Name, Timeout) of
        ok ->
            ok;
        {error, timeout} ->
            {error, timeout};
        _ ->
            {error, timeout}
    end.

%% @doc Take the transaction data semaphore. The caller read the transaction
%% under the transaction semaphore and gives that one back first, so that a
%% request waiting for the data does not hold it.
acquire_get_tx_data_semaphore() ->
    ar_semaphore:release(get_tx),
    acquire_http_semaphore(get_tx_data).

timeout_response(Req) ->
    {503, #{}, jiffy:encode(#{ error => timeout }), Req}.

%% @doc Validate and store POST /data_roots entries under the data roots
%% semaphore, taken only after the client has sent the whole body. Look the
%% block up again here because a reorg may have replaced it during the read.
store_data_roots(DataRoots, Offset, Req) ->
    case acquire_get_data_roots_semaphore() of
        {error, timeout} ->
            timeout_response(Req);
        ok ->
            case ar_block_index:get_block_bounds(Offset) of
                not_found ->
                    {404, #{}, jiffy:encode(#{ error => not_found }), Req};
                Bounds ->
                    validate_and_store_data_roots(DataRoots, Offset, Bounds,
                        Req)
            end
    end.

validate_and_store_data_roots(DataRoots, Offset, Bounds, Req) ->
    {TXRoot, BlockSize, DataRootEntries} = DataRoots,
    {BlockStart, BlockEnd, _ExpectedTXRoot} = Bounds,
    case ar_data_roots:validate_data_roots(
            TXRoot, BlockSize, DataRootEntries, Offset, Bounds) of
        {ok, _} ->
            case catch ar_data_roots:store_block_sync(
                    BlockStart, BlockEnd, TXRoot, DataRootEntries,
                    ?DEFAULT_MODULE) of
                ok ->
                    {200, #{}, <<>>, Req};
                {'EXIT', _} ->
                    timeout_response(Req);
                {error, Reason} ->
                    {503, #{}, jiffy:encode(#{ error => Reason }), Req}
            end;
        {error, Reason} ->
            {400, #{}, jiffy:encode(#{ error => Reason }), Req}
    end.

-ifdef(TESTNET).
handle4(<<"POST">>, [<<"mine">>], Req, _Pid) ->
    ar_test_node:mine(),
    {200, #{}, <<>>, Req};

handle4(<<"GET">>, [<<"tx">>, <<"ready_for_mining">>], Req, _Pid) ->
    {200, #{},
     ar_serialize:jsonify(
       lists:map(
         fun arweave_lib_util:encode/1,
         ar_node:get_ready_for_mining_txs()
        )
      ),
     Req};

handle4(Method, SplitPath, Req, Pid) ->
    handle(Method, SplitPath, Req, Pid).
-else.
handle4(Method, SplitPath, Req, Pid) ->
    handle(Method, SplitPath, Req, Pid).
-endif.

%% Return network information from a given node.
%% GET request to endpoint /info.
handle(<<"GET">>, [], Req, _Pid) ->
    {200, #{}, ar_serialize:jsonify(ar_info:get_info()), Req};

handle(<<"GET">>, [<<"info">>], Req, _Pid) ->
    {200, #{}, ar_serialize:jsonify(ar_info:get_info()), Req};

handle(<<"GET">>, [<<"recent">>], Req, _Pid) ->
    {200, #{}, ar_serialize:jsonify(ar_info:get_recent()), Req};

handle(<<"GET">>, [<<"is_tx_blacklisted">>, EncodedTXID], Req, _Pid) ->
    case arweave_lib_util:safe_decode(EncodedTXID) of
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_tx_id }), Req};
        {ok, TXID} ->
            {200, #{}, jiffy:encode(ar_tx_blacklist:is_tx_blacklisted(TXID)), Req}
    end;

%% Some load balancers use 'HEAD's rather than 'GET's to tell if a node
%% is alive. Appease them.
handle(<<"HEAD">>, [], Req, _Pid) ->
    {200, #{}, <<>>, Req};
handle(<<"HEAD">>, [<<"info">>], Req, _Pid) ->
    {200, #{}, <<>>, Req};

%% Return permissive CORS headers for all endpoints.
handle(<<"OPTIONS">>, [<<"block">>], Req, _Pid) ->
    {200, #{<<"access-control-allow-methods">> => <<"GET, POST">>,
            <<"access-control-allow-headers">> => <<"Content-Type">>}, <<"OK">>, Req};
handle(<<"OPTIONS">>, [<<"tx">>], Req, _Pid) ->
    {200, #{<<"access-control-allow-methods">> => <<"GET, POST">>,
            <<"access-control-allow-headers">> => <<"Content-Type">>}, <<"OK">>, Req};
handle(<<"OPTIONS">>, [<<"peer">> | _], Req, _Pid) ->
    {200, #{<<"access-control-allow-methods">> => <<"GET, POST">>,
            <<"access-control-allow-headers">> => <<"Content-Type">>}, <<"OK">>, Req};
handle(<<"OPTIONS">>, _, Req, _Pid) ->
    {200, #{<<"access-control-allow-methods">> => <<"GET">>}, <<"OK">>, Req};

%% Return the current universal time in seconds.
handle(<<"GET">>, [<<"time">>], Req, _Pid) ->
    {200, #{}, integer_to_binary(os:system_time(second)), Req};

%% Return all mempool transactions.
%% GET request to endpoint /tx/pending.
handle(<<"GET">>, [<<"tx">>, <<"pending">>], Req, _Pid) ->
    {200, #{},
     ar_serialize:jsonify(
       %% Should encode
       lists:map(
         fun arweave_lib_util:encode/1,
         ar_mempool:get_all_txids()
        )
      ),
     Req};

%% Return outgoing transaction priority queue.
%% GET request to endpoint /queue.
%% @deprecated
handle(<<"GET">>, [<<"queue">>], Req, _Pid) ->
    {200, #{}, <<"[]">>, Req};

%% Return additional information about the transaction with the given identifier (hash).
%% GET request to endpoint /tx/{hash}/status.
handle(<<"GET">>, [<<"tx">>, Hash, <<"status">>], Req, _Pid) ->
    handle_get_tx_status(Hash, Req);

%% Return a JSON-encoded transaction.
%% GET request to endpoint /tx/{hash}.
handle(<<"GET">>, [<<"tx">>, Hash], Req, _Pid) ->
    handle_get_tx(Hash, Req, json, public);

%% Return a binary-encoded transaction.
%% GET request to endpoint /tx2/{hash}.
handle(<<"GET">>, [<<"tx2">>, Hash], Req, _Pid) ->
    handle_get_tx(Hash, Req, binary, public);

%% Return a possibly unconfirmed JSON-encoded transaction.
%% GET request to endpoint /unconfirmed_tx/{hash}.
handle(<<"GET">>, [<<"unconfirmed_tx">>, Hash], Req, _Pid) ->
    handle_get_unconfirmed_tx(Hash, Req, json);

%% Return a possibly unconfirmed binary-encoded transaction.
%% GET request to endpoint /unconfirmed_tx2/{hash}.
handle(<<"GET">>, [<<"unconfirmed_tx2">>, Hash], Req, _Pid) ->
    handle_get_unconfirmed_tx(Hash, Req, binary);

%% Return the data field of the transaction specified via the transaction ID (hash)
%% served as HTML.
%% GET request to endpoint /tx/{hash}/data.html
handle(<<"GET">>, [<<"tx">>, Hash, << "data.", _/binary >>], Req, _Pid) ->
    case arweave_config:get([features, serve_html_data]) of
        false ->
            {421, #{}, <<"Serving HTML data is disabled on this node.">>, Req};
        true ->
            case arweave_lib_util:safe_decode(Hash) of
                {error, invalid} ->
                    {400, #{}, <<"Invalid hash.">>, Req};
                {ok, ID} ->
                    maybe
                        ok ?= acquire_http_semaphore(get_tx,
                                ?GET_TX_FIELD_SEMAPHORE_TIMEOUT),
                        case read_public_tx(ID) of
                            unavailable ->
                                {404, #{ <<"content-type">> =>
                                        <<"text/html; charset=utf-8">> },
                                    sendfile("genesis_data/not_found.html"),
                                    Req};
                            hidden ->
                                {202, #{}, <<"Pending">>, Req};
                            #tx{} = TX ->
                                serve_tx_html_data(Req, TX)
                        end
                    else
                        {error, timeout} ->
                            timeout_response(Req)
                    end
            end
    end;

handle(<<"GET">>, [<<"sync_buckets">>], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_sync_record),
        {ok, Binary} ?= arweave_storage:get_serialized_buckets(byte),
        {200, #{}, Binary, Req}
    else
        {error, not_initialized} ->
            {500, #{}, jiffy:encode(#{ error => not_initialized }), Req};
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"footprint_buckets">>], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_sync_record),
        {ok, Binary} ?= arweave_storage:get_serialized_buckets(footprint),
        {200, #{}, Binary, Req}
    else
        {error, not_initialized} ->
            {500, #{}, jiffy:encode(#{ error => not_initialized }), Req};
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"data_sync_record">>], Req, _Pid) ->
    Options = #{ format => content_type_format(Req), random_subset => true },
    maybe
        ok ?= acquire_http_semaphore(get_sync_record),
        {ok, Binary} ?= arweave_storage:get_serialized_sync_record(Options),
        {200, #{}, Binary, Req}
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"data_sync_record">>, EncodedStart, EncodedLimit], Req, _Pid) ->
    case catch ar_serialize:parse_integer(EncodedStart) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => invalid_start_encoding }), Req};
        Start when Start < 0 ->
            {400, #{}, jiffy:encode(#{ error => invalid_start_value }), Req};
        Start ->
            case catch ar_serialize:parse_integer(EncodedLimit) of
                {'EXIT', _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_limit_encoding }), Req};
                Limit when Limit =< 0 ->
                    {400, #{}, jiffy:encode(#{ error => invalid_limit_value }), Req};
                Limit ->
                    case Limit > ?MAX_SHARED_SYNCED_INTERVALS_COUNT of
                        true ->
                            {400, #{}, jiffy:encode(#{ error => limit_too_big }), Req};
                        false ->
                            maybe
                                ok ?= acquire_http_semaphore(get_sync_record),
                                handle_get_data_sync_record(Start, Limit, Req)
                            else
                                {error, timeout} ->
                                    timeout_response(Req)
                            end
                    end
            end
    end;

handle(<<"GET">>, [<<"data_sync_record">>, EncodedStart, EncodedEnd, EncodedLimit], Req, _Pid) ->
    case catch ar_serialize:parse_integer(EncodedStart) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => invalid_start_encoding }), Req};
        Start when Start < 0 ->
            {400, #{}, jiffy:encode(#{ error => invalid_start_value }), Req};
        Start ->
            case catch ar_serialize:parse_integer(EncodedEnd) of
                {'EXIT', _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_end_encoding }), Req};
                End when End =< Start ->
                    {400, #{}, jiffy:encode(#{ error => invalid_range }), Req};
                End ->
                    case catch ar_serialize:parse_integer(EncodedLimit) of
                        {'EXIT', _} ->
                            {400, #{}, jiffy:encode(#{ error => invalid_limit_encoding }), Req};
                        Limit when Limit =< 0 ->
                            {400, #{}, jiffy:encode(#{ error => invalid_limit_value }), Req};
                        Limit ->
                            case Limit > ?MAX_SHARED_SYNCED_INTERVALS_COUNT of
                                true ->
                                    {400, #{}, jiffy:encode(#{ error => limit_too_big }), Req};
                                false ->
                                    maybe
                                        ok ?= acquire_http_semaphore(get_sync_record),
                                        handle_get_data_sync_record(Start, End, Limit, Req)
                                    else
                                        {error, timeout} ->
                                            timeout_response(Req)
                                    end
                            end
                    end
            end
    end;

%% Return the information about the presence of the data from the given footprint
%% in the given partition. The returned intervals contain global footprint record
%% offsets, as computed by arweave_lib_footprint:get_footprint_offset/1, of the chunks
%% belonging to the given footprint and present on this node. Each interval is a
%% ["Start", "End"] pair where Start is excluded and End is included. Adjacent
%% offsets in the record do not denote adjacent chunks in the weave: the footprint
%% is constructed like a replica 2.9 entropy footprint where chunks are spread out
%% across the partition, so consecutive record offsets are separated by
%% arweave_lib_constants:get_replica_2_9_footprints_per_partition() chunks.
%% Note that we do not only record footprints for replica_2_9 storage modules, but
%% for any packing, because we want to make it convenient for any client to fetch
%% the data from us. The response does not identify the packing.
%%
%% Example response, for partition 104 and footprint 6426 on mainnet, where the
%% footprint's record offsets are (1434904576, 1434905600]:
%% {
%%   "intervals": [
%%     ["1434904576", "1434904577"],
%%     ["1434904578", "1434904586"],
%%     ["1434904588", "1434905600"]
%%   ]
%% }
%%
%% Return 404 when no storage module is configured for the given partition.
%%
%% Return 400 when the partition or footprint number is not a non-negative integer or the
%% footprint number is too large.
%%
%% GET /footprints/{partition_number}/{footprint_number}
handle(<<"GET">>, [<<"footprints">>, EncodedPartition, EncodedFootprintNumber], Req, _Pid) ->
    case catch ar_serialize:parse_integer(EncodedPartition) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => invalid_partition_encoding }), Req};
        Partition when Partition >= 0 ->
            case catch ar_serialize:parse_integer(EncodedFootprintNumber) of
                {'EXIT', _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_footprint_number_encoding }), Req};
                FootprintNumber when FootprintNumber >= 0 ->
                    maybe
                        ok ?= acquire_http_semaphore(get_sync_record),
                        handle_get_footprints(Partition, FootprintNumber, Req)
                    else
                        {error, timeout} ->
                            timeout_response(Req)
                    end;
                _ ->
                    {400, #{}, jiffy:encode(#{ error => negative_footprint_number }), Req}
            end;
        _ ->
            {400, #{}, jiffy:encode(#{ error => negative_partition_number }), Req}
    end;

handle(<<"GET">>, [<<"chunk">>, OffsetBinary], Req, _Pid) ->
    handle_get_chunk(OffsetBinary, Req, json);

handle(<<"GET">>, [<<"chunk_proof">>, OffsetBinary], Req, _Pid) ->
    handle_get_chunk_proof(OffsetBinary, Req, json);

handle(<<"GET">>, [<<"chunk2">>, OffsetBinary], Req, _Pid) ->
    handle_get_chunk(OffsetBinary, Req, binary);

handle(<<"GET">>, [<<"chunk_proof2">>, OffsetBinary], Req, _Pid) ->
    handle_get_chunk_proof(OffsetBinary, Req, binary);

handle(<<"GET">>, [<<"unconfirmed_chunk">>, EncodedTXID, OffsetBinary], Req, _Pid) ->
    handle_get_unconfirmed_chunk(EncodedTXID, OffsetBinary, Req);

handle(<<"GET">>, [<<"tx">>, EncodedID, <<"offset">>], Req, _Pid) ->
    case arweave_lib_util:safe_decode(EncodedID) of
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_address }), Req};
        {ok, ID} ->
            case ar_data_sync:get_tx_offset(ID) of
                {ok, {Offset, Size}} ->
                    ResponseBody = jiffy:encode(#{
                        offset => integer_to_binary(Offset),
                        size => integer_to_binary(Size)
                    }),
                    {200, #{}, ResponseBody, Req};
                {error, not_found} ->
                    {404, #{}, <<>>, Req};
                {error, failed_to_read_offset} ->
                    {500, #{}, <<>>, Req};
                {error, timeout} ->
                    {503, #{}, jiffy:encode(#{ error => timeout }), Req}
            end
    end;

%% Return data root metadata for the block containing the offset, >= BlockStartOffset, < BlockEndOffset.
%% Return only entries corresponding to non-empty transactions.
%% Return the complete list of entries in the order they appear in the data root index,
%% which corresponds to sorted #tx records in the block.
%% GET /data_roots/{offset}
handle(<<"GET">>, [<<"data_roots">>, OffsetBin], Req, _Pid) ->
    case catch ar_serialize:parse_integer(OffsetBin) of
        {'EXIT', _} ->
            {400, #{}, <<>>, Req};
        Offset when Offset < 0 ->
            {400, #{}, jiffy:encode(#{ error => negative_offset }), Req};
        Offset ->
            maybe
                ok ?= acquire_get_data_roots_semaphore(),
                {ok, {TXRoot, BlockSize, DataRootEntries}} ?= ar_data_roots:get_block(Offset),
                Payload = ar_serialize:data_roots_to_binary(
                            {TXRoot, BlockSize, DataRootEntries}
                           ),
                {200, #{}, Payload, Req}
            else
                {error, timeout} ->
                    {503, #{}, jiffy:encode(#{ error => timeout }), Req};
                {error, not_found} ->
                    {404, #{}, jiffy:encode(#{ error => not_found }), Req};
                _ ->
                    {500, #{}, <<>>, Req}
            end
    end;

%% Accept data roots for a given block offset (>= BlockStartOffset, < BlockEndOffset).
%% Expect only entries corresponding to non-empty transactions.
%% Expect the complete list of entries in the order they appear in the data root index,
%% which corresponds to sorted #tx records in the block.
%% POST /data_roots/{offset}
handle(<<"POST">>, [<<"data_roots">>, OffsetBin], Req, Pid) ->
    DiskPoolThreshold = ar_disk_pool:get_threshold(),
    ReadOffset =
        case catch ar_serialize:parse_integer(OffsetBin) of
            {'EXIT', _} ->
                {reply, {400, #{}, <<>>, Req}};
            Offset when Offset >= DiskPoolThreshold ->
                {reply, {400, #{}, jiffy:encode(#{ error => offset_above_disk_pool_threshold }), Req}};
            Offset when Offset < 0 ->
                {reply, {400, #{}, jiffy:encode(#{ error => negative_offset }), Req}};
            Offset ->
                case ar_block_index:get_block_bounds(Offset) of
                    not_found ->
                        {reply, {404, #{},
                            jiffy:encode(#{ error => not_found }), Req}};
                    {BlockStart, BlockEnd, ExpectedTXRoot} ->
                        case ar_data_roots:are_synced(BlockStart, BlockEnd,
                                ExpectedTXRoot, ?DEFAULT_MODULE) of
                            true ->
                                {reply, {200, #{}, <<>>, Req}};
                            false ->
                                Offset
                        end
                end
        end,
    case ReadOffset of
        {reply, Reply} ->
            Reply;
        Offset2 ->
            case read_complete_body(Req, Pid, ?MAX_SERIALIZED_DATA_ROOTS) of
                {ok, Body, Req2} ->
                    case ar_serialize:binary_to_data_roots(Body) of
                        {ok, DataRoots} ->
                            store_data_roots(DataRoots, Offset2, Req2);
                        _ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_format }), Req2}
                    end;
                {error, body_size_too_large} ->
                    {400, #{}, <<>>, Req};
                {error, timeout} ->
                    {503, #{}, jiffy:encode(#{ error => timeout }), Req}
            end
    end;

handle(<<"POST">>, [<<"chunk">>], Req, Pid) ->
    DataRootKnown =
        case get_data_root_from_headers(Req) of
            not_set ->
                ok;
            {ok, {DataRoot, DataSize}} ->
                case ar_data_sync:has_data_root(DataRoot, DataSize) of
                    true ->
                        ok;
                    false ->
                        {400, #{}, jiffy:encode(#{ error => data_root_not_found }),
                         Req}
                end
        end,
    ParseChunk =
        case DataRootKnown of
            ok ->
                parse_chunk(Req, Pid);
            Reply2 ->
                Reply2
        end,
    case ParseChunk of
        {ok, {Proof, Req2}} ->
            case acquire_http_semaphore(post_chunk, 5000) of
                ok ->
                    handle_post_chunk(Proof, Req2);
                {error, timeout} ->
                    timeout_response(Req2)
            end;
        Reply3 ->
            Reply3
    end;

%% Accept an announcement of a block. Reply 412 (no previous block),
%% 200 (optionally specifying missing transactions and chunk in the response)
%% or 208 (already processing the block).
handle(<<"POST">>, [<<"block_announcement">>], Req, Pid) ->
    case read_complete_body(Req, Pid, ?MAX_SERIALIZED_BLOCK_ANNOUNCEMENT) of
        {ok, Body, Req2} ->
            try ar_serialize:binary_to_block_announcement(Body) of
                {ok, #block_announcement{} = Announcement} ->
                    handle_block_announcement(Announcement, Req2);
                {error, _Reason} ->
                    {400, #{}, <<>>, Req2}
            catch
                _:_ ->
                    {400, #{}, <<>>, Req2}
            end;
        {error, body_size_too_large} ->
            {400, #{}, <<>>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end;

%% Accept a JSON-encoded block with Base64Url encoded fields.
handle(<<"POST">>, [<<"block">>], Req, Pid) ->
    post_block(request, {Req, Pid, json}, erlang:timestamp());

%% Accept a binary-encoded block.
handle(<<"POST">>, [<<"block2">>], Req, Pid) ->
    erlang:put(post_block2, true),
    post_block(request, {Req, Pid, binary}, erlang:timestamp());

%% Accept a (partial) solution from a pool or a CM node and validate it.
%%
%% If the node is a CM exit node and a pool client, send the given solution to
%% the pool and return an empty JSON object.
%%
%% If the node is a pool server, return a JSON object:
%% {
%%   "indep_hash": "",
%%   "status": ""
%% },
%% where the status is one of "accepted", "accepted_block", "rejected_bad_poa",
%% "rejected_wrong_hash", "rejected_bad_vdf", "rejected_mining_address_banned",
%% "stale", "rejected_vdf_not_found", "rejected_missing_key_file",
%% "rejected_invalid_packing_difficulty".
%% If the solution is partial, "indep_hash" string is empty.
handle(<<"POST">>, [<<"partial_solution">>], Req, Pid) ->
    handle_post_partial_solution(Req, Pid);

%% Return the information about up to ?GET_JOBS_COUNT latest VDF steps and a difficulty.
%%
%% If the given VDF output is present in the latest 10 VDF steps, return only the steps
%% strictly above the given output. If the given output is our latest output,
%% wait for up to ?GET_JOBS_TIMEOUT_S and return an empty list if no new steps are
%% computed by the time. Also, only return the steps strictly above the latest block.
%%
%% If we are a pool server, return the current network difficulty along with the VDF
%% information.
%%
%% If we are a CM exit node and a pool client, return the partial difficulty provided
%% by the pool.
%%
%% Return a JSON object:
%% {
%%   "jobs":
%%     [
%%       {"nonce_limiter_output": "...", "step_number": "...", "partition_upper_bound": "..."},
%%       ...
%%     ],
%%   "partial_diff": "...",
%%   "next_seed": "...",
%%   "interval_number": "...",
%%   "next_vdf_difficulty": "..."
%% }
handle(<<"GET">>, [<<"jobs">>, EncodedPrevOutput], Req, _Pid) ->
    case arweave_lib_util:safe_decode(EncodedPrevOutput) of
        {ok, PrevOutput} ->
            handle_get_jobs(PrevOutput, Req);
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_prev_output }), Req}
    end;

handle(<<"GET">>, [<<"jobs">>], Req, _Pid) ->
    handle_get_jobs(<<>>, Req);

handle(<<"POST">>, [<<"pool_cm_jobs">>], Req, Pid) ->
    handle_post_pool_cm_jobs(Req, Pid);

%% Generate a wallet and receive a secret key identifying it.
%% Requires internal_api_secret startup option to be set.
%% WARNING: only use it if you really really know what you are doing.
handle(<<"POST">>, [<<"wallet">>], Req, _Pid) ->
    case check_internal_api_secret(Req) of
        pass ->
            WalletAccessCode = arweave_lib_util:encode(crypto:strong_rand_bytes(32)),
            case ar_wallet:new_keyfile(?DEFAULT_KEY_TYPE, WalletAccessCode) of
                {error, Reason} ->
                    ?LOG_ERROR([{event, failed_to_create_new_wallet},
                                {reason, io_lib:format("~p", [Reason])}]),
                    {500, #{}, <<>>, Req};
                {_, Pub} ->
                    ResponseProps = [
                        {<<"wallet_address">>, arweave_lib_util:encode(ar_wallet:to_address(Pub))},
                        {<<"wallet_access_code">>, WalletAccessCode}
                    ],
                    {200, #{}, ar_serialize:jsonify({ResponseProps}), Req}
            end;
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

%% Accept a new JSON-encoded transaction.
%% POST request to endpoint /tx.
handle(<<"POST">>, [<<"tx">>], Req, Pid) ->
    handle_post_tx({Req, Pid, json});

%% Accept a new binary-encoded transaction.
%% POST request to endpoint /tx2.
handle(<<"POST">>, [<<"tx2">>], Req, Pid) ->
    handle_post_tx({Req, Pid, binary});

%% Sign and send a tx to the network.
%% Fetches the wallet by the provided key generated via POST /wallet.
%% Requires internal_api_secret startup option to be set.
%% WARNING: only use it if you really really know what you are doing.
handle(<<"POST">>, [<<"unsigned_tx">>], Req, Pid) ->
    case check_internal_api_secret(Req) of
        pass ->
            case read_complete_body(Req, Pid) of
                {ok, Body, Req2} ->
                    case catch ar_serialize:dejsonify(Body) of
                        {UnsignedTXProps} ->
                            WalletAccessCode =
                                proplists:get_value(<<"wallet_access_code">>,
                                    UnsignedTXProps),
                            %% ar_serialize:json_struct_to_tx/1 requires all properties to
                            %% be there, so we're adding id, owner and signature with bogus
                            %% values. These will later be overwritten in ar_tx:sign/2
                            FullTxProps = lists:append(
                                proplists:delete(<<"wallet_access_code">>, UnsignedTXProps),
                                [
                                    {<<"id">>, arweave_lib_util:encode(crypto:strong_rand_bytes(32))},
                                    {<<"owner">>, arweave_lib_util:encode(<<"owner placeholder">>)},
                                    {<<"signature">>, arweave_lib_util:encode(<<"signature placeholder">>)}
                                ]
                            ),
                            KeyPair = ar_wallet:load_keyfile(
                                ar_wallet:wallet_filepath(WalletAccessCode)),
                            UnsignedTX = ar_serialize:json_struct_to_tx({FullTxProps}),
                            Data = UnsignedTX#tx.data,
                            DataSize = byte_size(Data),
                            DataRoot = case DataSize > 0 of
                                true ->
                                    TreeTX = ar_tx:generate_chunk_tree(#tx{ data = Data }),
                                    TreeTX#tx.data_root;
                                false ->
                                    <<>>
                            end,
                            Format2TX = UnsignedTX#tx{
                                format = 2,
                                data_size = DataSize,
                                data_root = DataRoot
                            },
                            SignedTX = ar_tx:sign(Format2TX, KeyPair),
                            Peer = ar_http_util:arweave_peer(Req),
                            Reply = ar_serialize:jsonify({[{<<"id">>,
                                arweave_lib_util:encode(SignedTX#tx.id)}]}),
                            case handle_post_tx(Req2, Peer, SignedTX) of
                                ok ->
                                    {200, #{}, Reply, Req2};
                                {error_response, {Status, Headers, ErrBody}} ->
                                    {Status, Headers, ErrBody, Req2}
                            end;
                        _ ->
                            {400, #{}, <<"Invalid JSON.">>, Req2}
                    end;
                {error, body_size_too_large} ->
                    {413, #{}, <<"Payload too large">>, Req};
                {error, timeout} ->
                    {500, #{}, <<"Handler timeout">>, Req}
            end;
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

%% Return the list of peers held by the node.
%% GET request to endpoint /peers.
handle(<<"GET">>, [<<"peers">>], Req, _Pid) ->
    {200, #{},
     ar_serialize:jsonify(
       [
        arweave_lib_util:format_peer(P)
        ||
           P <- ar_peers:get_peers(current),
           P /= ar_http_util:arweave_peer(Req),
           ar_peers:is_public_peer(P)
       ]
      ),
     Req};

%% Return the inflation reward emitted at the given block.
%% GET request to endpoint /price/{height}.
handle(<<"GET">>, [<<"inflation">>, EncodedHeight], Req, _Pid) ->
    case catch ar_serialize:parse_integer(EncodedHeight) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => height_must_be_an_integer }), Req};
        Height when Height < 0 ->
            {400, #{}, jiffy:encode(#{ error => height_must_be_non_negative }), Req};
        Height when Height > 13000000 -> % An approximate number.
            {200, #{}, "0", Req};
        Height ->
            {200, #{}, integer_to_list(trunc(ar_inflation:calculate(Height))), Req}
    end;

%% Return the estimated transaction fee not including a new wallet fee.
%% GET request to endpoint /price/{bytes}.
handle(<<"GET">>, [<<"price">>, SizeInBytesBinary], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, Req,
                     fun(Size) -> estimate_tx_fee(Size, <<>>) end, maybe_json);

%% Return the estimated transaction fee not (including a new wallet fee) along with the
%% denomination code.
%% GET request to endpoint /price2/{bytes}.
handle(<<"GET">>, [<<"price2">>, SizeInBytesBinary], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, Req,
                     fun(Size) -> estimate_tx_fee(Size, <<>>) end, json);

%% Return the optimistic transaction fee not (including a new wallet fee) along with the
%% denomination code.
%% GET request to endpoint /optimistic_price/{bytes}.
handle(<<"GET">>, [<<"optimistic_price">>, SizeInBytesBinary], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, Req,
                     fun(Size) -> estimate_tx_fee(Size, <<>>, optimistic) end, json);

%% Return the estimated transaction fee (including a new wallet fee if the given address
%% is not found in the account tree).
%% GET request to endpoint /price/{bytes}/{address}.
handle(<<"GET">>, [<<"price">>, SizeInBytesBinary, EncodedAddr], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, EncodedAddr, Req,
                     fun(Size, Addr) -> estimate_tx_fee(Size, Addr) end, maybe_json);

%% Return the estimated transaction fee (including a new wallet fee if the given address
%% is not found in the account tree) along with the denomination code.
%% GET request to endpoint /price2/{bytes}/{address}.
handle(<<"GET">>, [<<"price2">>, SizeInBytesBinary, EncodedAddr], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, EncodedAddr, Req,
                     fun(Size, Addr) -> estimate_tx_fee(Size, Addr) end, json);

%% Return the estimated transaction fee (including a new wallet fee if the given address
%% is not found in the account tree) along with the denomination code.
%% GET request to endpoint /optimistic_price/{bytes}/{address}.
handle(<<"GET">>, [<<"optimistic_price">>, SizeInBytesBinary, EncodedAddr], Req, _Pid) ->
    handle_get_price(SizeInBytesBinary, EncodedAddr, Req,
                     fun(Size, Addr) -> estimate_tx_fee(Size, Addr, optimistic) end, json);

%% Return the estimated transaction fee not including a new wallet fee. The fee is estimated
%% using the new pricing scheme.
%% GET request to endpoint /v2price/{bytes}.
handle(<<"GET">>, [<<"v2price">>, SizeInBytesBinary], Req, _Pid) ->
    case catch ar_serialize:parse_integer(SizeInBytesBinary) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }), Req};
        Size ->
            Fee = estimate_tx_fee_v2(Size, <<>>),
            {200, #{}, integer_to_binary(Fee), Req}
    end;

%% Return the estimated transaction fee (including a new wallet fee if the given address
%% is not found in the account tree). The fee is estimated using the new pricing scheme.
%% GET request to endpoint /v2price/{bytes}/{address}.
handle(<<"GET">>, [<<"v2price">>, SizeInBytesBinary, EncodedAddr], Req, _Pid) ->
    case ar_wallet:base64_address_with_optional_checksum_to_decoded_address_safe(
           EncodedAddr) of
        {error, invalid} ->
            {400, #{}, <<"Invalid address.">>, Req};
        {ok, Addr} ->
            case catch ar_serialize:parse_integer(SizeInBytesBinary) of
                {'EXIT', _} ->
                    {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }),
                     Req};
                Size ->
                    Fee = estimate_tx_fee_v2(Size, Addr),
                    {200, #{}, integer_to_binary(Fee), Req}
            end
    end;

handle(<<"GET">>, [<<"reward_history">>, EncodedBH], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_reward_history),
        {ok, BH} ?= arweave_lib_util:safe_decode(EncodedBH),
        Fork_2_6 = arweave_lib_constants:height_2_6(),
        case ar_block_cache:get_block_and_status(block_cache, BH) of
            {#block{ height = Height, reward_history = RewardHistory }, {Status, _}}
              when (Status == on_chain orelse Status == validated),
                   Height >= Fork_2_6 ->
                RewardHistory2 = ar_rewards:trim_buffered_reward_history(Height,
                    RewardHistory),
                {200, #{}, ar_serialize:reward_history_to_binary(RewardHistory2),
                 Req};
            _ ->
                {404, #{}, <<>>, Req}
        end
    else
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_block_hash }), Req};
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"block_time_history">>, EncodedBH], Req, _Pid) ->
    case arweave_lib_util:safe_decode(EncodedBH) of
        {ok, BH} ->
            Fork_2_7 = arweave_lib_constants:height_2_7(),
            case ar_block_cache:get_block_and_status(block_cache, BH) of
                {#block{ height = Height,
                         block_time_history = BlockTimeHistory }, {Status, _}}
                  when (Status == on_chain orelse Status == validated),
                       Height >= Fork_2_7 ->
                    {200, #{}, ar_serialize:block_time_history_to_binary(
                        BlockTimeHistory), Req};
                _ ->
                    {404, #{}, <<>>, Req}
            end;
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_block_hash }), Req}
    end;

%% Return the current JSON-encoded hash list held by the node.
%% GET request to endpoint /block_index.
handle(<<"GET">>, [<<"hash_list">>], Req, _Pid) ->
    handle(<<"GET">>, [<<"block_index">>], Req, _Pid);

handle(<<"GET">>, [<<"block_index">>], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_block_index),
        false ?= ar_node:get_height() >= arweave_lib_constants:height_2_6(),
        BI = ar_node:get_block_index(),
        {200, #{},
         ar_serialize:jsonify(
           ar_serialize:block_index_to_json_struct(
             format_bi_for_peer(BI, Req)
            )
          ),
         Req}
    else
        true ->
            {400, #{}, jiffy:encode(#{ error => not_supported_since_fork_2_6 }), Req};
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return the current binary-encoded block index held by the node.
%% GET request to endpoint /block_index2.
handle(<<"GET">>, [<<"block_index2">>], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_block_index),
        false ?= ar_node:get_height() >= arweave_lib_constants:height_2_6(),
        BI = ar_node:get_block_index(),
        Bin = ar_serialize:block_index_to_binary(BI),
        {200, #{}, Bin, Req}
    else
        true ->
            {400, #{}, jiffy:encode(#{ error => not_supported_since_fork_2_6 }), Req};
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"hash_list">>, From, To], Req, _Pid) ->
    handle(<<"GET">>, [<<"block_index">>, From, To], Req, _Pid);

handle(<<"GET">>, [<<"hash_list2">>, From, To], Req, _Pid) ->
    handle(<<"GET">>, [<<"block_index2">>, From, To], Req, _Pid);

handle(<<"GET">>, [<<"block_index2">>, From, To], Req, _Pid) ->
    erlang:put(encoding, binary),
    handle(<<"GET">>, [<<"block_index">>, From, To], Req, _Pid);

handle(<<"GET">>, [<<"block_index">>, From, To], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_block_index),
        Props =
            ets:select(
              node_state,
              [{{'$1', '$2'},
                [{'or',
                  {'==', '$1', height},
                  {'==', '$1', recent_block_index}}], ['$_']}]
             ),
        Height = proplists:get_value(height, Props),
        RecentBI = proplists:get_value(recent_block_index, Props),
        try
            Start = ar_serialize:parse_integer(From),
            End = ar_serialize:parse_integer(To),
            Encoding = case erlang:get(encoding) of undefined -> json; Enc -> Enc end,
            handle_get_block_index_range(Start, End, Height, RecentBI, Req, Encoding)
        catch _:_ ->
                {400, #{}, jiffy:encode(#{ error => invalid_range }), Req}
        end
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

handle(<<"GET">>, [<<"recent_hash_list">>], Req, _Pid) ->
    Encoded = [arweave_lib_util:encode(H) || H <- ar_node:get_block_anchors()],
    {200, #{}, ar_serialize:jsonify(Encoded), Req};

%% Accept the list of independent block hashes ordered from oldest to newest
%% and return the deviation of our hash list from the given one.
%% Peers may use this endpoint to make sure they did not miss blocks or learn
%% about the missed blocks and their transactions so that they can catch up quickly.
handle(<<"GET">>, [<<"recent_hash_list_diff">>], Req, Pid) ->
    case read_complete_body(Req, Pid, ?MAX_SERIALIZED_RECENT_HASH_LIST_DIFF) of
        {ok, Body, Req2} ->
            case decode_recent_hash_list(Body) of
                {ok, ReverseHL} ->
                    {BlockTXPairs, _}
                        = ar_block_cache:get_longest_chain_cache(block_cache),
                    case get_recent_hash_list_diff(ReverseHL,
                            lists:reverse(BlockTXPairs)) of
                        no_intersection ->
                            {404, #{}, <<>>, Req2};
                        Bin ->
                            {200, #{}, Bin, Req2}
                    end;
                error ->
                    {400, #{}, <<>>, Req2}
            end;
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req};
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req}
    end;

%% Return the sum of all the existing accounts in the latest state, in Winston.
%% GET request to endpoint /total_supply.
handle(<<"GET">>, [<<"total_supply">>], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_wallet_list),
        B = ar_node:get_current_block(),
        TotalSupply = get_total_supply_cached(B#block.wallet_list,
                                              B#block.denomination),
        {200, #{}, integer_to_binary(TotalSupply), Req}
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return the height and the block hash of the ECDSA settled set, the number of
%% its entries and the XOR of their SHA-256 hashes (to verify a download).
%% GET request to endpoint /ecdsa_settled.
handle(<<"GET">>, [<<"ecdsa_settled">>], Req, _Pid) ->
    case ar_ecdsa_settled:get_state() of
        {ok, {Height, BH, Count, XOR}} ->
            EncodedXOR = arweave_lib_util:encode(<< XOR:256 >>),
            {200, #{}, jiffy:encode(#{ height => Height,
                    indep_hash => arweave_lib_util:encode(BH), count => Count,
                    xor_checksum => EncodedXOR }), Req};
        _ ->
            ecdsa_settled_not_available_response(Req)
    end;

%% Return up to ?ECDSA_SETTLED_CHUNK_SIZE {TXID, Height, Hash} entries of the
%% ECDSA settled set with identifiers bigger than the given cursor, in
%% ascending order. Hash is the SHA-256 hash of the signature data segment.
%% GET request to endpoint /ecdsa_settled/{cursor}.
handle(<<"GET">>, [<<"ecdsa_settled">>, EncodedCursor], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_ecdsa_settled),
        process_get_ecdsa_settled_chunk(EncodedCursor, Req)
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return the current wallet list held by the node.
%% GET request to endpoint /wallet_list.
handle(<<"GET">>, [<<"wallet_list">>], Req, _Pid) ->
    H = ar_node:get_current_block_hash(),
    process_request(get_block, [<<"hash">>, arweave_lib_util:encode(H), <<"wallet_list">>], Req);

%% Return a bunch of wallets, up to ?WALLET_LIST_CHUNK_SIZE, from the tree with
%% the given root hash. The wallet addresses are picked in the ascending alphabetical order.
handle(<<"GET">>, [<<"wallet_list">>, EncodedRootHash], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_wallet_list),
        process_get_wallet_list_chunk(EncodedRootHash, first, Req)
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return a bunch of wallets, up to ?WALLET_LIST_CHUNK_SIZE, from the tree with
%% the given root hash, starting with the provided cursor, taken the wallet addresses
%% are picked in the ascending alphabetical order.
handle(<<"GET">>, [<<"wallet_list">>, EncodedRootHash, EncodedCursor], Req, _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_wallet_list),
        process_get_wallet_list_chunk(EncodedRootHash, EncodedCursor, Req)
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return the balance of the given address from the wallet tree with the given root hash.
handle(<<"GET">>, [<<"wallet_list">>, EncodedRootHash, EncodedAddr, <<"balance">>], Req,
       _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_wallet_list),
        process_get_wallet_list_balance(EncodedRootHash, EncodedAddr, Req)
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Share your IP with another peer.
%% @deprecated To make a node learn your IP, you can make any request to it.
handle(<<"POST">>, [<<"peers">>], Req, _Pid) ->
    {200, #{}, <<>>, Req};

%% Return the balance of the wallet specified via wallet_address.
%% GET request to endpoint /wallet/{wallet_address}/balance.
handle(<<"GET">>, [<<"wallet">>, Addr, <<"balance">>], Req, _Pid) ->
    case ar_wallet:base64_address_with_optional_checksum_to_decoded_address_safe(Addr) of
        {error, invalid} ->
            {400, #{}, <<"Invalid address.">>, Req};
        {ok, AddrOK} ->
            case ar_node:get_balance(AddrOK) of
                node_unavailable ->
                    {503, #{}, <<"Internal timeout.">>, Req};
                Balance ->
                    {200, #{}, integer_to_binary(Balance), Req}
            end
    end;

%% Return the sum of reserved mining rewards of the given account.
%% GET request to endpoint /wallet/{wallet_address}/reserved_rewards_total.
handle(<<"GET">>, [<<"wallet">>, Addr, <<"reserved_rewards_total">>], Req, _Pid) ->
    case ar_wallet:base64_address_with_optional_checksum_to_decoded_address_safe(Addr) of
        {ok, AddrOK} when byte_size(AddrOK) == 32 ->
            B = ar_node:get_current_block(),
            Sum = ar_rewards:get_total_reward_for_address(AddrOK, B),
            {200, #{}, integer_to_binary(Sum), Req};
        _ ->
            {400, #{}, <<"Invalid address.">>, Req}
    end;

%% Return the last transaction ID (hash) for the wallet specified via wallet_address.
%% GET request to endpoint /wallet/{wallet_address}/last_tx.
handle(<<"GET">>, [<<"wallet">>, Addr, <<"last_tx">>], Req, _Pid) ->
    case ar_wallet:base64_address_with_optional_checksum_to_decoded_address_safe(Addr) of
        {error, invalid} ->
            {400, #{}, <<"Invalid address.">>, Req};
        {ok, AddrOK} ->
            {200, #{},
             arweave_lib_util:encode(
               ?OK(ar_node:get_last_tx(AddrOK))
              ),
             Req}
    end;

%% Return a block anchor to use for building transactions.
handle(<<"GET">>, [<<"tx_anchor">>], Req, _Pid) ->
    List = ar_node:get_block_anchors(),
    SuggestedAnchor = lists:nth(min(length(List), ?SUGGESTED_TX_ANCHOR_DEPTH), List),
    {200, #{}, arweave_lib_util:encode(SuggestedAnchor), Req};

%% Return the JSON-encoded block with the given height or hash.
%% GET request to endpoint /block/{height|hash}/{height|hash}.
handle(<<"GET">>, [<<"block">>, Type, ID], Req, Pid)
  when Type == <<"height">> orelse Type == <<"hash">> ->
    handle_get_block(Type, ID, Req, Pid, json);

%% Return the binary-encoded block with the given height or hash.
%% GET request to endpoint /block2/{height|hash}/{height|hash}.
%% Optionally accept an HTTP body, up to 125 bytes - the encoded
%% transaction indices where the Nth bit being 1 asks to include
%% the Nth transaction in the alphabetical order (not just its identifier)
%% in the response. The node only includes transactions in the response
%% when the corresponding indices are present in the request and those
%% transactions are found in the block cache - the motivation is to keep
%% the endpoint lightweight.
handle(<<"GET">>, [<<"block2">>, Type, ID], Req, Pid)
  when Type == <<"height">> orelse Type == <<"hash">> ->
    handle_get_block(Type, ID, Req, Pid, binary);

%% Return block or block field.
handle(<<"GET">>, [<<"block">>, Type, ID, Field], Req, _Pid)
  when Type == <<"height">> orelse Type == <<"hash">> ->
    process_request(get_block, [Type, ID, Field], Req);

%% Return the balance of the given wallet at the given block.
handle(<<"GET">>, [<<"block">>, <<"height">>, Height, <<"wallet">>, Addr, <<"balance">>], Req,
       _Pid) ->
    maybe
        ok ?= acquire_http_semaphore(get_wallet_list),
        handle_get_block_wallet_balance(Height, Addr, Req)
    else
        {error, timeout} ->
            timeout_response(Req)
    end;

%% Return the current block.
%% GET request to endpoint /block/current.
handle(<<"GET">>, [<<"block">>, <<"current">>], Req, Pid) ->
    case ar_node:get_current_block_hash() of
        not_joined ->
            not_joined(Req);
        H when is_binary(H) ->
            handle(<<"GET">>, [<<"block">>, <<"hash">>, arweave_lib_util:encode(H)], Req, Pid)
    end;

%% DEPRECATED (12/07/2018)
handle(<<"GET">>, [<<"current_block">>], Req, Pid) ->
    handle(<<"GET">>, [<<"block">>, <<"current">>], Req, Pid);

%% Return a given field of the transaction specified by the transaction ID (hash).
%% GET request to endpoint /tx/{hash}/{field}
%%
%% {field} := { id | last_tx | owner | ecdsa_owner | tags | target | quantity |
%%              data | signature | reward }
%%
%% The owner field is empty for ECDSA transactions. The ecdsa_owner field is the
%% public key recovered from the signature for ECDSA transactions and empty for
%% other transactions.
handle(<<"GET">>, [<<"tx">>, Hash, Field], Req, _Pid) ->
    ReadTX =
        case arweave_lib_util:safe_decode(Hash) of
            {error, invalid} ->
                {reply, {400, #{}, <<"Invalid hash.">>, Req}};
            {ok, ID} ->
                case acquire_http_semaphore(get_tx,
                        ?GET_TX_FIELD_SEMAPHORE_TIMEOUT) of
                    ok ->
                        {read_public_tx(ID), ID};
                    {error, timeout} ->
                        {reply, timeout_response(Req)}
                end
        end,
    case ReadTX of
        {unavailable, TXID} ->
            case is_a_pending_tx(TXID) of
                true ->
                    {202, #{}, <<"Pending">>, Req};
                false ->
                    {404, #{}, <<"Not Found.">>, Req}
            end;
        {hidden, _TXID} ->
            {202, #{}, <<"Pending">>, Req};
        {reply, Reply} ->
            Reply;
        {#tx{} = TX, _} ->
            case Field of
                <<"tags">> ->
                    {200, #{}, ar_serialize:jsonify(lists:map(
                        fun({Name, Value}) ->
                            {[{name, arweave_lib_util:encode(Name)},
                                {value, arweave_lib_util:encode(Value)}]}
                        end,
                        TX#tx.tags)), Req};
                <<"data">> ->
                    serve_tx_data(Req, TX);
                <<"ecdsa_owner">> ->
                    {200, #{}, ecdsa_owner(TX), Req};
                _ ->
                    case catch binary_to_existing_atom(Field) of
                        {'EXIT', _} ->
                            {400, #{}, jiffy:encode(#{ error => invalid_field }), Req};
                        FieldAtom ->
                            {TXJSON} = ar_serialize:tx_to_json_struct(TX),
                            case val_for_key(FieldAtom, TXJSON) of
                                false ->
                                    {400, #{}, jiffy:encode(#{ error => invalid_field }),
                                     Req};
                                Val when is_integer(Val) ->
                                    {200, #{}, integer_to_binary(Val), Req};
                                Val ->
                                    {200, #{}, Val, Req}
                            end
                    end
            end
    end;

%% Return the current block hieght, or 500.
handle(Method, [<<"height">>], Req, _Pid)
  when (Method == <<"GET">>) or (Method == <<"HEAD">>) ->
    H = ar_node:get_height(),
    {200, #{}, integer_to_binary(H), Req};

%% If we are given a hash with no specifier (block, tx, etc), assume that
%% the user is requesting the data from the TX associated with that hash.
%% Optionally allow a file extension.
handle(<<"GET">>, [<<Hash:43/binary, MaybeExt/binary>>], Req, Pid) ->
    handle(<<"GET">>, [<<"tx">>, Hash, <<"data.", MaybeExt/binary>>], Req, Pid);

%% Accept a nonce limiter (VDF) update from a configured peer, if any.
%% POST request to /vdf.
handle(<<"POST">>, [<<"vdf">>], Req, Pid) ->
    handle_post_vdf(Req, Pid);

%% Serve an VDF update to a configured VDF client.
%% GET request to /vdf.
handle(<<"GET">>, [<<"vdf">>], Req, _Pid) ->
    handle_get_vdf(Req, get_update, 2);

%% Serve an VDF update to a configured VDF client.
%% GET request to /vdf2.
handle(<<"GET">>, [<<"vdf2">>], Req, _Pid) ->
    handle_get_vdf(Req, get_update, 2);

%% Serve the current VDF session to a configured VDF client.
%% GET request to /vdf/session.
handle(<<"GET">>, [<<"vdf">>, <<"session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_session, 2);

%% Serve the current VDF session to a configured VDF client.
%% GET request to /vdf2/session.
handle(<<"GET">>, [<<"vdf2">>, <<"session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_session, 2);

%% Serve the current VDF session to a configured VDF client.
%% GET request to /vdf3/session.
handle(<<"GET">>, [<<"vdf3">>, <<"session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_session, 3);

%% Serve the current VDF session to a configured VDF client.
%% GET request to /vdf3/session.
handle(<<"GET">>, [<<"vdf4">>, <<"session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_session, 4);

%% Serve the previous VDF session to a configured VDF client.
%% GET request to /vdf/previous_session.
handle(<<"GET">>, [<<"vdf">>, <<"previous_session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_previous_session, 2);

%% Serve the previous VDF session to a configured VDF client.
%% GET request to /vdf2/previous_session.
handle(<<"GET">>, [<<"vdf2">>, <<"previous_session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_previous_session, 2);

%% Serve the previous VDF session to a configured VDF client.
%% GET request to /vdf4/previous_session.
handle(<<"GET">>, [<<"vdf4">>, <<"previous_session">>], Req, _Pid) ->
    handle_get_vdf(Req, get_previous_session, 4);

handle(<<"GET">>, [<<"coordinated_mining">>, <<"partition_table">>], Req, _Pid) ->
    case check_cm_api_secret(Req) of
        pass ->
            Partitions =
                case {ar_pool:is_client(), ar_coordination:is_exit_peer()} of
                    {true, true} ->
                        %% When we work with a pool, the exit node shares
                        %% the information about external partitions with
                        %% every internal miner.
                        ar_coordination:get_self_plus_external_partitions_list();
                    _ ->
                        %% CM miners ask each other about their local
                        %% partitions. A CM exit node is not an exception - it
                        %% does NOT aggregate peer partitions in this case.
                        ar_coordination:get_unique_partitions_list()
                end,
            JSON = ar_serialize:jsonify(Partitions),
            {200, #{}, JSON, Req};
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

% If somebody want to make GUI, monitoring tool
handle(<<"GET">>, [<<"coordinated_mining">>, <<"state">>], Req, _Pid) ->
    case check_cm_api_secret(Req) of
        pass ->
            {ok, {LastPeerResponse}} = ar_coordination:get_public_state(),
            Peers = maps:fold(fun(Peer, Value, Acc) ->
                {AliveStatus, PartitionList} = Value,
                Table = lists:map(
                    fun (ListValue) ->
                        {Bucket, BucketSize, Addr, PackingDifficulty} = ListValue,
                        ar_serialize:partition_to_json_struct(Bucket, BucketSize,
                            Addr, PackingDifficulty)
                    end,
                    PartitionList
                ),
                Val = {[
                    {peer, arweave_lib_util:format_peer(Peer)},
                    {alive, AliveStatus},
                    {partition_table, Table}
                ]},
                [Val | Acc]
            end,
                [],
                LastPeerResponse
            ),
            {200, #{}, ar_serialize:jsonify(Peers), Req};
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

%% POST request to /coordinated_mining/h1.
handle(<<"POST">>, [<<"coordinated_mining">>, <<"h1">>], Req, Pid) ->
    case check_cm_api_secret(Req) of
        pass ->
            handle_mining_h1(Req, Pid);
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

%% POST request to /coordinated_mining/h2.
handle(<<"POST">>, [<<"coordinated_mining">>, <<"h2">>], Req, Pid) ->
    case check_cm_api_secret(Req) of
        pass ->
            handle_mining_h2(Req, Pid);
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

handle(<<"POST">>, [<<"coordinated_mining">>, <<"publish">>], Req, Pid) ->
    case check_cm_api_secret(Req) of
        pass ->
            handle_mining_cm_publish(Req, Pid);
        {reject, {Status, Headers, Body}} ->
            {Status, Headers, Body, Req}
    end;

%% Catch case for requests made to unknown endpoints.
%% Returns error code 400 - Request type not found.
handle(_, _, Req, _Pid) ->
    not_found(Req).

%% Cowlib does not yet support status codes 208 and 419 properly.
%% See https://github.com/ninenines/cowlib/pull/79
handle_custom_codes(208) -> <<"208 Already Reported">>;
handle_custom_codes(419) -> <<"419 Missing Chunk">>;
handle_custom_codes(Status) -> Status.

format_bi_for_peer(BI, Req) ->
    case cowboy_req:header(<<"x-block-format">>, Req, <<"2">>) of
        <<"2">> -> ?BI_TO_BHL(BI);
        _ -> BI
    end.

handle_get_block_index_range(Start, _End, _CurrentHeight, _RecentBI, Req, _Encoding)
  when Start < 0 ->
    {400, #{}, jiffy:encode(#{ error => negative_start }), Req};
handle_get_block_index_range(Start, End, _CurrentHeight, _RecentBI, Req, _Encoding)
  when Start > End ->
    {400, #{}, jiffy:encode(#{ error => start_bigger_than_end }), Req};
handle_get_block_index_range(Start, End, _CurrentHeight, _RecentBI, Req, _Encoding)
  when End - Start + 1 > ?MAX_BLOCK_INDEX_RANGE_SIZE ->
    {400, #{}, jiffy:encode(#{ error => range_too_big,
                               max_range_size => ?MAX_BLOCK_INDEX_RANGE_SIZE }), Req};
handle_get_block_index_range(Start, _End, CurrentHeight, _RecentBI, Req, _Encoding)
  when Start > CurrentHeight ->
    {400, #{}, jiffy:encode(#{ error => start_too_big }), Req};
handle_get_block_index_range(Start, End, CurrentHeight, RecentBI, Req, Encoding) ->
    CheckpointHeight = CurrentHeight - arweave_lib_constants:get_consensus_window_size() + 1,
    RecentRange =
        case End >= CheckpointHeight of
            true ->
                Top = min(CurrentHeight, End),
                Range1 = lists:nthtail(CurrentHeight - Top, RecentBI),
                lists:sublist(Range1, min(Top - Start + 1,
                    arweave_lib_constants:get_consensus_window_size() - (CurrentHeight - Top)));
            false ->
                []
        end,
    Range =
        case Start < CheckpointHeight of
            true ->
                RecentRange ++ ar_block_index:get_range(Start, min(End, CheckpointHeight - 1));
            false ->
                RecentRange
        end,
    case Encoding of
        binary ->
            {200, #{}, ar_serialize:block_index_to_binary(Range), Req};
        json ->
            {200, #{}, ar_serialize:jsonify(ar_serialize:block_index_to_json_struct(
                format_bi_for_peer(Range, Req))), Req}
    end.

sendfile(Filename) ->
    {sendfile, 0, filelib:file_size(Filename), Filename}.

not_found(Req) ->
    {400, #{}, <<"Request type not found.">>, Req}.

not_joined(Req) ->
    {503, #{}, jiffy:encode(#{ error => not_joined }), Req}.

allow_before_join(<<"OPTIONS">>, _) -> true;
allow_before_join(<<"HEAD">>, _) -> true;
allow_before_join(<<"GET">>, [<<"info">>]) -> true;
allow_before_join(<<"GET">>, [<<"time">>]) -> true;
allow_before_join(<<"GET">>, [<<"inflation">>, _Height]) -> true;
allow_before_join(_, _) -> false.

handle_get_tx_status(EncodedTXID, Req) ->
    case arweave_lib_util:safe_decode(EncodedTXID) of
        {error, invalid} ->
            {400, #{}, <<"Invalid address.">>, Req};
        {ok, TXID} ->
            case is_a_pending_tx(TXID) of
                true ->
                    {202, #{}, <<"Pending">>, Req};
                false ->
                    case ar_storage:get_tx_confirmation_data(TXID) of
                        {ok, {Height, BH}} ->
                            PseudoTags = [
                                {<<"block_height">>, Height},
                                {<<"block_indep_hash">>, arweave_lib_util:encode(BH)}
                            ],
                            case ar_block_index:get_element_by_height(Height) of
                                not_found ->
                                    {404, #{}, <<"Not Found.">>, Req};
                                {BH, _, _} ->
                                    CurrentHeight = ar_node:get_height(),
                                    %% First confirmation is when the TX is
                                    %% in the latest block.
                                    NumberOfConfirmations = CurrentHeight - Height + 1,
                                    Status = PseudoTags
                                        ++ [{<<"number_of_confirmations">>,
                                            NumberOfConfirmations}],
                                    {200, #{}, ar_serialize:jsonify({Status}), Req};
                                _ ->
                                    {404, #{}, <<"Not Found.">>, Req}
                            end;
                        not_found ->
                            {404, #{}, <<"Not Found.">>, Req};
                        {error, timeout} ->
                            {503, #{}, <<"ArQL unavailable.">>, Req};
                        {error, _} ->
                            {500, #{}, <<>>, Req}
                    end
            end
    end.

%% @doc Read the transaction from the local storage. Return unavailable if no
%% block in the current block index confirmed the stored header and hidden if
%% the public transaction endpoints do not serve it yet.
read_public_tx(TXID) ->
    case ar_storage:read_tx(TXID) of
        #tx{} = TX ->
            case ar_storage:needs_block_header(TX) of
                true ->
                    unavailable;
                false ->
                    case is_hidden_tx(TX) of
                        true -> hidden;
                        false -> TX
                    end
            end;
        unavailable ->
            unavailable
    end.

%% @doc Return true if the transaction is a format-1 transaction without a
%% denomination with fewer than ?V1_DENOMINATION0_TX_MIN_CONFIRMATIONS
%% confirmations.
is_hidden_tx(TX) ->
    ar_tx:is_v1_denomination0_tx(TX) andalso not has_min_confirmations(TX).

%% @doc Return true if the transaction, confirmed by a block in the block
%% index, has ?V1_DENOMINATION0_TX_MIN_CONFIRMATIONS confirmations.
has_min_confirmations(TX) ->
    case ar_storage:get_tx_confirmation_data(TX#tx.id) of
        {ok, {Height, _BH}} ->
            Confirmations = ar_node:get_height() - Height + 1,
            Confirmations >= ?V1_DENOMINATION0_TX_MIN_CONFIRMATIONS;
        _ ->
            false
    end.

%% @doc Return the Base64URL-encoded public key of an ECDSA transaction, or an
%% empty binary for other transactions.
ecdsa_owner(#tx{ signature_type = ?ECDSA_KEY_TYPE, owner = Owner }) ->
    arweave_lib_util:encode(Owner);
ecdsa_owner(_TX) ->
    <<>>.

handle_get_tx(Hash, Req, Encoding) ->
    handle_get_tx(Hash, Req, Encoding, serve_all).

%% @doc Serve the transaction. Peers fetch block transactions through
%% GET /unconfirmed_tx, which serves everything. The public GET /tx reports
%% recent format-1 transactions without a denomination as pending.
handle_get_tx(Hash, Req, Encoding, Visibility) ->
    case arweave_lib_util:safe_decode(Hash) of
        {error, invalid} ->
            {400, #{}, <<"Invalid hash.">>, Req};
        {ok, ID} ->
            maybe
                ok ?= acquire_http_semaphore(get_tx),
                ReadTX =
                    case Visibility of
                        public -> read_public_tx(ID);
                        serve_all -> ar_storage:read_tx(ID)
                    end,
                case ReadTX of
                    unavailable ->
                        maybe_tx_is_pending_response(ID, Req);
                    hidden ->
                        {202, #{}, <<"Pending">>, Req};
                    #tx{} = TX ->
                        serve_tx(TX, Encoding, Req)
                end
            else
                {error, timeout} ->
                    timeout_response(Req)
            end
    end.

serve_tx(TX, Encoding, Req) ->
    Body =
        case Encoding of
            json ->
                ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TX));
            binary ->
                ar_serialize:tx_to_binary(TX)
        end,
    {200, #{}, Body, Req}.

handle_get_unconfirmed_tx(Hash, Req, Encoding) ->
    case arweave_lib_util:safe_decode(Hash) of
        {error, invalid} ->
            {400, #{}, <<"Invalid hash.">>, Req};
        {ok, TXID} ->
            case ar_mempool:get_tx(TXID) of
                not_found ->
                    handle_get_tx(Hash, Req, Encoding);
                TX ->
                    Body =
                        case Encoding of
                            json ->
                                ar_serialize:jsonify(ar_serialize:tx_to_json_struct(TX));
                            binary ->
                                ar_serialize:tx_to_binary(TX)
                        end,
                    {200, #{}, Body, Req}
            end
    end.

maybe_tx_is_pending_response(ID, Req) ->
    case is_a_pending_tx(ID) of
        true ->
            {202, #{}, <<"Pending">>, Req};
        false ->
            case ar_tx_db:get_error_codes(ID) of
                {ok, ErrorCodes} ->
                    ErrorBody = list_to_binary(lists:join(" ", ErrorCodes)),
                    {410, #{}, ErrorBody, Req};
                not_found ->
                    {404, #{}, <<"Not Found.">>, Req}
            end
    end.

serve_tx_data(Req, #tx{ format = 1 } = TX) ->
    {200, #{}, arweave_lib_util:encode(TX#tx.data), Req};
serve_tx_data(Req, #tx{ format = 2, id = ID, data_size = DataSize } = TX) ->
    DataFilename = ar_storage:tx_data_filepath(TX),
    case filelib:is_file(DataFilename) of
        true ->
            {200, #{}, sendfile(DataFilename), Req};
        false ->
            maybe
                ok ?= acquire_get_tx_data_semaphore(),
                case ar_data_sync:get_tx_data(ID) of
                    {ok, Data} ->
                        {200, #{}, arweave_lib_util:encode(Data), Req};
                    {error, tx_data_too_big} ->
                        {400, #{}, jiffy:encode(#{ error => tx_data_too_big }), Req};
                    {error, not_found} when DataSize == 0 ->
                        {200, #{}, <<>>, Req};
                    {error, not_found} ->
                        {404, #{ <<"content-type">> => <<"text/html; charset=utf-8">> }, sendfile("genesis_data/not_found.html"), Req};
                    {error, timeout} ->
                        timeout_response(Req)
                end
            else
                {error, timeout} ->
                    timeout_response(Req)
            end
    end.

serve_tx_html_data(Req, TX) ->
    serve_tx_html_data(Req, TX, ar_http_util:get_tx_content_type(TX)).

serve_tx_html_data(Req, #tx{ format = 1 } = TX, {valid, ContentType}) ->
    {200, #{ <<"content-type">> => ContentType }, TX#tx.data, Req};
serve_tx_html_data(Req, #tx{ format = 1 } = TX, none) ->
    {200, #{ <<"content-type">> => <<"text/html">> }, TX#tx.data, Req};
serve_tx_html_data(Req, #tx{ format = 2 } = TX, {valid, ContentType}) ->
    serve_format_2_html_data(Req, ContentType, TX);
serve_tx_html_data(Req, #tx{ format = 2 } = TX, none) ->
    serve_format_2_html_data(Req, <<"text/html">>, TX);
serve_tx_html_data(Req, _TX, invalid) ->
    {421, #{}, <<>>, Req}.

serve_format_2_html_data(Req, ContentType, TX) ->
    case ar_storage:read_tx_data(TX) of
        {ok, Data} ->
            {200, #{ <<"content-type">> => ContentType }, Data, Req};
        {error, enoent} ->
            maybe
                ok ?= acquire_get_tx_data_semaphore(),
                case ar_data_sync:get_tx_data(TX#tx.id) of
                    {ok, Data} ->
                        {200, #{ <<"content-type">> => ContentType }, Data, Req};
                    {error, tx_data_too_big} ->
                        {400, #{}, jiffy:encode(#{ error => tx_data_too_big }), Req};
                    {error, not_found} when TX#tx.data_size == 0 ->
                        {200, #{ <<"content-type">> => ContentType }, <<>>, Req};
                    {error, not_found} ->
                        {404, #{ <<"content-type">> => <<"text/html; charset=utf-8">> }, sendfile("genesis_data/not_found.html"), Req};
                    {error, timeout} ->
                        timeout_response(Req)
                end
            else
                {error, timeout} ->
                    timeout_response(Req)
            end
    end.

denomination_header(Denomination) ->
    #{<<"arweave-denomination">> => integer_to_binary(Denomination)}.

accepts_json(Req) ->
    case cowboy_req:header(<<"accept">>, Req, <<>>) of
        <<"application/json">> -> true;
        _ -> false
    end.

content_type_format(Req) ->
    case cowboy_req:header(<<"content-type">>, Req) of
        <<"application/json">> ->
            json;
        _ ->
            etf
    end.

handle_get_price(SizeInBytesBinary, Req, EstimateFun, Format) ->
    case catch ar_serialize:parse_integer(SizeInBytesBinary) of
        {'EXIT', _} ->
            {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }), Req};
        Size ->
            handle_get_price2(EstimateFun(Size), Req, Format)
    end.

handle_get_price(SizeInBytesBinary, EncodedAddr, Req, EstimateFun, Format) ->
    case ar_wallet:base64_address_with_optional_checksum_to_decoded_address_safe(
           EncodedAddr) of
        {error, invalid} ->
            {400, #{}, <<"Invalid address.">>, Req};
        {ok, Addr} ->
            handle_get_price(SizeInBytesBinary, Req,
                             fun(Size) -> EstimateFun(Size, Addr) end, Format)
    end.

handle_get_price2({Fee, Denomination}, Req, json) ->
    {200, denomination_header(Denomination), price_response(Fee, Denomination), Req};
handle_get_price2({Fee, Denomination}, Req, maybe_json) ->
    case accepts_json(Req) of
        true ->
            handle_get_price2({Fee, Denomination}, Req, json);
        false ->
            {200, denomination_header(Denomination), integer_to_binary(Fee), Req}
    end.

price_response(Fee, Denomination) ->
    jiffy:encode(#{ fee => integer_to_binary(Fee), denomination => Denomination }).

estimate_tx_fee(Size, Addr) ->
    estimate_tx_fee(Size, Addr, pessimistic).

estimate_tx_fee(Size, Addr, Type) ->
    Props =
        ets:select(
          node_state,
          [{{'$1', '$2'},
            [{'or',
              {'==', '$1', height},
              {'==', '$1', wallet_list},
              {'==', '$1', usd_to_ar_rate},
              {'==', '$1', scheduled_usd_to_ar_rate},
              {'==', '$1', price_per_gib_minute},
              {'==', '$1', denomination},
              {'==', '$1', scheduled_price_per_gib_minute},
              {'==', '$1', kryder_plus_rate_multiplier}}], ['$_']}]
         ),
    Height = proplists:get_value(height, Props),
    CurrentPricePerGiBMinute =  proplists:get_value(price_per_gib_minute, Props),
    Denomination = proplists:get_value(denomination, Props),
    ScheduledPricePerGiBMinute = proplists:get_value(scheduled_price_per_gib_minute, Props),
    KryderPlusRateMultiplier = proplists:get_value(kryder_plus_rate_multiplier, Props),
    PricePerGiBMinute =
        case Type of
            pessimistic ->
                max(CurrentPricePerGiBMinute, ScheduledPricePerGiBMinute);
            optimistic ->
                min(CurrentPricePerGiBMinute, ScheduledPricePerGiBMinute)
        end,
    RootHash = proplists:get_value(wallet_list, Props),
    Accounts =
        case Addr of
            <<>> ->
                #{};
            _ ->
                ar_account_tree:get(RootHash, Addr)
        end,
    Size2 = ar_tx:get_weave_size_increase(Size, Height + 1),
    Args = {Size2, PricePerGiBMinute, KryderPlusRateMultiplier, Addr, Accounts, Height + 1},
    Denomination2 =
        case Height >= arweave_lib_constants:height_2_6() of
            true ->
                Denomination;
            false ->
                0
        end,
    {ar_tx:get_tx_fee(Args), Denomination2}.

estimate_tx_fee_v2(Size, Addr) ->
    Props =
        ets:select(
          node_state,
          [{{'$1', '$2'},
            [{'or',
              {'==', '$1', height},
              {'==', '$1', wallet_list},
              {'==', '$1', price_per_gib_minute},
              {'==', '$1', scheduled_price_per_gib_minute},
              {'==', '$1', kryder_plus_rate_multiplier}}], ['$_']}]
         ),
    Height = proplists:get_value(height, Props),
    CurrentPricePerGiBMinute = proplists:get_value(price_per_gib_minute, Props),
    ScheduledPricePerGiBMinute = proplists:get_value(scheduled_price_per_gib_minute, Props),
    KryderPlusRateMultiplier = proplists:get_value(kryder_plus_rate_multiplier, Props),
    PricePerGiBMinute = max(CurrentPricePerGiBMinute, ScheduledPricePerGiBMinute),
    RootHash = proplists:get_value(wallet_list, Props),
    Accounts =
        case Addr of
            <<>> ->
                #{};
            _ ->
                ar_account_tree:get(RootHash, Addr)
        end,
    Size2 = ar_tx:get_weave_size_increase(Size, Height + 1),
    Args = {Size2, PricePerGiBMinute, KryderPlusRateMultiplier, Addr, Accounts, Height + 1},
    ar_tx:get_tx_fee2(Args).

handle_get_block(Type, ID, Req, Pid, Encoding) ->
    case Type of
        <<"hash">> ->
            case arweave_lib_util:safe_decode(ID) of
                {error, invalid} ->
                    {404, #{}, <<"Block not found.">>, Req};
                {ok, H} ->
                    handle_get_block(H, Req, Pid, Encoding)
            end;
        <<"height">> ->
            CurrentHeight = ar_node:get_height(),
            try ar_serialize:parse_integer(ID) of
                Height when Height < 0 ->
                    {400, #{}, <<"Invalid height.">>, Req};
                Height when Height > CurrentHeight ->
                    {404, #{}, <<"Block not found.">>, Req};
                Height ->
                    case ar_block_index:get_element_by_height(Height) of
                        not_found ->
                            {404, #{}, <<"Block not found.">>, Req};
                        {H, _, _} ->
                            handle_get_block(<<"hash">>, arweave_lib_util:encode(H), Req, Pid,
                                Encoding)
                    end
            catch _:_ ->
                    {400, #{}, <<"Invalid height.">>, Req}
            end
    end.

handle_get_block(H, Req, Pid, Encoding) ->
    case ar_block_cache:get(block_cache, H) of
        not_found ->
            handle_get_block2(H, Req, Encoding);
        B ->
            case {Encoding, lists:any(fun(TX) -> is_binary(TX) end, B#block.txs)} of
                {binary, false} ->
                    %% We have found the block in the block cache. Therefore, we can
                    %% include the requested transactions without doing disk lookups.
                    case read_complete_body(Req, Pid, ?MAX_SERIALIZED_MISSING_TX_INDICES) of
                        {ok, Body, Req2} ->
                            case arweave_lib_util:parse_list_indices(Body) of
                                error ->
                                    {400, #{}, <<>>, Req2};
                                Indices ->
                                    Map = collect_missing_transactions(B#block.txs, Indices),
                                    %% Always include the ECDSA headers.
                                    TXs2 = [case ar_tx:is_ecdsa_tx(TX)
                                                    orelse maps:is_key(TX#tx.id, Map) of
                                                true -> strip_v2_data(TX);
                                                false -> TX#tx.id
                                            end || TX <- B#block.txs],
                                    handle_get_block3(B#block{ txs = TXs2 }, Req2, binary)
                            end;
                        {error, body_size_too_large} ->
                            {413, #{}, <<"Payload too large">>, Req};
                        {error, timeout} ->
                            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
                    end;
                _ ->
                    handle_get_block3(B, Req, Encoding)
            end
    end.

handle_get_block2(H, Req, Encoding) ->
    case ar_storage:read_block(H) of
        unavailable ->
            {404, #{}, <<"Block not found.">>, Req};
        #block{} = B ->
            handle_get_block3(B, Req, Encoding)
    end.

handle_get_block3(B, Req, Encoding) ->
    Bin =
        case Encoding of
            json ->
                ar_serialize:jsonify(ar_serialize:block_to_json_struct(B));
            binary ->
                ar_serialize:block_to_binary(B)
        end,
    {200, #{}, Bin, Req}.

strip_v2_data(#tx{ format = 2 } = TX) ->
    TX#tx{ data = <<>> };
strip_v2_data(TX) ->
    TX.

collect_missing_transactions(TXs, Indices) ->
    collect_missing_transactions(TXs, Indices, 0).

collect_missing_transactions([#tx{ id = TXID } = TX | TXs], [N | Indices], N) ->
    maps:put(TXID, TX, collect_missing_transactions(TXs, Indices, N + 1));
collect_missing_transactions([_TX | TXs], Indices, N) ->
    collect_missing_transactions(TXs, Indices, N + 1);
collect_missing_transactions(_TXs, [], _N) ->
    #{};
collect_missing_transactions([], _Indices, _N) ->
    #{}.

handle_post_tx({Req, Pid, Encoding}) ->
    case post_tx_parse_id({Req, Pid, Encoding}) of
        {error, invalid_hash, Req2} ->
            {400, #{}, <<"Invalid hash.">>, Req2};
        {error, tx_already_processed, _TXID, Req2} ->
            {208, #{}, <<"Transaction already processed.">>, Req2};
        {error, invalid_signature_type, Req2} ->
            {400, #{}, <<"Invalid signature type.">>, Req2};
        {error, invalid_json, Req2} ->
            {400, #{}, <<"Invalid JSON.">>, Req2};
        {error, body_size_too_large, Req2} ->
            {413, #{}, <<"Payload too large">>, Req2};
        {error, timeout} ->
            {503, #{}, <<>>, Req};
        {ok, TX, Req2} ->
            case ar_tx:is_v1_denomination0_tx(TX) of
                true ->
                    %% Format-1 transactions without a denomination are only
                    %% accepted inside blocks. Reject without recording the
                    %% identifier anywhere.
                    ?LOG_DEBUG([{event, dropped_deprecated_v1_tx},
                                {source, post},
                                {tx, arweave_lib_util:encode(TX#tx.id)}]),
                    arweave_metrics:counter_inc(deprecated_v1_transactions_total,
                                                [post], 1),
                    Ref = erlang:get(tx_id_ref),
                    ar_ignore_registry:remove_ref(TX#tx.id, Ref),
                    {400, #{}, ?V1_DENOMINATION0_TX_REJECTED, Req2};
                false ->
                    handle_post_tx2(TX, Req, Req2)
            end
    end.

handle_post_tx2(TX, Req, Req2) ->
    PostTxTimeout = arweave_config:get([gossip, tx, post_timeout]),
    case acquire_http_semaphore(post_tx, PostTxTimeout * 1000) of
        {error, timeout} ->
            Ref = erlang:get(tx_id_ref),
            ar_ignore_registry:remove_ref(TX#tx.id, Ref),
            {503, #{}, <<>>, Req2};
        ok ->
            Peer = ar_http_util:arweave_peer(Req),
            case handle_post_tx(Req2, Peer, TX) of
                ok ->
                    {200, #{}, <<"OK">>, Req2};
                {error_response, {Status, Headers, Body}} ->
                    Ref = erlang:get(tx_id_ref),
                    ar_ignore_registry:remove_ref(TX#tx.id, Ref),
                    {Status, Headers, Body, Req2}
            end
    end.

handle_post_tx(Req, Peer, TX) ->
    case ar_tx_validator:validate(TX) of
        {invalid, tx_verification_failed} ->
            handle_post_tx_verification_response();
        {invalid, last_tx_in_mempool} ->
            handle_post_tx_last_tx_in_mempool_response();
        {invalid, invalid_last_tx} ->
            handle_post_tx_verification_response();
        {invalid, tx_bad_anchor} ->
            handle_post_tx_bad_anchor_response();
        {invalid, tx_already_in_weave} ->
            handle_post_tx_already_in_weave_response();
        {invalid, tx_already_in_mempool} ->
            handle_post_tx_already_in_mempool_response();
        {invalid, invalid_data_root_size} ->
            handle_post_tx_invalid_data_root_response();
        {invalid, invalid_data_root_length} ->
            handle_post_tx_invalid_data_root_length_response();
        {valid, TX2} ->
            ar_disk_pool:add_data_root(TX2#tx.data_root, TX2#tx.data_size,
                                       TX#tx.id),
            handle_post_tx_accepted(Req, TX, Peer)
    end.

handle_post_tx_accepted(Req, TX, Peer) ->
    %% Exclude successful requests with valid transactions from the
    %% IP-based throttling, to avoid connectivity issues at the times
    %% of excessive transaction volumes.
    {A, B, C, D, _} = Peer, %%-> Peer is the peer key for the gossip rate limiter group.
    arweave_limiter:reduce_for_peer(gossip, {A, B, C, D}),
    BodyReadTime = ar_http_req:body_read_time(Req),
    ar_peers:rate_gossiped_data(Peer, tx,
                                erlang:convert_time_unit(BodyReadTime, native, microsecond),
                                byte_size(term_to_binary(TX))),
    ar_events:send(tx, {new, TX, {pushed, Peer}}),
    TXID = TX#tx.id,
    Ref = erlang:get(tx_id_ref),
    ar_ignore_registry:mark_tx_processed(TXID, Ref),
    ok.

handle_post_tx_verification_response() ->
    {error_response, {400, #{}, <<"Transaction verification failed.">>}}.

handle_post_tx_last_tx_in_mempool_response() ->
    {error_response, {400, #{}, <<"Invalid anchor (last_tx from mempool).">>}}.

handle_post_tx_bad_anchor_response() ->
    {error_response, {400, #{}, <<"Invalid anchor (last_tx).">>}}.

handle_post_tx_already_in_weave_response() ->
    {error_response, {400, #{}, <<"Transaction is already on the weave.">>}}.

handle_post_tx_already_in_mempool_response() ->
    {error_response, {400, #{}, <<"Transaction is already in the mempool.">>}}.

handle_post_tx_invalid_data_root_response() ->
    {error_response, {400, #{}, <<"The attached data is split in an unknown way.">>}}.

handle_post_tx_invalid_data_root_length_response() ->
    {error_response, {400, #{}, <<"The data root must be empty or 32 bytes long.">>}}.

handle_get_data_sync_record(Start, Limit, Req) ->
    Options = #{ start => Start, limit => Limit, format => content_type_format(Req) },
    case arweave_storage:get_serialized_sync_record(Options) of
        {ok, Binary} ->
            {200, #{}, Binary, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_get_data_sync_record(Start, End, Limit, Req) ->
    Options = #{ start => Start, right_bound => End, limit => Limit,
                 format => content_type_format(Req) },
    case arweave_storage:get_serialized_sync_record(Options) of
        {ok, Binary} ->
            {200, #{}, Binary, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_get_footprints(Partition, FootprintNumber, Req) ->
    FootprintsPerPartition = arweave_lib_constants:get_replica_2_9_footprints_per_partition(),
    CheckFootprintNumber =
        case FootprintNumber >= FootprintsPerPartition of
            true ->
                {400, #{}, jiffy:encode(#{ error => footprint_number_too_large }), Req};
            false ->
                ok
        end,
    {Start, End} =
        arweave_lib_replica_2_9:get_entropy_partition_range(Partition),
    FindStorageModules =
        case CheckFootprintNumber of
            ok ->
                case arweave_storage:intersecting_stores(Start, End, any_packing) of
                    [] ->
                        {404, #{}, <<>>, Req};
                    Modules ->
                        {ok, Modules}
                end;
            Reply ->
                Reply
        end,
    FindStoreIDPacking =
        case FindStorageModules of
            {ok, StorageModules} ->
                {ok, [{(arweave_storage:store_info(Module))#store_info.id, Packing}
                      || {_, _, Packing} = Module <- StorageModules]};
            Reply2 ->
                Reply2
        end,
    CollectIntervals =
        case FindStoreIDPacking of
            {ok, L} ->
                {ok, lists:foldl(
                       fun({StoreID2, Packing2}, Acc) ->
                               %% Only advertise chunks stored in the module's configured
                               %% packing. Chunks held in other packings (e.g. small
                               %% unpacked chunks before the strict data split threshold)
                        %% are for now only synced via the byte sync mode.
                               {IndexStart, IndexEnd} = arweave_lib_footprint:get_footprint_range(
                                   Partition, FootprintNumber),
                               Intervals = arweave_storage:get_intervals(
                                   synced, IndexStart, IndexEnd, Packing2,
                                   {ar_data_sync, footprint}, StoreID2),
                               arweave_lib_intervals:union(Acc, Intervals)
                       end,
                       arweave_lib_intervals:new(),
                       L
                      )};
            Reply3 ->
                Reply3
        end,
    case CollectIntervals of
        {ok, Intervals2} ->
            Payload = jiffy:encode(ar_serialize:footprint_to_json_map(Intervals2)),
            {200, #{}, Payload, Req};
        Reply4 ->
            Reply4
    end.

handle_get_chunk(OffsetBinary, Req, Encoding) ->
    case catch ar_serialize:parse_integer(OffsetBinary) of
        Offset when is_integer(Offset) ->
            case << Offset:(?NOTE_SIZE * 8) >> of
                %% A positive number represented by =< ?NOTE_SIZE bytes.
                << Offset:(?NOTE_SIZE * 8) >> ->
                    RequestedPacking = ar_serialize:decode_packing(
                        cowboy_req:header(<<"x-packing">>, Req, <<"unpacked">>),
                        any
                    ),
                    IsBucketBasedOffset =
                        case cowboy_req:header(<<"x-bucket-based-offset">>, Req, not_set) of
                            not_set ->
                                false;
                            _ ->
                                true
                        end,
                    {ReadPacking, CheckRecords} =
                        case arweave_storage:is_recorded(
                            Offset,
                            any_packing,
                            {ar_data_sync, byte},
                            any_store
                        ) of
                            false ->
                                {none, {reply, {404, #{}, <<>>, Req}}};
                            {true, _} ->
                                %% Chunk is recorded but packing is unknown.
                                {none, {reply, {404, #{}, <<>>, Req}}};
                            {{true, RequestedPacking}, _StoreID} ->
                                acquire_chunk_semaphore(get_chunk, RequestedPacking, Req);
                            {{true, Packing}, _StoreID} when RequestedPacking == any ->
                                acquire_chunk_semaphore(get_chunk, Packing, Req);
                            {{true, _}, _StoreID} ->
                                case arweave_config:get([features, pack_served_chunks]) of
                                    false ->
                                        {none, {reply, {404, #{}, <<>>, Req}}};
                                    true ->
                                        acquire_chunk_semaphore(get_and_pack_chunk, RequestedPacking, Req)
                                end
                        end,
                    case CheckRecords of
                        {reply, Reply} ->
                            Reply;
                        ok ->
                            Args = #{ packing => ReadPacking,
                                      bucket_based_offset => IsBucketBasedOffset,
                                      origin => http },
                            case ar_data_sync:get_chunk(Offset, Args) of
                                {ok, Proof} ->
                                    Proof2 = maps:remove(unpacked_chunk,
                                        Proof#{ packing => ReadPacking }),
                                    Headers = get_chunk_response_headers(Proof2),
                                    Reply =
                                        case Encoding of
                                            json ->
                                                jiffy:encode(
                                                    ar_serialize:poa_map_to_json_map(
                                                        Proof2));
                                            binary ->
                                                ar_serialize:poa_map_to_binary(Proof2)
                                        end,
                                    {200, Headers, Reply, Req};
                                {error, chunk_not_found} ->
                                    {404, #{}, <<>>, Req};
                                {error, invalid_padding} ->
                                    {404, #{}, <<>>, Req};
                                {error, chunk_failed_validation} ->
                                    {404, #{}, <<>>, Req};
                                {error, chunk_stored_in_different_packing_only} ->
                                    {404, #{}, <<>>, Req};
                                {error, not_joined} ->
                                    not_joined(Req);
                                {error, Error} ->
                                    ?LOG_ERROR([{event, get_chunk_error}, {offset, Offset},
                                        {requested_packing,
                                            ar_serialize:encode_packing(RequestedPacking, false)},
                                        {read_packing,
                                            ar_serialize:encode_packing(ReadPacking, false)},
                                        {error, Error}]),
                                    {500, #{}, <<>>, Req}
                            end
                    end;
                _ ->
                    {400, #{}, jiffy:encode(#{ error => offset_out_of_bounds }), Req}
            end;
        _ ->
            {400, #{}, jiffy:encode(#{ error => invalid_offset }), Req}
    end.

acquire_chunk_semaphore(Semaphore, Packing, Req) ->
    maybe
        ok ?= acquire_chunk_http_semaphore(Semaphore),
        {Packing, ok}
    else
        {error, timeout} ->
            {none, {reply, timeout_response(Req)}}
    end.

acquire_chunk_http_semaphore(get_chunk) ->
    acquire_http_semaphore(get_chunk, ?GET_CHUNK_SEMAPHORE_TIMEOUT);
acquire_chunk_http_semaphore(Name) ->
    acquire_http_semaphore(Name).

get_chunk_response_headers(Proof) ->
    case maps:get(absolute_end_offset, Proof, not_found) of
        not_found ->
            #{};
        AbsoluteEndOffset ->
            #{ <<"arweave-absolute-end-offset">> => integer_to_binary(AbsoluteEndOffset) }
    end.

handle_get_unconfirmed_chunk(EncodedTXID, OffsetBinary, Req) ->
    case arweave_lib_util:safe_decode(EncodedTXID) of
        {error, invalid} ->
            {400, #{}, jiffy:encode(#{ error => invalid_address }), Req};
        {ok, TXID} ->
            case catch ar_serialize:parse_integer(OffsetBinary) of
                Offset when is_integer(Offset), Offset > 0 ->
                    case acquire_http_semaphore(get_chunk) of
                        {error, timeout} ->
                            timeout_response(Req);
                        ok ->
                            case ar_disk_pool:get_unconfirmed_chunk(TXID, Offset) of
                                {ok, {Chunk, DataPath, IsStoredLongTerm}} ->
                                    Body = jiffy:encode(#{
                                        chunk => arweave_lib_util:encode(Chunk),
                                        data_path => arweave_lib_util:encode(DataPath),
                                        packing => <<"unpacked">>,
                                        is_stored_long_term => IsStoredLongTerm
                                    }),
                                    {200, #{}, Body, Req};
                                {error, not_found} ->
                                    {404, #{}, <<>>, Req};
                                {error, invalid_offset} ->
                                    {400, #{}, jiffy:encode(#{ error => invalid_offset }), Req};
                                {error, _} ->
                                    {500, #{}, <<>>, Req}
                            end
                    end;
                _ ->
                    {400, #{}, jiffy:encode(#{ error => invalid_offset }), Req}
            end
    end.

handle_get_chunk_proof(OffsetBinary, Req, Encoding) ->
    case catch ar_serialize:parse_integer(OffsetBinary) of
        Offset when is_integer(Offset) ->
            case << Offset:(?NOTE_SIZE * 8) >> of
                %% A positive number represented by =< ?NOTE_SIZE bytes.
                << Offset:(?NOTE_SIZE * 8) >> ->
                    handle_get_chunk_proof2(Offset, Req, Encoding);
                _ ->
                    {400, #{}, jiffy:encode(#{ error => offset_out_of_bounds }), Req}
            end;
        _ ->
            {400, #{}, jiffy:encode(#{ error => invalid_offset }), Req}
    end.

handle_get_chunk_proof2(Offset, Req, Encoding) ->
    IsBucketBasedOffset =
        case cowboy_req:header(<<"x-bucket-based-offset">>, Req, not_set) of
            not_set ->
                false;
            _ ->
                true
        end,
    maybe
        ok ?= acquire_http_semaphore(get_chunk),
        CheckRecords =
            case arweave_storage:is_recorded(
                Offset,
                any_packing,
                {ar_data_sync, byte},
                any_store
            ) of
                false ->
                    {reply, {404, #{}, <<>>, Req}};
                {true, _StoreID} ->
                    %% Chunk is recorded but packing is unknown.
                    {reply, {404, #{}, <<>>, Req}};
                {{true, _Packing}, _StoreID} ->
                    ok
            end,
        case CheckRecords of
            {reply, Reply} ->
                Reply;
            ok ->
                Args = #{ bucket_based_offset => IsBucketBasedOffset },
                case ar_data_sync:get_chunk_proof(Offset, Args) of
                    {ok, Proof} ->
                        Reply =
                            case Encoding of
                                json ->
                                    jiffy:encode(
                                        ar_serialize:poa_no_chunk_map_to_json_map(
                                            Proof));
                                binary ->
                                    ar_serialize:poa_no_chunk_map_to_binary(Proof)
                            end,
                        {200, #{}, Reply, Req};
                    {error, chunk_not_found} ->
                        {404, #{}, <<>>, Req};
                    {error, not_joined} ->
                        not_joined(Req);
                    {error, failed_to_read_chunk} ->
                        {500, #{}, <<>>, Req}
                end
        end
    else
        {error, timeout} ->
            timeout_response(Req)
    end.

get_data_root_from_headers(Req) ->
    case {cowboy_req:header(<<"arweave-data-root">>, Req, not_set),
          cowboy_req:header(<<"arweave-data-size">>, Req, not_set)} of
        {not_set, _} ->
            not_set;
        {_, not_set} ->
            not_set;
        {EncodedDataRoot, EncodedDataSize} when byte_size(EncodedDataRoot) == 43 ->
            case catch ar_serialize:parse_integer(EncodedDataSize) of
                DataSize when is_integer(DataSize) ->
                    case arweave_lib_util:safe_decode(EncodedDataRoot) of
                        {ok, DataRoot} ->
                            {ok, {DataRoot, DataSize}};
                        _ ->
                            not_set
                    end;
                _ ->
                    not_set
            end;
        _ ->
            not_set
    end.

parse_chunk(Req, Pid) ->
    case read_complete_body(Req, Pid, ?MAX_SERIALIZED_CHUNK_PROOF_SIZE) of
        {ok, Body, Req2} ->
            case ar_serialize:json_decode(Body, [return_maps]) of
                {ok, JSON} ->
                    try ar_serialize:json_map_to_poa_map(JSON) of
                        Proof when is_map(Proof) ->
                            {ok, {Proof, Req2}}
                    catch
                        _:_ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
                    end;
                {error, _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_post_chunk(Proof, Req) ->
    handle_post_chunk(check_data_size, Proof, Req).

handle_post_chunk(check_data_size, Proof, Req) ->
    case maps:get(data_size, Proof) > trunc(math:pow(2, ?NOTE_SIZE * 8)) - 1 of
        true ->
            {400, #{}, jiffy:encode(#{ error => data_size_too_big }), Req};
        false ->
            handle_post_chunk(check_chunk_size, Proof, Req)
    end;
handle_post_chunk(check_chunk_size, Proof, Req) ->
    case byte_size(maps:get(chunk, Proof)) > ?DATA_CHUNK_SIZE of
        true ->
            {400, #{}, jiffy:encode(#{ error => chunk_too_big }), Req};
        false ->
            handle_post_chunk(check_data_path_size, Proof, Req)
    end;
handle_post_chunk(check_data_path_size, Proof, Req) ->
    case byte_size(maps:get(data_path, Proof)) > ?MAX_PATH_SIZE of
        true ->
            {400, #{}, jiffy:encode(#{ error => data_path_too_big }), Req};
        false ->
            handle_post_chunk(check_offset_field, Proof, Req)
    end;
handle_post_chunk(check_offset_field, Proof, Req) ->
    case maps:is_key(offset, Proof) of
        false ->
            {400, #{}, jiffy:encode(#{ error => offset_field_required }), Req};
        true ->
            handle_post_chunk(check_offset_size, Proof, Req)
    end;
handle_post_chunk(check_offset_size, Proof, Req) ->
    case maps:get(offset, Proof) > trunc(math:pow(2, ?NOTE_SIZE * 8)) - 1 of
        true ->
            {400, #{}, jiffy:encode(#{ error => offset_too_big }), Req};
        false ->
            handle_post_chunk(check_chunk_proof_ratio, Proof, Req)
    end;
handle_post_chunk(check_chunk_proof_ratio, Proof, Req) ->
    DataPath = maps:get(data_path, Proof),
    Chunk = maps:get(chunk, Proof),
    DataSize = maps:get(data_size, Proof),
    case ar_data_sync:is_chunk_proof_ratio_attractive(byte_size(Chunk), DataSize, DataPath) of
        false ->
            {400, #{}, jiffy:encode(#{ error => chunk_proof_ratio_not_attractive }), Req};
        true ->
            handle_post_chunk(check_data_root, Proof, Req)
    end;
handle_post_chunk(check_data_root, Proof, Req) ->
    case maps:get(data_root, Proof) of
        <<_:32/binary>> ->
            handle_post_chunk(validate_proof, Proof, Req);
        _ ->
            {400, #{}, jiffy:encode(#{ error => invalid_data_root }), Req}
    end;
handle_post_chunk(validate_proof, Proof, Req) ->
    Parent = self(),
    Ref = make_ref(),
    #{ chunk := Chunk, data_path := DataPath, data_size := TXSize, offset := Offset,
       data_root := DataRoot } = Proof,
    Peer = ar_http_util:arweave_peer(Req),
    %% Monitor the worker so that its crash does not leave the handler
    %% waiting for a reply until the handler timeout.
    {_, MonitorRef} = spawn_monitor(fun() ->
        Parent ! {Ref, ar_disk_pool:add_chunk(
            DataRoot, DataPath, Chunk, Offset, TXSize, Peer)}
    end),
    receive
        {Ref, Reply} ->
            demonitor(MonitorRef, [flush]),
            add_chunk_reply_to_response(Reply, Req);
        {'DOWN', MonitorRef, process, _, Reason} ->
            ?LOG_WARNING([{event, post_chunk_worker_down},
                {reason, io_lib:format("~P", [Reason, 20])}]),
            {500, #{}, <<>>, Req}
    end.

add_chunk_reply_to_response(Reply, Req) ->
    case Reply of
        ok ->
            {200, #{}, <<>>, Req};
        temporary ->
            {303, #{}, <<>>, Req};
        {error, data_root_not_found} ->
            {400, #{}, jiffy:encode(#{ error => data_root_not_found }), Req};
        {error, exceeds_disk_pool_size_limit} ->
            {400, #{}, jiffy:encode(#{ error => exceeds_disk_pool_size_limit }), Req};
        {error, disk_full} ->
            {400, #{}, jiffy:encode(#{ error => disk_full }), Req};
        {error, failed_to_store_chunk} ->
            {500, #{}, <<>>, Req};
        {error, chunk_in_flight} ->
            {409, #{}, jiffy:encode(#{ error => chunk_in_flight }), Req};
        {error, invalid_proof} ->
            {400, #{}, jiffy:encode(#{ error => invalid_proof }), Req}
    end.

check_internal_api_secret(Req) ->
    Secret = arweave_config:get([internal_api_secret]),
    check_api_secret(
      <<"x-internal-api-secret">>, Secret, <<"Internal API">>, Req).

check_cm_api_secret(Req) ->
    Secret = arweave_config:get([cm, api_secret]),
    check_api_secret(<<"x-cm-api-secret">>, Secret, <<"CM API">>, Req).

check_api_secret(Header, Secret, APIName, Req) ->
    Reject = fun(Msg) ->
                     log_api_reject(Msg, Req),
                     %% Reduce efficiency of timing attacks by sleeping randomly between 1-2s.
                     timer:sleep(rand:uniform(1000) + 1000),
                     {reject, {
                               421, #{},
                               <<APIName/bitstring, " disabled or invalid ", APIName/bitstring, " secret in request.">>
                              }}
             end,
    case {Secret, cowboy_req:header(Header, Req)} of
        {not_set, _} ->
            Reject(<<"Request to disabled ", APIName/bitstring>>);
        {Secret, Secret} when is_binary(Secret) ->
            pass;
        _ ->
            Reject(<<"Invalid secret for ", APIName/bitstring, " request">>)
    end.

log_api_reject(Msg, Req) ->
    spawn(fun() ->
                  Path = ar_http_iface_server:split_path(cowboy_req:path(Req)),
                  {IpAddr, _Port} = cowboy_req:peer(Req),
                  BinIpAddr = list_to_binary(inet:ntoa(IpAddr)),
                  ?LOG_WARNING("~s: IP address: ~s Path: ~p", [Msg, BinIpAddr, Path])
          end).

%% @doc Convert a blocks field with the given label into a string.
block_field_to_string(<<"timestamp">>, Res) -> integer_to_list(Res);
block_field_to_string(<<"last_retarget">>, Res) -> integer_to_list(Res);
block_field_to_string(<<"diff">>, Res) -> integer_to_list(Res);
block_field_to_string(<<"cumulative_diff">>, Res) -> integer_to_list(Res);
block_field_to_string(<<"height">>, Res) -> integer_to_list(Res);
block_field_to_string(<<"txs">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(<<"hash_list">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(<<"wallet_list">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(<<"usd_to_ar_rate">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(<<"scheduled_usd_to_ar_rate">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(<<"poa">>, Res) -> ar_serialize:jsonify(Res);
block_field_to_string(_, Res) -> Res.

%% @doc Return true if TXID is a pending tx.
is_a_pending_tx(TXID) ->
    ar_mempool:has_tx(TXID).

decode_block(JSON, json) ->
    try
        {Struct} = ar_serialize:dejsonify(JSON),
        JSONB = val_for_key(<<"new_block">>, Struct),
        BShadow = ar_serialize:json_struct_to_block(JSONB),
        {ok, BShadow}
    catch
        Exception:Reason ->
            {error, {Exception, Reason}}
    end;
decode_block(Bin, binary) ->
    try
        ar_serialize:binary_to_block(Bin)
    catch
        Exception:Reason ->
            {error, {Exception, Reason}}
    end.

%% @doc Convenience function for lists:keyfind(Key, 1, List). Returns Value, not {Key, Value}.
val_for_key(K, L) ->
    case lists:keyfind(K, 1, L) of
        false -> false;
        {K, V} -> V
    end.

handle_block_announcement(
  #block_announcement{indep_hash = H, previous_block = PrevH,
                      tx_prefixes = Prefixes, recall_byte2 = RecallByte2 }, Req) ->
    Peer = ar_http_util:arweave_peer(Req),
    case ar_ignore_registry:member(H) orelse ar_ignore_registry:member({H, Peer}) of
        true ->
            check_block_receive_timestamp(H),
            {208, #{}, <<>>, Req};
        false ->
            case ar_node:get_block_shadow_from_cache(PrevH) of
                not_found ->
                    {412, #{}, <<>>, Req};
                #block{} ->
                    Indices = collect_missing_tx_indices(Prefixes),
                    arweave_metrics:counter_inc(block_announcement_reported_transactions,
                        length(Prefixes)),
                    arweave_metrics:counter_inc(block_announcement_missing_transactions,
                        length(Indices)),
                    Response = #block_announcement_response{ missing_chunk = true,
                        missing_tx_indices = Indices },
                    Response2 =
                        case RecallByte2 == undefined of
                            true ->
                                Response;
                            false ->
                                Response#block_announcement_response{ missing_chunk2 = true }
                        end,
                    {200, #{}, ar_serialize:block_announcement_response_to_binary(Response2),
                     Req}
            end
    end.

collect_missing_tx_indices(Prefixes) ->
    collect_missing_tx_indices(Prefixes, [], 0).

collect_missing_tx_indices([], Indices, _N) ->
    lists:reverse(Indices);
collect_missing_tx_indices([Prefix | Prefixes], Indices, N) ->
    TXIDs = [TXID || {_, TXID} <- ets:lookup(tx_prefixes, Prefix)],
    case TXIDs /= [] andalso not lists:any(fun is_ecdsa_mempool_tx/1, TXIDs) of
        false ->
            collect_missing_tx_indices(Prefixes, [N | Indices], N + 1);
        true ->
            collect_missing_tx_indices(Prefixes, Indices, N + 1)
    end.

post_block(request, {Req, Pid, Encoding}, ReceiveTimestamp) ->
    Peer = ar_http_util:arweave_peer(Req),
    case ar_blacklist_middleware:is_peer_banned(Peer) of
        not_banned ->
            post_block(check_joined, Peer, {Req, Pid, Encoding}, ReceiveTimestamp);
        banned ->
            {403, #{}, <<"IP address blocked due to previous request.">>, Req}
    end.

post_block(check_joined, Peer, {Req, Pid, Encoding}, ReceiveTimestamp) ->
    ConfirmedHeight = ar_node:get_height() - arweave_lib_constants:get_consensus_window_size(),
    case {Encoding, ConfirmedHeight >= arweave_lib_constants:height_2_6()} of
        {json, true} ->
            %% We gesticulate it explicitly here that POST /block is not
            %% supported after the 2.6 fork. However, this check is not strictly
            %% necessary because ar_serialize:json_struct_to_block/1 fails
            %% unless the block height is smaller than the fork 2.6 height.
            {400, #{}, <<>>, Req};
        _ ->
            post_block(check_block_hash_header, Peer, {Req, Pid, Encoding},
                       ReceiveTimestamp)
    end;
post_block(check_block_hash_header, Peer, {Req, Pid, Encoding}, ReceiveTimestamp) ->
    case cowboy_req:header(<<"arweave-block-hash">>, Req, not_set) of
        not_set ->
            post_block(read_body, Peer, {Req, Pid, Encoding}, ReceiveTimestamp);
        EncodedBH ->
            case arweave_lib_util:safe_decode(EncodedBH) of
                {ok, BH} when byte_size(BH) =< 48 ->
                    case ar_ignore_registry:member(BH)
                            orelse ar_ignore_registry:member({BH, Peer}) of
                        true ->
                            check_block_receive_timestamp(BH),
                            {208, #{}, <<"Block already processed.">>, Req};
                        false ->
                            post_block(read_body, Peer, {Req, Pid, Encoding},
                                       ReceiveTimestamp)
                    end;
                _ ->
                    post_block(read_body, Peer, {Req, Pid, Encoding}, ReceiveTimestamp)
            end
    end;
post_block(read_body, Peer, {Req, Pid, Encoding}, ReceiveTimestamp) ->
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case decode_block(Body, Encoding) of
                {error, _} ->
                    {400, #{}, <<"Invalid block.">>, Req2};
                {ok, BShadow} ->
                    post_block(check_transactions_are_present, {BShadow, Peer}, Req2,
                               ReceiveTimestamp)
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end;
post_block(check_transactions_are_present, {BShadow, Peer}, Req, ReceiveTimestamp) ->
    case erlang:get(post_block2) of
        true ->
            case get_missing_tx_identifiers(BShadow#block.txs) of
                [] ->
                    post_block(enqueue_block, {BShadow, Peer}, Req, ReceiveTimestamp);
                {error, tx_list_too_long} ->
                    {400, #{}, <<>>, Req};
                MissingTXIDs ->
                    {418, #{}, encode_txids(MissingTXIDs), Req}
            end;
        _ -> % POST /block; do not reject for backwards-compatibility
            post_block(enqueue_block, {BShadow, Peer}, Req, ReceiveTimestamp)
    end;
post_block(enqueue_block, {B, Peer}, Req, ReceiveTimestamp) ->
    B2 =
        case B#block.height >= arweave_lib_constants:height_2_6() of
            true ->
                B;
            false ->
                case cowboy_req:header(<<"arweave-recall-byte">>, Req, not_set) of
                    not_set ->
                        B;
                    ByteBin ->
                        case catch ar_serialize:parse_integer(ByteBin) of
                            RecallByte when is_integer(RecallByte) ->
                                B#block{ recall_byte = RecallByte };
                            _ ->
                                B
                        end
                end
        end,
    ?LOG_INFO([{event, received_block}, {block, arweave_lib_util:encode(B#block.indep_hash)},
               {peer, arweave_lib_util:format_peer(Peer)}]),
    BodyReadTime = ar_http_req:body_read_time(Req),
    case ar_block_pre_validator:pre_validate(B2, Peer, ReceiveTimestamp) of
        ok ->
            ar_peers:rate_gossiped_data(Peer, block,
                                        erlang:convert_time_unit(BodyReadTime, native, microsecond),
                                        byte_size(term_to_binary(B)));
        _ ->
            ok
    end,
    {200, #{}, <<"OK">>, Req}.

check_block_receive_timestamp(H) ->
    case ar_block_cache:get(block_cache, H) of
        not_found ->
            not_found;
        B ->
            case B#block.receive_timestamp of
                undefined ->
                    %% This node mined block H and this is the first time it's been
                    %% gossipped back to it. Update the node's receive_timestamp.
                    ar_events:send(block, {mined_block_received, H, erlang:timestamp()});
                _ ->
                    ok
            end
    end.

handle_post_partial_solution(Req, Pid) ->
    IsPoolServer = arweave_config:get([pool, is_server]),
    CMExitNode = ar_coordination:is_exit_peer() andalso ar_pool:is_client(),
    case {IsPoolServer, CMExitNode} of
        {false, false} ->
            {501, #{}, jiffy:encode(#{ error => configuration }), Req};
        {true, _} ->
            case check_internal_api_secret(Req) of
                {reject, {Status, Headers, Body}} ->
                    {Status, Headers, Body, Req};
                pass ->
                    handle_post_partial_solution_pool_server(Req, Pid)
            end;
        {_, true} ->
            case check_cm_api_secret(Req) of
                {reject, {Status, Headers, Body}} ->
                    {Status, Headers, Body, Req};
                pass ->
                    handle_post_partial_solution_cm_exit_peer_pool_client(Req, Pid)
            end
    end.

handle_post_partial_solution_pool_server(Req, Pid) ->
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case ar_serialize:json_decode(Body, [return_maps]) of
                {error, _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2};
                {ok, Decoded} ->
                    try ar_serialize:json_map_to_solution(Decoded) of
                        #mining_solution{} = Solution ->
                            Response = ar_pool:process_partial_solution(Solution),
                            JSON = ar_serialize:partial_solution_response_to_json_struct(
                                     Response),
                            {200, #{}, ar_serialize:jsonify(JSON), Req2}
                    catch
                        _:_ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
                    end
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {500, #{}, <<"Handler timeout">>, Req}
    end.

handle_post_partial_solution_cm_exit_peer_pool_client(Req, Pid) ->
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            ar_pool:post_partial_solution(Body),
            {200, #{}, jiffy:encode(#{}), Req2};
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {500, #{}, <<"Handler timeout">>, Req}
    end.

handle_get_jobs(PrevOutput, Req) ->
    IsPoolServer = arweave_config:get([pool, is_server]),
    CMExitNode = ar_coordination:is_exit_peer() andalso ar_pool:is_client(),
    case {IsPoolServer, CMExitNode} of
        {false, false} ->
            {501, #{}, jiffy:encode(#{ error => configuration }), Req};
        {true, _} ->
            case check_internal_api_secret(Req) of
                {reject, {Status, Headers, Body}} ->
                    {Status, Headers, Body, Req};
                pass ->
                    handle_get_jobs_pool_server(PrevOutput, Req)
            end;
        {_, true} ->
            case check_cm_api_secret(Req) of
                {reject, {Status, Headers, Body}} ->
                    {Status, Headers, Body, Req};
                pass ->
                    handle_get_jobs_cm_exit_peer_pool_client(PrevOutput, Req)
            end
    end.

handle_get_jobs_pool_server(PrevOutput, Req) ->
    Props =
        ets:select(
          node_state,
          [{{'$1', '$2'},
            [{'or',
              {'==', '$1', diff_pair},
              {'==', '$1', nonce_limiter_info}}], ['$_']}]
         ),
    DiffPair = proplists:get_value(diff_pair, Props),
    Info = proplists:get_value(nonce_limiter_info, Props),
    Result = ar_util:do_until(
               fun() ->
                       S = ar_nonce_limiter:get_step_triplets(Info, PrevOutput, ?GET_JOBS_COUNT),
                       case S of
                           [] ->
                               false;
                           _ ->
                               {ok, S}
                       end
               end,
               200,
               (?GET_JOBS_TIMEOUT_S) * 1000
              ),
    Steps = case Result of {ok, S} -> S; _ -> [] end,
    {NextSeed, IntervalNumber, NextVDFDiff} = ar_nonce_limiter:session_key(Info),
    JobList = [#job{ output = O, global_step_number = SN,
                     partition_upper_bound = U } || {O, SN, U} <- Steps],
    Jobs = #jobs{ jobs = JobList, seed = Info#nonce_limiter_info.seed,
                  next_seed = NextSeed, interval_number = IntervalNumber,
                  next_vdf_difficulty = NextVDFDiff, partial_diff = DiffPair },
    {200, #{}, ar_serialize:jsonify(ar_serialize:jobs_to_json_struct(Jobs)), Req}.

handle_get_jobs_cm_exit_peer_pool_client(PrevOutput, Req) ->
    {200, #{}, ar_serialize:jsonify(
                 ar_serialize:jobs_to_json_struct(ar_pool:get_jobs(PrevOutput))), Req}.

%% Only for cm miners that are NOT exit peers.
handle_post_pool_cm_jobs(Req, Pid) ->
    PoolCMMiner = (not ar_coordination:is_exit_peer()) andalso ar_pool:is_client(),
    case PoolCMMiner of
        false ->
            {501, #{}, jiffy:encode(#{ error => configuration }), Req};
        true ->
            case check_cm_api_secret(Req) of
                {reject, {Status, Headers, Body}} ->
                    {Status, Headers, Body, Req};
                pass ->
                    handle_post_pool_cm_jobs2(Req, Pid)
            end
    end.

handle_post_pool_cm_jobs2(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            try ar_serialize:json_map_to_pool_cm_jobs(
                  element(2, ar_serialize:json_decode(Body, [return_maps]))) of
                #pool_cm_jobs{} = Jobs ->
                    ar_pool:process_cm_jobs(Jobs, Peer),
                    {200, #{}, <<>>, Req2}
            catch
                _:_ ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {500, #{}, <<"Handler timeout">>, Req}
    end.

encode_txids([]) ->
    <<>>;
encode_txids([TXID | TXIDs]) ->
    << TXID/binary, (encode_txids(TXIDs))/binary >>.

get_missing_tx_identifiers(TXIDs) ->
    get_missing_tx_identifiers(TXIDs, [], 0).

get_missing_tx_identifiers([], MissingTXIDs, _N) ->
    %% In the order the transactions appear in the block, as
    %% ar_bridge:determine_included_transactions/2 expects.
    lists:reverse(MissingTXIDs);
get_missing_tx_identifiers([_ | _], _, N) when N == ?BLOCK_TX_COUNT_LIMIT ->
    {error, tx_list_too_long};
get_missing_tx_identifiers([#tx{} | TXIDs], MissingTXIDs, N) ->
    get_missing_tx_identifiers(TXIDs, MissingTXIDs, N + 1);
get_missing_tx_identifiers([TXID | TXIDs], MissingTXIDs, N) ->
    case ar_node_worker:is_mempool_or_block_cache_tx(TXID)
            andalso not is_ecdsa_mempool_tx(TXID) of
        true ->
            get_missing_tx_identifiers(TXIDs, MissingTXIDs, N + 1);
        false ->
            get_missing_tx_identifiers(TXIDs, [TXID | MissingTXIDs], N + 1)
    end.

%% @doc Return true if our mempool copy of the transaction is ECDSA-signed. We
%% always ask the sender for ECDSA transactions (see also ar_mempool:drop_txs/3).
is_ecdsa_mempool_tx(TXID) ->
    ar_tx:is_ecdsa_tx(ar_mempool:get_tx(TXID)).

decode_recent_hash_list(<<>>) ->
    {ok, []};
decode_recent_hash_list(<< H:48/binary, Rest/binary >>) ->
    case decode_recent_hash_list(Rest) of
        error ->
            error;
        {ok, HL} ->
            {ok, [H | HL]}
    end;
decode_recent_hash_list(_Rest) ->
    error.

get_recent_hash_list_diff([H | HL], BlockTXPairs) ->
    case lists:dropwhile(fun({BH, _TXIDs}) -> BH /= H end, BlockTXPairs) of
        [] ->
            get_recent_hash_list_diff(HL, BlockTXPairs);
        Tail ->
            get_recent_hash_list_diff(HL, tl(Tail), H)
    end;
get_recent_hash_list_diff([], _BlockTXPairs) ->
    no_intersection.

get_recent_hash_list_diff([H | HL], [{H, _SizeTaggedTXs} | BlockTXPairs], _PrevH) ->
    get_recent_hash_list_diff(HL, BlockTXPairs, H);
get_recent_hash_list_diff(_HL, BlockTXPairs, PrevH) ->
    << PrevH/binary, (get_recent_hash_list_diff(BlockTXPairs))/binary >>.

get_recent_hash_list_diff([{H, TXIDs} | BlockTXPairs]) ->
    Len = length(TXIDs),
    << H:48/binary, Len:16,
       (iolist_to_binary([TXID || TXID <- TXIDs]))/binary,
       (get_recent_hash_list_diff(BlockTXPairs))/binary >>;
get_recent_hash_list_diff([]) ->
    <<>>.

%% @doc Return the total supply for the wallet tree with the given root hash,
%% caching the result. Walking the whole wallet tree is expensive, so we keep the
%% last computed value keyed by the root hash: as long as the current block's
%% wallet tree root has not changed, we return the cached sum without recomputing.
get_total_supply_cached(RootHash, Denomination) ->
    case ets:lookup(ar_total_supply_cache, last) of
        [{last, RootHash, TotalSupply}] ->
            TotalSupply;
        _ ->
            TotalSupply = get_total_supply(RootHash, first, 0, Denomination),
            ets:insert(ar_total_supply_cache, {last, RootHash, TotalSupply}),
            TotalSupply
    end.

get_total_supply(RootHash, Cursor, Sum, Denomination) ->
    {ok, {NextCursor, Range}} = ar_account_tree:get_wallet_list_chunk(RootHash, Cursor),
    RangeSum = get_balance_sum(Range, Denomination),
    case NextCursor of
        last ->
            Sum + RangeSum;
        _ ->
            get_total_supply(RootHash, NextCursor, Sum + RangeSum, Denomination)
    end.

get_balance_sum([{_, {Balance, _LastTX}} | Range], BlockDenomination) ->
    ar_pricing:redenominate(Balance, 1, BlockDenomination)
        + get_balance_sum(Range, BlockDenomination);
get_balance_sum([{_, {Balance, _LastTX, Denomination, _MiningPermission}} | Range],
                BlockDenomination) ->
    ar_pricing:redenominate(Balance, Denomination, BlockDenomination)
        + get_balance_sum(Range, BlockDenomination);
get_balance_sum([], _BlockDenomination) ->
    0.

%% Return the block hash list associated with a block.
process_request(get_block, [Type, ID, <<"hash_list">>], Req) ->
    case find_block(Type, ID) of
        {error, height_not_integer} ->
            {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }), Req};
        unavailable ->
            {404, #{}, <<"Not Found.">>, Req};
        B ->
            maybe
                ok ?= acquire_http_semaphore(get_block_index),
                false ?=
                    ar_node:get_height() >= arweave_lib_constants:height_2_6(),
                CurrentBI = ar_node:get_block_index(),
                HL = ar_block:generate_hash_list_for_block(B#block.indep_hash, CurrentBI),
                {200, #{}, ar_serialize:jsonify(lists:map(fun arweave_lib_util:encode/1, HL)), Req}
            else
                true ->
                    {400, #{}, jiffy:encode(#{ error => not_supported_since_fork_2_6 }), Req};
                {error, timeout} ->
                    timeout_response(Req)
            end
    end;
%% @doc Return the wallet list associated with a block.
process_request(get_block, [Type, ID, <<"wallet_list">>], Req) ->
    case find_block(Type, ID) of
        {error, height_not_integer} ->
            {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }), Req};
        unavailable ->
            {404, #{}, <<"Not Found.">>, Req};
        B ->
            case {B#block.height >= arweave_lib_constants:height_2_2(),
                  arweave_config:get([features, serve_wallet_lists])} of
                {true, false} ->
                    {400, #{},
                     jiffy:encode(#{ error => does_not_serve_blocks_after_2_2_fork }),
                     Req};
                {true, _} ->
                    maybe
                        ok ?= acquire_http_semaphore(get_wallet_list),
                        case ar_storage:read_wallet_list(B#block.wallet_list) of
                            {ok, Tree} ->
                                {200, #{}, ar_serialize:jsonify(
                                    ar_serialize:wallet_list_to_json_struct(
                                        B#block.reward_addr, false, Tree
                                    )), Req};
                            _ ->
                                {404, #{}, <<"Block not found.">>, Req}
                        end
                    else
                        {error, timeout} ->
                            timeout_response(Req)
                    end;
                _ ->
                    WLFilepath = ar_storage:wallet_list_filepath(B#block.wallet_list),
                    case filelib:is_file(WLFilepath) of
                        true ->
                            {200, #{}, sendfile(WLFilepath), Req};
                        false ->
                            {404, #{}, <<"Block not found.">>, Req}
                    end
            end
    end;

%% Return a requested field of a given block.
%% GET request to endpoint /block/hash/{hash|height}/{field}.
%%
%% field :: nonce | previous_block | timestamp | last_retarget | diff | height | hash |
%%          indep_hash | txs | hash_list | wallet_list | reward_addr | tags | reward_pool
process_request(get_block, [Type, ID, Field], Req) ->
    case arweave_config:get([features, subfield_queries]) of
        true ->
            case find_block(Type, ID) of
                {error, height_not_integer} ->
                    {400, #{}, jiffy:encode(#{ error => size_must_be_an_integer }), Req};
                unavailable ->
                    {404, #{}, <<"Not Found.">>, Req};
                B ->
                    {BLOCKJSON} = ar_serialize:block_to_json_struct(B),
                    case catch list_to_existing_atom(binary_to_list(Field)) of
                        {'EXIT', _} ->
                            {404, #{}, <<"Not Found.">>, Req};
                        Atom ->
                            case lists:keyfind(Atom, 1, BLOCKJSON) of
                                {_, Res} ->
                                    Result = block_field_to_string(Field, Res),
                                    {200, #{}, Result, Req};
                                _ ->
                                    {404, #{}, <<"Not Found.">>, Req}
                            end
                    end
            end;
        _ ->
            {421, #{}, <<"Subfield block querying is disabled on this node.">>, Req}
    end.

handle_get_block_wallet_balance(EncodedHeight, EncodedAddr, Req) ->
    CurrentHeight = ar_node:get_height(),
    try ar_serialize:parse_integer(EncodedHeight) of
        Height when Height < 0 ->
            {400, #{}, jiffy:encode(#{ error => invalid_height }), Req};
        Height when Height > CurrentHeight ->
            {404, #{}, jiffy:encode(#{ error => block_not_found }), Req};
        Height ->
            case ar_block_index:get_element_by_height(Height) of
                not_found ->
                    {404, #{}, jiffy:encode(#{ error => block_not_found }), Req};
                {H, _, _} ->
                    B =
                        case ar_block_cache:get(block_cache, H) of
                            not_found ->
                                ar_storage:read_block(H);
                            B2 ->
                                B2
                        end,
                    case B of
                        unavailable ->
                            {404, #{}, jiffy:encode(#{ error => block_not_found }),
                             Req};
                        #block{ wallet_list = RootHash } ->
                            case arweave_lib_util:safe_decode(EncodedAddr) of
                                {ok, Addr} ->
                                    handle_get_block_wallet_balance2(Addr, RootHash,
                                        Req);
                                {error, invalid} ->
                                    {400, #{}, jiffy:encode(#{
                                        error => invalid_address }), Req}
                            end
                    end
            end
    catch _:_ ->
            {400, #{}, jiffy:encode(#{ error => invalid_height }), Req}
    end.

handle_get_block_wallet_balance2(Addr, RootHash, Req) ->
    case ar_account_tree:get_balance(RootHash, Addr) of
        {error, not_found} ->
            handle_get_block_wallet_balance3(Addr, RootHash, Req);
        Balance when is_integer(Balance) ->
            {200, #{}, integer_to_binary(Balance), Req};
        _Error ->
            {500, #{}, <<>>, Req}
    end.

handle_get_block_wallet_balance3(Addr, RootHash, Req) ->
    case ar_storage:read_account(Addr, RootHash) of
        not_found ->
            {404, #{}, jiffy:encode(#{ error => account_data_not_found }), Req};
        {Balance, _LastTX} ->
            {200, #{}, integer_to_binary(Balance), Req};
        {Balance, _LastTX, _Denomination, _MiningPermission} ->
            {200, #{}, integer_to_binary(Balance), Req}
    end.

process_get_wallet_list_balance(EncodedRootHash, EncodedAddr, Req) ->
    case {arweave_lib_util:safe_decode(EncodedRootHash),
            arweave_lib_util:safe_decode(EncodedAddr)} of
        {{error, invalid}, _} ->
            {400, #{}, jiffy:encode(#{ error => invalid_root_hash_encoding }), Req};
        {_, {error, invalid}} ->
            {400, #{}, jiffy:encode(#{ error => invalid_address_encoding }), Req};
        {{ok, RootHash}, {ok, Addr}} ->
            case ar_account_tree:get_balance(RootHash, Addr) of
                {error, not_found} ->
                    {404, #{}, jiffy:encode(#{ error => root_hash_not_found }), Req};
                Balance when is_integer(Balance) ->
                    {200, #{}, integer_to_binary(Balance), Req};
                _Error ->
                    {500, #{}, <<>>, Req}
            end
    end.

process_get_ecdsa_settled_chunk(EncodedCursor, Req) ->
    DecodeResult = arweave_lib_util:safe_decode(EncodedCursor),
    case {DecodeResult, ar_ecdsa_settled:get_state()} of
        {{ok, << _:32/binary >> = Cursor}, {ok, _State}} ->
            case ar_ecdsa_settled:get_chunk(Cursor) of
                {ok, Entries} ->
                    {200, #{}, ar_ecdsa_settled:serialize_chunk(Entries), Req};
                _ ->
                    ecdsa_settled_not_available_response(Req)
            end;
        {{ok, << _:32/binary >>}, _} ->
            ecdsa_settled_not_available_response(Req);
        _ ->
            {400, #{}, <<"Invalid cursor.">>, Req}
    end.

ecdsa_settled_not_available_response(Req) ->
    {503, #{}, jiffy:encode(#{ error => ecdsa_settled_not_available }), Req}.

process_get_wallet_list_chunk(EncodedRootHash, EncodedCursor, Req) ->
    DecodeCursorResult =
        case EncodedCursor of
            first ->
                {ok, first};
            _ ->
                arweave_lib_util:safe_decode(EncodedCursor)
        end,
    case {arweave_lib_util:safe_decode(EncodedRootHash), DecodeCursorResult} of
        {{error, invalid}, _} ->
            {400, #{}, <<"Invalid root hash.">>, Req};
        {_, {error, invalid}} ->
            {400, #{}, <<"Invalid root hash.">>, Req};
        {{ok, RootHash}, {ok, Cursor}} ->
            case ar_account_tree:get_wallet_list_chunk(RootHash, Cursor) of
                {ok, {NextCursor, Wallets}} ->
                    SerializeFn = case cowboy_req:header(<<"content-type">>, Req) of
                        <<"application/json">> -> fun wallet_list_chunk_to_json/1;
                        <<"application/etf">> -> fun erlang:term_to_binary/1;
                        _ -> fun erlang:term_to_binary/1
                    end,
                    Reply = SerializeFn(#{ next_cursor => NextCursor, wallets => Wallets }),
                    {200, #{}, Reply, Req};
                {error, root_hash_not_found} ->
                    {404, #{}, <<"Root hash not found.">>, Req}
            end
    end.

wallet_list_chunk_to_json(#{ next_cursor := NextCursor, wallets := Wallets }) ->
    SerializedWallets =
        lists:map(
          fun({Addr, Value}) ->
                  ar_serialize:wallet_to_json_struct(Addr, Value)
          end,
          Wallets
         ),
    case NextCursor of
        last ->
            jiffy:encode(#{ wallets => SerializedWallets });
        Cursor when is_binary(Cursor) ->
            jiffy:encode(#{
                           next_cursor => arweave_lib_util:encode(Cursor),
                           wallets => SerializedWallets
                          })
    end.

%% @doc Find a block, given a type and a specifier.
find_block(<<"height">>, RawHeight) ->
    case catch ar_serialize:parse_integer(RawHeight) of
        {'EXIT', _} ->
            {error, height_not_integer};
        Height ->
            case ar_block_index:get_element_by_height(Height) of
                not_found ->
                    unavailable;
                {H, _, _} ->
                    ar_storage:read_block(H)
            end
    end;
find_block(<<"hash">>, ID) ->
    case arweave_lib_util:safe_decode(ID) of
        {ok, H} ->
            ar_storage:read_block(H);
        _ ->
            unavailable
    end.

post_tx_parse_id({Req, Pid, Encoding}) ->
    post_tx_parse_id(check_header, {Req, Pid, Encoding}).

post_tx_parse_id(check_header, {Req, Pid, Encoding}) ->
    case cowboy_req:header(<<"arweave-tx-id">>, Req, not_set) of
        not_set ->
            post_tx_parse_id(read_body, {not_set, Req, Pid, Encoding});
        EncodedTXID ->
            case arweave_lib_util:safe_decode(EncodedTXID) of
                {ok, TXID} when byte_size(TXID) =< 32 ->
                    post_tx_parse_id(check_ignore_list, {TXID, Req, Pid, Encoding});
                _ ->
                    {error, invalid_hash, Req}
            end
    end;
post_tx_parse_id(check_ignore_list, {TXID, Req, Pid, Encoding}) ->
    case ar_mempool:is_known_tx(TXID) of
        true ->
            {error, tx_already_processed, TXID, Req};
        false ->
            Ref = make_ref(),
            erlang:put(tx_id_ref, Ref),
            erlang:put(tx_id_claim, {TXID, Ref}),
            ar_ignore_registry:add_ref(TXID, Ref, 5000),
            post_tx_parse_id(read_body, {TXID, Req, Pid, Encoding})
    end;
post_tx_parse_id(read_body, {TXID, Req, Pid, Encoding}) ->
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case Encoding of
                json ->
                    post_tx_parse_id(parse_json, {TXID, Req2, Body});
                binary ->
                    post_tx_parse_id(parse_binary, {TXID, Req2, Body})
            end;
        {error, body_size_too_large} ->
            release_tx_id_claim(),
            {error, body_size_too_large, Req};
        {error, timeout} ->
            release_tx_id_claim(),
            {error, timeout}
    end;
post_tx_parse_id(parse_json, {TXID, Req, Body}) ->
    Ref = erlang:get(tx_id_ref),
    try ar_serialize:json_struct_to_tx(Body) of
        #tx{} = TX ->
            post_tx_parse_id(verify_id_match, {TXID, Req, TX});
        {error, invalid_signature_type} ->
            case TXID of
                not_set ->
                    noop;
                _ ->
                    ar_ignore_registry:remove_ref(TXID, Ref),
                    ar_tx_db:put_error_codes(TXID, [<<"invalid_signature_type">>])
            end,
            {error, invalid_signature_type, Req};
        {error, _} ->
            case TXID of
                not_set ->
                    noop;
                _ ->
                    ar_ignore_registry:remove_ref(TXID, Ref)
            end,
            {error, invalid_json, Req}
    catch
        _:_ ->
            case TXID of
                not_set ->
                    noop;
                _ ->
                    ar_ignore_registry:remove_ref(TXID, Ref)
            end,
            {error, invalid_json, Req}
    end;
post_tx_parse_id(parse_binary, {TXID, Req, Body}) ->
    Ref = erlang:get(tx_id_ref),
    try ar_serialize:binary_to_tx(Body) of
        {ok, #tx{} = TX} ->
            post_tx_parse_id(verify_id_match, {TXID, Req, TX});
        {error, _} ->
            case TXID of
                not_set ->
                    noop;
                _ ->
                    ar_ignore_registry:remove_ref(TXID, Ref)
            end,
            {error, invalid_json, Req}
    catch
        _:_ ->
            case TXID of
                not_set ->
                    noop;
                _ ->
                    ar_ignore_registry:remove_ref(TXID, Ref)
            end,
            {error, invalid_json, Req}
    end;
post_tx_parse_id(verify_id_match, {MaybeTXID, Req, TX}) ->
    TXID = TX#tx.id,
    Ref = erlang:get(tx_id_ref),
    case MaybeTXID of
        TXID ->
            {ok, TX, Req};
        MaybeNotSet ->
            case MaybeNotSet of
                not_set ->
                    noop;
                MismatchingTXID ->
                    ar_ignore_registry:remove_ref(MismatchingTXID, Ref)
            end,
            case byte_size(TXID) > 32 of
                true ->
                    {error, invalid_hash, Req};
                false ->
                    case ar_mempool:is_known_tx(TXID) of
                        true ->
                            {error, tx_already_processed, TXID, Req};
                        false ->
                            Ref2 =
                                case Ref of
                                    undefined ->
                                        make_ref();
                                    _ ->
                                        Ref
                                end,
                            erlang:put(tx_id_ref, Ref2),
                            ar_ignore_registry:add_ref(TXID, Ref2, 5000),
                            {ok, TX, Req}
                    end
            end
    end.

handle_post_vdf(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    case ets:member(ar_peers, {vdf_server_peer, Peer}) of
        false ->
            {400, #{}, <<>>, Req};
        true ->
            handle_post_vdf2(Req, Pid, Peer)
    end.

handle_post_vdf2(Req, Pid, Peer) ->
    case arweave_config:get([vdf, pull]) of
        true ->
            %% We are pulling the updates - tell the server not to push them.
            Response = #nonce_limiter_update_response{ postpone = 120 },
            Bin = ar_serialize:nonce_limiter_update_response_to_binary(Response),
            {202, #{}, Bin, Req};
        false ->
            handle_post_vdf3(Req, Pid, Peer)
    end.

handle_post_vdf3(Req, Pid, Peer) ->
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            Format =
                case ar_nonce_limiter:compute_own_vdf() of
                    true ->
                        %% If we compute our own VDF, we need to know the VDF difficulties
                        %% so that we can continue extending the new session.
                        %% The VDF difficulties have been introduced in the format number 4.
                        4;
                    false ->
                        2
                end,
            case ar_serialize:binary_to_nonce_limiter_update(Format, Body) of
                {ok, Update} ->
                    case ar_nonce_limiter:apply_external_update(Update, Peer) of
                        ok ->
                            {200, #{}, <<>>, Req2};
                        #nonce_limiter_update_response{} = Response ->
                            Bin = ar_serialize:nonce_limiter_update_response_to_binary(Response),
                            {202, #{}, Bin, Req2}
                    end;
                {error, _} ->
                    %% We couldn't deserialize the update, ask for a different format
                    Response = #nonce_limiter_update_response{ format = Format },
                    Bin = ar_serialize:nonce_limiter_update_response_to_binary(Response),
                    {202, #{}, Bin, Req}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_get_vdf(Req, Call, Format) ->
    case arweave_config:get([vdf, is_public_server]) of
        true ->
            handle_get_vdf2(Req, Call, Format);
        false ->
            Peer = ar_http_util:arweave_peer(Req),
            case ets:lookup(ar_peers, {vdf_client_peer, Peer}) of
                [] ->
                    {400, #{}, jiffy:encode(#{ error => not_our_vdf_client }), Req};
                [{_, _RawPeer}] ->
                    handle_get_vdf2(Req, Call, Format)
            end
    end.

handle_get_vdf2(Req, Call, Format) ->
    Update =
        case Call of
            get_update ->
                ar_nonce_limiter_server:get_update(Format);
            get_session ->
                ar_nonce_limiter_server:get_full_update(Format);
            get_previous_session ->
                ar_nonce_limiter_server:get_full_prev_update(Format)
        end,
    case Update of
        not_found ->
            {404, #{}, <<>>, Req};
        Update ->
            {200, #{}, Update, Req}
    end.

read_complete_body(Req, Pid) ->
    read_complete_body(Req, Pid, ?MAX_BODY_SIZE).

%% @doc Stop ignoring the transaction this process claimed by the ID in the
%% request headers, if it claimed one: the node has not got the transaction.
release_tx_id_claim() ->
    case erlang:get(tx_id_claim) of
        {TXID, Ref} ->
            ar_ignore_registry:remove_ref(TXID, Ref);
        undefined ->
            ok
    end.

read_complete_body(Req, Pid, SizeLimit) ->
    Pid ! {read_complete_body, self(), Req, SizeLimit},
    receive
        {read_complete_body, {'EXIT', body_budget_exhausted}} ->
            %% The request process replies in place of this one.
            release_tx_id_claim(),
            exit(body_budget_exhausted);
        {read_complete_body, {'EXIT', timeout}} ->
            %% ar_http_req logs the read that ran out of time.
            {error, timeout};
        {read_complete_body, Term} ->
            Term
    end.

handle_mining_h1(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case ar_serialize:json_decode(Body, [return_maps]) of
                {ok, JSON} ->
                    try ar_serialize:json_map_to_candidate(JSON) of
                        #mining_candidate{} = Candidate ->
                            case {ar_pool:is_client(), ar_coordination:is_exit_peer()} of
                                {true, true} ->
                                    PoolPeer = ar_pool:pool_peer(),
                                    Jobs = #pool_cm_jobs{ h1_to_h2_jobs = [Candidate] },
                                    Payload = ar_serialize:jsonify(
                                        ar_serialize:pool_cm_jobs_to_json_struct(Jobs)),
                                    spawn(fun() ->
                                        ar_http_iface_client:post_pool_cm_jobs(PoolPeer,
                                            Payload) end),
                                    {200, #{}, <<>>, Req2};
                                _ ->
                                    ar_coordination:compute_h2_for_peer(Peer, Candidate),
                                    {200, #{}, <<>>, Req}
                            end
                    catch
                        _:_ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
                    end;
                {error, _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_mining_h2(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case ar_serialize:json_decode(Body, [return_maps]) of
                {ok, JSON} ->
                    try ar_serialize:json_map_to_candidate(JSON) of
                        #mining_candidate{} = Candidate0 ->
                            %% Restore cm_lead_peer (not serialized) so downstream
                            %% callers can tell this candidate arrived via cm_h2_send.
                            %% Mirrors the H1 receive path in
                            %% `ar_coordination:compute_h2_for_peer/2'.
                            Candidate = Candidate0#mining_candidate{
                                cm_lead_peer = Peer },
                            ?LOG_INFO([
                                {event, h2_received},
                                {peer, arweave_lib_util:format_peer(Peer)}
                            ]),
                            case {ar_pool:is_client(), ar_coordination:is_exit_peer()} of
                                {true, true} ->
                                    PoolPeer = ar_pool:pool_peer(),
                                    Jobs = #pool_cm_jobs{ h1_read_jobs = [Candidate] },
                                    Payload = ar_serialize:jsonify(
                                        ar_serialize:pool_cm_jobs_to_json_struct(Jobs)),
                                    spawn(fun() ->
                                        ar_http_iface_client:post_pool_cm_jobs(PoolPeer,
                                            Payload) end),
                                    {200, #{}, <<>>, Req2};
                                _ ->
                                    ar_mining_server:prepare_and_post_solution(Candidate),
                                    ar_mining_stats:h2_received_from_peer(Peer),
                                    {200, #{}, <<>>, Req}
                            end
                    catch
                        _:_ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
                    end;
                {error, _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.

handle_mining_cm_publish(Req, Pid) ->
    Peer = ar_http_util:arweave_peer(Req),
    case read_complete_body(Req, Pid) of
        {ok, Body, Req2} ->
            case ar_serialize:json_decode(Body, [return_maps]) of
                {ok, JSON} ->
                    try ar_serialize:json_map_to_solution(JSON) of
                        #mining_solution{} = Solution ->
                            ar:console("Block candidate ~p from ~p ~n", [
                                arweave_lib_util:encode(Solution#mining_solution.solution_hash),
                                arweave_lib_util:format_peer(Peer)]),
                            ?LOG_INFO("Block candidate ~p from ~p ~n", [
                                arweave_lib_util:encode(Solution#mining_solution.solution_hash),
                                arweave_lib_util:format_peer(Peer)]),
                            ar_mining_server:prepare_and_post_solution(Solution),
                            {200, #{}, <<>>, Req}
                    catch
                        _:_ ->
                            {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
                    end;
                {error, _} ->
                    {400, #{}, jiffy:encode(#{ error => invalid_json }), Req2}
            end;
        {error, body_size_too_large} ->
            {413, #{}, <<"Payload too large">>, Req};
        {error, timeout} ->
            {503, #{}, jiffy:encode(#{ error => timeout }), Req}
    end.
