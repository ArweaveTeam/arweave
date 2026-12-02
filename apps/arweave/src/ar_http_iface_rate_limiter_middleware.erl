%%%
%%% @doc Cowboy handler to manage server-side rate limiting.
%%%
%%% This module provides a routing layer, mapping incoming requests
%%% to respective rate limiter groups (RLG).
%%% The mapping logic can be extended in a quite complex manner if
%%% required, however it should be  considered that the execute function will be
%%% called for each HTTP request.
%%%
%%% Also, there is nothing limiting the developer from calling multiple RLGs
%%% for a single request, if necessary.
%%%
%%% The LimiterRef reference  in the arweave_limiter:register_or_reject_call/2
%%% call must match one of the RLGs started by the arweave_limiter application,
%%% otherwise a noproc error will be raised.
%%%
%%% We currency use IP addresses and ports as Keys for the calling peers.
%%% However, any Erlang term might be used as a key in an RLG.
%%%
-module(ar_http_iface_rate_limiter_middleware).

-behaviour(cowboy_middleware).

-export([execute/2, charge_body_timeout/0, request_peer/0]).

-ifdef(AR_TEST).
-export([path_to_limiter_ref/1]).
-endif.

-include_lib("arweave/include/ar.hrl").

%% The process dictionary key holding the limiter group, the peer key and
%% the class of the peer of the request the process serves: trusted, ranked
%% or unranked. A local peer counts as trusted.
-define(LIMITER_PEER, ar_http_iface_rate_limiter_middleware_peer).

execute(Req0, Env) ->
    LimiterRef = get_limiter_ref(Req0),
    PeerKey = get_peer_key(Req0, LimiterRef),
    PeerClass = ar_peers:get_ip_class(arweave_lib_util:peer_to_ip(PeerKey)),

    case arweave_limiter:register_or_reject_call(LimiterRef, PeerKey,
            PeerClass) of
        {reject, Reason, Data} = Reject ->
            ?LOG_DEBUG([{event, rate_limiter_reject}, {reason, Reason}, {data, Data}]),
            Headers = arweave_limiter_http_headers:to_http_headers(Reject),
            Req = cowboy_req:set_resp_headers(Headers, Req0),
            {stop, reject(Req, Headers, Reason, Data)};
        Accept ->
            PeerClass2 =
                case LimiterRef of
                    local_peers -> trusted;
                    _ -> PeerClass
                end,
            put(?LIMITER_PEER, {LimiterRef, PeerKey, PeerClass2}),
            Headers = arweave_limiter_http_headers:to_http_headers(Accept),
            Req = cowboy_req:set_resp_headers(Headers, Req0),
            %% An HTTP/2 client may send the first bytes of a body before
            %% the request asks for any, so they are reserved before
            %% anything else is done for the request.
            case ar_http_req:reserve_initial_flow(Req) of
                ok ->
                    {ok, Req, Env};
                exhausted ->
                    ar_http_iface_middleware:reply_body_budget_exhausted(
                        Req, erlang:monotonic_time(microsecond))
            end
    end.

%% @doc Charge the peer of the request served by the calling process for not
%% sending the request body at the minimum rate. Cowboy reads the body in the
%% process that ran execute/2.
charge_body_timeout() ->
    case get(?LIMITER_PEER) of
        {LimiterRef, PeerKey, _PeerClass} ->
            arweave_limiter:charge_body_timeout(LimiterRef, PeerKey);
        undefined ->
            ok
    end.

%% @doc Return the IP address of the peer of the request served by the calling
%% process, and the class of the peer: trusted, ranked or unranked. A local
%% peer counts as trusted.
request_peer() ->
    case get(?LIMITER_PEER) of
        {_LimiterRef, PeerKey, PeerClass} ->
            {arweave_lib_util:peer_to_ip(PeerKey), PeerClass};
        undefined ->
            {undefined, unranked}
    end.

get_limiter_ref(Req) ->
    LocalIPs = [
                arweave_lib_util:peer_to_ip(Peer)
                || Peer <- arweave_config:get([peers, local])
               ],
    PeerIP = arweave_lib_util:peer_to_ip(get_peer_key(Req)),

    case lists:member(PeerIP, LocalIPs) of
        true ->
            local_peers;
        _ ->
            Path = ar_http_iface_server:split_path(cowboy_req:path(Req)),
            path_to_limiter_ref(Path)
    end.

%% @doc Return the key the limiter counts the request against: the address
%% of the peer, or the address and port of a configured VDF client or server
%% on a VDF route, so that such peers do not share the allowance of an
%% address they share.
get_peer_key(Req, LimiterRef) ->
    case is_vdf_group(LimiterRef) of
        true ->
            Peer = ar_http_util:arweave_peer(Req),
            case ar_peers:is_vdf_peer(Peer) of
                true ->
                    Peer;
                false ->
                    get_peer_key(Req)
            end;
        false ->
            get_peer_key(Req)
    end.

is_vdf_group(get_vdf) -> true;
is_vdf_group(get_vdf_session) -> true;
is_vdf_group(get_previous_vdf_session) -> true;
is_vdf_group(_LimiterRef) -> false.

reject(Req, _Headers, error, _Data) ->
    %% On errors, we don't have reasonable data to form Polli headers
    cowboy_req:reply(503, #{}, <<"Service Unavailable">>, Req);
reject(Req, Headers, _Reason, _Data) ->
    cowboy_req:reply(
      429,
      Headers,
      <<"Too Many Requests">>,
      Req
     ).

-ifdef(AR_TEST).
get_peer_key(Req) ->
    {{A, B, C, D}, _Port} = cowboy_req:peer(Req),
    case cowboy_req:header(<<"x-p2p-port">>, Req) of
        undefined ->
            {A, B, C, D};
        PortBin ->
            case catch binary_to_integer(PortBin) of
                Port when is_integer(Port) ->
                    {A, B, C, D, Port};
                _ ->
                    {A, B, C, D}
            end
    end.
-else.
get_peer_key(Req) ->
    {{A, B, C, D}, _Port} = cowboy_req:peer(Req),
    {A, B, C, D}.
-endif.

%% POST /chunk, with a group of its own: an upload holds a slot while its
%% body is on its way, and chunk requests are not to wait for those.
path_to_limiter_ref([<<"chunk">>]) -> post_chunk;
path_to_limiter_ref([<<"chunk">> | _]) -> chunk;
path_to_limiter_ref([<<"chunk2">> | _]) -> chunk;
path_to_limiter_ref([<<"data_sync_record">> | _]) -> data_sync_record;
path_to_limiter_ref([<<"footprints">> | _]) -> footprints;
path_to_limiter_ref([<<"footprint_buckets">>]) -> footprints;
path_to_limiter_ref([<<"recent_hash_list_diff">> | _]) -> recent_hash_list_diff;
path_to_limiter_ref([<<"hash_list">>]) -> block_index;
path_to_limiter_ref([<<"hash_list2">>]) -> block_index;
path_to_limiter_ref([<<"block_index">>]) -> block_index;
path_to_limiter_ref([<<"block_index2">>]) -> block_index;
path_to_limiter_ref([<<"block">>, _Type, _ID, <<"hash_list">>]) -> block_index;
path_to_limiter_ref([<<"ecdsa_settled">> | _]) -> ecdsa_settled;
path_to_limiter_ref([<<"wallet_list">>]) -> wallet_list;
path_to_limiter_ref([<<"block">>, _Type, _ID, <<"wallet_list">>]) -> wallet_list;
path_to_limiter_ref([<<"vdf">>]) -> get_vdf;
path_to_limiter_ref([<<"vdf2">>]) -> get_vdf;
path_to_limiter_ref([<<"vdf">>, <<"session">>]) -> get_vdf_session;
path_to_limiter_ref([<<"vdf2">>, <<"session">>]) -> get_vdf_session;
path_to_limiter_ref([<<"vdf3">>, <<"session">>]) -> get_vdf_session;
path_to_limiter_ref([<<"vdf4">>, <<"session">>]) -> get_vdf_session;
path_to_limiter_ref([<<"vdf">>, <<"previous_session">>]) -> get_previous_vdf_session;
path_to_limiter_ref([<<"vdf2">>, <<"previous_session">>]) -> get_previous_vdf_session;
path_to_limiter_ref([<<"vdf4">>, <<"previous_session">>]) -> get_previous_vdf_session;
path_to_limiter_ref([<<"metrics">> | _ ])-> metrics;
%% The client-side throttler (arweave_throttling_path) keys every path but
%% /tx/... by its first segment, so the gossip routes below claim whole first
%% segments, apart from /tx/....
path_to_limiter_ref([<<"block">>, <<"height">>, _Height, <<"wallet">>, _Addr,
        <<"balance">>]) ->
    general;
path_to_limiter_ref([<<"block_announcement">>]) -> block_gossip;
path_to_limiter_ref([<<"block">> | _]) -> block_gossip;
path_to_limiter_ref([<<"block2">> | _]) -> block_gossip;
path_to_limiter_ref([<<"recent_hash_list">>]) -> block_gossip;
path_to_limiter_ref([<<"tx">>]) -> gossip;
path_to_limiter_ref([<<"tx">>, _ID]) -> gossip;
path_to_limiter_ref([<<"tx2">> | _]) -> gossip;
path_to_limiter_ref([<<"unconfirmed_tx">> | _]) -> gossip;
path_to_limiter_ref([<<"unconfirmed_tx2">> | _]) -> gossip;
path_to_limiter_ref(_) -> general.
