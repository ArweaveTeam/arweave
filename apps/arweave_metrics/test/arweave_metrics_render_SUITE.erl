-module(arweave_metrics_render_SUITE).
-test_category([fast]).
-compile([export_all, nowarn_export_all]).
-include_lib("eunit/include/eunit.hrl").

suite() -> [{timetrap, {seconds, 60}}].

all() ->
    [text_format, encoding_negotiation, warm_cache_encoding_failure,
        synchronous_collector_failure].

init_per_suite(Config) ->
    {ok, Apps} = application:ensure_all_started(arweave_metrics),
    ok = ar_metrics:register(),
    [{started_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = ar_metrics:cleanup(),
    lists:foreach(
        fun application:stop/1,
        lists:reverse(proplists:get_value(started_apps, Config))
    ).

%%====================================================================
%% Test cases
%%====================================================================

text_format(_Config) ->
    Negotiate = fun arweave_metrics_render:negotiate_format/1,
    Protobuf = <<"application/vnd.google.protobuf;"
        "proto=io.prometheus.client.MetricFamily;encoding=delimited">>,
    ?assertEqual({ok, prometheus_text_format}, Negotiate(<<"text/plain">>)),
    ?assertEqual({ok, prometheus_text_format}, Negotiate(<<"*/*">>)),
    ?assertEqual({ok, prometheus_protobuf_format}, Negotiate(Protobuf)),
    ?assertEqual(not_acceptable, Negotiate(<<>>)).

encoding_negotiation(_Config) ->
    Negotiate = fun arweave_metrics_render:negotiate_encoding/1,
    ?assertEqual({ok, <<"gzip">>}, Negotiate(<<"gzip">>)),
    ?assertEqual({ok, <<"identity">>}, Negotiate(undefined)),
    ?assertEqual({ok, <<"deflate">>}, Negotiate(<<"deflate">>)),
    ?assertEqual({ok, <<"gzip">>}, Negotiate(<<"deflate, gzip">>)).

warm_cache_encoding_failure(_Config) ->
    ok = arweave_metrics_cache:render_now(),
    ?assertMatch(#{gzip := _}, arweave_metrics_cache:lookup(default)),
    Parser = fun
        (<<"gzip">>, _) -> meck:exception(error, {badmatch, []});
        (Header, Alternatives) -> meck:passthrough([Header, Alternatives])
    end,
    Headers = #{<<"accept-encoding">> => <<"gzip">>},
    Mocks = [{accept_encoding_header, negotiate, Parser}],
    ar_test_util:run_with_mocked(Mocks, fun() ->
        ?assertEqual(406, request_status(default, Headers)),
        ?assertEqual(1, meck:num_calls(accept_encoding_header, negotiate,
            [<<"gzip">>, '_'], self()))
    end).

synchronous_collector_failure(_Config) ->
    Registry = ?MODULE,
    ok = prometheus_registry:register_collector(Registry, ?MODULE),
    try
        ?assertEqual(406, request_status(Registry,
            #{<<"accept-encoding">> => <<"*;q=0">>})),
        ?assertError({badmatch, undefined}, request_status(Registry,
            #{<<"accept">> => <<"text/plain">>}))
    after
        prometheus_registry:deregister_collector(Registry, ?MODULE)
    end.

%%====================================================================
%% Helpers
%%====================================================================

request_status(Registry, Headers) ->
    Pid = self(),
    StreamID = erlang:unique_integer([positive]),
    Req = #{
        pid => Pid,
        streamid => StreamID,
        method => <<"GET">>,
        bindings => #{registry => atom_to_binary(Registry)},
        headers => Headers
    },
    arweave_metrics_cowboy_handler:init(Req, []),
    receive
        {{Pid, StreamID}, {response, Status, _, _}} -> Status
    after 0 -> no_response
    end.

collect_mf(_Registry, _Callback) ->
    erlang:error({badmatch, undefined}).

deregister_cleanup(_Registry) ->
    ok.
