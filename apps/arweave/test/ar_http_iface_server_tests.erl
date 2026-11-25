-module(ar_http_iface_server_tests).

-include_lib("eunit/include/eunit.hrl").

-define(HTTP_LISTENER, ar_http_iface_listener).

runtime_listener_option_test_() ->
    {timeout, 120, {setup, fun ar_test_node:start/0, fun(_) -> ok end, [
        {timeout, 60, fun test_stored_change_reaches_the_listener/0},
        {timeout, 60, fun test_rejected_change_stays_out_of_the_listener/0},
        {timeout, 60, fun test_update_with_busy_connection_supervisor/0}
    ]}}.

update_during_listener_startup_test_() ->
    {timeout, 120, fun test_update_during_listener_startup/0}.

test_stored_change_reaches_the_listener() ->
    %% The server adds two options of its own to those of the node when
    %% the listener starts: how it sizes the socket buffer and the type of
    %% the connection processes.
    Added = [dynamic_buffer, connection_type],
    Before = ranch:get_protocol_options(?HTTP_LISTENER),
    ?assertEqual(Added, [Name || Name <- Added, is_map_key(Name, Before)]),
    Key = [network, server, http, idle_timeout],
    Previous = arweave_config:get(Key),
    ok = arweave_config:set(Key, Previous + 1000),
    try
        %% The other options stay as they were.
        ?assertEqual(Before#{ idle_timeout => Previous + 1000 },
            ranch:get_protocol_options(?HTTP_LISTENER))
    after
        ok = arweave_config:set(Key, Previous)
    end,
    ?assertEqual(Before, ranch:get_protocol_options(?HTTP_LISTENER)).

test_rejected_change_stays_out_of_the_listener() ->
    TimeoutKey = [network, server, http, idle_timeout],
    ConnectionsKey = [network, server, http, max_connections],
    Timeout = arweave_config:get(TimeoutKey),
    Connections = arweave_config:get(ConnectionsKey),
    Options = ranch:get_protocol_options(?HTTP_LISTENER),
    ?assertEqual(Connections, ranch:get_max_connections(?HTTP_LISTENER)),
    %% The validators run on the whole configuration once the option has
    %% accepted the value, and may reject the change for another option.
    ar_test_util:run_with_mocked(
        [{arweave_config_validate, run, fun() -> {error, rejected} end}],
        fun() ->
            ?assertEqual({error, rejected},
                arweave_config:set(TimeoutKey, Timeout + 1000)),
            ?assertEqual({error, rejected},
                arweave_config:set(ConnectionsKey, Connections + 1))
        end),
    ?assertEqual(Timeout, arweave_config:get(TimeoutKey)),
    ?assertEqual(Connections, arweave_config:get(ConnectionsKey)),
    ?assertEqual(Options, ranch:get_protocol_options(?HTTP_LISTENER)),
    ?assertEqual(Connections, ranch:get_max_connections(?HTTP_LISTENER)).

test_update_with_busy_connection_supervisor() ->
    Key = [network, server, http, max_connections],
    Before = arweave_config:get(Key),
    Sup = ranch_server:get_connections_sup(?HTTP_LISTENER),
    ok = sys:suspend(Sup),
    try
        ?assertEqual(ok, arweave_config:set(Key, Before + 1)),
        ?assertEqual(Before + 1, ranch:get_max_connections(?HTTP_LISTENER))
    after
        ok = sys:resume(Sup),
        ok = arweave_config:set(Key, Before)
    end.

test_update_during_listener_startup() ->
    Key = [network, server, http, idle_timeout],
    Test = self(),
    Start = fun
        (?HTTP_LISTENER, Transport, #{idle_timeout := Before} = Options) ->
            %% The startup options have been read. Commit a different timeout
            %% before Ranch registers the listener.
            spawn(fun() ->
                Result = arweave_config:set(Key, Before + 1),
                Test ! {timeout_update, Before, Result}
            end),
            ok = ar_test_await:until(timeout_stored, fun() ->
                arweave_config:get(Key) == Before + 1
            end),
            meck:passthrough([?HTTP_LISTENER, Transport, Options]);
        (Ref, Transport, Options) ->
            meck:passthrough([Ref, Transport, Options])
    end,
    ar_test_util:run_with_mocked([{cowboy, start_clear, Start}], fun() ->
        ar_test_node:start(),
        receive
            {timeout_update, Before, Result} ->
                try
                    ?assertEqual(ok, Result),
                    Options = ranch:get_protocol_options(?HTTP_LISTENER),
                    ?assertEqual(Before + 1, maps:get(idle_timeout, Options))
                after
                    ok = arweave_config:set(Key, Before)
                end
        end
    end).
