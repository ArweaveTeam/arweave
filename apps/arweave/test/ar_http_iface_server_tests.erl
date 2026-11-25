-module(ar_http_iface_server_tests).

-include_lib("eunit/include/eunit.hrl").

-define(HTTP_LISTENER, ar_http_iface_listener).

runtime_protocol_option_test_() ->
    {timeout, 120, {setup, fun ar_test_node:start/0, fun(_) -> ok end, [
        {timeout, 60, fun test_runtime_change_reaches_the_listener/0}
    ]}}.

test_runtime_change_reaches_the_listener() ->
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
        ok = ar_test_await:until(listener_options_applied, fun() ->
            #{ idle_timeout := IdleTimeout } =
                ranch:get_protocol_options(?HTTP_LISTENER),
            IdleTimeout == Previous + 1000
        end),
        %% The other options stay as they were.
        ?assertEqual(Before#{ idle_timeout => Previous + 1000 },
            ranch:get_protocol_options(?HTTP_LISTENER))
    after
        ok = arweave_config:set(Key, Previous)
    end.
