%%% @doc Specs for the `network` option group. Options for
%%% shaping HTTP transport behavior at the node boundary.
-module(arweave_config_options_network).
-behaviour(arweave_config_options).
-export([specs/0, group_description/0, validate/0]).
-export([handle_set_protocol_opt/4, handle_set_max_connections/4]).
-include("arweave_config.hrl").
-include_lib("arweave_config/include/arweave_config_deps.hrl").

specs() ->
    [
        %-----------------------------------------------------
        % HTTP server (Cowboy) knobs
        %-----------------------------------------------------
        #{
            enabled => true,
            option_key => [network, server, http, active_n],
            runtime => true,
            default => ?DEFAULT_COWBOY_HTTP_ACTIVE_N,
            type => non_neg_integer,
            legacy => 'http_api.http.active_n',
            short_description =>
                <<"HTTP server: number of packets requested per "
                  "socket before flow control kicks in.">>,
            handle_set => fun ?MODULE:handle_set_protocol_opt/4
        },
        #{
            enabled => true,
            option_key => [network, server, http, inactivity_timeout],
            runtime => true,
            default => ?DEFAULT_COWBOY_HTTP_INACTIVITY_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_api.http.inactivity_timeout',
            short_description =>
                <<"HTTP server inactivity timeout in milliseconds.">>,
            handle_set => fun ?MODULE:handle_set_protocol_opt/4
        },
        #{
            enabled => true,
            option_key => [network, server, http, linger_timeout],
            runtime => true,
            default => ?DEFAULT_COWBOY_HTTP_LINGER_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_api.http.linger_timeout',
            short_description =>
                <<"HTTP server linger timeout in milliseconds.">>,
            handle_set => fun ?MODULE:handle_set_protocol_opt/4
        },
        #{
            enabled => true,
            option_key => [network, server, http, request_timeout],
            runtime => true,
            default => ?DEFAULT_COWBOY_HTTP_REQUEST_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_api.http.request_timeout',
            short_description =>
                <<"HTTP server request timeout in milliseconds.">>,
            handle_set => fun ?MODULE:handle_set_protocol_opt/4
        },
        #{
            enabled => true,
            option_key => [network, server, socket, backlog],
            default => ?DEFAULT_COWBOY_TCP_BACKLOG,
            type => non_neg_integer,
            legacy => 'http_api.tcp.backlog',
            short_description =>
                <<"HTTP server TCP backlog (queued unaccepted "
                  "connections).">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, delay_send],
            default => ?DEFAULT_COWBOY_TCP_DELAY_SEND,
            type => boolean,
            legacy => 'http_api.tcp.delay_send',
            short_description =>
                <<"HTTP server TCP delay_send socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, keepalive],
            default => ?DEFAULT_COWBOY_TCP_KEEPALIVE,
            type => boolean,
            legacy => 'http_api.tcp.keepalive',
            short_description =>
                <<"HTTP server TCP keepalive socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, linger],
            default => ?DEFAULT_COWBOY_TCP_LINGER,
            type => boolean,
            legacy => 'http_api.tcp.linger',
            short_description =>
                <<"HTTP server TCP linger socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, linger_timeout],
            default => ?DEFAULT_COWBOY_TCP_LINGER_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_api.tcp.linger_timeout',
            short_description =>
                <<"HTTP server TCP linger timeout in seconds.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, listener_shutdown],
            default => ?DEFAULT_COWBOY_TCP_LISTENER_SHUTDOWN,
            type => non_neg_integer,
            legacy => 'http_api.tcp.listener_shutdown',
            short_description =>
                <<"HTTP server listener shutdown timeout in "
                  "milliseconds (or infinity).">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, max_body_bytes_in_flight],
            runtime => true,
            type => pos_integer,
            short_description =>
                <<"Bytes of request bodies that all HTTP requests in "
                  "flight may hold together.">>,
            long_description =>
                <<"A request whose body does not fit gets a 503. A complete "
                  "body is copied once, so the memory peak is about twice "
                  "this value. Leave unset for automatic sizing: a "
                  "sixteenth of the system memory left after the RandomX "
                  "datasets and the configured chunk, entropy and mining "
                  "caches, between 256 MiB and 2 GiB.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, ranked_peer_body_bytes_reserve],
            runtime => true,
            type => non_neg_integer,
            short_description =>
                <<"Part of the in-flight request body budget that only "
                  "ranked, trusted and local peers may use.">>,
            long_description =>
                <<"Leave unset for a quarter of the budget.">>
        },
        #{
            enabled => true,
            option_key =>
                [network, server, http, trusted_peer_body_bytes_reserve],
            runtime => true,
            type => non_neg_integer,
            short_description =>
                <<"Part of the in-flight request body budget that only "
                  "trusted and local peers may use.">>,
            long_description =>
                <<"Leave unset for an eighth of the budget.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, peer_body_bytes_in_flight],
            runtime => true,
            type => pos_integer,
            short_description =>
                <<"Bytes of request bodies that the HTTP requests of one "
                  "unranked IP address may hold together.">>,
            long_description =>
                <<"Leave unset for automatic sizing: one 24th of what "
                  "unranked peers may hold together, between 16 MiB and "
                  "64 MiB. A body with a declared length counts in full "
                  "from its start.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, max_connections],
            runtime => true,
            default => ?DEFAULT_COWBOY_TCP_MAX_CONNECTIONS,
            type => non_neg_integer,
            legacy => 'http_api.tcp.max_connections',
            short_description =>
                <<"Number of connections handled concurrently by "
                  "the HTTP server.">>,
            long_description =>
                <<"Limits the maximum allowed simultaneous TCP "
                  "connections to prevent the system from being "
                  "overloaded.">>,
            handle_set => fun ?MODULE:handle_set_max_connections/4
        },
        #{
            enabled => true,
            option_key => [network, server, socket, nodelay],
            default => ?DEFAULT_COWBOY_TCP_NODELAY,
            type => boolean,
            legacy => 'http_api.tcp.nodelay',
            short_description =>
                <<"HTTP server TCP nodelay (Nagle disable) socket "
                  "option.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, num_acceptors],
            default => ?DEFAULT_COWBOY_TCP_NUM_ACCEPTORS,
            type => non_neg_integer,
            legacy => 'http_api.tcp.num_acceptors',
            short_description =>
                <<"HTTP server number of TCP acceptor processes.">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, send_timeout],
            default => ?DEFAULT_COWBOY_TCP_SEND_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_api.tcp.send_timeout',
            short_description =>
                <<"HTTP server TCP send timeout in milliseconds.">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, send_timeout_close],
            default => ?DEFAULT_COWBOY_TCP_SEND_TIMEOUT_CLOSE,
            type => boolean,
            legacy => 'http_api.tcp.send_timeout_close',
            short_description =>
                <<"HTTP server TCP send_timeout_close socket "
                  "option.">>
        },
        #{
            enabled => true,
            option_key => [network, server, http, idle_timeout],
            runtime => true,
            default => ?DEFAULT_COWBOY_TCP_IDLE_TIMEOUT_SECOND * 1000,
            type => non_neg_integer,
            legacy => http_api_transport_idle_timeout,
            short_description =>
                <<"Time allowed for incoming API client connections "
                  "to be idle before closing them, in "
                  "milliseconds.">>,
            long_description =>
                <<"Do not set this value too low as it will "
                  "negatively affect node performance. Legacy JSON / "
                  "CLI `http_api.tcp.idle_timeout_seconds` (value × "
                  "1000).">>,
            handle_set => fun ?MODULE:handle_set_protocol_opt/4
        },
        #{
            enabled => true,
            option_key => [network, server, shutdown, connection_timeout],
            runtime => true,
            default => ?SHUTDOWN_TCP_CONNECTION_TIMEOUT,
            type => non_neg_integer,
            legacy => shutdown_tcp_connection_timeout,
            short_description =>
                <<"Shutdown TCP connection timeout in seconds.">>
        },
        #{
            enabled => true,
            option_key => [network, server, shutdown, mode],
            runtime => true,
            default => ?SHUTDOWN_TCP_MODE,
            type => atom,
            legacy => shutdown_tcp_mode,
            short_description =>
                <<"Shutdown TCP mode (shutdown or close).">>
        },
        #{
            enabled => true,
            option_key => [network, server, socket, backend],
            default => ?DEFAULT_SOCKET_BACKEND,
            type => atom,
            legacy => 'socket.backend',
            short_description =>
                <<"Erlang default socket backend (inet or socket).">>
        },

        %-----------------------------------------------------
        % HTTP client (Gun) knobs
        %-----------------------------------------------------
        #{
            enabled => true,
            option_key => [network, client, http, closing_timeout],
            runtime => true,
            default => ?DEFAULT_GUN_HTTP_CLOSING_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_client.http.closing_timeout',
            short_description =>
                <<"HTTP client connection closing timeout in "
                  "milliseconds.">>
        },
        #{
            enabled => true,
            option_key => [network, client, http, keepalive],
            runtime => true,
            default => ?DEFAULT_GUN_HTTP_KEEPALIVE,
            type => non_neg_integer,
            legacy => 'http_client.http.keepalive',
            short_description =>
                <<"HTTP client keepalive interval in seconds (or "
                  "infinity).">>
        },
        #{
            enabled => true,
            option_key => [network, client, http, connections_per_peer],
            runtime => true,
            default => ?DEFAULT_HTTP_CONNECTIONS_PER_PEER,
            type => non_neg_integer,
            short_description =>
                <<"Maximum parallel HTTP client connections per peer.">>,
            long_description =>
                <<"The pool grows under sustained load and shrinks idle "
                  "peers back to one connection. This limits connections, "
                  "not sync tasks; fetch concurrency is managed automatically. "
                  "Applies to all outgoing peer HTTP requests.">>,
            handle_set => fun
                (_K, V, _S, _A) when is_integer(V), V >= 1 ->
                    {store, V};
                (_K, V, _S, _A) ->
                    {error, {invalid_connections_per_peer, V}}
            end
        },
        #{
            enabled => true,
            option_key => [network, client, http, protocol],
            runtime => true,
            default => ?DEFAULT_HTTP_CLIENT_PROTOCOL,
            type => atom,
            short_description =>
                <<"HTTP protocol for requests to peers: http2 or http.">>,
            long_description =>
                <<"With http2, try HTTP/2 first. If a peer does not accept "
                  "HTTP/2, fall back to HTTP/1.1 and try HTTP/2 again six "
                  "hours later. With http, always use HTTP/1.1.">>,
            handle_set => fun
                (_K, V, _S, _A) when V == http2; V == http ->
                    {store, V};
                (_K, V, _S, _A) ->
                    {error, {invalid_http_protocol, V}}
            end
        },
        #{
            enabled => true,
            option_key => [network, client, socket, delay_send],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_DELAY_SEND,
            type => boolean,
            legacy => 'http_client.tcp.delay_send',
            short_description =>
                <<"HTTP client TCP delay_send socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, keepalive],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_KEEPALIVE,
            type => boolean,
            legacy => 'http_client.tcp.keepalive',
            short_description =>
                <<"HTTP client TCP keepalive socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, linger],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_LINGER,
            type => boolean,
            legacy => 'http_client.tcp.linger',
            short_description =>
                <<"HTTP client TCP linger socket option.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, linger_timeout],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_LINGER_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_client.tcp.linger_timeout',
            short_description =>
                <<"HTTP client TCP linger timeout in seconds.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, nodelay],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_NODELAY,
            type => boolean,
            legacy => 'http_client.tcp.nodelay',
            short_description =>
                <<"HTTP client TCP nodelay (Nagle disable) socket "
                  "option.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, send_timeout],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_SEND_TIMEOUT,
            type => non_neg_integer,
            legacy => 'http_client.tcp.send_timeout',
            short_description =>
                <<"HTTP client TCP send timeout in milliseconds.">>
        },
        #{
            enabled => true,
            option_key => [network, client, socket, send_timeout_close],
            runtime => true,
            default => ?DEFAULT_GUN_TCP_SEND_TIMEOUT_CLOSE,
            type => boolean,
            legacy => 'http_client.tcp.send_timeout_close',
            short_description =>
                <<"HTTP client TCP send_timeout_close socket "
                  "option.">>
        }
    ].

validate() ->
    ok.

group_description() ->
    <<"Tune HTTP server and client connection behavior.">>.

%% @doc handle_set for the cowboy protocol options: once the value is
%% stored, the listener applies it to new connections.
handle_set_protocol_opt([network, server, http, Name], V, _S, _A) ->
    {store, V, fun() -> ok = ?DEP(http_server):set_protocol_opt(Name, V) end}.

%% @doc handle_set for the listener's max-connections cap, which the
%% listener takes once the value is stored.
handle_set_max_connections(_K, V, _S, _A) ->
    {store, V, fun() -> ok = ?DEP(http_server):set_max_connections(V) end}.
