%%% @doc Arweave Rate Limiter.
%%%
%%% `arweave_limiter' module is an interface to the Arweave
%%% Rate Limiter functionality.
%%%
%%% @end
-module(arweave_limiter).
-vsn(1).
-behavior(application).
-export([
         start/0,
         start/2,
         stop/0,
         stop/1
        ]).

-export([register_or_reject_call/2, register_or_reject_call/3,
         reduce_for_peer/2, charge_body_timeout/2]).

-ifdef(AR_TEST).
-export([internal_concurrency_count/1]).
-endif.

-include_lib("kernel/include/logger.hrl").

%% @doc helper function to start `arweave_limiter' application.
%% @end
-spec start() -> ok | {error, term()}.

start() ->
    case application:ensure_all_started(?MODULE, permanent) of
        {ok, Dependencies} ->
            ?LOG_DEBUG("arweave_limiter started dependencies: ~p", [Dependencies]),
            ok;
        Elsewise ->
            Elsewise
    end.

%% @doc Application API function to start `arweave_config' app.
%% @end
-spec start(term(), term()) -> {ok, pid()}.
start(_StartType, _StartArgs) ->
    ok = arweave_limiter_metrics:register(),
    S = arweave_limiter_sup:start_link(),
    %% Only start the metrics collector once the processes are started.
    prometheus_registry:register_collector(arweave_limiter_metrics_collector),
    S.

%% @doc help function to stop `arweave_config' application.
%% @end
-spec stop() -> ok.

stop() ->
    application:stop(?MODULE).

%% @doc help function to stop `arweave_config' application.
%% @end
-spec stop(term()) -> ok.
stop(_State) ->
    ok = arweave_limiter_metrics:cleanup(),
    ok.

%% @doc Rate limit request
%% @end
register_or_reject_call(LimiterRef, Peer) ->
    arweave_limiter_group:register_or_reject_call(LimiterRef, Peer).

%% @doc Rate limit request. PeerClass is trusted, ranked or unranked. A ranked
%% peer may also use the slots the group reserves for ranked peers, and a
%% trusted peer those and the slots it reserves for trusted peers.
register_or_reject_call(LimiterRef, Peer, PeerClass) ->
    arweave_limiter_group:register_or_reject_call(LimiterRef, Peer, PeerClass).

%% @doc Charge the peer's leaky bucket for a request body sent too slowly.
charge_body_timeout(LimiterRef, Peer) ->
    arweave_limiter_group:charge_body_timeout(LimiterRef, Peer).

%% @doc Reduce leaky tokens for peer.
%% @end
reduce_for_peer(LimiterRef, Peer) ->
    arweave_limiter_group:reduce_for_peer(LimiterRef, Peer).

-ifdef(AR_TEST).

%% @doc Count calls still tracked by the limiter's workers.
internal_concurrency_count(LimiterRef) ->
    #{concurrent_monitors := Monitors} = arweave_limiter_group:info(LimiterRef),
    map_size(Monitors).

-endif.
