%%% @doc Leaky bucket token rate limiter based on
%%%      https://gist.github.com/humaite/21a84c3b3afac07fcebe476580f3a40b
%%%      combined with a concurrency limiter similar to Ranch's connection pool.
%%%      The leaky bucket limiter sits on top of a sliding window limiter.
%%%
%%%      Concurrency is validated first, group-wide and then per peer, then
%%%      sliding window, followed by leaky bucket. If sliding windows passes,
%%%      the call is accepted, otherwise it
%%%      burns leaky tokens, if those are exhausted as well, the call will be
%%%      marked as rejected.
%%%      It only stores data in process memory.
%%%
-module(arweave_limiter_group).

-behaviour(gen_server).

%% API
-export([
         start_link/2,
         info/1,
         register_or_reject_call/2,
         register_or_reject_call/3,
         charge_body_timeout/2,
         reduce_for_peer/2,
         reset_all/1,
         set_config/3,
         stop/1
        ]).

%% gen_server callbacks
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3, format_status/2]).

-ifdef(AR_TEST).
-export([
         expire_and_get_requests/4,
         drop_expired/3,
         add_and_order_timestamps/2,
         cleanup_expired_sliding_peers/3,
         generate_policy/1
        ]).
-endif.

-include_lib("arweave/include/ar.hrl").
-include_lib("arweave_limiter/include/arweave_limiter_deps.hrl").

-define(UNEXPECTED_ERROR_STR, "unexpected").

%% Wall-clock limit on a `register_or_reject_call/2' gen_server hop.
%% Calls that exceed it are treated as `{reject, error, _}'.
-define(CALL_TIMEOUT, 1000).

%% The length of a concurrency peak window. A worker reports the peaks of the
%% current window and of the one before it, so that a collector reading them
%% once a minute misses none.
-define(CONCURRENCY_PEAK_WINDOW_MS, 60000).

%%% API
%% `LimiterRef' is the registered worker name (one of several per
%% group when sharded); `GroupID' is the limiter group atom (e.g.
%% `chunk', `general'). Both are needed because the worker reads its
%% config via `arweave_config:get([limiter, GroupID, _])'.
start_link(LimiterRef, GroupID) when is_atom(GroupID) ->
    gen_server:start_link({local, LimiterRef}, ?MODULE, [GroupID], []).

info(LimiterRef) ->
    WorkersNum = ?DEP(config):get([limiter, LimiterRef, number_of_workers]),
    lists:foldl(fun(N, Acc) -> merge_info_maps(LimiterRef, N, Acc) end,
                #{sliding_timestamps => #{},
                  leaky_tokens => #{},
                  concurrent_monitors => #{},
                  peer_concurrency => #{},
                  concurrency_peaks => no_concurrency()},
                lists:seq(0, WorkersNum - 1)).

register_or_reject_call(LimiterRef, Peer) ->
    register_or_reject_call(LimiterRef, Peer, unranked).

%% @doc Register the calling process as an in-flight request of Peer, or reject
%% it. PeerClass is trusted, ranked or unranked. A ranked peer may also use
%% the slots reserved for ranked peers, and a trusted peer those and the
%% slots reserved for trusted peers.
register_or_reject_call(LimiterRef, Peer, PeerClass)
  when PeerClass == trusted; PeerClass == ranked; PeerClass == unranked ->
    {Time, Value} = timer:tc(fun do_register_or_reject_call/3,
                             [LimiterRef, Peer, PeerClass]),
    prometheus_histogram:observe(ar_limiter_response_time_microseconds, [atom_to_list(LimiterRef)], Time),
    Value.

do_register_or_reject_call(LimiterRef, Peer, PeerClass) ->
    prometheus_counter:inc(ar_limiter_requests_total, [atom_to_list(LimiterRef)]),
    LimiterWorkerRef = ref_to_worker_ref(LimiterRef, Peer),
    try gen_server:call(LimiterWorkerRef,
                        {register_or_reject, Peer, PeerClass},
                        ?CALL_TIMEOUT) of
        {reject, Reason, _HeadersInfo} = Rejection ->
            prometheus_counter:inc(ar_limiter_rejected_total,
                                   [atom_to_list(LimiterRef), atom_to_list(Reason)]),
            Rejection;
        Accept ->
            Accept
    catch E:R ->
            ReasonStr = reason_to_list(R),
            prometheus_counter:inc(ar_limiter_requests_error, [atom_to_list(LimiterRef), ReasonStr]),
            %% Only log unexpected errors, others can be read from metrics.
            if ReasonStr == ?UNEXPECTED_ERROR_STR ->
                    ?LOG_ERROR([{event, rate_limiter_group_error},
                                  {limiter_ref, LimiterRef},
                                  {peer, Peer},
                                  {class, E},
                                  {reason, R}]);
               true ->
                    ok
            end,
            {reject, error, #{}}
    end.

%% This function is called when a transaction is accepted.
%%
%% We don't want to limit valid transaction gossip. So the solution is
%% that we treat requests just as any other request. Then when the validation
%% succeeds, the handler can call this function, and reduce a token (or
%% timestamps) and removing the load from the pool.
reduce_for_peer(LimiterRef, Peer) ->
    LimiterWorkerRef = ref_to_worker_ref(LimiterRef, Peer),
    Result = gen_server:call(LimiterWorkerRef, {reduce_for_peer, Peer}),
    Result == ok andalso prometheus_counter:inc(ar_limiter_reduce_requests_total,
                                                [atom_to_list(LimiterRef)]),
    Result.

%% @doc Charge Peer's leaky bucket for a request body it failed to send in time.
charge_body_timeout(LimiterRef, Peer) ->
    gen_server:cast(ref_to_worker_ref(LimiterRef, Peer),
                    {charge_body_timeout, Peer}).

reset_all(LimiterRef) ->
    whereis(LimiterRef) == undefined orelse gen_server:call(LimiterRef, reset_all).

%% @doc Push a live config update for Field into every worker of GroupID's
%% state. Only the timer-free fields are marked `runtime' in the spec, so the
%% timer-interval / no_limit fields (which would need a timer re-arm) never
%% reach here. A no-op for workers not yet started (boot/load phase).
set_config(GroupID, Field, V) when is_atom(GroupID) ->
    WorkersNum = ?DEP(config):get([limiter, GroupID, number_of_workers]),
    lists:foreach(
        fun(N) ->
            WorkerName = arweave_limiter_util:worker_name(GroupID, N),
            gen_server:cast(WorkerName, {set_config, Field, V})
        end,
        lists:seq(0, WorkersNum - 1)),
    ok.

stop(LimiterRef) ->
    gen_server:stop(LimiterRef).

%% gen_server callbacks
%%
%% Every field is read from `arweave_config:get/1' against the canonical
%% `[limiter, GroupID, Field]' key. Defaults live exclusively in
%% the arweave_config app; tests that need non-default values
%% call `arweave_config:set/2' on the same keys before `start_link/2'.
init([GroupID]) when is_atom(GroupID) ->
    process_flag(priority, high),

    ID = atom_to_list(GroupID),

    IsDisabled = ?DEP(config):get([limiter, GroupID, no_limit]),
    IsExternalReductionEnabled = ?DEP(config):get([limiter, GroupID, is_external_reduction_enabled]),
    LeakyTickMs = ?DEP(config):get([limiter, GroupID, leaky_tick_ms]),
    TimestampCleanupTickMs = ?DEP(config):get([limiter, GroupID, timestamp_cleanup_tick_ms]),
    LeakyRateLimit = ?DEP(config):get([limiter, GroupID, leaky_rate_limit]),
    ConcurrencyLimit = ?DEP(config):get([limiter, GroupID, concurrency_limit]),
    RankedPeerReserve =
        ?DEP(config):get([limiter, GroupID, ranked_peer_reserve]),
    TrustedPeerReserve =
        ?DEP(config):get([limiter, GroupID, trusted_peer_reserve]),
    BodyTimeoutCharge =
        ?DEP(config):get([limiter, GroupID, body_timeout_charge]),
    PeerConcurrencyLimit =
        ?DEP(config):get([limiter, GroupID, peer_concurrency_limit]),
    TickReduction = ?DEP(config):get([limiter, GroupID, tick_reduction]),
    SlidingWindowDuration = ?DEP(config):get([limiter, GroupID, sliding_window_duration]),
    SlidingWindowLimit = ?DEP(config):get([limiter, GroupID, sliding_window_limit]),

    Now = arweave_limiter_time:ts_now(),
    %% Bypass groups (`no_limit => true') carry `infinity' for every
    %% timer interval and never need ticks; skip timer creation so
    %% the timer isn't handed a non-integer.
    {LeakyRef, TSRef, NextLBTickTS} = start_tick_timers(
        IsDisabled, LeakyTickMs, TimestampCleanupTickMs, Now),
    {ok, set_body_timeout_charge(set_peer_reserves(#{
           id => ID,
           group_id => GroupID,
           is_disabled => IsDisabled,
           is_external_reduction_enabled => IsExternalReductionEnabled,
           leaky_tick_timer_ref => LeakyRef,
           timestamp_cleanup_timer_ref => TSRef,
           leaky_tick_ms => LeakyTickMs,
           next_leaky_tick_ts => NextLBTickTS,
           timestamp_cleanup_tick_ms => TimestampCleanupTickMs,
           tick_reduction => TickReduction,
           leaky_rate_limit => LeakyRateLimit,
           concurrency_limit => ConcurrencyLimit,
           %% The reserves and the per-peer limit as configured. One that
           %% is not set reads auto and follows the concurrency limit.
           configured_peer_reserves =>
               #{ranked_peer_reserve => RankedPeerReserve,
                 trusted_peer_reserve => TrustedPeerReserve,
                 peer_concurrency_limit => PeerConcurrencyLimit},
           %% The charge as configured. One that is not set reads auto and
           %% follows the leaky rate limit.
           configured_body_timeout_charge => BodyTimeoutCharge,
           concurrent_monitors => #{}, %% MonitorRef -> {Peer, PeerClass}
           peer_concurrency => #{}, %% Peer -> Number of in-flight calls
           unranked_concurrency => 0, %% Number of in-flight unranked calls
           %% Number of in-flight calls of peers that are not trusted
           untrusted_concurrency => 0,
           %% {WindowStart, Current, Previous}: the highest concurrency
           %% counts of the current window and of the one before it.
           concurrency_peaks => {Now, no_concurrency(), no_concurrency()},
           leaky_tokens => #{}, %% Peer -> Leaky Bucket tokens
           sliding_window_duration => SlidingWindowDuration,
           sliding_window_limit => SlidingWindowLimit,
           sliding_timestamps => #{} %% Peer -> Ordered list of timestamps
          }))}.

%% @doc Set the slots of the ranked and the trusted peer reserve and the
%% per-peer limit from their configured values and the concurrency limit.
set_peer_reserves(State = #{group_id := GroupID,
                            concurrency_limit := ConcurrencyLimit,
                            configured_peer_reserves := Configured}) ->
    maps:merge(State, maps:map(
        fun(Field, Value) ->
            ?DEP(config):limiter_peer_reserve(GroupID, Field, Value,
                                             ConcurrencyLimit)
        end,
        Configured)).

%% @doc Set the tokens a request body timeout costs a peer from the
%% configured value and the leaky rate limit.
set_body_timeout_charge(State = #{leaky_rate_limit := LeakyRateLimit,
                                  configured_body_timeout_charge :=
                                      Configured}) ->
    State#{body_timeout_charge =>
        ?DEP(config):limiter_body_timeout_charge(Configured,
                                                 LeakyRateLimit)}.

start_tick_timers(true, _LeakyTickMs, _TimestampCleanupTickMs, _Now) ->
    {undefined, undefined, infinity};
start_tick_timers(false, LeakyTickMs, TimestampCleanupTickMs, Now) ->
    {ok, LeakyRef} = arweave_limiter_time:send_interval(
        LeakyTickMs, {tick, leaky_bucket_reduction}),
    {ok, TSRef} = arweave_limiter_time:send_interval(
        TimestampCleanupTickMs, {tick, sliding_window_timestamp_cleanup}),
    {LeakyRef, TSRef, Now + LeakyTickMs}.

handle_call(reset_all, _From, State) ->
    {reply, ok, State#{concurrent_monitors => #{},
                       peer_concurrency => #{},
                       unranked_concurrency => 0,
                       untrusted_concurrency => 0,
                       concurrency_peaks =>
                           {arweave_limiter_time:ts_now(), no_concurrency(),
                            no_concurrency()},
                       leaky_tokens => #{},
                       sliding_timestamps => #{}}};
handle_call({register_or_reject, _Peer, _PeerClass}, {_FromPid, _},
            State = #{id := _ID, is_disabled := true}) ->
    LimiterHeaders = #{policies => generate_policy(State)},
    {reply, {register, no_limiting_applied, LimiterHeaders}, State};
handle_call({register_or_reject, _Peer, PeerClass}, {_FromPid, _},
            State = #{concurrency_limit := ConcurrencyLimit,
                      ranked_peer_reserve := RankedPeerReserve,
                      trusted_peer_reserve := TrustedPeerReserve,
                      concurrent_monitors := ConcurrentMonitors,
                      unranked_concurrency := UnrankedConcurrency,
                      untrusted_concurrency := UntrustedConcurrency})
  when map_size(ConcurrentMonitors) >= ConcurrencyLimit;
       PeerClass == unranked,
       UnrankedConcurrency + RankedPeerReserve >= ConcurrencyLimit;
       PeerClass =/= trusted,
       UntrustedConcurrency + TrustedPeerReserve >= ConcurrencyLimit ->
    %% Concurrency Hard Limit — group-wide, not per-peer. Unranked peers
    %% together may not use the slots reserved for ranked peers, and
    %% unranked and ranked peers together may not use the slots reserved
    %% for trusted peers.
    Policies = generate_policy(State),
    HeadersInfo = #{expiring_limit => ConcurrencyLimit,
                    remaining      => 0,
                    reset_seconds  => 1,
                    reset_amount   => ConcurrencyLimit,
                    policies       => Policies},
    {reply, {reject, concurrency, HeadersInfo}, State};
handle_call({register_or_reject, Peer, _PeerClass}, {_FromPid, _},
            State = #{peer_concurrency_limit := PeerConcurrencyLimit,
                      peer_concurrency := PeerConcurrency})
  when map_get(Peer, PeerConcurrency) >= PeerConcurrencyLimit ->
    %% Per-peer Concurrency Hard Limit.
    Policies = generate_policy(State),
    HeadersInfo = #{expiring_limit => PeerConcurrencyLimit,
                    remaining      => 0,
                    reset_seconds  => 1,
                    reset_amount   => 1,
                    policies       => Policies},
    {reply, {reject, peer_concurrency, HeadersInfo}, State};
handle_call({register_or_reject, Peer, PeerClass}, {FromPid, _},
            State = #{id := ID,
                      is_disabled := false,
                      leaky_rate_limit := LeakyRateLimit,
                      leaky_tokens := LeakyTokens,
                      sliding_window_duration := SlidingWindowDuration,
                      sliding_window_limit := SlidingWindowLimit,
                      sliding_timestamps := SlidingTimestamps
                     }) ->
    Now = arweave_limiter_time:ts_now(),
    Tokens = maps:get(Peer, LeakyTokens, 0),

    SlidingTimestampsForPeer0 =
        expire_and_get_requests(Peer, SlidingTimestamps, SlidingWindowDuration, Now),

    LbRemaining = LeakyRateLimit - Tokens,
    case length(SlidingTimestampsForPeer0) + 1 > SlidingWindowLimit of
        true ->
            %% Sliding Window limited, check Leaky Bucket Tokens
            case LbRemaining =< 0 of
                true ->
                    %% Burst exhausted with the Leaky Tokens
                    ?LOG_DEBUG([{event, ar_limiter_reject}, {reason, rate_limit},
                                {sliding_window_limit, SlidingWindowLimit},
                                {leaky_rate_limit, LeakyRateLimit},
                                {peer, Peer}, {id, ID}]),
                    HeadersInfo = build_headers_info(
                                    0, LbRemaining,
                                    SlidingTimestampsForPeer0, Now, State),
                    {reply, {reject, rate_limit, HeadersInfo}, State};
                false ->
                    NewLeakyTokens = update_token(Peer, Tokens + 1, LeakyTokens),
                    HeadersInfo = build_headers_info(
                                    0, LbRemaining - 1,
                                    SlidingTimestampsForPeer0, Now, State),
                    State2 = register_concurrent(Peer, PeerClass, FromPid,
                                                 Now, State),
                    {reply, {register, leaky, HeadersInfo},
                     State2#{leaky_tokens => NewLeakyTokens}}
            end;
        _ ->
            SlidingTimestampsForPeer1 = add_and_order_timestamps(Now, SlidingTimestampsForPeer0),
            NewSlidingTimestamps = SlidingTimestamps#{Peer => SlidingTimestampsForPeer1},
            SlidingRemaining = SlidingWindowLimit - length(SlidingTimestampsForPeer1),
            HeadersInfo = build_headers_info(
                            SlidingRemaining, LbRemaining,
                            SlidingTimestampsForPeer1, Now, State),

            State2 = register_concurrent(Peer, PeerClass, FromPid, Now,
                                         State),
            {reply, {register, sliding, HeadersInfo},
             State2#{sliding_timestamps => NewSlidingTimestamps}}
    end;
handle_call({reduce_for_peer, Peer}, _From, State =
                #{is_external_reduction_enabled := true,
                  sliding_timestamps := SlidingTimestamps,
                  leaky_rate_limit := LeakyRateLimit,
                  leaky_tokens := LeakyTokens}) ->
    %% Let's reduce a token, or timestamp for a peer, depending on the settings.
    {NewSlidingTimestamps, NewLeakyTokens} =
        do_reduce_for_peer(LeakyRateLimit, Peer, LeakyTokens, SlidingTimestamps),
    {reply, ok, State#{leaky_tokens => NewLeakyTokens,
                       sliding_timestamps => NewSlidingTimestamps}};
handle_call({reduce_for_peer, _Peer}, _From, State =
                #{is_external_reduction_enabled := false}) ->
    {reply, disabled, State};
handle_call(get_info, _From, State0) ->
    State = #{sliding_timestamps := SlidingTimestamps,
              leaky_tokens := LeakyTokens,
              concurrent_monitors := ConcurrentMonitors,
              peer_concurrency := PeerConcurrency,
              concurrency_peaks := {_WindowStart, Current, Previous}} =
        roll_concurrency_peaks(arweave_limiter_time:ts_now(), State0),
    {reply, #{sliding_timestamps => SlidingTimestamps,
              leaky_tokens => LeakyTokens,
              concurrent_monitors => ConcurrentMonitors,
              peer_concurrency => PeerConcurrency,
              concurrency_peaks => max_concurrency(Current, Previous)},
     State};
handle_call(Request, From, State = #{id := ID}) ->
    ?LOG_WARNING([{event, unhandled_call}, {id, ID}, {module, ?MODULE},
                  {request, Request}, {from, From},
                  {config, filter_state_for_config(State)}]),
    {reply, ok, State}.

handle_cast({set_config, Field, V},
            State = #{configured_peer_reserves := Configured})
  when Field == ranked_peer_reserve; Field == trusted_peer_reserve;
       Field == peer_concurrency_limit ->
    {noreply, set_peer_reserves(
        State#{configured_peer_reserves => Configured#{Field => V}})};
handle_cast({set_config, concurrency_limit, V}, State) ->
    {noreply, set_peer_reserves(State#{concurrency_limit => V})};
handle_cast({set_config, body_timeout_charge, V}, State) ->
    {noreply, set_body_timeout_charge(
        State#{configured_body_timeout_charge => V})};
handle_cast({set_config, leaky_rate_limit, V}, State) ->
    {noreply, set_body_timeout_charge(State#{leaky_rate_limit => V})};
handle_cast({set_config, Field, V}, State) ->
    {noreply, State#{Field => V}};
handle_cast({charge_body_timeout, Peer},
            State = #{is_disabled := false,
                      body_timeout_charge := Charge,
                      leaky_tokens := LeakyTokens}) when Charge > 0 ->
    prometheus_counter:inc(ar_limiter_body_timeout_charges_total,
                           [maps:get(id, State)]),
    {noreply, State#{leaky_tokens => update_token(
        Peer, maps:get(Peer, LeakyTokens, 0) + Charge, LeakyTokens)}};
handle_cast(_Request, State) ->
    {noreply, State}.

handle_info({tick, sliding_window_timestamp_cleanup},
            State = #{id := ID, sliding_timestamps := SlidingTimestamps,
                      timestamp_cleanup_tick_ms := CleanupTickMs,
                      sliding_window_duration := SlidingWindowDuration}) ->
    Now = arweave_limiter_time:ts_now(),
    NextSWTickTS = Now + CleanupTickMs,
    NewSlidingTimestamps = cleanup_expired_sliding_peers(SlidingTimestamps, SlidingWindowDuration, Now),
    Deleted = maps:size(SlidingTimestamps) - maps:size(NewSlidingTimestamps),
    prometheus_counter:inc(ar_limiter_cleanup_tick_expired_sliding_peers_deleted_total, [ID], Deleted),
    {noreply, State#{sliding_timestamps => NewSlidingTimestamps, next_timestamp_clean_ts => NextSWTickTS}};
handle_info({tick, leaky_bucket_reduction},
            State = #{id := ID,
                      tick_reduction := TickReduction,
                      leaky_tick_ms := LeakyTickMs,
                      leaky_tokens := LeakyTokens}) ->
    Now = arweave_limiter_time:ts_now(),
    %% NextLBTickTS is an approximate value for rate-limiting headers to use.
    NextLBTickTS = Now + LeakyTickMs,
    prometheus_counter:inc(ar_limiter_leaky_ticks, [ID]),
    SizeBefore = maps:size(LeakyTokens),
    %% This is going to be more precise than ar_limiter_leaky_ticks*ar_limiter_peers
    prometheus_counter:inc(ar_limiter_leaky_tick_reductions_peer, [ID], SizeBefore),
    NewTokens =
        maps:fold(fun(Key, Value, AccIn) ->
                          fold_decrease_rate(ID, Key, Value, AccIn, TickReduction)
                  end, #{}, LeakyTokens),
    prometheus_counter:inc(
      ar_limiter_leaky_tick_delete_peer_total, [ID], SizeBefore - maps:size(NewTokens)),
    {noreply, State#{leaky_tokens => NewTokens, next_leaky_tick_ts => NextLBTickTS}};
handle_info({'DOWN', MonitorRef, process, _Pid, _Reason}, State) ->
    %% The window is rolled before the call is removed, so that a call that
    %% was in flight when a window started counts in its peaks.
    State2 = roll_concurrency_peaks(arweave_limiter_time:ts_now(), State),
    {noreply, remove_concurrent(MonitorRef, State2)};
handle_info(Info, State = #{id := ID}) ->
    ?LOG_WARNING([{event, unhandled_info}, {id, ID}, {module, ?MODULE}, {info, Info}]),
    {noreply, State}.

terminate(_Reason, #{id := _ID,
                     leaky_tick_timer_ref := _LeakyRef,
                     timestamp_cleanup_timer_ref := _TSRef} = _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

format_status(_Opt, Status) ->
    Status.

%%% Internal functions

%% Sliding window manipulation
expire_and_get_requests(Peer, SlidingTimestamps, SlidingWindowDuration, Now) ->
    Timestamps = maps:get(Peer, SlidingTimestamps, []),
    drop_expired(Timestamps, SlidingWindowDuration, Now).

drop_expired([TS|Timestamps], WindowDuration, Now) when TS + WindowDuration =< Now ->
    drop_expired(Timestamps, WindowDuration, Now);
drop_expired(Timestamps, _WindowDuration, _Now) ->
    Timestamps.

%% There is no idomatic way of adding an element to the end of a list in Erlang.
%% So, we reverse the list add it to the beginning and reverse it again.
add_and_order_timestamps(TS, Timestamps) ->
    lists:reverse(do_add_and_order_timestamps(TS, lists:reverse(Timestamps))).

do_add_and_order_timestamps(TS, []) ->
    [TS];
do_add_and_order_timestamps(TS, [Head | _Rest] = Timestamps) when TS >= Head ->
    [TS | Timestamps];
do_add_and_order_timestamps(TS, [Head | Rest])  ->
    %% This clause shouldn't really reached, because we use monotonic time
    %% for timestamps.
    [Head | do_add_and_order_timestamps(TS, Rest)].

cleanup_expired_sliding_peers(SlidingTimestamps, WindowDuration, Now) ->
    maps:fold(fun(Peer, TSList, AccIn) ->
                      case drop_expired(TSList, WindowDuration, Now) of
                          [] ->
                              AccIn;
                          ValidTimestamps ->
                              AccIn#{Peer => ValidTimestamps}
                      end
              end, #{}, SlidingTimestamps).

%% Token manipulation
update_token(Peer, Token, LeakyToken) ->
    maps:put(Peer, Token, LeakyToken).

do_reduce_for_peer(0, Peer, LeakyTokens, SlidingTimestamps) ->
    NewTimestampsForPeer =
        case maps:get(Peer, SlidingTimestamps, []) of
            [] ->
                %% When leaky bucket is inactive, and we have no timestamps,
                %% we can't do anything, can we?
                [];
            [_TS | RestOfTSsForPeer] ->
                %% Leaky bucket is inactive, let's expire a timestamp (the oldest one)
                RestOfTSsForPeer
        end,
    {SlidingTimestamps#{Peer => NewTimestampsForPeer}, LeakyTokens};
do_reduce_for_peer(_LeakyRateLimit, Peer, LeakyTokens, SlidingTimestamps) ->
    %% We don't touch timestamps for peers.
    %%
    %% If leaky bucket is active, but there tokens is at 0, we don't care about reduction.
    %% This is simplifying an edgecase. (We basically can afford not reducing, and we
    %% don't want to think about whether a periodic reduction has been performed just
    %% before calling the external reduction. (like validating a transaction).
    NewTokens = max((maps:get(Peer, LeakyTokens, 0) - 1), 0),
    {SlidingTimestamps, LeakyTokens#{Peer => NewTokens}}.

fold_decrease_rate(_ID, _Key, Counter, Acc, _TickReduction)
  when is_integer(Counter), Counter =< 0 ->
    Acc;
fold_decrease_rate(ID, Key, Counter, Acc, TickReduction) when Counter < TickReduction ->
    prometheus_counter:inc(ar_limiter_leaky_tick_token_reductions_total, [ID], Counter),
    maps:put(Key, 0, Acc);
fold_decrease_rate(ID, Key, Counter, Acc, TickReduction) ->
    prometheus_counter:inc(ar_limiter_leaky_tick_token_reductions_total, [ID], TickReduction),
    maps:put(Key, Counter-TickReduction, Acc).

%% Concurrency tracking. The monitor map holds one entry per in-flight call,
%% so its size is the group-wide concurrency. The peer map counts the
%% in-flight calls of each peer. The unranked counter counts those of peers
%% that may not use the slots reserved for ranked peers, and the untrusted
%% counter those of peers that may not use the slots reserved for trusted
%% peers.
register_concurrent(Peer, PeerClass, Pid, Now, State0) ->
    State = #{concurrent_monitors := ConcurrentMonitors,
              peer_concurrency := PeerConcurrency,
              unranked_concurrency := UnrankedConcurrency,
              untrusted_concurrency := UntrustedConcurrency,
              concurrency_peaks := {WindowStart, Current, Previous}} =
        roll_concurrency_peaks(Now, State0),
    MonitorRef = erlang:monitor(process, Pid),
    ConcurrentMonitors2 = ConcurrentMonitors#{MonitorRef => {Peer, PeerClass}},
    PeerCount = maps:get(Peer, PeerConcurrency, 0) + 1,
    UnrankedConcurrency2 = UnrankedConcurrency + unranked_increment(PeerClass),
    Counts = #{worker => map_size(ConcurrentMonitors2),
               peer => PeerCount,
               unranked => UnrankedConcurrency2},
    State#{concurrent_monitors => ConcurrentMonitors2,
           peer_concurrency => PeerConcurrency#{Peer => PeerCount},
           unranked_concurrency => UnrankedConcurrency2,
           untrusted_concurrency =>
               UntrustedConcurrency + untrusted_increment(PeerClass),
           concurrency_peaks =>
               {WindowStart, max_concurrency(Current, Counts), Previous}}.

remove_concurrent(MonitorRef,
                  State = #{concurrent_monitors := ConcurrentMonitors,
                            peer_concurrency := PeerConcurrency,
                            unranked_concurrency := UnrankedConcurrency,
                            untrusted_concurrency := UntrustedConcurrency}) ->
    case maps:take(MonitorRef, ConcurrentMonitors) of
        error ->
            %% The call was dropped by reset_all.
            State;
        {{Peer, PeerClass}, NewConcurrentMonitors} ->
            NewPeerConcurrency =
                case maps:get(Peer, PeerConcurrency, 0) of
                    Count when Count =< 1 ->
                        maps:remove(Peer, PeerConcurrency);
                    Count ->
                        PeerConcurrency#{Peer => Count - 1}
                end,
            State#{concurrent_monitors => NewConcurrentMonitors,
                   peer_concurrency => NewPeerConcurrency,
                   unranked_concurrency =>
                       UnrankedConcurrency - unranked_increment(PeerClass),
                   untrusted_concurrency =>
                       UntrustedConcurrency - untrusted_increment(PeerClass)}
    end.

%% Concurrency peaks. A set of concurrency counts holds the calls in flight
%% on the worker, those of the peer with the most of them, and those of
%% unranked peers. The worker keeps the highest counts of the current window
%% and of the one before it.

no_concurrency() ->
    #{worker => 0, peer => 0, unranked => 0}.

max_concurrency(Counts1, Counts2) ->
    maps:merge_with(fun(_Scope, Count1, Count2) -> max(Count1, Count2) end,
                    Counts1, Counts2).

%% @doc Start a new peak window from the calls in flight when the current
%% window is over.
roll_concurrency_peaks(Now, State) ->
    #{concurrent_monitors := ConcurrentMonitors,
      peer_concurrency := PeerConcurrency,
      unranked_concurrency := UnrankedConcurrency,
      concurrency_peaks := {WindowStart, Current, _Previous}} = State,
    case (Now - WindowStart) div ?CONCURRENCY_PEAK_WINDOW_MS of
        Windows when Windows =< 0 ->
            State;
        Windows ->
            Counts = #{worker => map_size(ConcurrentMonitors),
                       peer => lists:max([0 | maps:values(PeerConcurrency)]),
                       unranked => UnrankedConcurrency},
            %% No call started or ended in a window that was skipped whole,
            %% so the calls in flight now were its peaks.
            Previous =
                case Windows of
                    1 -> Current;
                    _ -> Counts
                end,
            State#{concurrency_peaks =>
                       {WindowStart + Windows * ?CONCURRENCY_PEAK_WINDOW_MS,
                        Counts, Previous}}
    end.

unranked_increment(unranked) -> 1;
unranked_increment(ranked) -> 0;
unranked_increment(trusted) -> 0.

untrusted_increment(unranked) -> 1;
untrusted_increment(ranked) -> 1;
untrusted_increment(trusted) -> 0.

filter_state_for_config(#{id := ID,
                          is_disabled := IsDisabled,
                          is_external_reduction_enabled := IsExternalReductionEnabled,
                          leaky_tick_ms := LeakyTickMs,
                          timestamp_cleanup_tick_ms := TimestampCleanupTickMs,
                          tick_reduction := TickReduction,
                          leaky_rate_limit := LeakyRateLimit,
                          concurrency_limit := ConcurrencyLimit,
                          ranked_peer_reserve := RankedPeerReserve,
                          trusted_peer_reserve := TrustedPeerReserve,
                          peer_concurrency_limit := PeerConcurrencyLimit,
                          body_timeout_charge := BodyTimeoutCharge,
                          sliding_window_duration := SlidingWindowDuration,
                          sliding_window_limit := SlidingWindowLimit}) ->
    #{id => ID,
      is_disabled => IsDisabled,
      is_external_reduction_enabled => IsExternalReductionEnabled,
      leaky_tick_ms => LeakyTickMs,
      timestamp_cleanup_tick_ms => TimestampCleanupTickMs,
      tick_reduction => TickReduction,
      leaky_rate_limit => LeakyRateLimit,
      concurrency_limit => ConcurrencyLimit,
      ranked_peer_reserve => RankedPeerReserve,
      trusted_peer_reserve => TrustedPeerReserve,
      peer_concurrency_limit => PeerConcurrencyLimit,
      body_timeout_charge => BodyTimeoutCharge,
      sliding_window_duration => SlidingWindowDuration,
      sliding_window_limit => SlidingWindowLimit}.

%% Convert reasons into strings/Prometheus labels.
%% We don't really expect anything other than timeouts sometime.
reason_to_list({timeout, _}) ->
    "timeout";
reason_to_list({noproc, _}) ->
    "noproc";
reason_to_list(_) ->
    ?UNEXPECTED_ERROR_STR.

merge_info_maps(LimiterRef, N, #{concurrent_monitors := AccMon,
                                 peer_concurrency := AccPeers,
                                 concurrency_peaks := AccPeaks,
                                 leaky_tokens := AccTokens,
                                 sliding_timestamps := AccInfoTS} = AccIn) ->
    LimiterWorkerRef = arweave_limiter_util:worker_name(LimiterRef, N),
    %% We could do a pmap to do the gen_server calls, but the latency of this
    %% function is irrevelant, and perhaps we don't need to lock all workers at the same time.
    try gen_server:call(LimiterWorkerRef, get_info) of
        #{concurrent_monitors := InfoMon,
          peer_concurrency := InfoPeers,
          concurrency_peaks := InfoPeaks,
          leaky_tokens := InfoTokens,
          sliding_timestamps := InfoTS} ->

            %% The keys are either: process disjoint sets of monitor references,
            %% or disjoint sets of peers.
            %% The peaks are those of the worker that had the most.
            #{concurrent_monitors => maps:merge(InfoMon, AccMon),
              peer_concurrency => maps:merge(InfoPeers, AccPeers),
              concurrency_peaks => max_concurrency(InfoPeaks, AccPeaks),
              leaky_tokens => maps:merge(InfoTokens, AccTokens),
              sliding_timestamps => maps:merge(InfoTS, AccInfoTS)}
    catch E:R ->
            ?LOG_ERROR([{event, couldnt_scan_limiter_group_info},
                        {limiter_ref, LimiterRef},
                        {n, N},
                        {class, E},
                        {reason, R}]),
            AccIn
    end.

ref_to_worker_ref(LimiterRef, Peer) ->
    WorkersNum = ?DEP(config):get([limiter, LimiterRef, number_of_workers]),
    arweave_limiter_util:worker_ref(LimiterRef, Peer, WorkersNum).

build_headers_info(SlidingRemaining, LeakyRemaining, SWTimestamps, Now,
                   #{sliding_window_limit := SlidingLimit,
                     leaky_rate_limit := LeakyLimit} = State) ->
    {ResetSeconds, ResetAmount} =
        next_recovery(SWTimestamps, LeakyRemaining, Now, State),
    #{expiring_limit => SlidingLimit + LeakyLimit,
      %% A body timeout charge may leave a peer more tokens than the bucket
      %% holds. The peer is told it has none left of the bucket, not fewer.
      remaining      => SlidingRemaining + max(0, LeakyRemaining),
      reset_seconds  => ResetSeconds,
      reset_amount   => ResetAmount,
      policies       => generate_policy(State)}.

%% @doc Return in how many seconds the peer next gets requests back, and how
%% many: when the oldest timestamps of its sliding window expire, or at the
%% first tick that leaves it tokens of the bucket, whichever comes first.
next_recovery(SWTimestamps, LeakyRemaining, Now, State) ->
    Sliding = sliding_recovery(SWTimestamps, Now, State),
    Leaky = leaky_recovery(LeakyRemaining, Now, State),
    case {Sliding, Leaky} of
        {none, none} ->
            %% The group holds nothing for the peer and admits nothing.
            {1, 1};
        {none, _} ->
            Leaky;
        {_, none} ->
            Sliding;
        {{Seconds, SlidingAmount}, {Seconds, LeakyAmount}} ->
            {Seconds, SlidingAmount + LeakyAmount};
        _ ->
            min(Sliding, Leaky)
    end.

%% The timestamps that expire within the same whole second as the oldest.
sliding_recovery([Oldest | _] = SWTimestamps, Now,
                 #{sliding_window_limit := SlidingLimit,
                   sliding_window_duration := Duration})
  when SlidingLimit > 0 ->
    Seconds = whole_seconds(Oldest + Duration - Now),
    ExpiredBy = Now + Seconds * 1000 - Duration,
    Expiring = lists:takewhile(fun(TS) -> TS =< ExpiredBy end, SWTimestamps),
    {Seconds, length(Expiring)};
sliding_recovery(_SWTimestamps, _Now, _State) ->
    none.

%% A peer with more tokens than the bucket holds gets none back until the
%% ticks have taken the excess off: DebtTicks of them, and the one after
%% gives it what is left of its reduction.
leaky_recovery(LeakyRemaining, Now,
               #{leaky_rate_limit := LeakyLimit,
                 leaky_tick_ms := LeakyTickMs,
                 tick_reduction := TickReduction,
                 next_leaky_tick_ts := NextLeakyTickTS})
  when LeakyLimit > 0, LeakyRemaining < LeakyLimit ->
    DebtTicks = max(0, -LeakyRemaining) div TickReduction,
    Seconds = whole_seconds(NextLeakyTickTS - Now + DebtTicks * LeakyTickMs),
    Amount = min(LeakyLimit, LeakyRemaining + (DebtTicks + 1) * TickReduction)
        - max(0, LeakyRemaining),
    {Seconds, Amount};
leaky_recovery(_LeakyRemaining, _Now, _State) ->
    none.

%% Milliseconds as whole seconds, rounded up and no less than one.
whole_seconds(Ms) ->
    max(1, (Ms + 999) div 1000).

generate_policy(#{id := GroupID,
                  concurrency_limit := ConcurrencyLimit,
                  sliding_window_duration := SlidingWindowDuration,
                  sliding_window_limit := SlidingWindowLimit,
                  leaky_rate_limit := LeakyRateLimit,
                  leaky_tick_ms := LeakyTickMs,
                  tick_reduction := TickReduction}) ->
    WS = case SlidingWindowDuration of
             infinity ->
                 infinity;
             SlidingWindowDuration ->
                 SlidingWindowDuration div 1000
         end,
    #{id => GroupID,
      concurrency => #{limit => ConcurrencyLimit},
      sliding_window => #{limit => SlidingWindowLimit,
                          window_seconds => WS},
      leaky_bucket => #{burst => LeakyRateLimit,
                        tick_ms => LeakyTickMs,
                        tick_reduction => TickReduction}
     }.
