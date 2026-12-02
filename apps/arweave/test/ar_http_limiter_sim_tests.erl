%%% @doc Replays recorded HTTP requests against the rate limiter in simulated
%%% time, with the limits of a production build, and checks the requests the
%%% limiter admits. ar_http_limiter_sim describes the replay.
-module(ar_http_limiter_sim_tests).
-test_category([fast]).

-include_lib("eunit/include/eunit.hrl").

%% The general, gossip and block gossip requests a node served in two
%% minutes. A client is a number that keeps the limiter worker and the rank
%% of its address.
-define(CLIENT_TRACE, "apps/arweave_limiter/test/client_traces/main.json").

recorded_clients_test_() ->
    {setup, fun setup/0, fun cleanup/1,
        [{timeout, 300, fun test_recorded_clients/0},
         {timeout, 300, fun test_accepted_transaction_refund/0},
         {timeout, 300, fun test_blocks_do_not_wait_for_transactions/0}]}.

%% Two clients of one rank whose requests change places: the earlier limits
%% let through the request of the first and the current limits that of the
%% second. Either lets through one request of the rank, and the first client
%% lost its own.
lost_requests_test() ->
    Earlier = #{ 1 => admitted, 2 => rate_limit },
    Current = #{ 1 => rate_limit, 2 => admitted },
    ?assertEqual([1], lost_requests(Earlier, Current)),
    ?assertEqual([2], lost_requests(Current, Earlier)),
    ?assertEqual([], lost_requests(Earlier, Earlier)).

%% Every client sends its recorded requests at their recorded times, a few
%% clients send most of them, and every client keeps its limiter worker.
test_recorded_clients() ->
    Trace = read_json(?CLIENT_TRACE),
    #{ <<"duration_ms">> := DurationMs, <<"client">> := Clients } = Trace,
    Sent = length(Clients),
    %% The busiest client sent more requests than a group is sure to let an
    %% address send in that time, and release N.2.9.8 counted all of them in
    %% one group.
    #{ general := General } = ar_http_limiter_sim:groups(),
    {Least, _Most} = admitted_bounds(General, DurationMs),
    PerClient = lists:foldl(
        fun(Client, Acc) ->
            maps:update_with(Client, fun(Count) -> Count + 1 end, 1, Acc)
        end,
        #{}, Clients),
    ?assert(lists:max(maps:values(PerClient)) > Least),
    %% The limiter starts with these limits.
    {Current, CurrentOutcomes} = replay_trace(Trace, fun current_group/1),
    ok = restart_limiter(#{ general => release_2_9_8_general_group() }),
    {Earlier, EarlierOutcomes} = replay_trace(Trace, fun release_group/1),
    %% The current limits let through every request the limits of the
    %% release let through, request by request, and more.
    ?assertEqual([], lost_requests(EarlierOutcomes, CurrentOutcomes)),
    ?assertNotEqual([], lost_requests(CurrentOutcomes, EarlierOutcomes)),
    ?assertEqual(Sent, map_size(CurrentOutcomes)),
    ?assertEqual(Sent, map_size(EarlierOutcomes)),
    %% The limits per address and the slots kept for ranked and trusted
    %% peers turn no request away: the current limits only turn requests
    %% away for their rate.
    maps:foreach(
        fun(Key, Counts) ->
            ?assertEqual([], maps:keys(Counts) -- [admitted, rate_limit], Key)
        end,
        Current),
    lists:foreach(
        fun(Stats) ->
            ?assertEqual(Sent, lists:sum([lists:sum(maps:values(Counts))
                || Counts <- maps:values(Stats)]))
        end,
        [Current, Earlier]).

%% The limiter gives an address its token back when the node accepts its
%% transaction, in the group the transaction came through, so the address
%% may send one request more within the same rate window. Release N.2.9.8
%% did so in the general group and the current limits do in the gossip
%% group.
test_accepted_transaction_refund() ->
    lists:foreach(
        fun({Changed, Group, GroupOf}) ->
            Groups = maps:merge(
                arweave_config_options_limiter:internal_production_groups(),
                Changed),
            ok = restart_limiter(Groups),
            #{ Group := #{ sliding_window_limit := WindowLimit,
                           sliding_window_duration := WindowMs,
                           leaky_rate_limit := BucketLimit } } =
                ar_http_limiter_sim:groups(),
            %% What the group lets an address send at once.
            Burst = WindowLimit + BucketLimit,
            %% The requests are 1 ms apart, and all of them fall within one
            %% rate window.
            ?assert(Burst + 20 < WindowMs),
            Run = fun(LastKind) ->
                {_Stats, Outcomes} =
                    replay_trace(refund_trace(Burst, LastKind), GroupOf),
                [maps:get(Row, Outcomes) || Row <- [Burst, Burst + 1,
                    Burst + 2]]
            end,
            %% The last request of the burst is an accepted transaction, so
            %% the request after it gets through and the next one does not.
            ?assertEqual([admitted, admitted, rate_limit], Run(accepted_tx),
                Group),
            %% Without an accepted transaction neither gets through.
            ok = restart_limiter(Groups),
            ?assertEqual([admitted, rate_limit, rate_limit], Run(gossip),
                Group)
        end,
        [{#{}, gossip, fun current_group/1},
         {#{ general => release_2_9_8_general_group() }, general,
            fun release_group/1}]).

%% @doc Return a trace of one client that sends Burst requests 1 ms apart,
%% the last of them of LastKind, and two more once that one ended.
refund_trace(Burst, LastKind) ->
    burst_trace(Burst, LastKind, [gossip, gossip]).

%% @doc Return a trace of one client that sends Burst gossip requests 1 ms
%% apart, the last of them of LastKind, and two requests of TailKinds once
%% that one ended.
burst_trace(Burst, LastKind, [TailKind1, TailKind2]) ->
    Kinds = [general, gossip, block_gossip, accepted_tx],
    KindIndex = fun(Kind) ->
        length(lists:takewhile(fun(K) -> K /= Kind end, Kinds))
    end,
    #{ <<"duration_ms">> => Burst + 100,
       <<"request_kinds">> => [atom_to_binary(Kind) || Kind <- Kinds],
       <<"client_workers">> => [0],
       <<"client_classes">> => [<<"unranked">>],
       %% The last request of the burst is in flight for 1 ms and the next
       %% one comes 10 ms after it.
       <<"gap_ms">> => lists:duplicate(Burst, 1) ++ [10, 1],
       <<"client">> => lists:duplicate(Burst + 2, 1),
       <<"request_kind">> => lists:duplicate(Burst - 1, KindIndex(gossip))
            ++ [KindIndex(LastKind), KindIndex(TailKind1),
                KindIndex(TailKind2)],
       <<"in_flight_ms">> => lists:duplicate(Burst + 2, 1) }.

%% A client that has used up what the gossip group allows it at once still
%% gets a block through, which release N.2.9.8 counted in the same group as
%% its transactions.
test_blocks_do_not_wait_for_transactions() ->
    lists:foreach(
        fun({Changed, Group, GroupOf, Expected}) ->
            Groups = maps:merge(
                arweave_config_options_limiter:internal_production_groups(),
                Changed),
            ok = restart_limiter(Groups),
            #{ Group := #{ sliding_window_limit := WindowLimit,
                           sliding_window_duration := WindowMs,
                           leaky_rate_limit := BucketLimit } } =
                ar_http_limiter_sim:groups(),
            Burst = WindowLimit + BucketLimit,
            ?assert(Burst + 20 < WindowMs),
            %% A transaction request and a block request follow the burst.
            {_Stats, Outcomes} = replay_trace(
                burst_trace(Burst, gossip, [gossip, block_gossip]), GroupOf),
            ?assertEqual(Expected,
                [maps:get(Row, Outcomes) || Row <- [Burst, Burst + 1,
                    Burst + 2]], Group)
        end,
        [{#{}, gossip, fun current_group/1,
            [admitted, rate_limit, admitted]},
         {#{ general => release_2_9_8_general_group() }, general,
            fun release_group/1, [admitted, rate_limit, rate_limit]}]).

%% @doc Return the limiter group of a recorded request with the current
%% limits.
current_group(accepted_tx) -> gossip;
current_group(Kind) -> Kind.

%% @doc Return the limiter group of a recorded request in release N.2.9.8,
%% which kept the gossip requests in the general group.
release_group(_Kind) -> general.

%% @doc Return the requests, by their place in the trace, that Earlier let
%% through and Current did not.
lost_requests(Earlier, Current) ->
    lists:sort([ID || {ID, admitted} <- maps:to_list(Earlier),
        maps:get(ID, Current) /= admitted]).

%% @doc Replay the trace with the requests of every kind sent to the limiter
%% group GroupOf returns for it. Return the request counts and what became of
%% every request, by its place in the trace starting from 1.
replay_trace(Trace, GroupOf) ->
    #{ <<"duration_ms">> := DurationMs, <<"request_kinds">> := Kinds,
       <<"client_workers">> := Workers, <<"client_classes">> := Classes,
       <<"gap_ms">> := Gaps, <<"client">> := Clients,
       <<"request_kind">> := KindIndexes,
       <<"in_flight_ms">> := Durations } = Trace,
    KindOf = list_to_tuple([binary_to_atom(Kind) || Kind <- Kinds]),
    ClassOf = list_to_tuple([binary_to_atom(Class) || Class <- Classes]),
    WorkerOf = list_to_tuple(Workers),
    {_Rows, _End, Requests} = lists:foldl(
        fun({Gap, Client, KindIndex, Duration}, {Row, Last, Acc}) ->
            Offset = Last + Gap,
            Key = {element(KindIndex + 1, KindOf), element(Client, ClassOf)},
            Request = {Row, Offset,
                trace_peer(Client, element(Client, WorkerOf)), Duration},
            {Row + 1, Offset, maps:update_with(Key,
                fun(List) -> [Request | List] end, [Request], Acc)}
        end,
        {1, 0, #{}},
        lists:zipwith3(
            fun(Gap, Client, {KindIndex, Duration}) ->
                {Gap, Client, KindIndex, Duration}
            end,
            Gaps, Clients, lists:zip(KindIndexes, Durations))),
    Streams = [#{
        class => PeerClass,
        group => GroupOf(Kind),
        peer_class => PeerClass,
        trace => lists:reverse(List),
        on_finish => trace_on_finish(Kind)
    } || {{Kind, PeerClass}, List} <- maps:to_list(Requests)],
    {ok, [#{ stats := Stats, outcomes := Outcomes }]} =
        ar_http_limiter_sim:run([{trace, DurationMs, Streams}]),
    {Stats, Outcomes}.

%% An accepted transaction gives its token back in the group it came
%% through.
trace_on_finish(accepted_tx) -> reduce;
trace_on_finish(_Kind) -> none.

%% @doc Return an address for the client that the limiter gives to Worker of
%% the five workers of a group: it goes by the last byte modulo five.
trace_peer(Client, Worker) ->
    %% 50 clients for every third byte keep the last byte under 250.
    {10, 0, Client div 50, (Client rem 50) * 5 + Worker}.

%% @doc Return the limits of the general group in release N.2.9.8: no limit
%% per address (it equals the slots of a worker here), no slots kept for
%% ranked or trusted peers, and a token given back for every accepted
%% transaction.
release_2_9_8_general_group() ->
    #{ sliding_window_limit => 3,
       sliding_window_duration => 2000,
       leaky_rate_limit => 450,
       leaky_tick_ms => 30000,
       tick_reduction => 450,
       concurrency_limit => 150,
       peer_concurrency_limit => 150,
       ranked_peer_reserve => 0,
       trusted_peer_reserve => 0,
       is_external_reduction_enabled => true }.

%%%===================================================================
%%% Fixture.
%%%===================================================================

setup() ->
    Snapshot = arweave_config:internal_snapshot(),
    ok = application:stop(arweave_limiter),
    ok = set_limiter_groups(
            arweave_config_options_limiter:internal_production_groups()),
    ok = arweave_sim:start_clock(),
    arweave_limiter_time:internal_set_clock(arweave_sim_clock),
    ok = arweave_limiter:start(),
    Snapshot.

set_limiter_groups(Groups) ->
    maps:foreach(
        fun(GroupID, Fields) ->
            maps:foreach(
                fun(Field, Value) ->
                    arweave_config:set([limiter, GroupID, Field], Value)
                end,
                Fields)
        end,
        Groups).

%% @doc Start the limiter anew with the fields in Groups changed: it forgets
%% the requests it counted.
restart_limiter(Groups) ->
    ok = application:stop(arweave_limiter),
    ok = set_limiter_groups(Groups),
    ok = arweave_limiter:start().

cleanup(Snapshot) ->
    ok = application:stop(arweave_limiter),
    arweave_limiter_time:internal_reset_clock(),
    arweave_sim:stop_clock(),
    arweave_config:internal_restore(Snapshot),
    ok = arweave_limiter:start().

read_json(Path) ->
    {ok, Cwd} = file:get_cwd(),
    {ok, JSON} = file:read_file(filename:join(Cwd, Path)),
    jiffy:decode(JSON, [return_maps]).

%% @doc Return the least and the most requests a group admits from an
%% address that asks for more than its allowance for DurationMs: one sliding
%% window limit per window, a full leaky bucket, and one drain per tick. The
%% window and the tick the run ends in may or may not count.
admitted_bounds(Group, DurationMs) ->
    #{ sliding_window_limit := SlidingLimit,
       sliding_window_duration := SlidingDuration,
       leaky_rate_limit := LeakyLimit, tick_reduction := TickReduction,
       leaky_tick_ms := LeakyTick } = Group,
    Windows = DurationMs div SlidingDuration,
    Ticks = DurationMs div LeakyTick,
    {SlidingLimit * (Windows - 1) + LeakyLimit + TickReduction * (Ticks - 1),
     SlidingLimit * (Windows + 1) + LeakyLimit + TickReduction * Ticks}.
