%%% @doc Replays recorded HTTP requests through the rate limiter in
%%% simulated time.
%%%
%%% The limiter workers are the real processes, running on the simulated
%%% clock. Every replayed request is a process that registers with them the
%%% way a Cowboy request process does, and exits when the request ends. The
%%% replay only decides when requests arrive and how long they last.
%%%
%%% A run is a list of phases, {Name, DurationMs, Streams}. A stream is a map:
%%%
%%%   class         an atom the statistics are split by, for example ranked
%%%   group         the limiter group the requests are counted against
%%%   peer_class    trusted, ranked or unranked: how the limiter treats the
%%%                 peers
%%%   trace         [{ID, OffsetMs, Peer, DurationMs}] in the order of
%%%                 OffsetMs: a request of Peer arrives OffsetMs after the
%%%                 phase starts and stays in flight for DurationMs. The
%%%                 result of the phase has what became of it under ID in
%%%                 outcomes
%%%   on_finish     none, or reduce: give the peer its token back once the
%%%                 request ended, as for an accepted transaction
-module(ar_http_limiter_sim).

-export([run/1, groups/0]).

%% How long to wait, in real time, for the limiter to notice that request
%% processes exited.
-define(RELEASE_TIMEOUT_MS, 10000).

%% @doc Run the phases one after another on the same limiter state. Return
%% {ok, [PhaseResult]} with a map for every phase, or {error, Reason}.
run(Phases) ->
    State = #{
        now => arweave_sim:monotonic_ms(),
        queue => gb_trees:empty(),
        seq => 0,
        phase => 0,
        requests => #{},
        %% Requests in flight by group.
        in_flight => #{},
        %% The groups a request of which ended since the limiter last
        %% settled.
        dirty => #{}
    },
    try
        {State2, Results} = lists:foldl(fun run_phase/2, {State, []}, Phases),
        State3 = maps:fold(fun(Pid, _Request, Acc) -> finish(Pid, Acc) end,
                State2, maps:get(requests, State2)),
        _ = settle(State3),
        {ok, lists:reverse(Results)}
    catch
        throw:{sim_error, Reason} ->
            {error, Reason}
    end.

%% @doc Return the limiter groups with their settings and worker processes.
groups() ->
    Groups = lists:foldl(
        fun({[limiter, GroupID, Field], Value}, Acc) ->
            Group = maps:get(GroupID, Acc, #{}),
            Acc#{ GroupID => Group#{ Field => Value } }
        end,
        #{},
        arweave_config:get_all_with_prefix([limiter])),
    %% A reserve or a per-peer limit that is not set follows the concurrency
    %% limit.
    maps:map(
        fun(GroupID, #{ concurrency_limit := Limit } = Group) ->
            maps:merge(Group, maps:map(
                fun(Field, Value) ->
                    arweave_config:limiter_peer_reserve(GroupID, Field, Value,
                        Limit)
                end,
                maps:with([ranked_peer_reserve, trusted_peer_reserve,
                           peer_concurrency_limit], Group)))
        end,
        Groups).

%%%===================================================================
%%% Private functions.
%%%===================================================================

run_phase({Name, DurationMs, Streams}, {State, Results}) ->
    #{ now := Now, phase := Phase } = State,
    State2 = State#{
        phase => Phase + 1,
        phase_end => Now + DurationMs,
        phase_start => Now,
        stats => #{},
        outcomes => #{}
    },
    State3 = lists:foldl(fun schedule_arrival/2, State2, Streams),
    State4 = loop(State3),
    #{ stats := Stats, outcomes := Outcomes } = State4,
    Result = #{
        name => Name,
        duration_ms => DurationMs,
        stats => Stats,
        outcomes => Outcomes
    },
    {State4, [Result | Results]}.

loop(State) ->
    #{ queue := Queue, phase_end := End } = State,
    case gb_trees:is_empty(Queue) of
        true ->
            advance(End, State);
        false ->
            case gb_trees:take_smallest(Queue) of
                {{Time, _Seq}, _Event, _Queue2} when Time > End ->
                    advance(End, State);
                {{Time, _Seq}, Event, Queue2} ->
                    State2 = advance(Time, State#{ queue => Queue2 }),
                    loop(handle_event(Event, State2))
            end
    end.

advance(Time, #{ now := Time } = State) ->
    State;
advance(Time, #{ now := Now } = State) ->
    ok = arweave_sim:advance(Time - Now),
    State#{ now => Time }.

schedule(Delay, Event, State) ->
    #{ now := Now, queue := Queue, seq := Seq } = State,
    State#{
        queue => gb_trees:insert({Now + Delay, Seq}, Event, Queue),
        seq => Seq + 1
    }.

%% @doc Schedule the next request of the stream, if it has one left.
schedule_arrival(#{ trace := [] }, State) ->
    State;
schedule_arrival(#{ trace := [Request | Trace] } = Stream, State) ->
    {_ID, Offset, _Peer, _DurationMs} = Request,
    #{ now := Now, phase := Phase, phase_start := Start } = State,
    schedule(max(0, Start + Offset - Now),
        {arrive, Phase, Request, Stream#{ trace => Trace }}, State).

%% Arrivals left over from an earlier phase are dropped.
handle_event({arrive, Phase, _Request, _Stream}, #{ phase := Phase2 } = State)
        when Phase /= Phase2 ->
    State;
handle_event({arrive, _Phase, Request, Stream}, State) ->
    arrive(Request, Stream, schedule_arrival(Stream, settle(State)));
handle_event({finish, Pid}, State) ->
    finish(Pid, State).

arrive({ID, _Offset, Peer, DurationMs}, Stream, State) ->
    #{ group := Group, peer_class := PeerClass } = Stream,
    Driver = self(),
    {Pid, MonitorRef} = spawn_monitor(
        fun() -> request(Driver, Group, Peer, PeerClass) end),
    case await_reply(Pid, MonitorRef) of
        {reject, Reason, _HeadersInfo} ->
            await_exit(Pid, MonitorRef),
            count(ID, Stream, Reason, State);
        {register, _How, _HeadersInfo} ->
            #{ requests := Requests, in_flight := InFlight } = State,
            Request = #{ monitor => MonitorRef, peer => Peer,
                         stream => Stream },
            State2 = State#{
                requests => Requests#{ Pid => Request },
                in_flight => add(Group, 1, InFlight)
            },
            schedule(max(1, DurationMs), {finish, Pid},
                count(ID, Stream, admitted, State2))
    end.

finish(Pid, State) ->
    #{ requests := Requests } = State,
    case maps:take(Pid, Requests) of
        error ->
            State;
        {Request, Requests2} ->
            do_finish(Pid, Request, State#{ requests => Requests2 })
    end.

do_finish(Pid, Request, State) ->
    #{ monitor := MonitorRef, peer := Peer, stream := Stream } = Request,
    #{ group := Group, on_finish := OnFinish } = Stream,
    #{ in_flight := InFlight, dirty := Dirty } = State,
    Pid ! finish,
    await_exit(Pid, MonitorRef),
    case OnFinish of
        none -> ok;
        reduce -> arweave_limiter:reduce_for_peer(Group, Peer)
    end,
    State#{
        in_flight => add(Group, -1, InFlight),
        dirty => Dirty#{ Group => true }
    }.

%% The limiter learns about the end of a request from a monitor. Wait until
%% it has, so that the next arrival sees the slots released.
settle(#{ dirty := Dirty } = State) when map_size(Dirty) == 0 ->
    State;
settle(State) ->
    #{ dirty := Dirty, in_flight := InFlight } = State,
    IsReleased =
        fun() ->
            lists:all(
                fun(Group) ->
                    monitor_count(workers(Group))
                        == maps:get(Group, InFlight, 0)
                end,
                maps:keys(Dirty))
        end,
    case ar_test_await:until(limiter_released, IsReleased,
            ?RELEASE_TIMEOUT_MS) of
        ok ->
            State#{ dirty => #{} };
        {error, Reason} ->
            throw({sim_error, Reason})
    end.

workers(Group) ->
    Count = arweave_config:get([limiter, Group, number_of_workers]),
    [arweave_limiter_util:worker_name(Group, N)
        || N <- lists:seq(0, Count - 1)].

%% The monitors a limiter worker holds are exactly its requests in flight.
monitor_count(Names) ->
    lists:sum([begin
                   {monitors, Monitors} =
                       erlang:process_info(whereis(Name), monitors),
                   length(Monitors)
               end || Name <- Names]).

count(ID, Stream, Outcome, State) ->
    #{ group := Group, class := Class } = Stream,
    #{ stats := Stats, outcomes := Outcomes } = State,
    Key = {Group, Class},
    Counts = maps:get(Key, Stats, #{}),
    Counts2 = Counts#{ Outcome => maps:get(Outcome, Counts, 0) + 1 },
    State#{ stats => Stats#{ Key => Counts2 },
            outcomes => Outcomes#{ ID => Outcome } }.

await_reply(Pid, MonitorRef) ->
    receive
        {Pid, Reply} ->
            Reply;
        {'DOWN', MonitorRef, process, Pid, Reason} ->
            throw({sim_error, {request_process_exited, Reason}})
    end.

await_exit(Pid, MonitorRef) ->
    receive
        {'DOWN', MonitorRef, process, Pid, _Reason} ->
            ok
    end.

add(Key, Amount, Map) ->
    Map#{ Key => maps:get(Key, Map, 0) + Amount }.

%% The request process: the limiter ties the slot it grants to the lifetime
%% of the process that asked.
request(Driver, Group, Peer, PeerClass) ->
    Reply = arweave_limiter:register_or_reject_call(Group, Peer, PeerClass),
    Driver ! {self(), Reply},
    case Reply of
        {reject, _Reason, _HeadersInfo} ->
            ok;
        _ ->
            receive finish -> ok end
    end.
