%%% @doc A counting semaphore. A process that finds it taken waits in the
%%% order of arrival. The semaphore is released when the process that holds
%%% it releases it or exits.
-module(ar_semaphore).
-behaviour(gen_server).

-export([start_link/2, start_link/3, acquire/2, release/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-include_lib("kernel/include/logger.hrl").

-record(state, {
    name,
    %% How many more processes may take the semaphore, or infinity.
    capacity,
    %% How many processes may wait at once, or infinity.
    queue_limit,
    %% Pid => MonitorRef of the processes that hold the semaphore.
    holders = #{},
    %% Pid => {MonitorRef, From} of the processes that wait for it.
    waiters = #{},
    %% The From of the waiting processes, in the order of arrival.
    queue = queue:new()
}).

%%%===================================================================
%%% Public interface.
%%%===================================================================

%% @doc Open a semaphore registered with Name, with the specified
%% Capacity. Any number of processes may wait for it.
start_link(Name, InitCapacity) ->
    start_link(Name, InitCapacity, infinity).

%% @doc Open a semaphore registered with Name, with the specified
%% Capacity, that at most QueueLimit processes may wait for at once.
start_link(Name, InitCapacity, QueueLimit) ->
    prometheus_gauge:new([
        {name, Name},
        {help, "The size of the corresponding semaphore queue."}
    ]),
    prometheus_gauge:declare([
        {name, semaphore_holders},
        {labels, [semaphore]},
        {help, "The number of processes that hold the semaphore."}
    ]),
    prometheus_counter:declare([
        {name, semaphore_refusals_total},
        {labels, [semaphore, reason]},
        {help, "The number of processes that did not get the semaphore: "
            "the wait timed out, the queue was full or the process was "
            "waiting for it already."}
    ]),
    gen_server:start_link({local, Name}, ?MODULE,
        [Name, InitCapacity, QueueLimit], []).

%% @doc Acquire the semaphore, willing to wait for the provided
%% Timeout. Return {error, queue_full} at once when as many processes
%% wait as the semaphore allows.
acquire(Name, Timeout) ->
    Reply =
        try
            gen_server:call(Name, acquire, Timeout)
        catch
            exit:{timeout, _} ->
                gen_server:cast(Name, {cancel, self()}),
                {error, timeout}
        end,
    case Reply of
        {error, Reason} ->
            arweave_metrics:counter_inc(semaphore_refusals_total,
                [Name, Reason], 1);
        ok ->
            ok
    end,
    Reply.

%% @doc Give the semaphore back before the calling process exits.
release(Name) ->
    gen_server:cast(Name, {cancel, self()}).

%% @doc Close the semaphore and stop the process registered under the
%% given name.
stop(Name) ->
    gen_server:stop(Name).

%%%===================================================================
%%% Generic server callbacks.
%%%===================================================================

init([Name, InitCapacity, QueueLimit]) ->
    {ok, #state{ name = Name, capacity = InitCapacity,
            queue_limit = QueueLimit }}.

handle_call(acquire, _From, #state{ capacity = infinity } = State) ->
    {reply, ok, State};
handle_call(acquire, {Pid, _Tag} = From, State) ->
    #state{ capacity = Capacity, queue_limit = QueueLimit, holders = Holders,
            waiters = Waiters, queue = Queue } = State,
    case maps:is_key(Pid, Holders) orelse maps:is_key(Pid, Waiters) of
        true ->
            {reply, {error, process_already_waiting}, State};
        false when Capacity > 0 ->
            Holders2 = Holders#{ Pid => monitor(process, Pid) },
            {reply, ok, update_gauge(State#state{ capacity = Capacity - 1,
                    holders = Holders2 })};
        false when map_size(Waiters) >= QueueLimit ->
            {reply, {error, queue_full}, State};
        false ->
            Waiters2 = Waiters#{ Pid => {monitor(process, Pid), From} },
            {noreply, update_gauge(State#state{ waiters = Waiters2,
                    queue = queue:in(From, Queue) })}
    end.

handle_cast({cancel, Pid}, State) ->
    {noreply, remove(Pid, State)};
handle_cast(_, State) ->
    {stop, {error, handle_cast_unsupported}, State}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, State) ->
    {noreply, remove(Pid, State)}.

terminate(Reason, _State) ->
    ?LOG_INFO([{module, ?MODULE},{pid, self()},{callback, terminate},{reason, Reason}]),
    ok.

%%%===================================================================
%%% Private functions.
%%%===================================================================

%% @doc Forget a process that exited, released the semaphore or gave up
%% waiting. A process that gave up may have been given the semaphore in the
%% meantime.
remove(Pid, State) ->
    #state{ capacity = Capacity, holders = Holders, waiters = Waiters,
            queue = Queue } = State,
    case {maps:take(Pid, Holders), maps:take(Pid, Waiters)} of
        {{MonitorRef, Holders2}, _} ->
            demonitor(MonitorRef, [flush]),
            grant(update_gauge(State#state{ capacity = Capacity + 1,
                    holders = Holders2 }));
        {error, {{MonitorRef, From}, Waiters2}} ->
            demonitor(MonitorRef, [flush]),
            update_gauge(State#state{ waiters = Waiters2,
                    queue = queue:delete(From, Queue) });
        {error, error} ->
            State
    end.

%% @doc Give the free capacity to the processes that have waited the longest.
grant(#state{ capacity = Capacity } = State) when Capacity > 0 ->
    #state{ holders = Holders, waiters = Waiters, queue = Queue } = State,
    case queue:out(Queue) of
        {empty, _Queue} ->
            State;
        {{value, {Pid, _Tag} = From}, Queue2} ->
            {{MonitorRef, From}, Waiters2} = maps:take(Pid, Waiters),
            gen_server:reply(From, ok),
            grant(update_gauge(State#state{ capacity = Capacity - 1,
                    holders = Holders#{ Pid => MonitorRef },
                    waiters = Waiters2, queue = Queue2 }))
    end;
grant(State) ->
    State.

update_gauge(State) ->
    #state{ name = Name, holders = Holders, waiters = Waiters } = State,
    arweave_metrics:gauge_set(Name, map_size(Waiters)),
    arweave_metrics:gauge_set(semaphore_holders, [Name], map_size(Holders)),
    State.
