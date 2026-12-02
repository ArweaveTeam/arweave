%%% @doc The clock of the rate limiter. Limiter workers read the time and set
%%% their tick timers here, so that a test can run them on a clock of its own.
-module(arweave_limiter_time).

-export([ts_now/0, send_interval/2]).

-ifdef(AR_TEST).
-export([internal_set_clock/1, internal_reset_clock/0]).
-endif.

%% A test clock is a module with monotonic_ms/0 and send_interval/3, such as
%% arweave_sim_clock. It is never selected in production.
-ifdef(AR_TEST).
-define(CLOCK(Real, Function, Arguments),
    case persistent_term:get({?MODULE, clock}, real) of
        real -> Real;
        Clock -> erlang:apply(Clock, Function, Arguments)
    end).
-else.
-define(CLOCK(Real, Function, Arguments), Real).
-endif.

%% @doc Return the monotonic time in milliseconds.
ts_now() ->
    ?CLOCK(erlang:monotonic_time(millisecond), monotonic_ms, []).

%% @doc Send Message to the calling process every Interval milliseconds.
send_interval(Interval, Message) ->
    ?CLOCK(timer:send_interval(Interval, self(), Message),
        send_interval, [Interval, self(), Message]).

-ifdef(AR_TEST).

%% @doc Make the limiter workers started from now on use the clock Module.
internal_set_clock(Module) ->
    persistent_term:put({?MODULE, clock}, Module).

%% @doc Return to the real clock.
internal_reset_clock() ->
    persistent_term:erase({?MODULE, clock}),
    ok.

-endif.
