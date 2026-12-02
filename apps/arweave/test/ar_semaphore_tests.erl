-module(ar_semaphore_tests).
-test_category([fast, vdf]).

-include_lib("arweave/include/ar.hrl").
-include_lib("eunit/include/eunit.hrl").

one_wait_per_process_test_() ->
    with_semaphore_(one_wait_per_process_sem, 4, fun() ->
        ?assertEqual(ok, ar_semaphore:acquire(one_wait_per_process_sem, ?DEFAULT_CALL_TIMEOUT)),
        ?assertEqual({error, process_already_waiting}, ar_semaphore:acquire(one_wait_per_process_sem, ?DEFAULT_CALL_TIMEOUT))
    end).

wait_for_one_process_at_a_time_test_() ->
    with_semaphore_(wait_for_one_process_at_a_time_sem, 1, fun() ->
        TestPid = self(),
        SleepMs = 500,
        NoMessageMs = 250,
        DoneTimeoutMs = 3000,
        spawn_worker(wait_for_one_process_at_a_time_sem, SleepMs, TestPid, p1),
        spawn_worker(wait_for_one_process_at_a_time_sem, SleepMs, TestPid, p2),
        spawn_worker(wait_for_one_process_at_a_time_sem, SleepMs, TestPid, p3),
        ?assert(receive _ -> false after NoMessageMs -> true end),
        Done1 = receive_done(DoneTimeoutMs),
        ?assert(receive _ -> false after NoMessageMs -> true end),
        Done2 = receive_done(DoneTimeoutMs),
        ?assertNotEqual(Done1, Done2),
        ?assert(receive _ -> false after NoMessageMs -> true end),
        Done3 = receive_done(DoneTimeoutMs),
        ?assertNotEqual(Done1, Done3),
        ?assertNotEqual(Done2, Done3)
    end).

wait_for_two_processes_at_a_time_test_() ->
    with_semaphore_(wait_for_two_processes_at_a_time_sem, 2, fun() ->
        TestPid = self(),
        SleepMs = 400,
        DoneTimeoutMs = 3000,
        spawn_worker(wait_for_two_processes_at_a_time_sem, SleepMs, TestPid, p1),
        spawn_worker(wait_for_two_processes_at_a_time_sem, SleepMs, TestPid, p2),
        spawn_worker(wait_for_two_processes_at_a_time_sem, SleepMs, TestPid, p3),
        spawn_worker(wait_for_two_processes_at_a_time_sem, SleepMs, TestPid, p4),
        Done1 = receive_done(DoneTimeoutMs),
        Done2 = receive_done(DoneTimeoutMs),
        ?assertNotEqual(Done1, Done2),
        ?assert(receive _ -> false after 250 -> true end),
        Done3 = receive_done(DoneTimeoutMs),
        ?assertNotEqual(Done1, Done3),
        ?assertNotEqual(Done2, Done3),
        Done4 = receive_done(DoneTimeoutMs),
        ?assertNotEqual(Done1, Done4),
        ?assertNotEqual(Done2, Done4),
        ?assertNotEqual(Done3, Done4)
    end).

queue_limit_test_() ->
    %% One process may hold the semaphore and one may wait for it.
    with_semaphore_(queue_limit_sem, 1, 1, fun() ->
        TestPid = self(),
        ?assertEqual(ok,
            ar_semaphore:acquire(queue_limit_sem, ?DEFAULT_CALL_TIMEOUT)),
        spawn_link(fun() ->
            ar_semaphore:acquire(queue_limit_sem, ?DEFAULT_CALL_TIMEOUT)
        end),
        ok = ar_test_await:until(one_process_waits, fun() ->
            prometheus_gauge:value(queue_limit_sem) == 1
        end),
        spawn_link(fun() ->
            TestPid ! {acquired, ar_semaphore:acquire(queue_limit_sem,
                ?DEFAULT_CALL_TIMEOUT)}
        end),
        Reply = receive {acquired, Result} -> Result end,
        ?assertEqual({error, queue_full}, Reply)
    end).

released_semaphore_goes_to_waiting_process_test_() ->
    with_semaphore_(released_sem, 1, fun() ->
        TestPid = self(),
        ?assertEqual(ok,
            ar_semaphore:acquire(released_sem, ?DEFAULT_CALL_TIMEOUT)),
        spawn_link(fun() ->
            TestPid ! {acquired, ar_semaphore:acquire(released_sem,
                ?DEFAULT_CALL_TIMEOUT)}
        end),
        ok = ar_test_await:until(one_process_waits, fun() ->
            prometheus_gauge:value(released_sem) == 1
        end),
        ?assertEqual(ok, ar_semaphore:release(released_sem)),
        Reply = receive {acquired, Result} -> Result end,
        ?assertEqual(ok, Reply),
        %% The other process exits and this one, which holds the semaphore no
        %% longer, takes it again.
        ?assertEqual(ok,
            ar_semaphore:acquire(released_sem, ?DEFAULT_CALL_TIMEOUT))
    end).

timed_out_process_leaves_queue_test_() ->
    with_semaphore_(timed_out_process_sem, 1, 1, fun() ->
        TestPid = self(),
        ?assertEqual(ok, ar_semaphore:acquire(timed_out_process_sem,
            ?DEFAULT_CALL_TIMEOUT)),
        %% The process gives up after 50 ms and stays alive.
        spawn_link(fun() ->
            TestPid ! {acquired,
                ar_semaphore:acquire(timed_out_process_sem, 50)},
            receive stop -> ok end
        end),
        Reply = receive {acquired, Result} -> Result end,
        ?assertEqual({error, timeout}, Reply),
        ok = ar_test_await:until(no_process_waits, fun() ->
            prometheus_gauge:value(timed_out_process_sem) == 0
        end),
        %% Its place in the queue is free again.
        spawn_link(fun() ->
            ar_semaphore:acquire(timed_out_process_sem, ?DEFAULT_CALL_TIMEOUT)
        end),
        ?assertEqual(ok, ar_test_await:until(one_process_waits, fun() ->
            prometheus_gauge:value(timed_out_process_sem) == 1
        end))
    end).

exited_process_leaves_queue_test_() ->
    with_semaphore_(exited_process_sem, 1, 1, fun() ->
        ?assertEqual(ok, ar_semaphore:acquire(exited_process_sem,
            ?DEFAULT_CALL_TIMEOUT)),
        Pid = spawn(fun() ->
            ar_semaphore:acquire(exited_process_sem, ?DEFAULT_CALL_TIMEOUT)
        end),
        ok = ar_test_await:until(one_process_waits, fun() ->
            prometheus_gauge:value(exited_process_sem) == 1
        end),
        exit(Pid, kill),
        ?assertEqual(ok, ar_test_await:until(no_process_waits, fun() ->
            prometheus_gauge:value(exited_process_sem) == 0
        end))
    end).

spawn_worker(SemaphoreName, SleepMs, TestPid, WorkerID) ->
    spawn_link(fun() ->
        ok = ar_semaphore:acquire(SemaphoreName, ?DEFAULT_CALL_TIMEOUT),
        timer:sleep(SleepMs),
        TestPid ! {done, WorkerID}
    end).

receive_done(TimeoutMs) ->
    receive
        {done, WorkerID} ->
            WorkerID
    after TimeoutMs ->
        ?assert(false)
    end.

with_semaphore_(Name, Value, Fun) ->
    with_semaphore_(Name, Value, infinity, Fun).

with_semaphore_(Name, Value, QueueLimit, Fun) ->
    {setup,
        fun() ->
            {ok, _} = ar_semaphore:start_link(Name, Value, QueueLimit)
        end,
        fun(_) -> _ = ar_semaphore:stop(Name) end,
        [Fun]
    }.
