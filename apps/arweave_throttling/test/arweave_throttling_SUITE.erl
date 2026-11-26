%%% @doc Top-level interface tests for `arweave_throttling'.
%%% @end
-module(arweave_throttling_SUITE).
-test_category([fast]).
-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(M, arweave_throttling).

-define(PEER1, {1, 2, 3, 4, 1984}).
-define(PEER2, {2, 3, 4, 5, 1984}).
-define(PEER3, {3, 4, 5, 6, 1984}).

-define(PATH_GENERAL, "some/path/that/lead/to/general").
-define(PATH_DATA_SYNC, "data_sync_record").

-define(GROUPID_GENERAL, "general").
-define(GROUPID_DATA_SYNC, "data_sync_record").

%% Groups not defined for the local limiter, so they count against
%% `[throttling, max_processes]'.
-define(PATH_REMOTE_A, "remote_a").
-define(GROUPID_REMOTE_A, "remote_a").
-define(PATH_REMOTE_B, "remote_b").
-define(GROUPID_REMOTE_B, "remote_b").

suite() -> [{userdata, [description()]}, {timetrap, {seconds, 30}}].

description() ->
    {description, "arweave_throttling top-level API"}.

init_per_suite(Config) -> Config.

end_per_suite(_Config) -> ok.

init_per_testcase(_TestCase, Config) ->
    AppsBefore = [App || {App, _Desc, _Vsn} <- application:which_applications()],
    ok = arweave_config:start(),
    ConfigSnapshot = arweave_config:internal_snapshot(),
    ok = arweave_throttling:start(),

    [{apps_before, AppsBefore}, {config_snapshot, ConfigSnapshot} | Config].

end_per_testcase(_TestCase, Config) ->
    ok = arweave_config:internal_restore(?config(config_snapshot, Config)),
    ok = arweave_throttling:stop(),

    arweave_throttling_metrics:cleanup(),

    AppsBefore = proplists:get_value(apps_before, Config),
    AppsNow = [App || {App, _Desc, _Vsn} <- application:which_applications()],
    AppsStartedForTest = AppsNow -- AppsBefore,
    lists:foreach(fun application:stop/1, AppsStartedForTest),
    catch arweave_metrics:internal_cleanup(),
    ok.

all() ->
    [
        no_groups_started,
        groups_started_on_update_quota,
        throttle_and_update_quota,
        blocking_call_is_released_by_update,
        fifo_ordering,
        stale_update_outside_window_overrides,
        queue_full_returns_error,
        dead_caller_is_dropped_from_queue,
        reset_releases_waiters,
        peer_4_and_5_tuple_keys,
        configured_local_peer_obeys_outbound_quota,
        configured_local_ip_does_not_exempt_peer_shapes,
        exhausted_quota_refills_after_reset_seconds,
        update_quota_cancels_reset_timer,
        update_quota_with_no_header_resets_peer,
        changed_group_is_relearned,
        path_moves_only_to_a_known_group,
        transaction_paths_follow_the_peer_quota,
        chunk_upload_keeps_its_group,
        vdf_routes_keep_their_groups,
        paths_under_a_route_keep_their_groups,
        reset_does_not_wait_for_busy_group,
        crash_loses_isolated_state,
        process_limit_breached,
        local_limiter_groups_exempt_from_process_limit
    ].

%%====================================================================
%% Test cases
%%====================================================================

no_groups_started(_Config) ->
    ?assert(is_pid(whereis(arweave_throttling_sup))),

    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("data_sync_record")),

    ?assertEqual([], supervisor:which_children(arweave_throttling_sup)),
    ok.

groups_started_on_update_quota(_Config) ->
    ?assert(is_pid(whereis(arweave_throttling_sup))),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ?M:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),

    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("data_sync_record")),

    ?M:update_quota(?PEER1, ?PATH_DATA_SYNC, headers(?GROUPID_DATA_SYNC, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("data_sync_record")),

    ok.

throttle_and_update_quota(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 0
    end),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 0
    end),

    Headers = headers(?GROUPID_GENERAL, 10, 3, 7, 0),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, Headers),

    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        (maps:get(remaining, S) =:= 3) andalso
            (maps:get(total, S) =:= 10) andalso
            (maps:get(reset_seconds, S) =:= 0)
    end),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 0
    end),
    ok.

blocking_call_is_released_by_update(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),

    assert_throttle_blocks_until_quota_update(?PEER1, ?PATH_GENERAL, ?GROUPID_GENERAL).

fifo_ordering(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    Parent = self(),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),

    _Pids = lists:map(
        fun(N) ->
            Pid = spawn(fun() ->
                ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
                Parent ! {released, N, self()}
            end),
            ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
                maps:get(queue_length, S) =:= N
            end),
            Pid
        end,
        [1, 2, 3]
    ),

    %% concurrency_window_ms is 50 in init_per_testcase, so 80ms ensures
    %% each update is treated as a fresh observation rather than merged
    %% with the previous one.
    Order = lists:map(
        fun(_) ->
            timer:sleep(80),
            ok = arweave_throttling:update_quota(
                ?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 10, 1, 9, 0)
            ),
            receive
                {released, N, _} -> N
            after 1000 ->
                ct:fail("a waiter was never released")
            end
        end,
        [1, 2, 3]
    ),

    [1, 2, 3] = Order,
    ok.

stale_update_outside_window_overrides(_Config) ->
    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 10, 2, 8, 0)
    ),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 2
    end),

    timer:sleep(150),

    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 10, 9, 1, 0)
    ),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 9
    end),
    ok.

queue_full_returns_error(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("data_sync_record")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_DATA_SYNC),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("data_sync_record")),

    ok = arweave_throttling:update_quota(
        ?PEER1, ?PATH_DATA_SYNC, headers(?GROUPID_DATA_SYNC, 3, 2)
    ),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("data_sync_record")),

    Parent = self(),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_DATA_SYNC),

    lists:foreach(
        fun(N) ->
            spawn(fun() ->
                Reply = arweave_throttling:throttle(?PEER1, ?PATH_DATA_SYNC),
                Parent ! {n, N, Reply}
            end)
        %% remaining quota (2) + max_queue_length (5000) + 1
        end,
        lists:seq(1, 5003)
    ),

    ok = wait_status(
        ?GROUPID_DATA_SYNC,
        ?PEER1,
        fun(S) ->
            maps:get(queue_length, S) =:= 5000
        end
    ),

    {error, queue_full} =
        arweave_throttling:throttle(?PEER1, ?PATH_DATA_SYNC),

    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_DATA_SYNC,
        headers(?GROUPID_DATA_SYNC, 10, 5, 5, 0)
    ),

    receive
        {n, _N1, ok} -> ok
    after 1000 -> ct:fail(timeout_1)
    end,
    receive
        {n, _N2, ok} -> ok
    after 1000 -> ct:fail(timeout_2)
    end,
    ok.

dead_caller_is_dropped_from_queue(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    Parent = self(),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),

    Doomed = spawn(fun() ->
        _ = (catch arweave_throttling:throttle(?PEER1, ?PATH_GENERAL)),
        Parent ! {done, self()}
    end),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 1
    end),

    exit(Doomed, kill),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 0
    end),

    Live = spawn(fun() ->
        ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
        Parent ! {live_done, self()}
    end),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 1
    end),

    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 10, 1, 9, 0)
    ),

    receive
        {live_done, Live} -> ok
    after 1000 ->
        ct:fail("live waiter was not released")
    end,
    ok.

reset_releases_waiters(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    Parent = self(),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),

    [
        spawn(fun() ->
            Reply = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
            Parent ! {released, self(), Reply}
        end)
     || _ <- lists:seq(1, 2)
    ],
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 2
    end),

    ok = arweave_throttling:reset(?GROUPID_GENERAL),

    [
        receive
            {released, _, ok} -> ok
        after 1000 ->
            ct:fail("reset did not release a waiter")
        end
     || _ <- lists:seq(1, 2)
    ],

    {ok, Status} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    %% Reset also clears the peers -> quota is infinity when peer is not present.
    ?assertEqual(infinity, maps:get(remaining, Status)),
    ?assertEqual(0, maps:get(queue_length, Status)),
    ok.

peer_4_and_5_tuple_keys(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ok = arweave_throttling:update_quota(?PEER2, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    %% This one is a bit redundant, since we pass the IP and Port for each request
    %% to the client.

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ok = arweave_throttling:throttle(?PEER2, ?PATH_GENERAL),

    {ok, S4} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    {ok, S5} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER2),
    ?assertEqual(1, maps:get(remaining, S4)),
    ?assertEqual(1, maps:get(remaining, S5)),
    ok.

configured_local_peer_obeys_outbound_quota(_Config) ->
    ok = arweave_config:set([peers, local], [?PEER1]),
    ok = record_quota(?PEER1, 1, 0, 1, 600),
    ok = record_quota(?PEER3, 10, 9, 1, 0),

    ?assert(arweave_throttling:is_throttled(?PEER1, ?PATH_GENERAL)),
    ?assertNot(arweave_throttling:is_throttled(?PEER3, ?PATH_GENERAL)),

    assert_throttle_blocks_until_quota_update(?PEER1, ?PATH_GENERAL, ?GROUPID_GENERAL).

configured_local_ip_does_not_exempt_peer_shapes(_Config) ->
    LocalPeerShapes = [
        {1, 2, 3, 4},
        {1, 2, 3, 4, 9999},
        {{1, 2, 3, 4}, 9999}
    ],
    ok = arweave_config:set([peers, local], [?PEER1]),
    lists:foreach(fun(Peer) -> ok = record_quota(Peer, 1, 0, 1, 600) end, LocalPeerShapes),

    lists:foreach(
        fun(Peer) ->
            ?assert(arweave_throttling:is_throttled(Peer, ?PATH_GENERAL))
        end,
        LocalPeerShapes
    ),
    ok.

%% @doc When `update_quota' reports an exhausted quota together with
%% `reset_seconds > 0', a timer must refill `remaining' to `total'
%% once that many seconds elapse, releasing any blocked waiters.
exhausted_quota_refills_after_reset_seconds(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 5, 0, 5, 1)
    ),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        (maps:get(remaining, S) =:= 0) andalso
            (maps:get(total, S) =:= 5) andalso
            (maps:get(reset_seconds, S) =:= 1)
    end),

    Parent = self(),
    spawn(fun() ->
        ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
        Parent ! refilled
    end),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 1
    end),

    receive
        refilled -> ok
    after 3000 ->
        ct:fail("reset_seconds timer did not refill the quota")
    end,

    {ok, AfterStatus} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    0 = maps:get(reset_seconds, AfterStatus),
    true = maps:get(remaining, AfterStatus) >= 4,
    ok.

%% @doc A subsequent `update_quota' must cancel any pending reset
%% timer so we do not over-refill the budget later on.
update_quota_cancels_reset_timer(_Config) ->
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get("general")),

    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 3, 2)),
    ?assertMatch({ok, _Pid}, arweave_throttling_process:get("general")),

    %% This will update since the headers total is different from the previously set one.
    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 5, 0, 5, 30)
    ),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        (maps:get(reset_seconds, S) =:= 30) andalso
            (maps:get(remaining, S) =:= 0)
    end),

    timer:sleep(80),
    ok = arweave_throttling:update_quota(
        ?PEER1,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 5, 4, 1, 0)
    ),
    ok = wait_status(?GROUPID_GENERAL, ?PEER1, fun(S) ->
        (maps:get(remaining, S) =:= 4) andalso
            (maps:get(reset_seconds, S) =:= 0)
    end),
    ok.

update_quota_with_no_header_resets_peer(_Config) ->
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 10, 9)),
    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    {ok, S1} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    ?assertMatch(#{total := 10, remaining := 8}, S1),
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 10, 8)),
    {ok, S2} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    ?assertMatch(#{total := 10, remaining := 8}, S2),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    {ok, S3} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    ?assertMatch(#{total := 10, remaining := 7}, S3),
    ?assertMatch(
        {error, {missing_header, <<"ratelimit-limit">>}},
        arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, #{})
    ),
    %% Peer reset.
    {ok, S4} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    ?assertMatch(#{total := infinity}, S4),
    ok.

%% @doc A peer reset must not block on, or fail because of, a busy group.
reset_does_not_wait_for_busy_group(_Config) ->
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, 10, 9)),
    {ok, Pid} = arweave_throttling_process:get(?GROUPID_GENERAL),
    ok = sys:suspend(Pid),
    {Micros, ok} = timer:tc(fun() ->
        arweave_throttling_sup:reset_peer_in_all_groups(?PEER1)
    end),
    ok = sys:resume(Pid),
    ?assert(Micros < 500000),
    {ok, S} = arweave_throttling:status(?GROUPID_GENERAL, ?PEER1),
    ?assertMatch(#{total := infinity}, S),
    ok.

%% A transaction posted or fetched over /tx2 and a transaction fetched over
%% /tx/... are counted against the quota the peer reports, and a refusal is
%% honored. POST /tx is not throttled.
transaction_paths_follow_the_peer_quota(_Config) ->
    ?assertEqual({error, skip},
        arweave_throttling_path:path_to_path_key("/tx")),
    ok = arweave_throttling:update_quota(?PEER1, "/tx",
            headers("gossip", 10, 0)),
    ?assertEqual(ok, arweave_throttling:throttle(?PEER1, "/tx")),
    %% The paths below /tx/{id} have a key of their own, as the peer counts
    %% them against another group.
    ?assertEqual(["tx", "id"],
        arweave_throttling_path:path_to_path_key("/tx/pending")),
    ?assertEqual(["tx", "id", "field"],
        arweave_throttling_path:path_to_path_key("/tx/abc/data")),
    ?assertEqual(["tx2"], arweave_throttling_path:path_to_path_key("/tx2")),
    ?assertEqual(["tx2"], arweave_throttling_path:path_to_path_key("/tx2/")),
    ?assertEqual(["block", "balance"],
        arweave_throttling_path:path_to_path_key(
            "/block/height/1/wallet/abc/balance")),
    ok = arweave_throttling:update_quota(?PEER1, "/tx/abc/data",
            headers(?GROUPID_GENERAL, 20, 9)),
    %% The quota each path is counted against, in turn.
    lists:foreach(
        fun({Path, Remaining}) ->
            ok = arweave_throttling:update_quota(?PEER1, Path,
                    headers("gossip", 10, Remaining)),
            ?assertEqual({ok, <<"gossip">>},
                arweave_throttling_path:path_to_group_id(?PEER1, Path)),
            ok = wait_status("gossip", ?PEER1, fun(S) ->
                maps:get(remaining, S) =:= Remaining
            end),
            ok = arweave_throttling:throttle(?PEER1, "/tx"),
            ok = arweave_throttling:throttle(?PEER1, Path),
            ok = wait_status("gossip", ?PEER1, fun(S) ->
                maps:get(remaining, S) =:= Remaining - 1
            end)
        end,
        [{"/tx/abc", 6}, {"/tx2/abc", 4}, {"/tx2", 8}]),
    ?assertEqual({ok, <<"general">>},
        arweave_throttling_path:path_to_group_id(?PEER1, "/tx/abc/data")),
    %% The peer refuses a posted transaction: no request is left and one
    %% comes back in a second. The next one waits for it.
    ok = arweave_throttling:update_quota(?PEER1, "/tx2",
            headers("gossip", 10, 0, 1, 1)),
    ok = wait_status("gossip", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 0
    end),
    ?assert(arweave_throttling:is_throttled(?PEER1, "/tx2")),
    Parent = self(),
    spawn(fun() ->
        ok = arweave_throttling:throttle(?PEER1, "/tx2"),
        Parent ! posted
    end),
    ok = wait_status("gossip", ?PEER1, fun(S) ->
        maps:get(queue_length, S) =:= 1
    end),
    receive
        posted -> ok
    after 3000 ->
        ct:fail("the posted transaction did not go out after the reset")
    end,
    ok.

%% A peer counts /chunk and /chunk/... against two groups, and the group of
%% one is kept when a response for the other arrives.
chunk_upload_keeps_its_group(_Config) ->
    Read = "/chunk/100",
    lists:foreach(
        fun(Upload) ->
            ok = arweave_throttling:update_quota(?PEER1, Upload,
                    headers("post_chunk", 10, 3)),
            ok = arweave_throttling:update_quota(?PEER1, Read,
                    headers("chunk", 20, 7)),
            ?assertEqual({ok, <<"post_chunk">>},
                arweave_throttling_path:path_to_group_id(?PEER1, Upload)),
            ?assertEqual({ok, <<"chunk">>},
                arweave_throttling_path:path_to_group_id(?PEER1, Read))
        end,
        ["/chunk", "/chunk/", "/chunk"]),
    ok = wait_status("post_chunk", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 3
    end),
    ok = wait_status("chunk", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 7
    end),
    ok.

%% A peer that starts counting a path against another group, as an upgraded
%% node does for the paths it moved, is throttled against the new group from
%% its next response on.
changed_group_is_relearned(_Config) ->
    Path = "block2",
    ok = arweave_throttling:update_quota(?PEER1, Path,
            headers(?GROUPID_GENERAL, 10, 4)),
    ?assertEqual({ok, <<"general">>},
        arweave_throttling_path:path_to_group_id(?PEER1, Path)),
    ok = arweave_throttling:update_quota(?PEER1, Path,
            headers("block_gossip", 10, 9)),
    ?assertEqual({ok, <<"block_gossip">>},
        arweave_throttling_path:path_to_group_id(?PEER1, Path)),
    %% The new group holds the quota of the second response, and the old one
    %% keeps the quota of the first for the paths it still covers.
    ok = wait_status("block_gossip", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 9
    end),
    ?assertMatch({ok, #{remaining := 4}},
        arweave_throttling:status(?GROUPID_GENERAL, ?PEER1)),
    %% A request for the path counts against the new group.
    ok = arweave_throttling:throttle(?PEER1, Path),
    ok = wait_status("block_gossip", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 8
    end),
    ?assertMatch({ok, #{remaining := 4}},
        arweave_throttling:status(?GROUPID_GENERAL, ?PEER1)),
    ok.

%% A path moves to a group of the local limiter or to one the peer has
%% reported before, and keeps its group on any other name.
path_moves_only_to_a_known_group(_Config) ->
    Path = "block2",
    ok = arweave_throttling:update_quota(?PEER1, Path,
            headers(?GROUPID_GENERAL, 10, 4)),
    lists:foreach(
        fun(N) ->
            Name = "name_" ++ integer_to_list(N),
            ?assertEqual(
                {group_mismatch, <<"general">>, list_to_binary(Name)},
                arweave_throttling:update_quota(?PEER1, Path,
                    headers(Name, 10, 9)))
        end,
        lists:seq(1, 50)),
    ?assertEqual({ok, <<"general">>},
        arweave_throttling_path:path_to_group_id(?PEER1, Path)),
    ?assertEqual({ok, 1},
        arweave_throttling_distinct_group:distinct_count(?PEER1)),
    ?assertEqual(1, arweave_throttling_sup:count_running()),
    ?assertMatch({ok, #{remaining := 4}},
        arweave_throttling:status(?GROUPID_GENERAL, ?PEER1)),

    %% The peer reports a group of its own for another path, and the first
    %% path may move to it then.
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_A,
            headers(?GROUPID_REMOTE_A, 10, 9)),
    ok = arweave_throttling:update_quota(?PEER1, Path,
            headers(?GROUPID_REMOTE_A, 10, 8)),
    ?assertEqual({ok, <<"remote_a">>},
        arweave_throttling_path:path_to_group_id(?PEER1, Path)),
    %% Another peer has not reported that group.
    ok = arweave_throttling:update_quota(?PEER2, Path,
            headers(?GROUPID_GENERAL, 10, 4)),
    ?assertEqual({group_mismatch, <<"general">>, <<"remote_a">>},
        arweave_throttling:update_quota(?PEER2, Path,
            headers(?GROUPID_REMOTE_A, 10, 9))),
    ok.

vdf_routes_keep_their_groups(_Config) ->
    %% The session and the previous session of a VDF version are in two
    %% groups on the server. Responses for one route leave the group of
    %% the other as it is, in whatever order they come.
    Routes = [{"/vdf4/session", "get_vdf_session"},
              {"/vdf4/previous_session", "get_previous_vdf_session"},
              {"/vdf2/previous_session", "get_previous_vdf_session"},
              {"/vdf2", "get_vdf"}],
    lists:foreach(
        fun({Path, GroupID}) ->
            ok = arweave_throttling:update_quota(?PEER1, Path,
                    headers(GroupID, 10, 9))
        end,
        Routes ++ lists:reverse(Routes)),
    lists:foreach(
        fun({Path, GroupID}) ->
            ?assertEqual({ok, list_to_binary(GroupID)},
                arweave_throttling_path:path_to_group_id(?PEER1, Path))
        end,
        Routes),
    %% A request for one route counts against its own group.
    ok = wait_status("get_vdf_session", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 9
    end),
    ok = arweave_throttling:throttle(?PEER1, "/vdf4/previous_session"),
    ok = wait_status("get_previous_vdf_session", ?PEER1, fun(S) ->
        maps:get(remaining, S) =:= 8
    end),
    ?assertMatch({ok, #{remaining := 9}},
        arweave_throttling:status("get_vdf_session", ?PEER1)),
    ok.

paths_under_a_route_keep_their_groups(_Config) ->
    %% The server has a group for each of these paths alone and counts the
    %% paths under them against the general group. Responses for one leave
    %% the group of the other as it is, in whatever order they come.
    Routes = [{"/wallet_list", "wallet_list"},
              {"/wallet_list/root", ?GROUPID_GENERAL},
              {"/wallet_list/root/address/balance", ?GROUPID_GENERAL},
              {"/block_index", "block_index"},
              {"/block_index/0/10", ?GROUPID_GENERAL},
              {"/block_index2", "block_index"},
              {"/block_index2/0/10", ?GROUPID_GENERAL},
              {"/hash_list", "block_index"},
              {"/hash_list/0/10", ?GROUPID_GENERAL},
              {"/hash_list2", "block_index"},
              {"/hash_list2/0/10", ?GROUPID_GENERAL}],
    lists:foreach(
        fun({Path, GroupID}) ->
            ok = arweave_throttling:update_quota(?PEER1, Path,
                    headers(GroupID, 10, 9))
        end,
        Routes ++ lists:reverse(Routes)),
    lists:foreach(
        fun({Path, GroupID}) ->
            ?assertEqual({ok, list_to_binary(GroupID)},
                arweave_throttling_path:path_to_group_id(?PEER1, Path))
        end,
        Routes),
    ok.

update_quota_with_too_long_header_resets_peer(_Config) ->
    LongName =
        "12345678901234567890123456789012345678901234567890"
        %% 130 long
        "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
    ?assertEqual(130, length(LongName)),
    %% 10 long
    ShortName = "1234567890",
    Total = 10,
    HeadersFun = fun(Name, Remaining) ->
        Policies = #{
            id => Name,
            concurrency => #{limit => 500},
            sliding_window => #{
                limit => 0,
                window_seconds => 1
            },
            leaky_bucket => #{
                burst => Total,
                tick_ms => 30000,
                tick_reduction => Total
            }
        },
        arweave_limiter_http_headers:to_http_headers(
            {register, leaky, #{
                expiring_limit => Total,
                remaining => Remaining,
                reset_amount => Total - Remaining,
                reset_seconds => 0,
                policies => Policies
            }}
        )
    end,
    H1 = HeadersFun(ShortName, 9),

    %% Before anything calling too long name does nothing. Won't start process
    ?assertMatch(
        {error, header_id_too_long},
        arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, HeadersFun(LongName, 9))
    ),
    ?assertMatch({error, group_not_found}, arweave_throttling_process:get(LongName)),

    %% Let's start with a normal name
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, H1),
    %% GroupID found for Path. (It's a binary)
    ?assertMatch(
        {ok, <<"1234567890">>},
        arweave_throttling_path:path_to_group_id(?PEER1, ?PATH_GENERAL)
    ),
    ?assertMatch(ok, arweave_throttling:throttle(?PEER1, ?PATH_GENERAL)),

    ?assertMatch(
        {ok, #{total := 10, remaining := 8}}, arweave_throttling:status(ShortName, ?PEER1)
    ),
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, HeadersFun(ShortName, 8)),
    ?assertMatch(
        {ok, #{total := 10, remaining := 8}}, arweave_throttling:status(ShortName, ?PEER1)
    ),

    ok = arweave_throttling:throttle(?PEER1, ?PATH_GENERAL),
    ?assertMatch(
        {ok, #{total := 10, remaining := 7}}, arweave_throttling:status(ShortName, ?PEER1)
    ),

    %% Another qualifying name, just gives group_mismatch
    ?assertMatch(
        {group_mismatch, <<"1234567890">>, <<"123">>},
        arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, HeadersFun("123", 9))
    ),

    %% Header too long error
    ?assertMatch(
        {error, header_id_too_long},
        arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, HeadersFun(LongName, 9))
    ),
    %% Peer reset.
    ?assertMatch({ok, #{total := infinity}}, arweave_throttling:status(ShortName, ?PEER1)),
    ok.

crash_loses_isolated_state(_Config) ->
    %% Two throttling groups receive updates.
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL, headers(?GROUPID_GENERAL, 10, 9)),
    ok = arweave_throttling:update_quota(
        ?PEER1, ?PATH_DATA_SYNC, headers(?GROUPID_DATA_SYNC, 100, 90)
    ),
    ?assertMatch(
        {ok, #{total := 10, remaining := 9}}, arweave_throttling:status(?GROUPID_GENERAL, ?PEER1)
    ),
    ?assertMatch(
        {ok, #{total := 100, remaining := 90}},
        arweave_throttling:status(?GROUPID_DATA_SYNC, ?PEER1)
    ),

    %% One crashes (it's killed in the test)
    {ok, GroupPid} = arweave_throttling_process:get(?GROUPID_GENERAL),
    exit(GroupPid, kill),
    ok = ar_test_await:until(
        throttling_group_restarted,
        fun() ->
            %% New Pid will be available through the throttling process table
            {ok, RestartedPid} = arweave_throttling_process:get("general"),
            is_pid(RestartedPid) andalso RestartedPid =/= GroupPid
        end
    ),

    %% Only one is restarted, and has state reset.
    ?assertMatch(
        {ok, #{total := infinity, remaining := infinity}},
        arweave_throttling:status(?GROUPID_GENERAL, ?PEER1)
    ),
    ?assertMatch(
        {ok, #{total := 100, remaining := 90}},
        arweave_throttling:status(?GROUPID_DATA_SYNC, ?PEER1)
    ),

    ok.

process_limit_breached(_Config) ->
    ok = arweave_config:set([throttling, max_processes], 1),
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_A,
                                         headers(?GROUPID_REMOTE_A, 5, 4)),
    ?assertMatch({ok, _}, arweave_throttling_process:get(?GROUPID_REMOTE_A)),

    ?assertEqual({error, process_limit_breached},
                 arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_B,
                     headers(?GROUPID_REMOTE_B, 5, 4))),
    ?assertEqual({error, group_not_found},
                 arweave_throttling_process:get(?GROUPID_REMOTE_B)),
    ?assertEqual(1, arweave_throttling_sup:count_running()),

    %% A group that is already running keeps receiving updates.
    ?assertEqual(ok, arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_A,
                     headers(?GROUPID_REMOTE_A, 5, 4))),

    ok = arweave_config:set([throttling, max_processes], 2),
    ?assertEqual(ok, arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_B,
                     headers(?GROUPID_REMOTE_B, 5, 4))),
    ?assertMatch({ok, _}, arweave_throttling_process:get(?GROUPID_REMOTE_B)),
    ?assertEqual(2, arweave_throttling_sup:count_running()),
    ok.

local_limiter_groups_exempt_from_process_limit(_Config) ->
    ok = arweave_config:set([throttling, max_processes], 1),
    ok = arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_A,
                                         headers(?GROUPID_REMOTE_A, 5, 4)),

    %% Local limiter groups start although the limit is reached...
    ?assertEqual(ok, arweave_throttling:update_quota(?PEER1, ?PATH_GENERAL,
                     headers(?GROUPID_GENERAL, 5, 4))),
    ?assertEqual(ok, arweave_throttling:update_quota(?PEER1, ?PATH_DATA_SYNC,
                     headers(?GROUPID_DATA_SYNC, 5, 4))),
    ?assertMatch({ok, _}, arweave_throttling_process:get(?GROUPID_GENERAL)),
    ?assertMatch({ok, _}, arweave_throttling_process:get(?GROUPID_DATA_SYNC)),

    %% ...and are not counted against it.
    ?assertEqual(3, arweave_throttling_sup:count_running()),
    ?assertEqual({error, process_limit_breached},
                 arweave_throttling:update_quota(?PEER1, ?PATH_REMOTE_B,
                     headers(?GROUPID_REMOTE_B, 5, 4))),
    ok.

%%====================================================================
%% Helpers
%%====================================================================

assert_throttle_blocks_until_quota_update(Peer, Path, GroupID) ->
    Parent = self(),
    Pid = spawn_link(fun() ->
        Result = arweave_throttling:throttle(Peer, Path),
        Parent ! {throttle_result, self(), Result}
    end),
    ok = wait_status(GroupID, Peer, fun(Status) ->
        maps:get(queue_length, Status) =:= 1
    end),
    false =
        receive
            {throttle_result, Pid, _Result} -> true
        after 100 ->
            false
        end,
    ok = arweave_throttling:update_quota(
        Peer,
        Path,
        headers(GroupID, 10, 1, 9, 0)
    ),
    receive
        {throttle_result, Pid, ok} -> ok
    after 1000 ->
        ct:fail(throttle_was_not_released)
    end.

record_quota(Peer, Total, Remaining, ResetAmount, ResetSeconds) ->
    ok = arweave_throttling:update_quota(
        Peer,
        ?PATH_GENERAL,
        headers(?GROUPID_GENERAL, Total, Remaining, ResetAmount, ResetSeconds)
    ),
    wait_status(?GROUPID_GENERAL, Peer, fun(Status) ->
        maps:get(total, Status) =:= Total andalso
            maps:get(remaining, Status) =:= Remaining
    end).

headers(GroupID, Total, Remaining) ->
    headers(GroupID, Total, Remaining, Total - Remaining, 0).

headers(GroupID, Total, Remaining, ResetAmount, ResetSeconds) ->
    arweave_limiter_http_headers:to_http_headers(
        {register, leaky, #{
            expiring_limit => Total,
            remaining => Remaining,
            reset_amount => ResetAmount,
            reset_seconds => ResetSeconds,
            policies => policies(GroupID, Total)
        }}
    ).

policies(Group, Total) ->
    #{
        id => Group,
        concurrency => #{limit => 500},
        sliding_window => #{
            limit => 0,
            window_seconds => 1
        },
        leaky_bucket => #{
            burst => Total,
            tick_ms => 30000,
            tick_reduction => Total
        }
    }.

wait_status(Group, Peer, Pred) ->
    ar_test_await:until(
        throttling_status_reached,
        fun() ->
            case arweave_throttling:status(Group, Peer) of
                {ok, Status} -> Pred(Status);
                _ -> false
            end
        end,
        1000
    ).
