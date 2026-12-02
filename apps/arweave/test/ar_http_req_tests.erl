%%% @doc Tests for the request body read limits of ar_http_req.
-module(ar_http_req_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("arweave/include/ar.hrl").
-include_lib("arweave_config/include/arweave_config.hrl").

%% The logger handler callback of the access log test.
-export([log/2]).

%% The Cowboy handler of test_unread_body_stays_in_the_socket/0.
-export([init/2]).

-define(HTTP_LISTENER, ar_http_iface_listener).

%% The largest socket message of a connection: the upper bound of the socket
%% buffer Cowboy sizes to the traffic of the connection.
-define(MAX_SOCKET_MESSAGE_BYTES, 131072).

-define(GRACE_MS, ?DEFAULT_HTTP_BODY_READ_GRACE_MS).

%% The reserved bytes the requests of one unranked IP address may be waiting
%% for together: ?PEER_UNRECEIVED_BYTES of ar_http_body_budget.
-define(AHEAD, (2 * ?MiB)).

%% The body read is checked at the end of every read period, and the reply
%% needs a moment on top. A cut-off reply must come within this long after the
%% deadline, far below the total limit of
%% ?DEFAULT_HTTP_MAX_BODY_READ_TIME_MS (53 s).
-define(CUT_OFF_SLACK_MS, ?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 3000).

body_read_limits_test_() ->
    Tests = [
        {timeout, 60, fun test_stalled_body_is_cut_off_after_grace/0},
        {timeout, 60, fun test_slow_body_is_cut_off_after_grace/0},
        {timeout, 60, fun test_body_at_min_rate_outlives_grace/0},
        {timeout, 60, fun test_oversized_body_is_rejected_before_reading/0},
        {timeout, 60, fun test_body_over_budget_is_rejected/0},
        {timeout, 60, fun test_declared_body_is_reserved_before_it_arrives/0},
        {timeout, 60, fun test_streamed_body_is_reserved_ahead_of_reads/0},
        {timeout, 60, fun test_streamed_body_over_budget_is_rejected/0},
        {timeout, 60, fun test_small_body_fits_a_small_budget_either_way/0},
        {timeout, 60, fun test_reader_stops_at_the_size_limit/0},
        {timeout, 60, fun test_reader_reserves_what_it_lets_in_and_gets/0},
        {timeout, 60, fun test_reader_takes_what_is_left_of_the_budget/0},
        {timeout, 60, fun test_reader_reads_what_it_holds_without_room/0},
        {timeout, 60, fun test_reader_ends_without_an_answer_from_the_budget/0},
        {timeout, 60, fun test_http2_reader_holds_the_initial_window/0},
        {timeout, 60, fun test_http2_reader_ends_a_stalled_short_window/0},
        {timeout, 60, fun test_declared_body_is_read_within_its_length/0},
        {timeout, 60, fun test_long_declared_body_is_reserved_in_parts/0},
        {timeout, 60, fun test_reader_waits_for_the_bodies_of_its_address/0},
        {timeout, 60,
            fun test_http2_reader_waits_for_the_bodies_of_its_address/0},
        {timeout, 60, fun test_wait_for_the_address_is_not_timed/0},
        {timeout, 60, fun test_wait_for_the_address_is_measured/0},
        {timeout, 60, fun test_read_without_an_answer_is_not_charged/0},
        {timeout, 60, fun test_long_body_is_read_as_it_arrives/0},
        {timeout, 60, fun test_bodies_of_an_address_are_read_together/0},
        {timeout, 60, fun test_http2_long_and_parallel_bodies_are_read/0},
        {timeout, 60, fun test_http2_unread_body_is_reserved/0},
        {timeout, 60, fun test_http2_stream_waits_for_its_address/0},
        {timeout, 60, fun test_reader_stops_with_the_request/0},
        {timeout, 60, fun test_reader_stops_with_a_closed_connection/0},
        {timeout, 60, fun test_reader_stops_with_a_reset_stream/0},
        {timeout, 60, fun test_size_limit_counts_no_chunk_framing/0},
        {timeout, 60, fun test_min_rate_counts_no_chunk_framing/0},
        {timeout, 60, fun test_full_budget_answers_503_on_every_endpoint/0},
        {timeout, 60, fun test_full_budget_503_is_in_the_access_log/0},
        {timeout, 60, fun test_unread_transaction_is_not_ignored/0},
        {timeout, 60, fun test_unqueued_transaction_is_not_ignored/0},
        {timeout, 60, fun test_http2_body_is_reserved/0},
        {timeout, 60, fun test_http2_declared_body_is_reserved_at_once/0},
        {timeout, 60, fun test_http2_body_ends_at_its_declared_length/0},
        {timeout, 60, fun test_http2_windows_follow_the_reads/0},
        {timeout, 60, fun test_http2_stream_sends_within_its_window/0},
        {timeout, 60, fun test_simultaneous_bodies_stay_within_the_budget/0},
        {timeout, 60,
            fun test_simultaneous_http2_bodies_stay_within_the_budget/0},
        {timeout, 60, fun test_unread_body_stays_in_the_socket/0},
        {timeout, 60, fun test_pipelined_body_stays_in_the_socket/0},
        {timeout, 60, fun test_listener_starts_with_the_body_options/0},
        {timeout, 60, fun test_body_budget_reserve/0},
        {timeout, 60, fun test_body_budget_reserve_up_to/0},
        {timeout, 60, fun test_body_budget_reserves_ahead_by_address/0},
        {timeout, 60, fun test_body_budget_counts_declared_lengths/0},
        {timeout, 60, fun test_body_budget_lets_in_initial_bytes/0},
        {timeout, 60, fun test_body_budget_takes_no_negative_amounts/0},
        {timeout, 60, fun test_body_budget_takes_what_it_does_not_hold/0},
        {timeout, 60, fun test_body_budget_answers_in_time/0},
        {timeout, 60, fun test_body_budget_use_is_counted/0}
    ],
    %% Every test starts with nothing counted against its address in the
    %% rate limiter: some leave body timeout charges behind.
    {timeout, 240, {setup, fun ar_test_node:start/0, fun(_) -> ok end,
        {foreach, fun arweave_limiter_sup:reset_all/0, fun(_) -> ok end,
            [fun(_) -> Test end || Test <- Tests]}}}.

%% The limits of the body budget when the options are not set.
automatic_body_budget_limits_test() ->
    Unset = {undefined, undefined, undefined, undefined},
    %% (64 - 12) GiB / 16 = 3.25 GiB, over the upper bound of 2 GiB. A quarter
    %% of 2 GiB is reserved for ranked and trusted peers and an eighth, 256
    %% MiB, for trusted peers, and (2 GiB - 512 MiB) / 24 = 64 MiB.
    ?assertEqual({2 * ?GiB, 512 * ?MiB, 256 * ?MiB, 64 * ?MiB},
        ar_http_body_budget:limits(Unset, 64 * ?GiB, 12 * ?GiB)),
    %% (32 - 12) GiB / 16 = 1280 MiB, a quarter of it is 320 MiB, an eighth
    %% is 160 MiB, and (1280 - 320) MiB / 24 = 40 MiB.
    ?assertEqual({1280 * ?MiB, 320 * ?MiB, 160 * ?MiB, 40 * ?MiB},
        ar_http_body_budget:limits(Unset, 32 * ?GiB, 12 * ?GiB)),
    %% (16 - 14) GiB / 16 = 128 MiB, under the lower bound of 256 MiB. A
    %% quarter of it is 64 MiB, an eighth is 32 MiB, and (256 - 64) MiB / 24
    %% = 8 MiB, under the lower bound of 16 MiB.
    ?assertEqual({256 * ?MiB, 64 * ?MiB, 32 * ?MiB, 16 * ?MiB},
        ar_http_body_budget:limits(Unset, 16 * ?GiB, 14 * ?GiB)),
    %% More expected than there is memory.
    ?assertEqual({256 * ?MiB, 64 * ?MiB, 32 * ?MiB, 16 * ?MiB},
        ar_http_body_budget:limits(Unset, 8 * ?GiB, 14 * ?GiB)),
    %% The memory of the system is not known.
    ?assertEqual({256 * ?MiB, 64 * ?MiB, 32 * ?MiB, 16 * ?MiB},
        ar_http_body_budget:limits(Unset, undefined, 14 * ?GiB)),
    %% Options that are set stay as they are, and the rest follow them:
    %% a quarter of 400 MiB is 100 MiB, an eighth is 50 MiB, and
    %% (400 - 100) MiB / 24 = 12.5 MiB, under the lower bound of 16 MiB.
    ?assertEqual({400 * ?MiB, 100 * ?MiB, 50 * ?MiB, 16 * ?MiB},
        ar_http_body_budget:limits(
            {400 * ?MiB, undefined, undefined, undefined},
            64 * ?GiB, 12 * ?GiB)),
    ?assertEqual({2 * ?GiB, 0, 7 * ?MiB, 5 * ?MiB},
        ar_http_body_budget:limits({undefined, 0, 7 * ?MiB, 5 * ?MiB},
            64 * ?GiB, 12 * ?GiB)),
    %% Either reserve is at most the budget.
    ?assertEqual({400 * ?MiB, 400 * ?MiB, 400 * ?MiB, 16 * ?MiB},
        ar_http_body_budget:limits(
            {400 * ?MiB, 800 * ?MiB, 900 * ?MiB, undefined},
            64 * ?GiB, 12 * ?GiB)).

test_stalled_body_is_cut_off_after_grace() ->
    Charges = body_timeout_charges(),
    {Status, ElapsedMs} = post_tx(100, fun(_Socket) -> ok end),
    ?assertEqual({<<"503">>, cut_off}, {Status, cut_off(ElapsedMs)}),
    %% The address is charged for the body it did not send.
    ?assertEqual(Charges + 1, body_timeout_charges()).

test_slow_body_is_cut_off_after_grace() ->
    %% 10 bytes a second is far below the minimum rate of 32 KiB/s, and the
    %% 100 bytes declared take 10 s, so the client is still sending when it
    %% is cut off.
    {Status, ElapsedMs} = post_tx(100, fun(Socket) ->
        send_in_parts(Socket, binary:copy(<<"a">>, 100), 1, 100)
    end),
    ?assertEqual({<<"503">>, cut_off}, {Status, cut_off(ElapsedMs)}).

test_body_at_min_rate_outlives_grace() ->
    %% 128 KiB a second for 8 s is four times the minimum rate of 32 KiB/s, so
    %% the received bytes keep extending the deadline: 5 s + 1 MiB / 32 KiB/s
    %% = 37 s. The body is not JSON, so the read completes with a 400.
    PartSize = 128 * 1024,
    Parts = 8,
    {Status, ElapsedMs} = post_tx(PartSize * Parts, fun(Socket) ->
        send_in_parts(Socket, binary:copy(<<"a">>, PartSize * Parts), PartSize,
            1000)
    end),
    ?assertEqual(<<"400">>, Status),
    %% The last part goes out after seven 1 s pauses, past the grace period.
    ?assert(ElapsedMs >= (Parts - 1) * 1000, ElapsedMs),
    ?assert(ElapsedMs > ?GRACE_MS, ElapsedMs).

test_oversized_body_is_rejected_before_reading() ->
    %% POST /tx2 accepts up to 15 MiB, so a declared 16 MiB body is refused
    %% before the client sends any of it.
    {Status, ElapsedMs} = post(<<"/tx2">>, 16 * 1024 * 1024,
                               fun(_Socket) -> ok end),
    ?assertEqual(<<"413">>, Status),
    ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs).

test_body_over_budget_is_rejected() ->
    %% A declared 128 KiB body does not fit in a 64 KiB budget. The client
    %% sends none of it and gets the reply at once, not when the grace
    %% period of a stalled body ends.
    with_body_budget(64 * 1024, 0, 0, 64 * 1024, fun() ->
        {Status, ElapsedMs} = post_tx(128 * 1024, fun(_Socket) -> ok end),
        ?assertEqual(<<"503">>, Status),
        ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs)
    end),
    %% The rejected request gave its bytes back, so the next one is read
    %% (and refused as invalid JSON).
    {Status2, _} = post_tx(128 * 1024, fun(Socket) ->
        gen_tcp:send(Socket, binary:copy(<<"a">>, 128 * 1024))
    end),
    ?assertEqual(<<"400">>, Status2).

test_declared_body_is_reserved_before_it_arrives() ->
    Size = 128 * 1024,
    Parent = self(),
    Baseline = ar_http_body_budget:used(),
    %% A budget of 192 KiB holds one body of 128 KiB and not two.
    with_body_budget(192 * 1024, 0, 0, 192 * 1024, fun() ->
        %% The first request declares its body and waits before sending it.
        First = spawn_link(fun() ->
            Parent ! {first_status, post_tx(Size, fun(Socket) ->
                Parent ! {first_sender, self()},
                receive send_body -> ok end,
                gen_tcp:send(Socket, binary:copy(<<"a">>, Size))
            end)}
        end),
        Sender = receive {first_sender, Pid} -> Pid
                 after 5000 -> erlang:error(no_first_sender) end,
        %% The node counts the whole declared body before any of it arrives.
        ok = ar_test_await:until(declared_body_reserved, fun() ->
            ar_http_body_budget:used() == Baseline + Size
        end),
        %% A second request that overlaps the first does not fit, and is
        %% refused before it sends its body.
        {Status, ElapsedMs} = post_tx(Size, fun(_Socket) -> ok end),
        ?assertEqual(<<"503">>, Status),
        ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs),
        ?assertEqual(Baseline + Size, ar_http_body_budget:used()),
        %% The first request is read in full (and refused as invalid JSON).
        Sender ! send_body,
        receive
            {first_status, {FirstStatus, _}} ->
                ?assertEqual(<<"400">>, FirstStatus)
        after 30000 ->
            erlang:error(no_first_status)
        end,
        unlink(First),
        ok = ar_test_await:until(declared_body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end)
    end).

test_streamed_body_is_reserved_ahead_of_reads() ->
    %% A body without a declared length: 1 MiB in eight parts, 300 ms apart.
    PartSize = 128 * 1024,
    Parts = 8,
    Parent = self(),
    Baseline = ar_http_body_budget:used(),
    with_body_budget(4 * ?MiB, 0, 0, 4 * ?MiB, fun() ->
        {Status, _ElapsedMs} = post_chunked(<<"/tx">>, fun(Socket) ->
            Samples = lists:map(
                fun(Part) ->
                    ok = send_chunk(Socket, binary:copy(<<"a">>, PartSize)),
                    timer:sleep(300),
                    {Part * PartSize, ar_http_body_budget:used() - Baseline}
                end,
                lists:seq(1, Parts)),
            Parent ! {samples, Samples},
            send_last_chunk(Socket)
        end),
        %% The body is read in full (and refused as invalid JSON).
        ?assertEqual(<<"400">>, Status),
        Samples = receive {samples, List} -> List
                  after 5000 -> erlang:error(no_samples) end,
        %% The node reserves the first read allowance before it reads any
        %% of the body.
        {_Sent, FirstUsed} = hd(Samples),
        ?assert(FirstUsed >= ?HTTP_BODY_READ_ALLOWANCE_BYTES, Samples),
        %% Besides the bytes it received, it never holds more than two
        %% read allowances for bytes on their way. The 16 bytes on top
        %% cover the byte a read asks for when two allowances are already
        %% out, once per read period of 1 s over the 2.4 s of the body.
        lists:foreach(
            fun({Sent, Used}) ->
                ?assert(Used =< Sent + 2 * ?HTTP_BODY_READ_ALLOWANCE_BYTES + 16,
                    Samples)
            end,
            Samples)
    end),
    ok = ar_test_await:until(streamed_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_streamed_body_over_budget_is_rejected() ->
    %% A budget of 300 KiB holds one read allowance of 256 KiB and not two,
    %% so a body of 512 KiB without a declared length is refused when the
    %% node is about to read its second half.
    PartSize = 128 * 1024,
    Budget = 300 * 1024,
    Baseline = ar_http_body_budget:used(),
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        {Status, _ElapsedMs} = post_chunked(<<"/tx">>, fun(Socket) ->
            lists:foreach(
                fun(_Part) ->
                    _ = send_chunk(Socket, binary:copy(<<"a">>, PartSize)),
                    timer:sleep(300)
                end,
                lists:seq(1, 4)),
            send_last_chunk(Socket)
        end),
        ?assertEqual(<<"503">>, Status)
    end),
    ok = ar_test_await:until(streamed_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_small_body_fits_a_small_budget_either_way() ->
    %% A budget of 64 KiB is below the read allowance of 256 KiB. A body of
    %% 32 KiB fits in it whether its length is declared or not, and is read
    %% in full (and refused as invalid JSON).
    Size = 32 * 1024,
    Budget = 64 * 1024,
    Body = binary:copy(<<"a">>, Size),
    Baseline = ar_http_body_budget:used(),
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        {Status, _} = post_tx(Size, fun(Socket) ->
            gen_tcp:send(Socket, Body)
        end),
        ?assertEqual(<<"400">>, Status),
        ok = ar_test_await:until(declared_body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end),
        {Status2, _} = post_chunked(<<"/tx">>, fun(Socket) ->
            ok = send_chunk(Socket, Body),
            send_last_chunk(Socket)
        end),
        ?assertEqual(<<"400">>, Status2)
    end),
    ok = ar_test_await:until(streamed_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_stops_at_the_size_limit() ->
    Baseline = ar_http_body_budget:used(),
    SizeLimit = 1000,
    %% One byte past the size limit tells an oversized body apart, so it is
    %% what the reader lets in first. The budget holds that and nothing on
    %% top.
    FirstFlow = SizeLimit + 1,
    Budget = Baseline + FirstFlow,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        with_body_read(undefined, SizeLimit, fun(Request) ->
            Read = {Reader, _Ref, Length, Flow} = expect_read(),
            ?assertEqual({FirstFlow, FirstFlow}, {Flow, Length}),
            ?assertEqual(Baseline + FirstFlow, ar_http_body_budget:used()),
            MonitorRef = monitor(process, Reader),
            %% The server returns twice the size limit.
            deliver(Read, binary:copy(<<"a">>, 2 * SizeLimit)),
            ?assertEqual({error, body_size_too_large}, body_result(Request)),
            ?assertEqual(normal, down_reason(MonitorRef, Reader)),
            %% The reader ended without another read, flow or reservation.
            ?assertEqual(no_read, next_read(0)),
            ?assertEqual(Baseline + FirstFlow, ar_http_body_budget:used())
        end)
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_reserves_what_it_lets_in_and_gets() ->
    Baseline = ar_http_body_budget:used(),
    Allowance = ?HTTP_BODY_READ_ALLOWANCE_BYTES,
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    Budget = Baseline + 8 * ?MiB,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        with_body_read(undefined, ?MiB, fun(Request) ->
            Read1 = {_, _, Length1, Flow1} = expect_read(),
            ?assertEqual({Allowance, Allowance, Allowance},
                {Flow1, Length1, Used()}),
            %% The server returns 300,000 bytes, more than the reader let
            %% in. They are reserved before the request process gets them,
            %% and the reader lets in an allowance on top.
            deliver(Read1, binary:copy(<<"a">>, 300000)),
            Read2 = {_, _, Length2, Flow2} = expect_read(),
            ?assertEqual({Allowance, Allowance, 300000 + Allowance},
                {Flow2, Length2, Used()}),
            %% The read period ends with 100 bytes. Less than an allowance,
            %% 100 bytes less, is on its way, so the reader lets in another.
            deliver(Read2, binary:copy(<<"a">>, 100)),
            Read3 = {_, _, Length3, Flow3} = expect_read(),
            ?assertEqual({Allowance, Allowance, 300000 + 2 * Allowance},
                {Flow3, Length3, Used()}),
            %% More than an allowance is on its way now, so the reader lets
            %% in no more and reserves no more.
            deliver(Read3, binary:copy(<<"a">>, 100)),
            Read4 = {_, _, Length4, Flow4} = expect_read(),
            ?assertEqual({0, Allowance, 300000 + 2 * Allowance},
                {Flow4, Length4, Used()}),
            %% The body ends after 10 more bytes: 300,210 in total. What
            %% was reserved for bytes that did not come is given back.
            deliver_last(Read4, 300210, binary:copy(<<"a">>, 10)),
            {ok, Body, _Req} = body_result(Request),
            ?assertEqual(300210, byte_size(Body)),
            ok = ar_test_await:until(unused_bytes_released, fun() ->
                Used() == 300210
            end)
        end)
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_takes_what_is_left_of_the_budget() ->
    Baseline = ar_http_body_budget:used(),
    %% Below the read allowance of 256 KiB.
    Room = 64 * 1024,
    Budget = Baseline + Room,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        %% The reader lets in as much as there is room for, and a body that
        %% ends within it is read.
        with_body_read(undefined, ?MiB, fun(Request) ->
            Read = {_, _, Length, Flow} = expect_read(),
            ?assertEqual({Room, Room}, {Flow, Length}),
            ?assertEqual(Baseline + Room, ar_http_body_budget:used()),
            deliver_last(Read, 1000, binary:copy(<<"a">>, 1000)),
            ?assertMatch({ok, _, _}, body_result(Request))
        end),
        ok = ar_test_await:until(body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end),
        %% A read that returns a byte more than there is room for ends the
        %% request.
        with_body_read(undefined, ?MiB, fun(Request) ->
            Read = expect_read(),
            deliver(Read, binary:copy(<<"a">>, Room + 1)),
            ?assertEqual({'EXIT', body_budget_exhausted},
                body_result(Request)),
            ?assertEqual(Baseline + Room, ar_http_body_budget:used())
        end)
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_reads_what_it_holds_without_room() ->
    Baseline = ar_http_body_budget:used(),
    %% Below the read allowance of 256 KiB.
    Room = 64 * 1024,
    Part = 16 * 1024,
    Later = 1000,
    Budget = Baseline + Room + Later,
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        %% Another request holds 1000 bytes for now.
        Holder = hold_body_bytes(Later, {1, 2, 3, 4}, unranked),
        ?assertEqual(ok, reserve_result(Holder)),
        with_body_read(undefined, ?MiB, fun(Request) ->
            %% The reader takes all the room there is.
            Read1 = {_, _, Length1, Flow1} = expect_read(),
            ?assertEqual({Room, Room, Later + Room},
                {Flow1, Length1, Used()}),
            %% The read period ends with 16 KiB. The budget has no room for
            %% more, and the next read waits for the 48 KiB that are held
            %% and on their way.
            deliver(Read1, binary:copy(<<"a">>, Part)),
            Read2 = {_, _, Length2, Flow2} = expect_read(),
            ?assertEqual({0, Room - Part, Later + Room},
                {Flow2, Length2, Used()}),
            %% The other request ends and the read period ends with
            %% nothing. The reader lets in the 1000 bytes there is room
            %% for now.
            Holder ! release,
            ok = ar_test_await:until(room_made, fun() -> Used() == Room end),
            deliver(Read2, <<>>),
            Read3 = {_, _, Length3, Flow3} = expect_read(),
            ?assertEqual({Later, Room - Part + Later, Room + Later},
                {Flow3, Length3, Used()}),
            %% The body ends after 16 KiB more: 32 KiB in total, within what
            %% the reader reserved first. The rest is given back.
            deliver_last(Read3, 2 * Part, binary:copy(<<"a">>, Part)),
            {ok, Body, _Req} = body_result(Request),
            ?assertEqual(2 * Part, byte_size(Body)),
            ok = ar_test_await:until(unused_bytes_released, fun() ->
                Used() == 2 * Part
            end)
        end),
        ok = ar_test_await:until(body_released, fun() -> Used() == 0 end),
        %% A request with nothing on its way and no room for more ends: it
        %% holds the whole budget, gets all it holds, and the server has
        %% nothing more for it.
        with_body_read(undefined, ?MiB, fun(Request) ->
            Read1 = {_, _, Length1, Flow1} = expect_read(),
            ?assertEqual({Room + Later, Room + Later}, {Flow1, Length1}),
            deliver(Read1, binary:copy(<<"a">>, Room + Later)),
            Read2 = {_, _, Length2, Flow2} = expect_read(),
            ?assertEqual({0, 0, Room + Later}, {Flow2, Length2, Used()}),
            deliver(Read2, <<>>),
            ?assertEqual({'EXIT', body_budget_exhausted},
                body_result(Request))
        end)
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_ends_without_an_answer_from_the_budget() ->
    Baseline = ar_http_body_budget:used(),
    Allowance = ?HTTP_BODY_READ_ALLOWANCE_BYTES,
    Part = 200 * 1024,
    with_body_read(undefined, ?MiB, fun(Request) ->
        %% The reader reserves a read allowance and lets it in.
        Read1 = {_, _, _, Flow1} = expect_read(),
        ?assertEqual({Allowance, Baseline + Allowance},
            {Flow1, ar_http_body_budget:used()}),
        ok = sys:suspend(ar_http_body_budget),
        try
            %% It gets 200 KiB and asks for a further allowance while 56 KiB
            %% are still on their way. The budget does not answer in time,
            %% and the request ends though it holds bytes to read.
            deliver(Read1, binary:copy(<<"a">>, Part)),
            ?assertEqual({'EXIT', body_budget_exhausted},
                body_result(Request))
        after
            ok = sys:resume(ar_http_body_budget)
        end
    end),
    %% What the budget reserves once it answers goes with the request.
    ok = ar_test_await:until(late_reservation_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_reader_holds_the_initial_window() ->
    Baseline = ar_http_body_budget:used(),
    Allowance = ?HTTP_BODY_READ_ALLOWANCE_BYTES,
    %% A client may send as much on a new HTTP/2 stream before the request
    %% asks for its body.
    Window = 65535,
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    Released = fun() ->
        ok = ar_test_await:until(body_released, fun() -> Used() == 0 end)
    end,
    %% A declared body within the window is let in already.
    with_body_read('HTTP/2', 1000, 2000, fun(Request) ->
        Read = {_, _, Length, Flow} = expect_read(),
        ?assertEqual({0, 1000, 1000}, {Flow, Length, Used()}),
        deliver_last(Read, 1000, binary:copy(<<"a">>, 1000)),
        ?assertMatch({ok, _, _}, body_result(Request))
    end),
    Released(),
    %% The reader lets in what a longer one has past the window.
    with_body_read('HTTP/2', 100000, ?MiB, fun(Request) ->
        Read = {_, _, Length, Flow} = expect_read(),
        ?assertEqual({100000 - Window, 100000, 100000},
            {Flow, Length, Used()}),
        deliver_last(Read, 100000, binary:copy(<<"a">>, 100000)),
        ?assertMatch({ok, _, _}, body_result(Request))
    end),
    Released(),
    %% A body without a declared length holds the window from the start
    %% and a read allowance on top.
    with_body_read('HTTP/2', undefined, ?MiB, fun(Request) ->
        Read = {_, _, Length, Flow} = expect_read(),
        ?assertEqual({Allowance, Allowance, Window + Allowance},
            {Flow, Length, Used()}),
        deliver_last(Read, 500, binary:copy(<<"a">>, 500)),
        ?assertMatch({ok, _, _}, body_result(Request)),
        ok = ar_test_await:until(unused_bytes_released, fun() ->
            Used() == 500
        end)
    end),
    Released(),
    %% One with a size limit below the window holds the limit and a byte,
    %% and the reader lets in no more.
    with_body_read('HTTP/2', undefined, 1000, fun(Request) ->
        Read = {_, _, Length, Flow} = expect_read(),
        ?assertEqual({0, 1001, 1001}, {Flow, Length, Used()}),
        deliver(Read, binary:copy(<<"a">>, 2000)),
        ?assertEqual({error, body_size_too_large}, body_result(Request))
    end),
    Released(),
    %% A budget without room for the window refuses the request before
    %% any read.
    Budget = Baseline + 1000,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        Request = start_body_read('HTTP/2', undefined, ?MiB),
        ?assertEqual({'EXIT', body_budget_exhausted}, body_result(Request)),
        ?assertEqual(no_read, next_read(0)),
        Request ! release
    end),
    Released().

test_http2_reader_ends_a_stalled_short_window() ->
    Baseline = ar_http_body_budget:used(),
    Allowance = ?HTTP_BODY_READ_ALLOWANCE_BYTES,
    Window = 65535,
    %% A client with more to send may wait for a window of a full frame.
    Frame = 16384,
    %% The size limit leaves 1000 bytes after the window and an allowance.
    SizeLimit = Window + Allowance + 999,
    with_body_read('HTTP/2', undefined, SizeLimit, fun(Request) ->
        Read1 = {_, _, Length1, Flow1} = expect_read(),
        ?assertEqual({Allowance, Allowance}, {Flow1, Length1}),
        deliver(Read1, binary:copy(<<"a">>, Allowance)),
        %% The reader lets in a frame for them, which a client with a
        %% longer body uses, and the read ends at the limit.
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({Frame, Window + Frame}, {Flow2, Length2}),
        deliver(Read2, binary:copy(<<"a">>, Window + Frame)),
        ?assertEqual({error, body_size_too_large}, body_result(Request))
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end),
    %% The budget has room for 1000 bytes past the window, and the reader
    %% lets them in. A body that ends within them is read.
    Budget = Baseline + Window + 1000,
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        with_body_read('HTTP/2', undefined, ?MiB, fun(Request) ->
            Read1 = {_, _, Length1, Flow1} = expect_read(),
            ?assertEqual({1000, Window + 1000}, {Flow1, Length1}),
            deliver_last(Read1, Window + 1,
                binary:copy(<<"a">>, Window + 1)),
            ?assertMatch({ok, _, _}, body_result(Request))
        end),
        ok = ar_test_await:until(body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end),
        %% A client with more than that to send may wait for a larger
        %% window. A read period that brings nothing ends the request: the
        %% budget has no more for it.
        with_body_read('HTTP/2', undefined, ?MiB, fun(Request) ->
            Read1 = expect_read(),
            deliver(Read1, binary:copy(<<"a">>, Window)),
            Read2 = {_, _, Length2, Flow2} = expect_read(),
            ?assertEqual({0, 1000}, {Flow2, Length2}),
            deliver(Read2, <<>>),
            ?assertEqual({'EXIT', body_budget_exhausted},
                body_result(Request))
        end)
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_declared_body_is_read_within_its_length() ->
    Baseline = ar_http_body_budget:used(),
    with_body_read(1000, 2000, fun(Request) ->
        %% The declared 1000 bytes are reserved once, and the reader lets
        %% in all of them.
        Read1 = {_, _, Length1, Flow1} = expect_read(),
        ?assertEqual({1000, 1000, Baseline + 1000},
            {Flow1, Length1, ar_http_body_budget:used()}),
        %% The read period ends with 400 bytes. The next read waits for
        %% the other 600 and lets in nothing new.
        deliver(Read1, binary:copy(<<"a">>, 400)),
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({0, 600, Baseline + 1000},
            {Flow2, Length2, ar_http_body_budget:used()}),
        deliver_last(Read2, 1000, binary:copy(<<"a">>, 600)),
        {ok, Body, _Req} = body_result(Request),
        ?assertEqual(1000, byte_size(Body)),
        ?assertEqual(Baseline + 1000, ar_http_body_budget:used())
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_long_declared_body_is_reserved_in_parts() ->
    Baseline = ar_http_body_budget:used(),
    Allowance = ?HTTP_BODY_READ_ALLOWANCE_BYTES,
    Size = 5 * ?MiB,
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    with_body_read(Size, 8 * ?MiB, fun(Request) ->
        %% The reader reserves as much of the body as its address may wait
        %% for and lets it in. A read takes an allowance at most.
        Read1 = {_, _, Length1, Flow1} = expect_read(),
        ?assertEqual({?AHEAD, Allowance, ?AHEAD}, {Flow1, Length1, Used()}),
        %% An allowance arrives, and the reader reserves and lets in as
        %% much again.
        deliver(Read1, binary:copy(<<"a">>, Allowance)),
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({Allowance, Allowance, ?AHEAD + Allowance},
            {Flow2, Length2, Used()}),
        %% A read period ends with nothing, and the reader lets in no more.
        deliver(Read2, <<>>),
        Read3 = {_, _, Length3, Flow3} = expect_read(),
        ?assertEqual({0, Allowance, ?AHEAD + Allowance},
            {Flow3, Length3, Used()}),
        %% All that was on its way arrives: 2.25 MiB of the body so far.
        %% The reader lets in 2 MiB of the 2.75 MiB that are left.
        deliver(Read3, binary:copy(<<"a">>, ?AHEAD)),
        Read4 = {_, _, Length4, Flow4} = expect_read(),
        ?assertEqual({?AHEAD, Allowance, 2 * ?AHEAD + Allowance},
            {Flow4, Length4, Used()}),
        %% They arrive, and the reader lets in the last 0.75 MiB.
        deliver(Read4, binary:copy(<<"a">>, ?AHEAD)),
        Rest = Size - 2 * ?AHEAD - Allowance,
        Read5 = {_, _, Length5, Flow5} = expect_read(),
        ?assertEqual({Rest, Allowance, Size}, {Flow5, Length5, Used()}),
        deliver_last(Read5, Size, binary:copy(<<"a">>, Rest)),
        {ok, Body, _Req} = body_result(Request),
        ?assertEqual({Size, Size}, {byte_size(Body), Used()})
    end),
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_waits_for_the_bodies_of_its_address() ->
    Baseline = ar_http_body_budget:used(),
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    %% Another request of the address has reserved all the address may wait
    %% for and has received none of it. The requests here have no address.
    Other = start_request(),
    ?assertEqual(ok,
        ar_http_body_budget:reserve(Other, ?AHEAD, undefined, unranked)),
    with_body_read(1000, 2000, fun(Request) ->
        %% The reader has nothing to let in and takes what the server has.
        Read1 = {_, _, Length1, Flow1} = expect_read(),
        ?assertEqual({0, 0, ?AHEAD}, {Flow1, Length1, Used()}),
        deliver(Read1, <<>>),
        %% It asks again after a pause, and the request goes on.
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({0, 0, ?AHEAD}, {Flow2, Length2, Used()}),
        %% The other request receives its bytes, and the reader lets in
        %% the body.
        ok = ar_http_body_budget:received(Other, ?AHEAD),
        deliver(Read2, <<>>),
        Read3 = {_, _, Length3, Flow3} = expect_read(),
        ?assertEqual({1000, 1000, ?AHEAD + 1000}, {Flow3, Length3, Used()}),
        deliver_last(Read3, 1000, binary:copy(<<"a">>, 1000)),
        ?assertMatch({ok, _, _}, body_result(Request))
    end),
    Other ! release,
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_reader_waits_for_the_bodies_of_its_address() ->
    Baseline = ar_http_body_budget:used(),
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    Window = 65535,
    %% A client with more to send may wait for a window of a full frame, so
    %% it may leave a byte less of its window unused.
    Frame = 16384,
    Size = 200000,
    %% Another request of the address has reserved all the address may wait
    %% for and has received none of it.
    Other = start_request(),
    ?assertEqual(ok,
        ar_http_body_budget:reserve(Other, ?AHEAD, undefined, unranked)),
    with_body_read('HTTP/2', Size, ?MiB, fun(Request) ->
        %% The stream has its window, and the reader lets in no more. The
        %% read waits for what the client is sure to send into the window.
        Read1 = {_, _, Length1, Flow1} = expect_read(),
        ?assertEqual({0, Window - Frame + 1, ?AHEAD + Window},
            {Flow1, Length1, Used()}),
        %% That arrives. The client may send no more, so the reader takes
        %% what the server has and asks again after a pause.
        deliver(Read1, binary:copy(<<"a">>, Length1)),
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({0, 0, ?AHEAD + Window}, {Flow2, Length2, Used()}),
        deliver(Read2, <<>>),
        Read3 = {_, _, Length3, Flow3} = expect_read(),
        ?assertEqual({0, 0}, {Flow3, Length3}),
        %% The other request receives its bytes, and the reader lets in
        %% the rest of the body.
        ok = ar_http_body_budget:received(Other, ?AHEAD),
        deliver(Read3, <<>>),
        Read4 = {_, _, Length4, Flow4} = expect_read(),
        ?assertEqual({Size - Window, Size - Length1, ?AHEAD + Size},
            {Flow4, Length4, Used()}),
        deliver_last(Read4, Size, binary:copy(<<"a">>, Size - Length1)),
        ?assertMatch({ok, _, _}, body_result(Request))
    end),
    Other ! release,
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_wait_for_the_address_is_not_timed() ->
    Charges = body_timeout_charges(),
    %% Longer than the grace period, with time for the reply after it.
    WaitMs = ?GRACE_MS + 1500,
    %% Too long for the socket message a request gets before it asks.
    Size = ?AHEAD,
    %% Another request of the address holds all the address may wait for.
    Holder = hold_body_bytes(?AHEAD, {127, 0, 0, 1}, unranked),
    ?assertEqual(ok, reserve_result(Holder)),
    {Status, ElapsedMs} = post_tx(Size, fun(Socket) ->
        ok = gen_tcp:send(Socket, binary:copy(<<"a">>, Size)),
        timer:sleep(WaitMs),
        Holder ! release
    end),
    %% The node read the body once the address might wait for more, and
    %% took the time before that for no slowness of the client.
    ?assertEqual(<<"400">>, Status),
    ?assert(ElapsedMs >= WaitMs),
    ?assertEqual(Charges, body_timeout_charges()).

test_wait_for_the_address_is_measured() ->
    Baseline = ar_http_body_budget:used(),
    %% Another request of the address has reserved all the address may wait
    %% for and has received none of it. The requests here have no address.
    Other = start_request(),
    ?assertEqual(ok,
        ar_http_body_budget:reserve(Other, ?AHEAD, undefined, unranked)),
    with_body_read(1000, 2000, fun(Request) ->
        %% The reader has nothing to let in and asks again and again. The
        %% server answers every time after half a second, far longer than
        %% the reader pauses for, and in all the node takes 3 s longer
        %% than the grace period.
        Deadline = erlang:monotonic_time(millisecond) + ?GRACE_MS + 3000,
        Read1 = answer_late_until(Deadline, 500, expect_read()),
        %% The other request receives its bytes, and the reader lets in
        %% the body.
        ok = ar_http_body_budget:received(Other, ?AHEAD),
        deliver(Read1, <<>>),
        Read2 = {_, _, Length2, Flow2} = expect_read(),
        ?assertEqual({1000, 1000}, {Flow2, Length2}),
        %% A part of the body arrives, which is when the request checks the
        %% rate of the body. None of the time above counts for it.
        deliver(Read2, binary:copy(<<"a">>, 500)),
        Read3 = expect_read(),
        deliver_last(Read3, 1000, binary:copy(<<"a">>, 500)),
        ?assertMatch({ok, _, _}, body_result(Request))
    end),
    Other ! release,
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

%% @doc Answer the Read of a reader that has nothing to let in, and every
%% read after it, with no data after DelayMs, until the time Deadline in
%% milliseconds, and return the read that is due then.
answer_late_until(Deadline, DelayMs, Read) ->
    case erlang:monotonic_time(millisecond) >= Deadline of
        true ->
            Read;
        false ->
            timer:sleep(DelayMs),
            deliver(Read, <<>>),
            answer_late_until(Deadline, DelayMs, expect_read())
    end.

test_read_without_an_answer_is_not_charged() ->
    Charges = body_timeout_charges(),
    Baseline = ar_http_body_budget:used(),
    {Status, ElapsedMs} = post_tx(1000, fun(Socket) ->
        ok = gen_tcp:send(Socket, binary:copy(<<"a">>, 500)),
        %% The request has reserved its body, so it is reading it.
        ok = ar_test_await:until(body_reserved, fun() ->
            ar_http_body_budget:used() == Baseline + 1000
        end),
        %% The connection processes answer no read for longer than a read
        %% waits for its answer, a second after its period.
        Connections = ranch:procs(?HTTP_LISTENER, connections),
        [ok = sys:suspend(Connection) || Connection <- Connections],
        try
            timer:sleep(?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 1500)
        after
            [ok = sys:resume(Connection) || Connection <- Connections]
        end
    end),
    %% The request ends before the grace period does, and the address is
    %% not charged: its client was not what the node waited for.
    ?assertEqual(<<"503">>, Status),
    ?assert(ElapsedMs < ?GRACE_MS),
    ?assertEqual(Charges, body_timeout_charges()).

test_long_body_is_read_as_it_arrives() ->
    %% POST /tx accepts up to 15 MiB.
    Size = 12 * ?MiB,
    Test = self(),
    Baseline = ar_http_body_budget:used(),
    Client = spawn_link(fun() ->
        Test ! {status, post_tx(Size, fun(Socket) ->
            Test ! {sender, self()},
            receive send_body -> ok end,
            gen_tcp:send(Socket, binary:copy(<<"a">>, Size))
        end)}
    end),
    Sender = receive {sender, Pid} -> Pid
             after 5000 -> erlang:error(no_sender) end,
    %% Before any of the body arrives the node has reserved as much of it
    %% as the address may wait for.
    ok = ar_test_await:until(long_body_reserved_ahead, fun() ->
        ar_http_body_budget:used() == Baseline + ?AHEAD
    end),
    Sampler = spawn_link(fun() -> sample_peaks(0, 0) end),
    Sampler ! start,
    Start = erlang:monotonic_time(millisecond),
    Sender ! send_body,
    %% The body is read in full (and refused as invalid JSON), in far less
    %% time than the grace period of a body that does not come.
    receive
        {status, {Status, _}} ->
            ?assertEqual(<<"400">>, Status)
    after 30000 ->
        erlang:error(no_status)
    end,
    ElapsedMs = erlang:monotonic_time(millisecond) - Start,
    ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs),
    {MaxUsed, _MaxBinary} = take_peaks(Sampler),
    ?assert(MaxUsed =< Baseline + Size, MaxUsed),
    unlink(Client),
    ok = ar_test_await:until(long_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_bodies_of_an_address_are_read_together() ->
    %% 32 clients at one address post 320 KiB each at the same moment, in
    %% eight parts 100 ms apart: 10 MiB together, five times what the
    %% address may wait for. Every body is read in full (and refused as
    %% invalid JSON).
    Clients = 32,
    Size = 320 * 1024,
    Parts = 8,
    Body = binary:copy(<<"a">>, Size),
    Test = self(),
    Baseline = ar_http_body_budget:used(),
    Pids = [spawn_link(fun() ->
        receive send -> ok end,
        Test ! {status, self(), post_tx(Size, fun(Socket) ->
            send_in_parts(Socket, Body, Size div Parts, 100)
        end)}
    end) || _ <- lists:seq(1, Clients)],
    Start = erlang:monotonic_time(millisecond),
    [Pid ! send || Pid <- Pids],
    Statuses = [receive {status, Pid, {Status, _}} -> Status
                after 30000 -> erlang:error(no_status)
                end || Pid <- Pids],
    ElapsedMs = erlang:monotonic_time(millisecond) - Start,
    ?assertEqual([<<"400">>], lists:usort(Statuses)),
    %% The last parts go out after seven pauses of 100 ms, and the replies
    %% follow well within the grace period.
    ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs),
    ok = ar_test_await:until(bodies_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_long_and_parallel_bodies_are_read() ->
    %% The bodies of the two tests above over one HTTP/2 connection: 12 MiB
    %% on one stream, then 320 KiB on each of 32 streams at once. Every body
    %% is read in full (and refused as invalid JSON).
    LongSize = 12 * ?MiB,
    Streams = 32,
    Size = 320 * 1024,
    Baseline = ar_http_body_budget:used(),
    Connection = http2_connect(),
    try
        Start = erlang:monotonic_time(millisecond),
        Long = http2_post_declared(Connection, LongSize),
        ok = gun:data(Connection, Long, fin,
            binary:copy(<<"a">>, LongSize)),
        ?assertEqual(400, http2_status(Connection, Long)),
        Body = binary:copy(<<"a">>, Size),
        StreamRefs = [begin
            StreamRef = http2_post_declared(Connection, Size),
            ok = gun:data(Connection, StreamRef, fin, Body),
            StreamRef
        end || _ <- lists:seq(1, Streams)],
        ?assertEqual([400], lists:usort(
            [http2_status(Connection, StreamRef) || StreamRef <- StreamRefs])),
        ElapsedMs = erlang:monotonic_time(millisecond) - Start,
        ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs)
    after
        gun:close(Connection),
        flush_gun()
    end,
    ok = ar_test_await:until(http2_bodies_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_unread_body_is_reserved() ->
    %% GET /tx/{id} waits for the transaction semaphore and reads no body.
    %% Here the wait lasts until the test ends it, and the node answers 503
    %% then.
    Window = 65535,
    Test = self(),
    Baseline = ar_http_body_budget:used(),
    Path = iolist_to_binary(["/tx/",
        arweave_lib_util:encode(crypto:strong_rand_bytes(32))]),
    Mock = {ar_semaphore, acquire, fun
        (get_tx, _Timeout) ->
            Test ! {waiting, self()},
            receive go_on -> {error, timeout} end;
        (Name, Timeout) ->
            meck:passthrough([Name, Timeout])
    end},
    Waiting = fun() ->
        receive {waiting, Pid} -> Pid
        after 5000 -> erlang:error(no_handler)
        end
    end,
    ar_test_node:run_with_mocked([main], [Mock], fun() ->
        Client = h2_connect(),
        #{ socket := Socket } = Client,
        try
            %% A stream sends the window it starts with in the packet of
            %% its headers and declares no length. The node has reserved
            %% the window when the handler runs.
            Client2 = h2_request(Client, 1, <<"GET">>, Path, undefined,
                binary:copy(<<"a">>, Window)),
            Handler1 = Waiting(),
            ?assertEqual(Baseline + Window, ar_http_body_budget:used()),
            %% A stream that declares 1000 bytes may send no more, and
            %% the node reserves as many.
            Client3 = h2_request(Client2, 3, <<"GET">>, Path, 1000, <<>>),
            Handler2 = Waiting(),
            ?assertEqual(Baseline + Window + 1000,
                ar_http_body_budget:used()),
            %% The budget has no room for the window of another stream.
            %% The node refuses it at once, and no handler runs for it.
            Budget = Baseline + Window + 1000,
            Client5 = with_body_budget(Budget, 0, 0, Budget, fun() ->
                Client4 = h2_request(Client3, 5, <<"GET">>, Path,
                    undefined, <<>>),
                h2_receive_status(Client4, 5)
            end),
            ?assertEqual(503, h2_status(Client5, 5)),
            ?assertEqual(no_handler,
                receive {waiting, _} -> handler after 0 -> no_handler end),
            Handler1 ! go_on,
            Handler2 ! go_on,
            Client6 = h2_receive_status(h2_receive_status(Client5, 1), 3),
            ?assertEqual({503, 503},
                {h2_status(Client6, 1), h2_status(Client6, 3)})
        after
            gen_tcp:close(Socket)
        end
    end),
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_stops_with_the_request() ->
    %% The request process ends while the reader waits for the server. The
    %% reader is linked to it, so it ends for the same reason and holds no
    %% part of the body any longer.
    with_body_read(1000, 1000, fun(Request) ->
        {Reader, _Ref, 1000, 1000} = expect_read(),
        MonitorRef = monitor(process, Reader),
        exit(Request, shutdown),
        ?assertEqual(shutdown, down_reason(MonitorRef, Reader))
    end).

test_reader_stops_with_a_closed_connection() ->
    %% The client declares 1 MiB, sends a quarter of it and closes the
    %% connection.
    Size = ?MiB,
    Baseline = ar_http_body_budget:used(),
    {_, _, _, _, Port} = ar_test_node:peer_ip(main),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, false}]),
    ok = gen_tcp:send(Socket, [
        "POST /tx HTTP/1.1\r\n",
        "host: 127.0.0.1:", integer_to_list(Port), "\r\n",
        "x-network: ", ?NETWORK_NAME, "\r\n",
        "content-length: ", integer_to_list(Size), "\r\n\r\n",
        binary:copy(<<"a">>, Size div 4)]),
    Reader = await_body_reader(),
    ?assertEqual(Baseline + Size, ar_http_body_budget:used()),
    MonitorRef = monitor(process, Reader),
    ok = gen_tcp:close(Socket),
    %% The server stops the request process with shutdown.
    ?assertEqual(shutdown, down_reason(MonitorRef, Reader)),
    ok = ar_test_await:until(closed_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_reader_stops_with_a_reset_stream() ->
    %% The client sends a quarter of a megabyte over HTTP/2 and resets the
    %% stream. The connection stays open.
    Baseline = ar_http_body_budget:used(),
    Connection = http2_connect(),
    try
        StreamRef = gun:post(Connection, "/tx",
            [{<<"x-network">>, ?NETWORK_NAME}]),
        ok = gun:data(Connection, StreamRef, nofin,
            binary:copy(<<"a">>, ?MiB div 4)),
        Reader = await_body_reader(),
        MonitorRef = monitor(process, Reader),
        ok = gun:cancel(Connection, StreamRef),
        ?assertEqual(shutdown, down_reason(MonitorRef, Reader)),
        ok = ar_test_await:until(reset_body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end)
    after
        gun:close(Connection),
        flush_gun()
    end.

%% @doc Return the process that reads a request body for the node, once
%% there is exactly one.
await_body_reader() ->
    ok = ar_test_await:until(body_reader, fun() ->
        case [Pid || Pid <- processes(),
                process_info(Pid, current_function)
                    == {current_function, {cowboy_req, read_body, 2}}] of
            [Reader] ->
                put(body_reader, Reader),
                true;
            _ ->
                false
        end
    end),
    get(body_reader).

down_reason(MonitorRef, Pid) ->
    receive {'DOWN', MonitorRef, process, Pid, Reason} -> Reason
    after 5000 -> erlang:error(still_running)
    end.

test_size_limit_counts_no_chunk_framing() ->
    %% GET /recent_hash_list_diff takes a body of up to 2400 bytes. 200 bytes
    %% come one per chunk, 107 bytes on the wire each: 21,400 bytes. Only
    %% the 200 count, so the node reads the body (and refuses it as no hash
    %% list).
    {Status, _} = get_chunked(<<"/recent_hash_list_diff">>, fun(Socket) ->
        gen_tcp:send(Socket, one_byte_chunks(binary:copy(<<"a">>, 200))),
        send_last_chunk(Socket)
    end),
    ?assertEqual(<<"400">>, Status),
    %% One byte over the limit sent the same way is too large.
    {Over, _} = get_chunked(<<"/recent_hash_list_diff">>, fun(Socket) ->
        gen_tcp:send(Socket, one_byte_chunks(binary:copy(<<"a">>, 2401))),
        send_last_chunk(Socket)
    end),
    ?assertEqual(<<"413">>, Over).

test_min_rate_counts_no_chunk_framing() ->
    %% Every 100 ms the client sends 100 bytes one per chunk, 107 bytes on
    %% the wire each: 107 KB a second, above the minimum rate of 32 KiB/s,
    %% for 1000 bytes of body a second, far below it. 100 rounds take 10 s,
    %% so the client is still sending when it is cut off.
    Round = one_byte_chunks(binary:copy(<<"a">>, 100)),
    {Status, ElapsedMs} = post_chunked(<<"/tx">>, fun(Socket) ->
        send_rounds(Socket, Round, 100, 100)
    end),
    ?assertEqual({<<"503">>, cut_off}, {Status, cut_off(ElapsedMs)}).

%% @doc Return Data framed as one chunk per byte, every chunk with an
%% extension of 100 bytes: 107 bytes on the wire for a byte of the body. The
%% server skips an extension of up to 128 bytes.
one_byte_chunks(Data) ->
    Extension = lists:duplicate(100, $x),
    [["1;", Extension, "\r\n", Byte, "\r\n"] || <<Byte>> <= Data].

send_rounds(_Socket, _Round, 0, _IntervalMs) ->
    ok;
send_rounds(Socket, Round, Rounds, IntervalMs) ->
    case gen_tcp:send(Socket, Round) of
        ok ->
            timer:sleep(IntervalMs),
            send_rounds(Socket, Round, Rounds - 1, IntervalMs);
        {error, _} ->
            ok
    end.

test_full_budget_answers_503_on_every_endpoint() ->
    %% A pool server reads the body of an authenticated partial solution
    %% the way POST /tx reads its body, so with the budget full both get
    %% the same answer.
    Secret = <<"secret">>,
    Settings = #{ [pool, is_server] => true, [internal_api_secret] => Secret },
    Previous = maps:map(fun(Key, _) -> arweave_config:get(Key) end, Settings),
    ok = arweave_config:internal_force_config(Settings),
    try
        with_body_budget(64 * 1024, 0, 0, 64 * 1024, fun() ->
            {Status, _} = request(<<"/partial_solution">>,
                ["x-internal-api-secret: ", Secret, "\r\n",
                 "content-length: ", integer_to_list(128 * 1024), "\r\n"],
                fun(_Socket) -> ok end),
            ?assertEqual(<<"503">>, Status),
            Reply = reply_head(<<"/tx">>,
                ["content-length: ", integer_to_list(128 * 1024), "\r\n"],
                fun(_Socket) -> ok end),
            ?assertMatch(<<"HTTP/1.1 503", _/binary>>, Reply),
            %% The reply has the headers of every other reply of the node.
            ?assertNotEqual(nomatch, binary:match(Reply,
                <<"access-control-allow-origin: *\r\n">>))
        end)
    after
        ok = arweave_config:internal_force_config(Previous)
    end.

test_unread_transaction_is_not_ignored() ->
    %% A sender names the transaction in a header, and the node ignores
    %% other copies of it while it reads the body. A body the node does
    %% not get in full leaves the next copy to be read: the node refuses it
    %% as no transaction and does not answer 208.
    Copy = <<"not a transaction">>,
    PostCopy =
        fun(TXID) ->
            {Status, _} = request(<<"/tx">>, tx_id_headers(TXID,
                    byte_size(Copy)),
                fun(Socket) -> gen_tcp:send(Socket, Copy) end),
            Status
        end,
    %% The budget has no room for the body.
    TXID1 = crypto:strong_rand_bytes(32),
    with_body_budget(64 * 1024, 0, 0, 64 * 1024, fun() ->
        ?assertMatch({<<"503">>, _}, request(<<"/tx">>,
            tx_id_headers(TXID1, 128 * 1024), fun(_Socket) -> ok end))
    end),
    ?assertEqual(<<"400">>, PostCopy(TXID1)),
    %% The body does not come.
    TXID2 = crypto:strong_rand_bytes(32),
    ?assertMatch({<<"503">>, _}, request(<<"/tx">>,
        tx_id_headers(TXID2, 100), fun(_Socket) -> ok end)),
    ?assertEqual(<<"400">>, PostCopy(TXID2)).

test_unqueued_transaction_is_not_ignored() ->
    %% The node reads a transaction and has no room for it in the queue of
    %% the transaction semaphore. It answers 503 and reads the next copy:
    %% the wallet has no funds, so the node refuses it and does not answer
    %% 208.
    TX = ar_test_node:sign_tx(main, ar_wallet:new(), #{}),
    Body = ar_serialize:tx_to_binary(TX),
    Post =
        fun() ->
            {Status, _} = request(<<"/tx2">>,
                tx_id_headers(TX#tx.id, byte_size(Body)),
                fun(Socket) -> gen_tcp:send(Socket, Body) end),
            Status
        end,
    Mock = {ar_semaphore, acquire, fun
        (post_tx, _Timeout) -> {error, queue_full};
        (Name, Timeout) -> meck:passthrough([Name, Timeout])
    end},
    ar_test_node:run_with_mocked([main], [Mock], fun() ->
        ?assertEqual(<<"503">>, Post())
    end),
    ?assertEqual(<<"400">>, Post()).

tx_id_headers(TXID, ContentLength) ->
    ["arweave-tx-id: ", arweave_lib_util:encode(TXID), "\r\n",
     "content-length: ", integer_to_list(ContentLength), "\r\n"].

test_full_budget_503_is_in_the_access_log() ->
    %% This module stands in for the access log handler.
    ?assertNot(ar_logger:is_started(arweave_http_api)),
    ok = logger:add_handler(arweave_http_api, ?MODULE,
        #{ level => info, config => #{ pid => self() } }),
    try
        with_body_budget(64 * 1024, 0, 0, 64 * 1024, fun() ->
            {Status, _} = post_tx(128 * 1024, fun(_Socket) -> ok end),
            ?assertEqual(<<"503">>, Status)
        end),
        %% The request is logged once, before its reply is sent.
        ?assertMatch(
            [#{ code := "503", method := "POST", path := "/tx",
                duration := Duration }] when is_integer(Duration),
            access_log_entries())
    after
        ok = logger:remove_handler(arweave_http_api)
    end.

test_http2_body_is_reserved() ->
    %% An HTTP/2 request body has no declared length here, so the node
    %% reserves it read by read, as it does over HTTP/1.1.
    Size = 128 * 1024,
    Budget = 64 * 1024,
    Baseline = ar_http_body_budget:used(),
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        ?assertEqual(503, http2_post_tx(Size))
    end),
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end),
    %% With room for it the body is read in full (and refused as invalid
    %% JSON).
    ?assertEqual(400, http2_post_tx(Size)),
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end),
    %% The budget has room for one byte past the window a stream starts
    %% with, and the node lets it in. A client with more to send may not
    %% send into a window of one byte. The node refuses the request for
    %% the budget after a read period without it, well before the grace
    %% period ends.
    Window = 65535,
    Client = h2_connect(),
    #{ socket := Socket } = Client,
    try
        with_body_budget(Baseline + Window + 1, 0, 0, Baseline + Window + 1,
            fun() ->
                Start = erlang:monotonic_time(millisecond),
                Client2 = h2_post(Client, 1, undefined,
                    binary:copy(<<"a">>, Window)),
                Client3 = h2_receive_status(Client2, 1),
                ElapsedMs = erlang:monotonic_time(millisecond) - Start,
                ?assertEqual({503, Window + 1},
                    {h2_status(Client3, 1), h2_granted(Client3, 1)}),
                ?assert(ElapsedMs < ?GRACE_MS, ElapsedMs),
                ok = ar_test_await:until(http2_body_released, fun() ->
                    ar_http_body_budget:used() == Baseline
                end),
                %% A body that ends with that byte is read in full (and
                %% refused as invalid JSON).
                Client4 = h2_post(Client3, 3, undefined,
                    binary:copy(<<"a">>, Window)),
                Client5 = h2_receive_until(Client4, fun(Current) ->
                    h2_granted(Current, 3) > Window
                end),
                Client6 = h2_receive_status(
                    h2_send(Client5, 3, fin, <<"a">>), 3),
                ?assertEqual(400, h2_status(Client6, 3))
            end)
    after
        gen_tcp:close(Socket)
    end,
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

%% @doc POST Size bytes to /tx over HTTP/2 and return the reply status.
http2_post_tx(Size) ->
    Connection = http2_connect(),
    try
        StreamRef = gun:post(Connection, "/tx",
            [{<<"x-network">>, ?NETWORK_NAME}]),
        ok = gun:data(Connection, StreamRef, fin, binary:copy(<<"a">>, Size)),
        http2_status(Connection, StreamRef)
    after
        gun:close(Connection),
        flush_gun()
    end.

http2_connect() ->
    {_, _, _, _, Port} = ar_test_node:peer_ip(main),
    {ok, Connection} = gun:open("127.0.0.1", Port,
        #{ protocols => [http2], retry => 0 }),
    {ok, http2} = gun:await_up(Connection, 5000),
    Connection.

%% @doc Open a stream that posts a body of the declared Length to /tx and
%% return it. The body follows with gun:data/4.
http2_post_declared(Connection, Length) ->
    gun:post(Connection, "/tx",
        [{<<"x-network">>, ?NETWORK_NAME},
         {<<"content-length">>, integer_to_binary(Length)}]).

http2_status(Connection, StreamRef) ->
    {response, _IsFin, Status, _Headers} =
        gun:await(Connection, StreamRef, 30000),
    Status.

%% @doc Drop what the HTTP/2 client left in the mailbox of the test.
flush_gun() ->
    receive
        {gun_response, _, _, _, _, _} -> flush_gun();
        {gun_data, _, _, _, _} -> flush_gun();
        {gun_error, _, _, _} -> flush_gun();
        {gun_error, _, _} -> flush_gun();
        {gun_down, _, _, _, _} -> flush_gun()
    after 0 ->
        ok
    end.

test_http2_declared_body_is_reserved_at_once() ->
    Size = 128 * 1024,
    Baseline = ar_http_body_budget:used(),
    Connection = http2_connect(),
    try
        %% A declared 128 KiB body does not fit in a 64 KiB budget, and the
        %% client gets the reply before it sends any of the body.
        with_body_budget(64 * 1024, 0, 0, 64 * 1024, fun() ->
            Refused = http2_post_declared(Connection, Size),
            ?assertEqual(503, http2_status(Connection, Refused))
        end),
        %% With room for it the whole length is reserved when the first
        %% kilobyte has arrived.
        StreamRef = http2_post_declared(Connection, Size),
        ok = gun:data(Connection, StreamRef, nofin,
            binary:copy(<<"a">>, 1024)),
        ok = ar_test_await:until(http2_body_reserved, fun() ->
            ar_http_body_budget:used() == Baseline + Size
        end),
        ok = gun:data(Connection, StreamRef, fin,
            binary:copy(<<"a">>, Size - 1024)),
        ?assertEqual(400, http2_status(Connection, StreamRef))
    after
        gun:close(Connection),
        flush_gun()
    end,
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_body_ends_at_its_declared_length() ->
    %% The client declares 1000 bytes and sends 2000. The server ends the
    %% stream, and the node has reserved the 1000 at most.
    Declared = 1000,
    Baseline = ar_http_body_budget:used(),
    Sampler = spawn(fun() -> sample_peaks(0, 0) end),
    Sampler ! start,
    Connection = http2_connect(),
    try
        StreamRef = http2_post_declared(Connection, Declared),
        ok = gun:data(Connection, StreamRef, fin,
            binary:copy(<<"a">>, 2 * Declared)),
        ?assertMatch({error, {stream_error, _}},
            gun:await(Connection, StreamRef, 30000))
    after
        gun:close(Connection),
        flush_gun()
    end,
    {MaxUsed, _MaxBinary} = take_peaks(Sampler),
    ?assert(MaxUsed =< Baseline + Declared, MaxUsed),
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_windows_follow_the_reads() ->
    Size = ?MiB,
    SiblingSize = 64 * 1024,
    LaterSize = 100000,
    FirstPart = 32 * 1024,
    LastPart = 16 * 1024,
    Window = 65535,
    Baseline = ar_http_body_budget:used(),
    Client = h2_connect(),
    #{ socket := Socket } = Client,
    try
        %% Stream 1 declares 1 MiB and sends 32 KiB of it with its headers.
        %% Stream 3 declares 64 KiB and sends nothing.
        Client2 = h2_post_declared(Client, 1, Size,
            binary:copy(<<"a">>, FirstPart)),
        Client3 = h2_post_declared(Client2, 3, SiblingSize, <<>>),
        %% Two read periods end with a part of the first body there. Each
        %% stream may send its declared length, which is reserved, and the
        %% reads that ended have added nothing.
        Client4 = h2_receive_for(Client3,
            2 * ?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 500),
        ?assertEqual({Size, SiblingSize},
            {h2_granted(Client4, 1), h2_granted(Client4, 3)}),
        assert_h2_connection_window(Client4, [1, 3]),
        ?assertEqual(Baseline + Size + SiblingSize,
            ar_http_body_budget:used()),
        %% The client sends all of the first body but its last 16 KiB.
        Client5 = h2_send(Client4, 1, nofin,
            binary:copy(<<"a">>, Size - FirstPart - LastPart)),
        Client6 = h2_receive_for(Client5,
            ?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 500),
        ?assertEqual({Size, SiblingSize},
            {h2_granted(Client6, 1), h2_granted(Client6, 3)}),
        assert_h2_connection_window(Client6, [1, 3]),
        %% The first body ends (and is refused as invalid JSON). The
        %% connection keeps what the other stream may send.
        Client7 = h2_send(Client6, 1, fin, binary:copy(<<"a">>, LastPart)),
        Client8 = h2_receive_for(h2_receive_status(Client7, 1), 500),
        ?assertEqual(400, h2_status(Client8, 1)),
        ?assertEqual(SiblingSize, h2_granted(Client8, 3)),
        assert_h2_connection_window(Client8, [3]),
        %% A stream opened after that sends its window with its headers,
        %% gets the rest of its declared length and no more, and ends.
        Client9 = h2_post_declared(Client8, 5, LaterSize,
            binary:copy(<<"a">>, Window)),
        Client10 = h2_receive_until(Client9, fun(Current) ->
            h2_granted(Current, 5) >= LaterSize
        end),
        ?assertEqual(LaterSize, h2_granted(Client10, 5)),
        assert_h2_connection_window(Client10, [3, 5]),
        Client11 = h2_send(Client10, 5, fin,
            binary:copy(<<"a">>, LaterSize - Window)),
        Client12 = h2_receive_for(h2_receive_status(Client11, 5), 500),
        ?assertEqual(400, h2_status(Client12, 5)),
        ?assertEqual({SiblingSize, LaterSize},
            {h2_granted(Client12, 3), h2_granted(Client12, 5)}),
        assert_h2_connection_window(Client12, [3])
    after
        gen_tcp:close(Socket)
    end,
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_stream_sends_within_its_window() ->
    Size = ?MiB,
    Window = 65535,
    Baseline = ar_http_body_budget:used(),
    Client = h2_connect(),
    #{ socket := Socket } = Client,
    try
        %% Stream 1 declares 1 MiB and sends its window. The node lets it
        %% send the rest, and the client cancels the stream instead.
        Client2 = h2_post(Client, 1, Size, binary:copy(<<"a">>, Window)),
        Client3 = h2_receive_until(Client2, fun(Current) ->
            h2_granted(Current, 1) >= Size
        end),
        ok = gen_tcp:send(Socket, cow_http2:rst_stream(1, cancel)),
        ok = ar_test_await:until(cancelled_body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end),
        %% The node cannot take back what it let the client send on the
        %% connection for that stream.
        ?assert(h2_window(Client3, 0) >= Size - Window),
        %% The budget has room for the window a stream starts with and no
        %% more. Stream 3 declares no length and sends one byte past its
        %% window: the node resets it, whatever the connection lets in.
        Client6 = with_body_budget(Baseline + Window, 0, 0, Baseline + Window,
            fun() ->
                Client4 = h2_post(Client3, 3, undefined,
                    binary:copy(<<"a">>, Window + 1)),
                Client5 = h2_receive_status(Client4, 3),
                %% 3 is the code of a flow control error.
                ?assertEqual({reset, 3}, h2_status(Client5, 3)),
                Client5
            end),
        ok = ar_test_await:until(reset_body_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end),
        %% The connection goes on: stream 5 sends a body (which is refused
        %% as invalid JSON).
        Client7 = h2_post(Client6, 5, 1000, <<>>),
        Client8 = h2_send(Client7, 5, fin, binary:copy(<<"a">>, 1000)),
        ?assertEqual(400, h2_status(h2_receive_status(Client8, 5), 5))
    after
        gen_tcp:close(Socket)
    end,
    ok = ar_test_await:until(http2_body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

%% @doc Assert that the connection lets the client send no more than its
%% Open streams may still send together and 65,535 bytes on top, the margin
%% Cowboy keeps on a connection to send fewer window updates.
assert_h2_connection_window(Client, Open) ->
    Bound = lists:sum([h2_window(Client, StreamID) || StreamID <- Open])
        + 65535,
    ?assert(h2_window(Client, 0) =< Bound, {h2_window(Client, 0), Bound}).

h2_receive_status(Client, StreamID) ->
    h2_receive_until(Client, fun(#{ statuses := Statuses }) ->
        is_map_key(StreamID, Statuses)
    end).

h2_status(#{ statuses := Statuses }, StreamID) ->
    maps:get(StreamID, Statuses).

%% @doc Open an HTTP/2 connection to the node and return a client that
%% follows the windows the node advertises. Stream 0 stands for the
%% connection.
h2_connect() ->
    {_, _, _, _, Port} = ar_test_node:peer_ip(main),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, false}]),
    ok = gen_tcp:send(Socket, [<<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n">>,
        cow_http2:settings(#{})]),
    %% Both windows start at 65,535 bytes unless the settings of the node
    %% say otherwise for the streams.
    h2_receive_until(
        #{ socket => Socket, port => Port, buffer => <<>>,
           encode => cow_hpack:init(), decode => cow_hpack:init(),
           has_settings => false, initial => 65535,
           granted => #{ 0 => 65535 }, sent => #{}, statuses => #{} },
        fun(#{ has_settings := HasSettings }) -> HasSettings end).

%% @doc Open a stream that posts a body of the declared Length to /tx, with
%% Data as its first part in the same packet as the headers: the node has it
%% before the request asks for its body.
h2_post_declared(Client, StreamID, Length, Data) ->
    h2_post(Client, StreamID, Length, Data).

%% @doc The same for a Length that may be undefined: the stream then
%% declares none.
h2_post(Client, StreamID, Length, Data) ->
    h2_request(Client, StreamID, <<"POST">>, <<"/tx">>, Length, Data).

%% @doc The same for a request of the Method to the Path.
h2_request(Client, StreamID, Method, Path, Length, Data) ->
    #{ socket := Socket, port := Port, encode := Encode,
       initial := Initial, granted := Granted, sent := Sent } = Client,
    Size = byte_size(Data),
    {Block, Encode2} = cow_hpack:encode([
        {<<":method">>, Method},
        {<<":scheme">>, <<"http">>},
        {<<":authority">>,
            iolist_to_binary(["127.0.0.1:", integer_to_list(Port)])},
        {<<":path">>, Path},
        {<<"x-network">>, iolist_to_binary([?NETWORK_NAME])}
        | [{<<"content-length">>, integer_to_binary(Length)}
            || Length /= undefined]], Encode),
    ok = gen_tcp:send(Socket, [cow_http2:headers(StreamID, nofin, Block)
        | [h2_data_frames(StreamID, nofin, Data) || Size > 0]]),
    Client#{ encode := Encode2, granted := Granted#{ StreamID => Initial },
             sent := Sent#{ StreamID => Size,
                            0 => maps:get(0, Sent, 0) + Size } }.

%% @doc Send Data on the stream, which both windows must have room for.
h2_send(Client, StreamID, IsFin, Data) ->
    #{ socket := Socket, sent := Sent } = Client,
    Size = byte_size(Data),
    true = Size =< h2_window(Client, StreamID),
    true = Size =< h2_window(Client, 0),
    ok = gen_tcp:send(Socket, h2_data_frames(StreamID, IsFin, Data)),
    Add = fun(Bytes) -> Bytes + Size end,
    Client#{ sent := maps:update_with(0, Add, Size,
        maps:update_with(StreamID, Add, Size, Sent)) }.

%% @doc Split Data into frames of the default largest size, 16,384 bytes.
h2_data_frames(StreamID, IsFin, <<Frame:16384/binary, Rest/binary>>)
        when Rest /= <<>> ->
    [cow_http2:data(StreamID, nofin, Frame)
        | h2_data_frames(StreamID, IsFin, Rest)];
h2_data_frames(StreamID, IsFin, Data) ->
    [cow_http2:data(StreamID, IsFin, Data)].

%% @doc Return the bytes the node has let the client send on the stream so
%% far.
h2_granted(#{ granted := Granted }, StreamID) ->
    maps:get(StreamID, Granted).

%% @doc Return the bytes the client may still send on the stream.
h2_window(Client = #{ sent := Sent }, StreamID) ->
    h2_granted(Client, StreamID) - maps:get(StreamID, Sent, 0).

%% @doc Take the frames of the node for TimeMs.
h2_receive_for(Client, TimeMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeMs,
    {deadline, Client2} =
        h2_receive_until(Client, fun(_) -> false end, Deadline),
    Client2.

%% @doc Take the frames of the node until Predicate holds for the client.
h2_receive_until(Client, Predicate) ->
    Deadline = erlang:monotonic_time(millisecond) + 30000,
    case h2_receive_until(Client, Predicate, Deadline) of
        {deadline, #{ statuses := Statuses }} ->
            erlang:error({h2_deadline, Statuses});
        Client2 ->
            Client2
    end.

h2_receive_until(Client = #{ socket := Socket, buffer := Buffer }, Predicate,
        Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Predicate(Client) of
        true ->
            Client;
        false when Left =< 0 ->
            {deadline, Client};
        false ->
            case gen_tcp:recv(Socket, 0, Left) of
                {ok, Data} ->
                    h2_receive_until(
                        h2_frames(Client#{ buffer := <<Buffer/binary,
                            Data/binary>> }),
                        Predicate, Deadline);
                {error, timeout} ->
                    {deadline, Client};
                {error, Reason} ->
                    %% The replies so far tell why the node closed.
                    erlang:error({h2_receive, Reason,
                        maps:get(statuses, Client)})
            end
    end.

h2_frames(Client = #{ buffer := <<Length:24, Type:8, Flags:8, _:1,
        StreamID:31, Payload:Length/binary, Rest/binary>> }) ->
    h2_frames(h2_frame(Type, Flags, StreamID, Payload,
        Client#{ buffer := Rest }));
h2_frames(Client) ->
    Client.

%% The headers of a reply.
h2_frame(1, _Flags, StreamID, Block, Client) ->
    #{ decode := Decode, statuses := Statuses } = Client,
    {Headers, Decode2} = cow_hpack:decode(Block, Decode),
    {_, Status} = lists:keyfind(<<":status">>, 1, Headers),
    Client#{ decode := Decode2,
             statuses := Statuses#{ StreamID => binary_to_integer(Status) } };
%% A stream the node reset.
h2_frame(3, _Flags, StreamID, <<Code:32>>, Client) ->
    #{ statuses := Statuses } = Client,
    Client#{ statuses := maps:merge(#{ StreamID => {reset, Code} },
        Statuses) };
%% The settings of the node, which the client acknowledges.
h2_frame(4, 0, 0, Payload, Client = #{ socket := Socket }) ->
    ok = gen_tcp:send(Socket, cow_http2:settings_ack()),
    Initial = hd([Value || <<ID:16, Value:32>> <= Payload, ID == 4]
        ++ [maps:get(initial, Client)]),
    Client#{ has_settings := true, initial := Initial };
%% A ping, which the client answers.
h2_frame(6, 0, 0, Opaque, Client = #{ socket := Socket }) ->
    ok = gen_tcp:send(Socket, <<8:24, 6:8, 1:8, 0:32, Opaque/binary>>),
    Client;
%% A window update.
h2_frame(8, _Flags, StreamID, <<_:1, Increment:31>>, Client) ->
    #{ granted := Granted } = Client,
    Client#{ granted := maps:update_with(StreamID,
        fun(Bytes) -> Bytes + Increment end, Increment, Granted) };
h2_frame(_Type, _Flags, _StreamID, _Payload, Client) ->
    Client.

test_simultaneous_http2_bodies_stay_within_the_budget() ->
    %% 64 streams on four connections post a body of 960 KiB each at the
    %% same moment, with its length declared, as the clients of
    %% test_simultaneous_bodies_stay_within_the_budget/0 do over HTTP/1.1.
    Connections = 4,
    StreamsPerConnection = 16,
    Count = Connections * StreamsPerConnection,
    Size = 960 * 1024,
    Window = 65535,
    %% The node reserves the window a stream starts with before it knows
    %% whether it has room for the body. The budget holds four of the
    %% bodies and the windows of the other sixty streams, so the node has
    %% room for four bodies whatever the order of the streams. The windows
    %% of the streams it has refused make room for up to four more:
    %% 60 * 65,535 bytes are 3.75 MiB.
    MinAdmitted = 4,
    MaxAdmitted = 8,
    Baseline = ar_http_body_budget:used(),
    Budget = Baseline + MinAdmitted * Size + (Count - MinAdmitted) * Window,
    %% Every stream holds back the last quarter of its body.
    FirstPart = Size div 4 * 3,
    <<First:FirstPart/binary, Rest/binary>> = binary:copy(<<"a">>, Size),
    with_body_budget(Budget, 0, 0, Budget, fun() ->
        Opened = [http2_connect() || _ <- lists:seq(1, Connections)],
        try
            erlang:garbage_collect(),
            BinaryBefore = erlang:memory(binary),
            Sampler = spawn_link(fun() -> sample_peaks(0, 0) end),
            Sampler ! start,
            Streams = [begin
                StreamRef = http2_post_declared(Connection, Size),
                ok = gun:data(Connection, StreamRef, nofin, First),
                {Connection, StreamRef}
            end || _ <- lists:seq(1, StreamsPerConnection),
                Connection <- Opened],
            %% The node refuses the streams it has no room for without
            %% waiting for their bodies, and the others come to hold all
            %% of their bodies.
            put(http2_refused, []),
            ok = ar_test_await:until(http2_bodies_settled, fun() ->
                Refused = take_http2_statuses(get(http2_refused)),
                put(http2_refused, Refused),
                Count - length(Refused) =< MaxAdmitted andalso
                    ar_http_body_budget:used() ==
                        Baseline + (Count - length(Refused)) * Size
            end),
            Refused = get(http2_refused),
            ?assertEqual([503], lists:usort([S || {_, S} <- Refused])),
            Waiting = Streams -- [Stream || {Stream, _} <- Refused],
            ?assert(length(Waiting) >= MinAdmitted, length(Waiting)),
            %% The streams the node admitted are read in full (and refused
            %% as invalid JSON).
            [ok = gun:data(Connection, StreamRef, fin, Rest)
                || {Connection, StreamRef} <- Waiting],
            [?assertEqual(400, http2_status(Connection, StreamRef))
                || {Connection, StreamRef} <- Waiting],
            {MaxUsed, MaxBinary} = take_peaks(Sampler),
            ?assert(MaxUsed =< Budget, MaxUsed),
            %% The node holds a body it reads up to three times for a
            %% moment, as over HTTP/1.1, and outside the budget a
            %% connection may hold one socket message. That makes
            %% 3 * 7.5 MiB + 4 * 128 KiB = 23 MiB. Without the budget the
            %% first parts of the 64 bodies alone would take 45 MiB.
            Bound = 3 * (Budget - Baseline)
                + Connections * ?MAX_SOCKET_MESSAGE_BYTES,
            ?assert(MaxBinary - BinaryBefore =< Bound,
                {MaxBinary - BinaryBefore, Bound})
        after
            [gun:close(Connection) || Connection <- Opened],
            flush_gun()
        end
    end),
    ok = ar_test_await:until(simultaneous_bodies_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

%% @doc Add the replies the HTTP/2 client has got since to Statuses, a list
%% of {{Connection, StreamRef}, Status}.
take_http2_statuses(Statuses) ->
    receive
        {gun_response, Connection, StreamRef, _IsFin, Status, _Headers} ->
            take_http2_statuses(
                [{{Connection, StreamRef}, Status} | Statuses])
    after 0 ->
        Statuses
    end.

test_simultaneous_bodies_stay_within_the_budget() ->
    %% 64 clients post a body of 960 KiB each, 60 MiB together, at the same
    %% moment. The budget holds four of the bodies.
    Clients = 64,
    Size = 960 * 1024,
    Admitted = 4,
    Baseline = ar_http_body_budget:used(),
    Budget = Baseline + Admitted * Size,
    %% Every client holds back the last quarter of its body, so that the
    %% requests the node admits stay in flight together.
    FirstPart = Size div 4 * 3,
    Body = binary:copy(<<"a">>, Size),
    Test = self(),
    Pids = [spawn(fun() -> simultaneous_client(Test, Body, FirstPart) end)
        || _ <- lists:seq(1, Clients)],
    Sampler = spawn(fun() -> sample_peaks(0, 0) end),
    try
        with_body_budget(Budget, 0, 0, Budget, fun() ->
            [receive {connected, Pid} -> ok
             after 10000 -> erlang:error(not_connected)
             end || Pid <- Pids],
            erlang:garbage_collect(),
            BinaryBefore = erlang:memory(binary),
            Sampler ! start,
            [Pid ! send || Pid <- Pids],
            %% All but four are refused, without waiting for their bodies.
            Refused = [receive {status, Pid, Status} -> {Pid, Status}
                       after 30000 -> erlang:error(no_status)
                       end || _ <- lists:seq(1, Clients - Admitted)],
            ?assertEqual([<<"503">>], lists:usort([S || {_, S} <- Refused])),
            %% The four the node admitted come to hold all of their bodies:
            %% the address may wait for the quarters they hold back.
            ok = ar_test_await:until(admitted_bodies_reserved, fun() ->
                ar_http_body_budget:used() == Budget
            end),
            %% The four the node admitted are read in full (and refused as
            %% invalid JSON).
            Waiting = Pids -- [Pid || {Pid, _} <- Refused],
            [Pid ! send_rest || Pid <- Waiting],
            [receive {status, Pid, Status} -> ?assertEqual(<<"400">>, Status)
             after 30000 -> erlang:error(no_status)
             end || Pid <- Waiting],
            {MaxUsed, MaxBinary} = take_peaks(Sampler),
            ?assert(MaxUsed =< Budget, MaxUsed),
            %% The node holds a body it reads up to three times for a
            %% moment: in the server, in the parts it gathers and in the
            %% body it makes of them. Outside the budget every connection
            %% may hold two socket messages. That makes 3 * 3.75 MiB + 64 *
            %% 256 KiB = 27.25 MiB. Without the budget the first parts of
            %% the 64 bodies alone would take 64 * 720 KiB = 45 MiB.
            Bound = 3 * Admitted * Size
                + Clients * 2 * ?MAX_SOCKET_MESSAGE_BYTES,
            ?assert(MaxBinary - BinaryBefore =< Bound,
                {MaxBinary - BinaryBefore, Bound})
        end)
    after
        %% The sockets close with the clients.
        [exit(Pid, kill) || Pid <- [Sampler | Pids]],
        ok = ar_test_await:until(simultaneous_bodies_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end)
    end.

%% @doc Connect, post Body to /tx on send, all of it but what follows
%% FirstPart bytes, report the status when it comes, and send the rest on
%% send_rest.
simultaneous_client(Test, Body, FirstPart) ->
    {_, _, _, _, Port} = ar_test_node:peer_ip(main),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, true}]),
    Test ! {connected, self()},
    receive send -> ok end,
    <<First:FirstPart/binary, Rest/binary>> = Body,
    ok = gen_tcp:send(Socket, [
        "POST /tx HTTP/1.1\r\n",
        "host: 127.0.0.1:", integer_to_list(Port), "\r\n",
        "x-network: ", ?NETWORK_NAME, "\r\n",
        "content-length: ", integer_to_list(byte_size(Body)), "\r\n\r\n",
        First]),
    simultaneous_client_loop(Test, Socket, Rest, <<>>).

%% Reply is what the node has sent so far: its status line may come in more
%% than one socket message. A connection that closes before the line is
%% there reports closed with what came.
simultaneous_client_loop(Test, Socket, Rest, Reply) ->
    receive
        send_rest ->
            ok = gen_tcp:send(Socket, Rest),
            simultaneous_client_loop(Test, Socket, <<>>, Reply);
        {tcp, Socket, Data} ->
            case <<Reply/binary, Data/binary>> of
                <<"HTTP/1.1 ", Status:3/binary, _/binary>> ->
                    Test ! {status, self(), Status},
                    gen_tcp:close(Socket);
                Reply2 ->
                    simultaneous_client_loop(Test, Socket, Rest, Reply2)
            end;
        {tcp_closed, Socket} ->
            Test ! {status, self(), {closed, Reply}}
    end.

%% @doc Once told to start, follow the largest count of bytes reserved in
%% the body budget and the largest binary memory of the VM until asked for
%% them.
sample_peaks(MaxUsed, MaxBinary) ->
    receive start -> ok end,
    do_sample_peaks(MaxUsed, MaxBinary).

do_sample_peaks(MaxUsed, MaxBinary) ->
    receive
        {take, From} ->
            From ! {peaks, {MaxUsed, MaxBinary}}
    after 1 ->
        do_sample_peaks(max(MaxUsed, ar_http_body_budget:used()),
            max(MaxBinary, erlang:memory(binary)))
    end.

take_peaks(Sampler) ->
    Sampler ! {take, self()},
    receive {peaks, Peaks} -> Peaks
    after 5000 -> erlang:error(no_peaks)
    end.

test_unread_body_stays_in_the_socket() ->
    with_unread_body_listener(fun(Listener) ->
        Size = 4 * ?MiB,
        {ok, Socket} = gen_tcp:connect({127, 0, 0, 1},
            ranch:get_port(Listener), [binary, {active, false}]),
        ok = gen_tcp:send(Socket, ["POST / HTTP/1.1\r\nhost: localhost\r\n",
            "content-length: ", integer_to_list(Size), "\r\n\r\n"]),
        Handler = receive {handler, Pid} -> Pid
                  after 5000 -> erlang:error(no_handler) end,
        Sender = spawn_link(fun() ->
            gen_tcp:send(Socket, binary:copy(<<"a">>, Size))
        end),
        Taken = taken_once_stalled(Listener, Socket),
        %% Cowboy lets in 65,535 bytes of a body nobody asked for when left
        %% to its default. The node lets in one byte, so the server takes
        %% the first socket messages of the connection and no more: the
        %% socket buffer starts at 512 bytes and at most doubles with every
        %% message. A quarter of the default is far above that.
        ?assert(Taken < 65535 div 4, Taken),
        %% The body is all there for the handler that asks for it.
        Handler ! read,
        {ok, <<"HTTP/1.1 200", _/binary>>} = gen_tcp:recv(Socket, 0, 30000),
        ?assertEqual(Size, receive {body_size, Read} -> Read
                           after 5000 -> erlang:error(no_body_size) end),
        unlink(Sender),
        gen_tcp:close(Socket)
    end).

test_pipelined_body_stays_in_the_socket() ->
    with_unread_body_listener(fun(Listener) ->
        FirstSize = 1024,
        Size = 4 * ?MiB,
        {ok, Socket} = gen_tcp:connect({127, 0, 0, 1},
            ranch:get_port(Listener), [binary, {active, false}]),
        %% Two requests one after the other on the connection: a kilobyte
        %% for a handler that holds its reply back, then 4 MiB.
        ok = gen_tcp:send(Socket, [
            "POST /held HTTP/1.1\r\nhost: localhost\r\n",
            "content-length: ", integer_to_list(FirstSize), "\r\n\r\n",
            binary:copy(<<"a">>, FirstSize),
            "POST / HTTP/1.1\r\nhost: localhost\r\n",
            "content-length: ", integer_to_list(Size), "\r\n\r\n"]),
        First = receive {handler, Pid1} -> Pid1
                after 5000 -> erlang:error(no_handler) end,
        Sender = spawn_link(fun() ->
            gen_tcp:send(Socket, binary:copy(<<"a">>, Size))
        end),
        First ! read,
        ?assertEqual(FirstSize, receive {body_size, Read1} -> Read1
                                after 5000 -> erlang:error(no_body_size) end),
        %% The server leaves the second request alone until the first is
        %% answered: it has taken the first socket messages of the
        %% connection, as for a single request, and no handler runs.
        Taken = taken_once_stalled(Listener, Socket),
        ?assert(Taken < 65535 div 4, Taken),
        ?assertEqual(no_handler, receive {handler, _} -> handler
                                 after 0 -> no_handler end),
        First ! reply,
        {ok, <<"HTTP/1.1 200", _/binary>>} = gen_tcp:recv(Socket, 0, 30000),
        %% Nor does it take the second body before the handler asks.
        Second = receive {handler, Pid2} -> Pid2
                 after 5000 -> erlang:error(no_second_handler) end,
        Taken2 = taken_once_stalled(Listener, Socket),
        ?assert(Taken2 < 65535 div 4, Taken2),
        Second ! read,
        {ok, <<"HTTP/1.1 200", _/binary>>} = gen_tcp:recv(Socket, 0, 30000),
        ?assertEqual(Size, receive {body_size, Read2} -> Read2
                           after 5000 -> erlang:error(no_body_size) end),
        unlink(Sender),
        gen_tcp:close(Socket)
    end).

%% @doc Run Fun with a listener that has the options of the node and
%% handlers that do not read the body before they are told to.
with_unread_body_listener(Fun) ->
    Listener = ar_http_req_tests_listener,
    Dispatch = cowboy_router:compile([{'_', [
        {"/held", ?MODULE, {held, self()}},
        {'_', ?MODULE, self()}]}]),
    Options = (ar_http_iface_server:build_protocol_opts())#{
        env => #{ dispatch => Dispatch },
        middlewares => [cowboy_router, cowboy_handler] },
    {ok, _} = cowboy:start_clear(Listener, #{ socket_opts => [{port, 0}] },
        Options),
    try
        Fun(Listener)
    after
        ok = cowboy:stop_listener(Listener)
    end.

%% @doc Return the count of bytes the server has taken from its one
%% connection once the client on Socket cannot send more. The client sends
%% until the buffers of the sockets are full, so that the count of bytes it
%% sent stops growing shows the server takes no more.
taken_once_stalled(Listener, Socket) ->
    ok = ar_test_await:until(upload_stalled, fun() ->
        {ok, [{send_oct, Sent}]} = inet:getstat(Socket, [send_oct]),
        put(upload_sent, Sent) == Sent
    end),
    [Connection] = ranch:procs(Listener, connections),
    {links, Links} = process_info(Connection, links),
    [ServerSocket] = [Link || Link <- Links, is_port(Link)],
    {ok, [{recv_oct, Taken}]} = inet:getstat(ServerSocket, [recv_oct]),
    Taken.

%% @doc Tell the test process the handler runs, read the body once told to,
%% and tell its size. A held handler replies once told to.
init(Req, {held, Test}) ->
    Req2 = read_body_once_told(Req, Test),
    receive reply -> ok end,
    {ok, cowboy_req:reply(200, #{}, <<>>, Req2), Test};
init(Req, Test) ->
    Req2 = read_body_once_told(Req, Test),
    {ok, cowboy_req:reply(200, #{}, <<>>, Req2), Test}.

read_body_once_told(Req, Test) ->
    Test ! {handler, self()},
    receive read -> ok end,
    %% The reader of the node, with a size limit above the bodies of the
    %% tests.
    {ok, Body, Req2} = ar_http_req:body(Req, 8 * ?MiB),
    Test ! {body_size, byte_size(Body)},
    Req2.

test_listener_starts_with_the_body_options() ->
    %% The listener of the node takes one socket message at a time and one
    %% byte of an HTTP/1.1 body before the request asks for it, and the
    %% server sizes the socket buffer itself.
    Options = ranch:get_protocol_options(?HTTP_LISTENER),
    ?assertMatch(#{ dynamic_buffer := {512, ?MAX_SOCKET_MESSAGE_BYTES},
                    initial_stream_flow_size := 1, active_n := 1 }, Options),
    %% The request says how much of its body the server lets in. An HTTP/2
    %% stream starts with the window of the protocol, gets no bytes on top
    %% of what its request lets in, and no window above the largest body.
    %% A connection gets none above four of them.
    ?assertMatch(#{ stream_handlers := [cowboy_metrics_h,
                        ar_http_body_flow_h, cowboy_stream_h],
                    initial_stream_window_size := 65535,
                    stream_window_margin_size := 0,
                    max_stream_window_size := ?MAX_BODY_SIZE,
                    max_connection_window_size := 4 * ?MAX_BODY_SIZE },
        Options).

%% @doc Send the access log entries to the process of the handler config.
log(#{ meta := #{ domain := [arweave, http, api] } = Meta },
        #{ config := #{ pid := Pid } }) ->
    Pid ! {access_log, Meta},
    ok;
log(_Event, _Config) ->
    ok.

access_log_entries() ->
    receive
        {access_log, Meta} -> [Meta | access_log_entries()]
    after 0 ->
        []
    end.

test_body_budget_use_is_counted() ->
    Baseline = ar_http_body_budget:used(),
    ?assert(is_integer(Baseline)),
    Holder = hold_body_bytes(30, {1, 2, 3, 4}, unranked),
    ?assertEqual(ok, reserve_result(Holder)),
    ?assertEqual(Baseline + 30, ar_http_body_budget:used()),
    %% A part of the reservation is given back, and the rest when the
    %% process exits.
    ok = ar_http_body_budget:release(Holder, 10),
    ?assertEqual(Baseline + 20, ar_http_body_budget:used()),
    Holder ! release,
    ok = ar_test_await:until(body_budget_baseline, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_body_budget_reserve() ->
    IP1 = {1, 2, 3, 4},
    IP2 = {1, 2, 3, 5},
    %% Of a 100-byte budget, 40 bytes are reserved for ranked and trusted
    %% peers, so unranked peers together may hold 60, and each of them 40.
    %% 10 bytes are reserved for trusted peers, so unranked and ranked
    %% peers together may hold 90.
    with_body_budget(100, 40, 10, 40, fun() ->
        Unranked1 = hold_body_bytes(30, IP1, unranked),
        ?assertEqual(ok, reserve_result(Unranked1)),
        ?assertEqual(exhausted,
            reserve_result(hold_body_bytes(20, IP1, unranked))),
        Unranked2 = hold_body_bytes(30, IP2, unranked),
        ?assertEqual(ok, reserve_result(Unranked2)),
        ?assertEqual(exhausted,
            reserve_result(hold_body_bytes(1, {1, 2, 3, 6}, unranked))),
        %% A ranked peer is not bound by the per-IP share, and takes the
        %% 30 bytes left for peers that are not trusted.
        Ranked = hold_body_bytes(30, IP1, ranked),
        ?assertEqual(ok, reserve_result(Ranked)),
        ?assertEqual(exhausted,
            reserve_result(hold_body_bytes(1, IP1, ranked))),
        %% A trusted peer takes the last 10 bytes of the budget.
        Trusted = hold_body_bytes(10, IP1, trusted),
        ?assertEqual(ok, reserve_result(Trusted)),
        ?assertEqual(exhausted,
            reserve_result(hold_body_bytes(1, IP1, trusted))),
        %% The bytes of an exited request process are released.
        Unranked1 ! release,
        ok = ar_test_await:until(body_budget_released, fun() ->
            Holder = hold_body_bytes(30, IP1, unranked),
            Result = reserve_result(Holder),
            Holder ! release,
            Result == ok
        end),
        Unranked2 ! release,
        Ranked ! release,
        Trusted ! release
    end).

test_body_budget_reserve_up_to() ->
    IP1 = {1, 2, 3, 4},
    IP2 = {1, 2, 3, 5},
    Baseline = ar_http_body_budget:used(),
    %% The limits of test_body_budget_reserve/0: unranked peers may hold 60
    %% bytes together and 40 each, unranked and ranked peers together 90,
    %% and all peers 100.
    with_body_budget(100, 40, 10, 40, fun() ->
        %% Every holder asks for 50 bytes once the one before it has got
        %% its answer.
        Unranked1 = hold_body_bytes_up_to(50, IP1, unranked),
        ?assertEqual({ok, 40}, reserve_result(Unranked1)),
        Unranked2 = hold_body_bytes_up_to(50, IP2, unranked),
        ?assertEqual({ok, 20}, reserve_result(Unranked2)),
        Ranked = hold_body_bytes_up_to(50, IP1, ranked),
        ?assertEqual({ok, 30}, reserve_result(Ranked)),
        Trusted = hold_body_bytes_up_to(50, IP1, trusted),
        ?assertEqual({ok, 10}, reserve_result(Trusted)),
        Holders = [Unranked1, Unranked2, Ranked, Trusted],
        ?assertEqual(Baseline + 100, ar_http_body_budget:used()),
        [?assertEqual(exhausted,
            reserve_result(hold_body_bytes_up_to(1, IP1, PeerClass)))
            || PeerClass <- [unranked, ranked, trusted]],
        [Holder ! release || Holder <- Holders]
    end),
    ok = ar_test_await:until(body_budget_baseline, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_http2_stream_waits_for_its_address() ->
    Baseline = ar_http_body_budget:used(),
    %% The requests of the address wait for all the node lets it in with:
    %% ?PEER_MAX_UNRECEIVED_BYTES of ar_http_body_budget.
    Holder = hold_body_bytes(2 * ?AHEAD, {127, 0, 0, 1}, unranked),
    ?assertEqual(ok, reserve_result(Holder)),
    %% A stream with a body starts with a window the address has no room
    %% for, and the node refuses its request.
    ?assertEqual(503, http2_post_tx(1000)),
    Holder ! release,
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end),
    ?assertEqual(400, http2_post_tx(1000)).

test_body_budget_lets_in_initial_bytes() ->
    IP1 = {1, 2, 3, 4},
    IP2 = {1, 2, 3, 5},
    Window = 65535,
    Baseline = ar_http_body_budget:used(),
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    %% The requests of an unranked address wait for all but a window of what
    %% the node lets the address in with, twice ?AHEAD.
    Waiting = start_request(),
    Held = 2 * ?AHEAD - Window,
    ?assertEqual(ok,
        ar_http_body_budget:reserve(Waiting, Held, IP1, unranked)),
    First = hold_initial_body_bytes(Window, IP1, unranked),
    ?assertEqual(ok, reserve_result(First)),
    Second = hold_initial_body_bytes(Window, IP1, unranked),
    ?assertEqual(exhausted, reserve_result(Second)),
    %% That does not bind a ranked peer at the address or another address.
    Others = [hold_initial_body_bytes(Window, IP1, ranked),
        hold_initial_body_bytes(Window, IP2, unranked)],
    ?assertEqual([ok, ok], [reserve_result(Other) || Other <- Others]),
    ?assertEqual(Held + 3 * Window, Used()),
    %% The address is let in with more once a window of its bytes arrived.
    ok = ar_http_body_budget:received(Waiting, Window),
    Third = hold_initial_body_bytes(Window, IP1, unranked),
    ?assertEqual(ok, reserve_result(Third)),
    [Request ! release
        || Request <- [Waiting, First, Second, Third | Others]],
    ok = ar_test_await:until(body_released, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_body_budget_reserves_ahead_by_address() ->
    IP1 = {1, 2, 3, 4},
    IP2 = {1, 2, 3, 5},
    %% ?MIN_UNRECEIVED_SHARE_BYTES of ar_http_body_budget.
    MinShare = 16384,
    Baseline = ar_http_body_budget:used(),
    Used = fun() -> ar_http_body_budget:used() - Baseline end,
    Requests = [Long, Second, Ranked, OtherAddress] =
        [start_request() || _ <- lists:seq(1, 4)],
    %% A body of 5 MiB from an unranked address: the address may wait for
    %% 2 MiB of it, and for no more while none of them has arrived.
    ?assertEqual({ok, ?AHEAD},
        ar_http_body_budget:reserve_declared(Long, 5 * ?MiB, IP1, unranked)),
    ?assertEqual({capped, 0},
        ar_http_body_budget:reserve_up_to(Long, 3 * ?MiB, IP1, unranked)),
    %% That does not bind a ranked peer at the address or another address.
    ?assertEqual({ok, 5 * ?MiB},
        ar_http_body_budget:reserve_declared(Ranked, 5 * ?MiB, IP1, ranked)),
    ?assertEqual({ok, ?AHEAD},
        ar_http_body_budget:reserve_declared(OtherAddress, 5 * ?MiB, IP2,
            unranked)),
    ?assertEqual(2 * ?AHEAD + 5 * ?MiB, Used()),
    %% The request receives 1 MiB and reserves as much again.
    ok = ar_http_body_budget:received(Long, ?MiB),
    ?assertEqual({capped, ?MiB},
        ar_http_body_budget:reserve_up_to(Long, 3 * ?MiB, IP1, unranked)),
    %% The address waits for 2 MiB again, so a second request of it
    %% reserves nothing yet. Its length is counted.
    ?assertEqual({ok, 0},
        ar_http_body_budget:reserve_declared(Second, ?MiB, IP1, unranked)),
    %% The first request receives 1.5 MiB and waits for 0.5 MiB. The two
    %% share what the address may wait for, 1 MiB each: the second reserves
    %% its body, and the first 0.5 MiB of the 2 MiB it asks for.
    ok = ar_http_body_budget:received(Long, ?MiB + ?MiB div 2),
    ?assertEqual({ok, ?MiB},
        ar_http_body_budget:reserve_up_to(Second, ?MiB, IP1, unranked)),
    ?assertEqual({capped, ?MiB div 2},
        ar_http_body_budget:reserve_up_to(Long, 2 * ?MiB, IP1, unranked)),
    ?assertEqual({capped, 0},
        ar_http_body_budget:reserve_up_to(Long, 2 * ?MiB, IP1, unranked)),
    %% A request gets no part of what it asks for that is below the least
    %% share. It gets all of what it asks for when there is room for it.
    ok = ar_http_body_budget:received(Long, MinShare - 1),
    ?assertEqual({capped, 0},
        ar_http_body_budget:reserve_up_to(Long, MinShare, IP1, unranked)),
    ?assertEqual({ok, MinShare - 1},
        ar_http_body_budget:reserve_up_to(Long, MinShare - 1, IP1,
            unranked)),
    %% Bytes a request gives back are no longer waited for.
    ok = ar_http_body_budget:release(Second, ?MiB),
    ?assertEqual({capped, ?MiB},
        ar_http_body_budget:reserve_up_to(Long, 2 * ?MiB, IP1, unranked)),
    [Request ! release || Request <- Requests],
    ok = ar_test_await:until(body_budget_baseline, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

test_body_budget_counts_declared_lengths() ->
    IP1 = {1, 2, 3, 4},
    IP2 = {1, 2, 3, 5},
    IP3 = {1, 2, 3, 6},
    Baseline = ar_http_body_budget:used(),
    Requests = [Long, Second, OtherAddress, Third] =
        [start_request() || _ <- lists:seq(1, 4)],
    %% A budget of 10 MiB, of which an unranked address may hold 6 MiB.
    with_body_budget(Baseline + 10 * ?MiB, 0, 0, 6 * ?MiB, fun() ->
        %% A body of 5 MiB: 2 MiB are reserved, and all of it counts
        %% against the share of the address, which has 1 MiB left.
        ?assertEqual({ok, ?AHEAD},
            ar_http_body_budget:reserve_declared(Long, 5 * ?MiB, IP1,
                unranked)),
        ?assertEqual(exhausted,
            ar_http_body_budget:reserve_declared(Second, 2 * ?MiB, IP1,
                unranked)),
        ?assertEqual(exhausted,
            ar_http_body_budget:reserve(Second, ?MiB + 1, IP1, unranked)),
        %% Only the bytes reserved count against the budget: two other
        %% addresses reserve 2 MiB and 6 MiB, which fills it.
        ?assertEqual({ok, ?AHEAD},
            ar_http_body_budget:reserve_declared(OtherAddress, 5 * ?MiB,
                IP2, unranked)),
        ?assertEqual(ok,
            ar_http_body_budget:reserve(Third, 6 * ?MiB, IP3, unranked)),
        ?assertEqual(Baseline + 10 * ?MiB, ar_http_body_budget:used()),
        %% The first request has received what it reserved, and the budget
        %% has no room for more of its body.
        ok = ar_http_body_budget:received(Long, ?AHEAD),
        ?assertEqual(exhausted,
            ar_http_body_budget:reserve_up_to(Long, 3 * ?MiB, IP1,
                unranked)),
        %% A request ends, and the first reserves 2 MiB more of its body:
        %% what it has left to reserve does not count against it.
        Third ! release,
        ok = ar_test_await:until(room_made, fun() ->
            ar_http_body_budget:used() == Baseline + 4 * ?MiB
        end),
        ?assertEqual({capped, ?AHEAD},
            ar_http_body_budget:reserve_up_to(Long, 3 * ?MiB, IP1,
                unranked))
    end),
    [Request ! release || Request <- Requests],
    ok = ar_test_await:until(body_budget_baseline, fun() ->
        ar_http_body_budget:used() == Baseline
    end).

%% @doc Start a process that stands for a request process and holds what is
%% reserved for it until it gets release.
start_request() ->
    spawn(fun() -> receive release -> ok end end).

test_body_budget_answers_in_time() ->
    IP = {1, 2, 3, 4},
    Baseline = ar_http_body_budget:used(),
    with_body_budget(100, 0, 0, 100, fun() ->
        %% A server that does not answer in time counts as a full budget
        %% for a reservation of a known size, and says so for one of up to
        %% a size, which may be made again.
        ok = sys:suspend(ar_http_body_budget),
        {Holder, UpToHolder} =
            try
                Holder2 = hold_body_bytes(30, IP, unranked),
                UpToHolder2 = hold_body_bytes_up_to(30, IP, unranked),
                ?assertEqual({exhausted, timeout},
                    {reserve_result(Holder2), reserve_result(UpToHolder2)}),
                {Holder2, UpToHolder2}
            after
                ok = sys:resume(ar_http_body_budget)
            end,
        %% The server gets to both requests afterwards. What it reserves
        %% then goes with the processes it reserved for.
        ?assertEqual(Baseline + 60, ar_http_body_budget:used()),
        Holder ! release,
        UpToHolder ! release,
        ok = ar_test_await:until(late_reservations_released, fun() ->
            ar_http_body_budget:used() == Baseline
        end)
    end).

test_body_budget_takes_no_negative_amounts() ->
    IP = {1, 2, 3, 4},
    Baseline = ar_http_body_budget:used(),
    ?assertError(function_clause,
        ar_http_body_budget:reserve(self(), -1, IP, unranked)),
    ?assertError(function_clause,
        ar_http_body_budget:reserve_up_to(self(), -1, IP, unranked)),
    ?assertError(function_clause,
        ar_http_body_budget:reserve_up_to(self(), 0, IP, unranked)),
    ?assertError(function_clause, ar_http_body_budget:release(self(), -1)),
    ?assertEqual(Baseline, ar_http_body_budget:used()).

test_body_budget_takes_what_it_does_not_hold() ->
    IP = {1, 2, 3, 4},
    Baseline = ar_http_body_budget:used(),
    Budget = whereis(ar_http_body_budget),
    %% A release for a process that holds nothing changes nothing, and a
    %% release of more than a process holds gives back what it holds.
    ok = ar_http_body_budget:release(self(), 10),
    Holder = hold_body_bytes(30, IP, unranked),
    ?assertEqual(ok, reserve_result(Holder)),
    ok = ar_http_body_budget:release(Holder, 50),
    ?assertEqual(Baseline, ar_http_body_budget:used()),
    Holder ! release,
    %% What is reserved for a process that has exited is given back at once.
    {Exited, MonitorRef} = spawn_monitor(fun() -> ok end),
    ?assertEqual(normal, down_reason(MonitorRef, Exited)),
    ?assertEqual(ok,
        ar_http_body_budget:reserve(Exited, 30, IP, unranked)),
    ok = ar_test_await:until(body_budget_baseline, fun() ->
        ar_http_body_budget:used() == Baseline
    end),
    %% Messages the budget does not know leave it running.
    Budget ! unknown,
    ok = gen_server:cast(Budget, unknown),
    ?assertEqual(ok, gen_server:call(Budget, unknown)),
    ?assertEqual(Budget, whereis(ar_http_body_budget)),
    ?assertEqual(Baseline, ar_http_body_budget:used()).

%% @doc Read a body through ar_http_req:body/2 with the calling process in
%% the place of the server: it gets the reads of the node and the flow the
%% node adds, and answers the reads. Return the request process, which keeps
%% what it reserved until it ends. BodyLength is the declared length of the
%% body or undefined.
start_body_read(Version, BodyLength, SizeLimit) ->
    Server = self(),
    Req = #{ pid => Server, streamid => 1, has_body => true,
             version => Version, body_length => BodyLength,
             method => <<"POST">>, path => <<"/tx">>, headers => #{} },
    spawn(fun() ->
        Server ! {body_result, self(), catch ar_http_req:body(Req, SizeLimit)},
        receive release -> ok end
    end).

%% @doc Run Fun with a request process that reads a body over HTTP/1.1 (see
%% start_body_read/3), and end the process and its reads whatever Fun does.
with_body_read(BodyLength, SizeLimit, Fun) ->
    with_body_read('HTTP/1.1', BodyLength, SizeLimit, Fun).

with_body_read(Version, BodyLength, SizeLimit, Fun) ->
    Request = start_body_read(Version, BodyLength, SizeLimit),
    try
        Fun(Request)
    after
        MonitorRef = monitor(process, Request),
        exit(Request, kill),
        _ = down_reason(MonitorRef, Request),
        flush_reads()
    end.

flush_reads() ->
    case next_read(0) of
        no_read -> ok;
        _Read -> flush_reads()
    end.

%% @doc Return {Reader, Ref, Length, Flow} of the next read of the node:
%% the Length the read waits for and the Flow the node added before it.
expect_read() ->
    case next_read(5000) of
        no_read -> erlang:error(no_read);
        Read -> Read
    end.

%% A read of the node comes after the flow it adds. Flow without a read
%% counts as a read here, of Length 0 and with no reader.
next_read(TimeoutMs) ->
    receive
        {{_Server, 1}, {read_body, Reader, Ref, Length, _Period}} ->
            {Reader, Ref, Length, added_flow(0)}
    after TimeoutMs ->
        case added_flow(0) of
            0 -> no_read;
            Flow -> {undefined, undefined, 0, Flow}
        end
    end.

added_flow(Flow) ->
    receive
        {{_Server, 1}, {add_body_flow, Bytes}} -> added_flow(Flow + Bytes)
    after 0 ->
        Flow
    end.

%% @doc Answer a read with Data, with more of the body to come.
deliver({Reader, Ref, _Length, _Flow}, Data) ->
    Reader ! {request_body, Ref, nofin, Data}.

%% @doc Answer a read with the last Data of a body of BodyLength bytes.
deliver_last({Reader, Ref, _Length, _Flow}, BodyLength, Data) ->
    Reader ! {request_body, Ref, fin, BodyLength, Data}.

body_result(Request) ->
    receive {body_result, Request, Result} -> Result
    after 5000 -> erlang:error(no_body_result)
    end.

%% @doc Reserve up to Bytes of the body budget, as hold_body_bytes/3 reserves
%% all of them.
hold_body_bytes_up_to(Bytes, IP, PeerClass) ->
    Parent = self(),
    spawn(fun() ->
        Parent ! {reserve_result, self(),
                  ar_http_body_budget:reserve_up_to(self(), Bytes, IP,
                      PeerClass)},
        receive release -> ok end
    end).

%% @doc Reserve Bytes of the body budget for IP from a new process that keeps
%% them until it gets release.
hold_body_bytes(Bytes, IP, PeerClass) ->
    Parent = self(),
    spawn(fun() ->
        Parent ! {reserve_result, self(),
                  ar_http_body_budget:reserve(Bytes, IP, PeerClass)},
        receive release -> ok end
    end).

%% @doc Reserve Bytes of the body budget for IP as a request does for the
%% bytes its client may send before it asks for any, from a new process
%% that keeps them until it gets release.
hold_initial_body_bytes(Bytes, IP, PeerClass) ->
    Parent = self(),
    spawn(fun() ->
        Parent ! {reserve_result, self(),
                  ar_http_body_budget:reserve_initial(Bytes, IP, PeerClass)},
        receive release -> ok end
    end).

%% @doc Return the count of the request body timeouts the limiter groups
%% have charged for. A worker counts a charge when it gets to it, so every
%% worker answers a call first.
body_timeout_charges() ->
    lists:sum([
        begin
            _ = arweave_limiter_group:info(GroupID),
            case prometheus_counter:value(
                    ar_limiter_body_timeout_charges_total,
                    [atom_to_list(GroupID)]) of
                undefined -> 0;
                Count -> Count
            end
        end
        || GroupID <- arweave_config:limiter_groups()]).

reserve_result(Holder) ->
    receive {reserve_result, Holder, Result} -> Result
    after 5000 -> erlang:error(reserve_timeout)
    end.

with_body_budget(Budget, Reserve, TrustedReserve, PeerLimit, Fun) ->
    Settings = [{[network, server, http, max_body_bytes_in_flight], Budget},
                {[network, server, http, ranked_peer_body_bytes_reserve], Reserve},
                {[network, server, http, trusted_peer_body_bytes_reserve],
                    TrustedReserve},
                {[network, server, http, peer_body_bytes_in_flight], PeerLimit}],
    %% The options are not set by default, which only forcing can restore.
    Previous = maps:from_list(
        [{Key, arweave_config:get(Key)} || {Key, _} <- Settings]),
    [ok = arweave_config:set(Key, Value) || {Key, Value} <- Settings],
    try
        Fun()
    after
        ok = arweave_config:internal_force_config(Previous)
    end.

cut_off(ElapsedMs) when ElapsedMs >= ?GRACE_MS,
        ElapsedMs < ?GRACE_MS + ?CUT_OFF_SLACK_MS ->
    cut_off;
cut_off(ElapsedMs) ->
    {elapsed_ms, ElapsedMs}.

%% @doc POST /tx with the given declared body size, let SendBody send the body,
%% and return the reply status and the time it took to arrive.
post_tx(ContentLength, SendBody) ->
    post(<<"/tx">>, ContentLength, SendBody).

post(Path, ContentLength, SendBody) ->
    request(Path, ["content-length: ", integer_to_list(ContentLength), "\r\n"],
        SendBody).

%% @doc POST without a declared body length. SendBody sends the body with
%% send_chunk/2 and ends it with send_last_chunk/1.
post_chunked(Path, SendBody) ->
    request(Path, "transfer-encoding: chunked\r\n", SendBody).

%% @doc The same for a GET with a body.
get_chunked(Path, SendBody) ->
    {<<"HTTP/1.1 ", Status:3/binary, _/binary>>, ElapsedMs} =
        do_request("GET", Path, "transfer-encoding: chunked\r\n", SendBody),
    {Status, ElapsedMs}.

send_chunk(Socket, Data) ->
    gen_tcp:send(Socket,
        [integer_to_list(byte_size(Data), 16), "\r\n", Data, "\r\n"]).

send_last_chunk(Socket) ->
    gen_tcp:send(Socket, "0\r\n\r\n").

%% @doc POST to Path with the header lines in Headers, let SendBody send the
%% body, and return the reply status and the time it took to arrive.
request(Path, Headers, SendBody) ->
    {<<"HTTP/1.1 ", Status:3/binary, _/binary>>, ElapsedMs} =
        do_request(Path, Headers, SendBody),
    {Status, ElapsedMs}.

%% @doc Return what the node sends first in reply to the POST of request/3:
%% the status line and the headers.
reply_head(Path, Headers, SendBody) ->
    {Reply, _ElapsedMs} = do_request(Path, Headers, SendBody),
    Reply.

do_request(Path, Headers, SendBody) ->
    do_request("POST", Path, Headers, SendBody).

do_request(Method, Path, Headers, SendBody) ->
    {_, _, _, _, Port} = ar_test_node:peer_ip(main),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, false}]),
    Start = erlang:monotonic_time(millisecond),
    ok = gen_tcp:send(Socket, [
        Method, " ", Path, " HTTP/1.1\r\n",
        "host: 127.0.0.1:", integer_to_list(Port), "\r\n",
        "x-network: ", ?NETWORK_NAME, "\r\n",
        Headers, "\r\n"
    ]),
    Sender = spawn_link(fun() -> SendBody(Socket) end),
    try
        {ok, Reply} = gen_tcp:recv(Socket, 0, 60_000),
        {Reply, erlang:monotonic_time(millisecond) - Start}
    after
        unlink(Sender),
        exit(Sender, kill),
        gen_tcp:close(Socket)
    end.

send_in_parts(_Socket, <<>>, _PartSize, _IntervalMs) ->
    ok;
send_in_parts(Socket, Data, PartSize, IntervalMs) ->
    Size = min(PartSize, byte_size(Data)),
    <<Part:Size/binary, Rest/binary>> = Data,
    case gen_tcp:send(Socket, Part) of
        ok ->
            case Rest of
                <<>> ->
                    ok;
                _ ->
                    timer:sleep(IntervalMs),
                    send_in_parts(Socket, Rest, PartSize, IntervalMs)
            end;
        {error, _} ->
            ok
    end.
