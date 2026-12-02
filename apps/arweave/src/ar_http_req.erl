-module(ar_http_req).

-include_lib("arweave/include/ar.hrl").
-include_lib("arweave_config/include/arweave_config.hrl").

-export([body/2, body_read_time/1, reserve_initial_flow/1]).

-define(AR_HTTP_REQ_BODY, '_ar_http_req_body').
-define(AR_HTTP_REQ_BODY_READ_TIME, '_ar_http_req_body_read_time').

%% The process dictionary key holding the count of body bytes the request
%% process reserved when its request was let in.
-define(AR_HTTP_REQ_INITIAL_FLOW, '_ar_http_req_initial_flow').

%% The longest pause after a read that found nothing while the server lets
%% in no more: all of a declared length has come and the end of the body has
%% not, or the IP address of the request may not wait for more bytes now.
%% The time a request pauses for its address does not count for the minimum
%% rate of its body. A request that is still pausing so when
%% ?DEFAULT_HTTP_MAX_BODY_READ_TIME_MS have passed ends as one the budget
%% has no room for.
-define(BODY_POLL_INTERVAL_MS, 100).

%% The first such pause of a row. Every next one is twice as long, so that a
%% body that waits for a moment goes on at once and one that waits long asks
%% ten times a second.
-define(BODY_MIN_POLL_INTERVAL_MS, 5).

body(Req, SizeLimit) ->
    case maps:get(?AR_HTTP_REQ_BODY, Req, not_set) of
        not_set ->
            case cowboy_req:body_length(Req) of
                Length when is_integer(Length), Length > SizeLimit ->
                    {error, body_size_too_large};
                Length ->
                    StartTime = erlang:monotonic_time(),
                    read_complete_body(Req, Length, SizeLimit, StartTime)
            end;
        Body ->
            {ok, Body, Req}
    end.

%% @doc The elapsed time (in native units) to read the request body via `read_complete_body()`
body_read_time(Req) ->
    maps:get(?AR_HTTP_REQ_BODY_READ_TIME, Req, undefined).

%% @doc Reserve the bytes of the body the server lets in before the request
%% asks for any, for the calling request process, which is to read the
%% body. Return ok, or exhausted when the budget has no room for them or the
%% IP address of the request waits for too many bytes already (see
%% ar_http_body_budget:reserve_initial/3).
reserve_initial_flow(Req) ->
    Bytes =
        case cowboy_req:has_body(Req) of
            true ->
                initial_flow(cowboy_req:version(Req),
                    cowboy_req:body_length(Req));
            false ->
                0
        end,
    {IP, PeerClass} = ar_http_iface_rate_limiter_middleware:request_peer(),
    case Bytes > 0 andalso
            ar_http_body_budget:reserve_initial(Bytes, IP, PeerClass) of
        exhausted ->
            arweave_metrics:counter_inc(
                http_server_body_budget_rejections_total),
            exhausted;
        ok ->
            put(?AR_HTTP_REQ_INITIAL_FLOW, Bytes),
            ok;
        false ->
            ok
    end.

%% @doc Return how many bytes of a body of the Length, which may be
%% undefined, the server lets in before the request asks for any.
initial_flow(Version, undefined) ->
    ar_http_body_flow_h:initial_flow(Version);
initial_flow(Version, Length) ->
    min(ar_http_body_flow_h:initial_flow(Version), Length).

%% @doc Read the whole body. The bytes are reserved in the node-wide budget
%% before the server lets them in (see ar_http_body_flow_h): a body without
%% a declared length a read allowance at a time, and one with a declared
%% length as far ahead as its IP address may wait for (see
%% ar_http_body_budget), which is all of it at once unless the body is long
%% or the address has many on their way. What the server lets in before the
%% request asks is reserved when the request is let in (see
%% reserve_initial_flow/1). The reservation lasts until the request process
%% exits. A process linked to the request process does the reads, so that it
%% stops with the request and holds no part of the body after it.
read_complete_body(Req, Length, SizeLimit, StartTime) ->
    Parent = self(),
    Ref = make_ref(),
    {IP, PeerClass} = ar_http_iface_rate_limiter_middleware:request_peer(),
    Version = cowboy_req:version(Req),
    Reader = #{ parent => Parent, ref => Ref, size_limit => SizeLimit,
                ip => IP, peer_class => PeerClass, length => Length,
                min_flow => ar_http_body_flow_h:min_flow(Version) },
    Credit =
        case Length of
            undefined ->
                %% One byte past the size limit tells an oversized body
                %% apart.
                min(initial_flow(Version, Length), SizeLimit + 1);
            _ ->
                initial_flow(Version, Length)
        end,
    Reserved =
        case erase(?AR_HTTP_REQ_INITIAL_FLOW) of
            undefined -> 0;
            Bytes -> Bytes
        end,
    case Credit > Reserved andalso
            ar_http_body_budget:reserve(Parent, Credit - Reserved, IP,
                PeerClass) of
        exhausted ->
            exit_budget_exhausted();
        _ ->
            ok
    end,
    Held = max(Credit, Reserved) + reserve_declared(Length, Credit, Reader),
    Pid = spawn_link(
            fun() ->
                    %% An exit of the reader would end the request process
                    %% over the link, so it reports a failure instead.
                    try
                        do_read_body(Req, Reader, 0, Held, Credit, 0, undefined)
                    catch
                        throw:body_budget_exhausted ->
                            Parent ! {Ref, body_budget_exhausted};
                        _:Reason ->
                            Parent ! {Ref, {failed, Reason}}
                    end
            end),
    TRef = erlang:send_after(?DEFAULT_HTTP_MAX_BODY_READ_TIME_MS, self(),
                             {body_timeout, Ref}),
    Result = accumulate_body(Pid, Ref, Req, [], 0, {StartTime, 0, false}),
    erlang:cancel_timer(TRef),
    flush_messages(Ref),
    case Result of
        {exit_timeout, Received} ->
            log_body_timeout(body_read_cowboy_timeout, Req, Length, Received,
                StartTime),
            ar_http_iface_rate_limiter_middleware:charge_body_timeout(),
            exit(timeout);
        {exit_no_answer, Received} ->
            %% The node did not get to the read in time, which says nothing
            %% about the client, so its address is not charged.
            log_body_timeout(body_read_no_answer, Req, Length, Received,
                StartTime),
            exit(timeout);
        body_budget_exhausted ->
            exit_budget_exhausted();
        _ ->
            Result
    end.

%% @doc Count the bytes of a declared Length past the Credit against the
%% limits of the budget, and return how many of them are reserved at once.
reserve_declared(Length, Credit, Reader)
        when is_integer(Length), Length > Credit ->
    #{ parent := Parent, ip := IP, peer_class := PeerClass } = Reader,
    case ar_http_body_budget:reserve_declared(Parent, Length - Credit, IP,
            PeerClass) of
        {ok, Reserved} ->
            Reserved;
        exhausted ->
            exit_budget_exhausted()
    end;
reserve_declared(_Length, _Credit, _Reader) ->
    0.

%% @doc Log the peer of a body read that ran out of time, how many bytes of
%% the body arrived and how long the read took.
log_body_timeout(Event, Req, Length, Received, StartTime) ->
    ElapsedMs = erlang:convert_time_unit(erlang:monotonic_time() - StartTime,
                                         native, millisecond),
    Peer = ar_http_util:arweave_peer(Req),
    ?LOG_WARNING([{event, Event},
                  {method, cowboy_req:method(Req)},
                  {path, cowboy_req:path(Req)},
                  {peer, arweave_lib_util:format_peer(Peer)},
                  {received_bytes, Received},
                  {content_length, Length},
                  {elapsed_ms, ElapsedMs}]).

%% @doc Count a request refused for the body budget and end the read.
exit_budget_exhausted() ->
    arweave_metrics:counter_inc(http_server_body_budget_rejections_total),
    exit(body_budget_exhausted).

%% @doc Collect the parts of the body the reader Pid sends. Clock is
%% {StartTime, Waited, IsWaiting}: when the read began, for how long the
%% reader has waited because the IP address of the request might not wait
%% for more bytes, both in native time units, and whether it is waiting so
%% now. That time does not count for the minimum rate: the client could
%% not send more then.
accumulate_body(Pid, Ref, Req, Acc, Size, Clock) ->
    {StartTime, Waited, IsWaiting} = Clock,
    receive
        {Ref, more, Data, DataSize} ->
            NewSize = Size + DataSize,
            case is_body_read_too_slow(NewSize, StartTime, Waited) of
                true ->
                    stop_reader(Pid),
                    {exit_timeout, NewSize};
                false ->
                    accumulate_body(Pid, Ref, Req, [Acc | Data], NewSize,
                                    {StartTime, Waited, false})
            end;
        {Ref, wait} ->
            accumulate_body(Pid, Ref, Req, Acc, Size,
                            {StartTime, Waited, true});
        {Ref, waited, Time} ->
            accumulate_body(Pid, Ref, Req, Acc, Size,
                            {StartTime, Waited + Time, false});
        {Ref, ok, Data, _DataSize} ->
            Body = iolist_to_binary([Acc | Data]),
            BodyReadTime = erlang:monotonic_time() - StartTime,
            {ok, Body, with_body_req_fields(Req, Body, BodyReadTime)};
        {Ref, body_size_too_large} ->
            {error, body_size_too_large};
        {Ref, body_budget_exhausted} ->
            body_budget_exhausted;
        {Ref, {failed, timeout}} ->
            %% The server did not answer a read in time. A client that
            %% sends nothing does not end a read so: the read returns
            %% without data when its period ends.
            {exit_no_answer, Size};
        {Ref, {failed, Reason}} ->
            {error, Reason};
        {body_timeout, Ref} when IsWaiting ->
            %% The request ran out of time waiting for the node.
            stop_reader(Pid),
            body_budget_exhausted;
        {body_timeout, Ref} ->
            stop_reader(Pid),
            {exit_timeout, Size}
    after ?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 2000 ->
            %% The reader did not get to report in time.
            stop_reader(Pid),
            {exit_no_answer, Size}
    end.

%% @doc Stop the reader without its exit reaching the request process.
stop_reader(Pid) ->
    unlink(Pid),
    exit(Pid, kill).

%% @doc Whether the client sends the body slower than the minimum rate
%% allows, not counting the Waited time it could not send for.
is_body_read_too_slow(Size, StartTime, Waited) ->
    ElapsedMs = erlang:convert_time_unit(
        erlang:monotonic_time() - StartTime - Waited, native, millisecond),
    ElapsedMs > ?DEFAULT_HTTP_BODY_READ_GRACE_MS
        + Size * 1000 div ?DEFAULT_HTTP_BODY_MIN_RATE_BYTES_PER_S.

%% @doc Read the body part by part and send every part to the request
%% process. Held is the count of bytes reserved for the request and not
%% received yet, and Credit how many of them the server lets in. The server
%% lets in no byte that is not held. Pauses is the count of pauses since
%% the last read that was not followed by one, and WaitSince the time the
%% reader began to wait for its IP address at, or undefined. The reader
%% ends the read itself when the body exceeds the size limit or the budget,
%% so that it lets in no more after that.
do_read_body(Req, Reader, ReadSoFar, Held, Credit, Pauses, WaitSince) ->
    #{ parent := Parent, ref := Ref, size_limit := SizeLimit } = Reader,
    {Flow, Held2, Short} = next_flow(ReadSoFar, Held, Credit, Reader),
    ar_http_body_flow_h:add_flow(Req, Flow),
    Credit2 = Credit + Flow,
    %% The wait ends here when the client gets bytes it may send, so that
    %% the read below counts for the minimum rate.
    WaitSince2 =
        case Flow > 0 of
            true -> end_wait(WaitSince, Reader);
            false -> WaitSince
        end,
    %% The read returns once the server has got Length bytes or the body
    %% has ended, and with what there is when the period ends. It lets in
    %% nothing itself.
    Length = read_length(Credit2, Short, Reader),
    {MoreOrOk, Data, ReadReq} = cowboy_req:read_body(Req,
        #{ length => Length,
           period => ?DEFAULT_HTTP_READ_BODY_PERIOD_MS,
           timeout => ?DEFAULT_HTTP_READ_BODY_PERIOD_MS + 1000 }),
    DataSize = byte_size(Data),
    arweave_metrics:counter_inc(
      http_server_accepted_bytes_total,
      [ar_prometheus_cowboy_labels:label_value(route, #{ req => Req })],
      DataSize),
    ReadSoFar2 = ReadSoFar + DataSize,
    Step =
        case ReadSoFar2 > SizeLimit of
            true ->
                body_size_too_large;
            false ->
                case settle_read(DataSize, MoreOrOk, Held2, Reader) of
                    exhausted ->
                        body_budget_exhausted;
                    Held3 ->
                        {next_step(MoreOrOk, Credit2, DataSize, Short,
                                Reader),
                            Held3}
                end
        end,
    ar_http_body_budget:received(Parent, DataSize),
    WaitSince3 =
        case Step of
            {wait, _} -> begin_wait(WaitSince2);
            _ -> end_wait(WaitSince2, Reader)
        end,
    case Step of
        {body_budget_exhausted, _Held} ->
            Parent ! {Ref, body_budget_exhausted};
        {done, _Held} ->
            Parent ! {Ref, ok, Data, DataSize};
        {Next, Held4} ->
            Pauses2 =
                case Next of
                    read ->
                        Parent ! {Ref, more, Data, DataSize},
                        0;
                    pause ->
                        Parent ! {Ref, more, Data, DataSize},
                        timer:sleep(pause_ms(Pauses)),
                        Pauses + 1;
                    wait ->
                        %% The read returned nothing.
                        Parent ! {Ref, wait},
                        timer:sleep(pause_ms(Pauses)),
                        Pauses + 1
                end,
            do_read_body(ReadReq, Reader, ReadSoFar2, Held4,
                         max(0, Credit2 - DataSize), Pauses2, WaitSince3);
        Failure ->
            Parent ! {Ref, Failure}
    end.

%% @doc Return the time the reader began to wait for its IP address at.
begin_wait(undefined) ->
    erlang:monotonic_time();
begin_wait(WaitSince) ->
    WaitSince.

%% @doc Tell the request process for how long the reader has waited for its
%% IP address, if it has, and return undefined: it does not wait now. The
%% time is measured, so that what the node takes to ask again counts too.
end_wait(undefined, _Reader) ->
    undefined;
end_wait(WaitSince, #{ parent := Parent, ref := Ref }) ->
    Parent ! {Ref, waited, erlang:monotonic_time() - WaitSince},
    undefined.

%% @doc Return {Flow, Held2, Short}: how many more bytes the server is to
%% let in, the bytes held for the request then, and why the reader got
%% fewer than it asked for, if it did: exhausted when the budget had no room
%% for more, and capped when the IP address may not wait for more now (see
%% ar_http_body_budget). The reader lets in all that is left of a declared
%% length. A body without one gets a read allowance more while no more than
%% one is on its way, which leaves at most two outstanding. The reader
%% reserves the bytes it is short of, or as many as it gets. For a body
%% without a declared length it asks for no fewer than min_flow bytes at a
%% time: a client may not send into less (see ar_http_body_flow_h). Over
%% HTTP/1.1 that is one byte and the reader lets in none past the size
%% limit. Over HTTP/2 the last bytes it lets in may reach past the limit by
%% less than min_flow, and the read still ends at the limit.
next_flow(ReadSoFar, Held, Credit, Reader) ->
    Wanted = wanted_flow(ReadSoFar, Credit, Reader),
    Unasked = max(0, Held - Credit),
    {Held2, Short} =
        case Unasked >= Wanted of
            true ->
                {Held, false};
            false ->
                {Reserved, Short2} = top_up(Wanted - Unasked, Reader),
                {Held + Reserved, Short2}
        end,
    {max(0, min(Wanted, Held2 - Credit)), Held2, Short}.

%% @doc Return how long the pause after Pauses pauses in a row is.
pause_ms(Pauses) ->
    %% 5 ms doubled five times is past the longest pause.
    min(?BODY_MIN_POLL_INTERVAL_MS bsl min(Pauses, 5),
        ?BODY_POLL_INTERVAL_MS).

%% @doc Return how many bytes a read waits for when the server lets in
%% Credit. A body that is to get more once its IP address may wait for more
%% does not wait for the last bytes of the credit: a client with more to
%% send may leave fewer than min_flow of them unused (see
%% ar_http_body_flow_h), and the reader is to ask for more as soon as the
%% rest has arrived.
read_length(Credit, capped, #{ min_flow := MinFlow }) ->
    min(max(0, Credit - MinFlow + 1), ?HTTP_BODY_READ_ALLOWANCE_BYTES);
read_length(Credit, _Short, _Reader) ->
    min(Credit, ?HTTP_BODY_READ_ALLOWANCE_BYTES).

%% @doc Return how many more bytes the reader would have the server let in.
wanted_flow(ReadSoFar, Credit, #{ length := Length })
        when is_integer(Length) ->
    max(0, Length - ReadSoFar - Credit);
wanted_flow(_ReadSoFar, Credit, _Reader)
        when Credit > ?HTTP_BODY_READ_ALLOWANCE_BYTES ->
    0;
wanted_flow(ReadSoFar, Credit, Reader) ->
    #{ size_limit := SizeLimit, min_flow := MinFlow } = Reader,
    %% One byte past the size limit tells an oversized body apart.
    Left = SizeLimit + 1 - ReadSoFar - Credit,
    case Left > 0 of
        true ->
            min(max(Left, MinFlow), ?HTTP_BODY_READ_ALLOWANCE_BYTES);
        false ->
            0
    end.

%% @doc Reserve up to Bytes more for the request and return how many the
%% reader got, and false or why they are fewer than Bytes. A budget that
%% does not answer in time ends the read: it may still reserve bytes the
%% reader would not count as held.
top_up(Bytes, Reader) ->
    #{ parent := Parent, ip := IP, peer_class := PeerClass } = Reader,
    case ar_http_body_budget:reserve_up_to(Parent, Bytes, IP, PeerClass) of
        {ok, Bytes} ->
            {Bytes, false};
        {ok, Reserved} ->
            {Reserved, exhausted};
        {capped, Reserved} ->
            {Reserved, capped};
        exhausted ->
            {0, exhausted};
        timeout ->
            throw(body_budget_exhausted)
    end.

%% @doc Take the DataSize bytes a read returned off the Held bytes and
%% return what is left of them, or exhausted. A read may return more than
%% is held, and the end of the body leaves a part of it unused.
settle_read(DataSize, _MoreOrOk, Held, Reader) when DataSize > Held ->
    #{ parent := Parent, ip := IP, peer_class := PeerClass } = Reader,
    case ar_http_body_budget:reserve(Parent, DataSize - Held, IP,
            PeerClass) of
        ok ->
            0;
        exhausted ->
            exhausted
    end;
settle_read(DataSize, ok, Held, #{ parent := Parent }) ->
    ar_http_body_budget:release(Parent, Held - DataSize),
    0;
settle_read(DataSize, more, Held, _Reader) ->
    Held - DataSize.

%% @doc Return what follows a read: done, another read, a pause before it
%% (pause, or wait when the client is not the one to wait for), or
%% body_budget_exhausted. Credit is what the server let in before the
%% read, and Short why the reader got fewer bytes than it asked for, if it
%% did. A body that got nothing and has fewer than min_flow bytes to send
%% waits when its IP address may not wait for more now: the bodies of the
%% address that are on their way make room as they arrive. A body with no
%% bytes on their way and none at the server is exhausted when the budget
%% has no room for more. So is one that got nothing in a read period while
%% the budget left it fewer than min_flow bytes to send: its client may be
%% waiting for more. A body with all of its declared length let in waits for
%% its end.
next_step(ok, _Credit, _DataSize, _Short, _Reader) ->
    done;
next_step(more, Credit, 0, capped, #{ min_flow := MinFlow })
        when Credit < MinFlow ->
    wait;
next_step(more, 0, 0, exhausted, _Reader) ->
    body_budget_exhausted;
next_step(more, 0, 0, _Short, #{ length := undefined }) ->
    body_budget_exhausted;
next_step(more, Credit, 0, exhausted, #{ min_flow := MinFlow })
        when Credit < MinFlow ->
    body_budget_exhausted;
next_step(more, 0, 0, _Short, _Reader) ->
    pause;
next_step(more, _Credit, _DataSize, _Short, _Reader) ->
    read.

flush_messages(Ref) ->
    receive
        {body_timeout, Ref} ->
            flush_messages(Ref);
        {Ref, _, _, _} ->
            flush_messages(Ref);
        {Ref, _} ->
            flush_messages(Ref)
    after 0 ->
            ok
    end.

with_body_req_fields(Req, Body, BodyReadTime) ->
    Req#{
         ?AR_HTTP_REQ_BODY => Body,
         ?AR_HTTP_REQ_BODY_READ_TIME => BodyReadTime }.
