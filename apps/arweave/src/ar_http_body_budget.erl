%%% @doc Node-wide budget for the bytes of HTTP request bodies in flight.
%%%
%%% A request process reserves the bytes of its body before the server reads
%%% them from the client, and the reservation lasts until the process exits,
%%% which covers the handling of the body too. Ranked and trusted peers may
%%% also use a reserved part of the budget, trusted peers a further part
%%% reserved for them alone, and every unranked IP address may only hold a
%%% share of what is left for unranked peers.
%%%
%%% The requests of an unranked IP address may also wait for only so many of
%%% the bytes reserved for them at a time (see ?PEER_UNRECEIVED_BYTES). A
%%% longer body is reserved part by part as it arrives. Its whole declared
%%% length still counts against the share of the address from the start, so
%%% that the address starts no body its share has no room to finish. A
%%% request whose client may send before the request asks for any bytes is
%%% let in while the address waits for no more than
%%% ?PEER_MAX_UNRECEIVED_BYTES with it (see reserve_initial/3).
%%%
%%% The four limits are configuration options. One that is not set is sized
%%% from the memory of the system and what the node expects to allocate. See
%%% limits/3.
-module(ar_http_body_budget).

-behaviour(gen_server).

-export([start_link/0, reserve/3, reserve/4, reserve_initial/3,
         reserve_declared/4, reserve_up_to/4, received/2, release/2,
         limits/0, limits/3]).

-ifdef(AR_TEST).
-export([used/0]).
-endif.

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-include_lib("arweave/include/ar.hrl").
-include_lib("arweave_config/include/arweave_config.hrl").

%% The share of the memory not expected to be used otherwise that request
%% bodies in flight may take, as a divisor.
-define(MEMORY_SHARE, 16).

%% The share of the budget only ranked and trusted peers may use, as a
%% divisor.
-define(RANKED_SHARE, 4).

%% The share of the budget only trusted peers may use, as a divisor: half of
%% the share above.
-define(TRUSTED_SHARE, 8).

%% The share of what unranked peers may hold together that one unranked IP
%% address may hold, as a divisor. With the largest budget it gives the
%% largest value per address: (2 GiB - 512 MiB) / 24 = 64 MiB.
-define(PEER_SHARE, 24).

%% The reserved bytes the requests of one unranked IP address may ask for
%% while they are waiting for them together. Bytes a request has received do
%% not count: sending them is what holding them costs. The bytes a client
%% may send before its request asks for any count, and a request is let in
%% with them past this bound, up to the one below.
-define(PEER_UNRECEIVED_BYTES, (2 * ?MiB)).

%% The reserved bytes the requests of one unranked IP address may be waiting
%% for together when one more is let in with bytes its client may send
%% before the request asks for any (see reserve_initial/3). It leaves room
%% for 32 HTTP/2 streams that start with a full window while the address
%% waits for all its requests have asked for.
-define(PEER_MAX_UNRECEIVED_BYTES, (2 * ?PEER_UNRECEIVED_BYTES)).

%% The least a request gets of the bytes above when it asks for more, and
%% the least share of them a request may hold when its address has many
%% bodies on their way: an HTTP/2 client with more to send may wait for a
%% window of a full frame (see ar_http_body_flow_h).
-define(MIN_UNRECEIVED_SHARE_BYTES, 16384).

%% The RandomX datasets a node builds for packing: 512 MiB, 4 GiB and 2 GiB.
%% See apps/arweave/lib/Makefile. A test build does not build them.
-ifdef(AR_TEST).
-define(RANDOMX_DATASETS_BYTES, 0).
-else.
-define(RANDOMX_DATASETS_BYTES, ((512 + 4096 + 2048) * ?MiB)).
-endif.

%% How often the limits are worked out again: the configuration and the
%% mining cache may change while the node runs.
-define(REFRESH_INTERVAL_MS, 60000).

%% How long a request waits for the server to answer a reservation. The
%% server answers in microseconds, and the reader of a body is taken for
%% stalled when its request does not hear from it for three seconds (see
%% ar_http_req), during which it may reserve twice and read for a second.
-define(RESERVE_TIMEOUT_MS, 500).

%% What a request process holds.
-record(reservation, {
    monitor_ref,
    ip,
    peer_class,
    %% Bytes reserved.
    bytes = 0,
    %% The reserved bytes the request has not received yet.
    unreceived = 0,
    %% The bytes of a declared length that are not reserved yet.
    pending = 0
}).

%% What the request processes of an unranked IP address hold together.
-record(peer, {
    bytes = 0,
    unreceived = 0,
    pending = 0,
    %% The count of the processes with bytes unreceived or pending.
    readers = 0
}).

-record(state, {
    %% {Budget, RankedReserve, TrustedReserve, PeerLimit} in bytes.
    limits,
    %% Bytes reserved by all request processes.
    used = 0,
    %% Bytes reserved by request processes of peers that are not trusted.
    untrusted_used = 0,
    %% Bytes reserved by request processes of unranked peers.
    unranked_used = 0,
    %% IP => #peer{} of the unranked peer.
    peers = #{},
    %% Pid => #reservation{}.
    reservations = #{}
}).

%%%===================================================================
%%% Public interface.
%%%===================================================================

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Reserve Bytes of the budget for the calling process, which serves a
%% request from the IP address of a trusted, ranked or unranked peer, until
%% it exits. Return ok or exhausted.
reserve(Bytes, IP, PeerClass) ->
    reserve(self(), Bytes, IP, PeerClass).

%% @doc Reserve Bytes of the budget for the request process Pid, as
%% reserve/3 does for the calling process.
reserve(Pid, Bytes, IP, PeerClass)
        when is_integer(Bytes), Bytes >= 0,
            (PeerClass == trusted orelse PeerClass == ranked
                orelse PeerClass == unranked) ->
    case call_reserve({reserve, Pid, Bytes, IP, PeerClass}) of
        timeout ->
            exhausted;
        Result ->
            Result
    end.

%% @doc Reserve the Bytes the client of the calling request process may
%% send before the request asks for any, as reserve/3 does. Return exhausted
%% also when the requests of the unranked IP address would wait for more
%% than ?PEER_MAX_UNRECEIVED_BYTES together.
reserve_initial(Bytes, IP, PeerClass)
        when is_integer(Bytes), Bytes >= 0,
            (PeerClass == trusted orelse PeerClass == ranked
                orelse PeerClass == unranked) ->
    case call_reserve({reserve_initial, self(), Bytes, IP, PeerClass}) of
        timeout ->
            exhausted;
        Result ->
            Result
    end.

%% @doc Count Bytes of a body of a declared length against the limits for
%% the request process Pid and reserve as many of them as its IP address may
%% wait for now. Return {ok, Reserved}, or exhausted when the limits have no
%% room for all of Bytes. reserve_up_to/4 reserves the rest.
reserve_declared(Pid, Bytes, IP, PeerClass)
        when is_integer(Bytes), Bytes > 0,
            (PeerClass == trusted orelse PeerClass == ranked
                orelse PeerClass == unranked) ->
    case call_reserve({reserve_declared, Pid, Bytes, IP, PeerClass}) of
        timeout ->
            exhausted;
        Result ->
            Result
    end.

%% @doc Reserve as many of Bytes as there is room for, for the request
%% process Pid. Return {ok, Reserved} with at least one byte reserved,
%% {capped, Reserved} when the IP address may wait for no more than
%% Reserved of them now, which may be none, exhausted, or timeout when the
%% server did not answer in time. The server may still reserve bytes after a
%% timeout, and the caller does not learn how many, so it is to end the
%% request.
reserve_up_to(Pid, Bytes, IP, PeerClass)
        when is_integer(Bytes), Bytes > 0,
            (PeerClass == trusted orelse PeerClass == ranked
                orelse PeerClass == unranked) ->
    call_reserve({reserve_up_to, Pid, Bytes, IP, PeerClass}).

%% @doc Ask the server for a reservation and return timeout when it does
%% not answer in time. Bytes the server reserves after that stay reserved
%% until the request process exits, as any others do.
call_reserve(Request) ->
    try
        gen_server:call(?MODULE, Request, ?RESERVE_TIMEOUT_MS)
    catch
        exit:{timeout, _} ->
            timeout
    end.

%% @doc Tell that the request process Pid has received Bytes of what it
%% has reserved.
received(_Pid, 0) ->
    ok;
received(Pid, Bytes) when is_integer(Bytes), Bytes > 0 ->
    gen_server:cast(?MODULE, {received, Pid, Bytes}).

%% @doc Give back Bytes of what the request process Pid has reserved and
%% not received.
release(_Pid, 0) ->
    ok;
release(Pid, Bytes) when is_integer(Bytes), Bytes > 0 ->
    gen_server:cast(?MODULE, {release, Pid, Bytes}).

-ifdef(AR_TEST).
%% @doc Return the bytes reserved by all request processes.
used() ->
    gen_server:call(?MODULE, used).
-endif.

%% @doc Return {Budget, RankedReserve, TrustedReserve, PeerLimit}, the limits
%% in force.
limits() ->
    gen_server:call(?MODULE, limits).

%% @doc Return {Budget, RankedReserve, TrustedReserve, PeerLimit} for the
%% Configured tuple of the same, where undefined stands for an option that is
%% not set, on a system with SystemMemory bytes of which the node expects to
%% allocate ExpectedBytes. SystemMemory may be undefined.
limits({Budget, Reserve, TrustedReserve, PeerLimit}, SystemMemory,
        ExpectedBytes) ->
    Budget2 =
        case {Budget, SystemMemory} of
            {undefined, undefined} ->
                ?HTTP_MIN_BODY_BYTES_IN_FLIGHT;
            {undefined, _} ->
                clamp((SystemMemory - ExpectedBytes) div ?MEMORY_SHARE,
                    ?HTTP_MIN_BODY_BYTES_IN_FLIGHT,
                    ?HTTP_MAX_BODY_BYTES_IN_FLIGHT);
            _ ->
                Budget
        end,
    Reserve2 =
        case Reserve of
            undefined -> Budget2 div ?RANKED_SHARE;
            _ -> min(Budget2, Reserve)
        end,
    TrustedReserve2 =
        case TrustedReserve of
            undefined -> Budget2 div ?TRUSTED_SHARE;
            _ -> min(Budget2, TrustedReserve)
        end,
    PeerLimit2 =
        case PeerLimit of
            undefined ->
                clamp((Budget2 - Reserve2) div ?PEER_SHARE,
                    ?HTTP_MIN_PEER_BODY_BYTES_IN_FLIGHT,
                    ?HTTP_MAX_PEER_BODY_BYTES_IN_FLIGHT);
            _ ->
                PeerLimit
        end,
    {Budget2, Reserve2, TrustedReserve2, PeerLimit2}.

%%%===================================================================
%%% Generic server callbacks.
%%%===================================================================

init([]) ->
    {ok, refresh_limits(#state{})}.

handle_call({reserve, Pid, Bytes, IP, PeerClass}, _From, State) ->
    Reservation = reservation(Pid, IP, PeerClass, State),
    Room = room(Reservation, State),
    {reply, reply_all(Bytes, Room),
        reserve_all(Bytes, Room, Pid, Reservation, State)};

handle_call({reserve_initial, Pid, Bytes, IP, PeerClass}, _From, State) ->
    Reservation = reservation(Pid, IP, PeerClass, State),
    Room = min(room(Reservation, State),
        initial_room(Reservation, State)),
    {reply, reply_all(Bytes, Room),
        reserve_all(Bytes, Room, Pid, Reservation, State)};

handle_call({reserve_declared, Pid, Bytes, IP, PeerClass}, _From, State) ->
    Reservation = reservation(Pid, IP, PeerClass, State),
    case Bytes =< room(Reservation, State) of
        false ->
            {reply, exhausted, State};
        true ->
            #reservation{ pending = Pending } = Reservation,
            Reserved = granted_ahead(Bytes, Reservation, State),
            Reservation2 = with_bytes(Reserved,
                Reservation#reservation{ pending = Pending + Bytes }),
            {reply, {ok, Reserved},
                store_reservation(Pid, Reservation, Reservation2, State)}
    end;

handle_call({reserve_up_to, Pid, Bytes, IP, PeerClass}, _From, State) ->
    Reservation = reservation(Pid, IP, PeerClass, State),
    Room = room(Reservation, State),
    %% A budget without room answers so also when the address may wait for
    %% no more: the request is not to wait for bytes it would not get.
    case granted_ahead(Bytes, Reservation, State) of
        _Granted when Room =< 0 ->
            {reply, exhausted, State};
        0 ->
            {reply, {capped, 0}, State};
        Granted ->
            Reserved = min(Granted, Room),
            Reply =
                case Reserved == Granted andalso Granted < Bytes of
                    true -> {capped, Reserved};
                    false -> {ok, Reserved}
                end,
            {reply, Reply, store_reservation(Pid, Reservation,
                with_bytes(Reserved, Reservation), State)}
    end;

handle_call(limits, _From, State) ->
    {reply, limits_in_force(State), State};

handle_call(used, _From, State) ->
    {reply, State#state.used, State};

handle_call(Request, _From, State) ->
    ?LOG_WARNING([{event, unhandled_call}, {module, ?MODULE}, {request, Request}]),
    {reply, ok, State}.

handle_cast({received, Pid, Bytes}, State) ->
    {noreply, update_reservation(Pid,
        fun(Reservation = #reservation{ unreceived = Unreceived }) ->
            Reservation#reservation{
                unreceived = max(0, Unreceived - Bytes) }
        end, State)};

handle_cast({release, Pid, Bytes}, State) ->
    {noreply, update_reservation(Pid,
        fun(Reservation) ->
            #reservation{ bytes = Reserved, unreceived = Unreceived } =
                Reservation,
            Released = min(Bytes, Reserved),
            Reservation#reservation{
                bytes = Reserved - Released,
                unreceived = max(0, Unreceived - Released) }
        end, State)};

handle_cast(Cast, State) ->
    ?LOG_WARNING([{event, unhandled_cast}, {module, ?MODULE}, {cast, Cast}]),
    {noreply, State}.

handle_info({'DOWN', _MonitorRef, process, Pid, _Reason}, State) ->
    {noreply, remove_reservation(Pid, State)};

handle_info(refresh_limits, State) ->
    {noreply, refresh_limits(State)};

handle_info(Info, State) ->
    ?LOG_WARNING([{event, unhandled_info}, {module, ?MODULE}, {info, Info}]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

%%%===================================================================
%%% Private functions.
%%%===================================================================

clamp(Value, Min, Max) ->
    max(Min, min(Max, Value)).

%% @doc Return the bytes the limits leave the request of the reservation to
%% reserve now, which is negative after a limit was lowered below what is in
%% use. What the other requests of an unranked IP address have pending
%% counts against its share. What the request itself has pending does not.
room(Reservation, State) ->
    #reservation{ ip = IP, peer_class = PeerClass, pending = Pending } =
        Reservation,
    #state{ used = Used, untrusted_used = UntrustedUsed,
            unranked_used = UnrankedUsed, peers = Peers } = State,
    %% An option set at run time applies at once. The automatic values are
    %% those of the last refresh.
    {Budget, Reserve, TrustedReserve, PeerLimit} = limits_in_force(State),
    Room = Budget - Used,
    UntrustedRoom = Budget - TrustedReserve - UntrustedUsed,
    case PeerClass of
        trusted ->
            Room;
        ranked ->
            min(Room, UntrustedRoom);
        unranked ->
            #peer{ bytes = PeerBytes, pending = PeerPending } =
                maps:get(IP, Peers, #peer{}),
            lists:min([Room, UntrustedRoom, Budget - Reserve - UnrankedUsed,
                PeerLimit - PeerBytes - PeerPending + Pending])
    end.

%% @doc Return ok when all of Bytes fit the Room, or exhausted.
reply_all(Bytes, Room) when Bytes =< Room ->
    ok;
reply_all(_Bytes, _Room) ->
    exhausted.

%% @doc Reserve Bytes for the request process Pid when all of them fit the
%% Room.
reserve_all(Bytes, Room, Pid, Reservation, State) when Bytes =< Room ->
    store_reservation(Pid, Reservation, with_bytes(Bytes, Reservation),
        State);
reserve_all(_Bytes, _Room, _Pid, _Reservation, State) ->
    State.

%% @doc Return how many bytes a client may send before the request of the
%% reservation asks for any, given what its IP address waits for.
initial_room(#reservation{ ip = IP, peer_class = unranked }, State) ->
    #peer{ unreceived = PeerUnreceived } =
        maps:get(IP, State#state.peers, #peer{}),
    ?PEER_MAX_UNRECEIVED_BYTES - PeerUnreceived;
initial_room(_Reservation, _State) ->
    infinity.

%% @doc Return how many of Bytes the request of the reservation may reserve
%% now for the bytes its IP address may wait for: all of them, at least
%% ?MIN_UNRECEIVED_SHARE_BYTES, or none.
granted_ahead(Bytes, Reservation, State) ->
    case unreceived_room(Reservation, State) of
        Room when Room >= Bytes ->
            Bytes;
        Room when Room >= ?MIN_UNRECEIVED_SHARE_BYTES ->
            Room;
        _ ->
            0
    end.

%% @doc Return how many more reserved bytes the request of the reservation
%% may wait for. The requests of an unranked IP address that wait for bytes
%% or have a part of their declared length to reserve share
%% ?PEER_UNRECEIVED_BYTES equally, so that none of them waits for the bodies
%% of the others to arrive.
unreceived_room(Reservation = #reservation{ peer_class = unranked }, State) ->
    #reservation{ ip = IP, unreceived = Unreceived } = Reservation,
    #peer{ unreceived = PeerUnreceived, readers = Readers } =
        maps:get(IP, State#state.peers, #peer{}),
    Readers2 = Readers + 1 - reader_count(Reservation),
    Share = max(?PEER_UNRECEIVED_BYTES div Readers2,
        ?MIN_UNRECEIVED_SHARE_BYTES),
    min(?PEER_UNRECEIVED_BYTES - PeerUnreceived, Share - Unreceived);
unreceived_room(_Reservation, _State) ->
    infinity.

reader_count(#reservation{ unreceived = 0, pending = 0 }) ->
    0;
reader_count(_Reservation) ->
    1.

configured_limits() ->
    {arweave_config:get([network, server, http, max_body_bytes_in_flight]),
     arweave_config:get(
        [network, server, http, ranked_peer_body_bytes_reserve]),
     arweave_config:get(
        [network, server, http, trusted_peer_body_bytes_reserve]),
     arweave_config:get([network, server, http, peer_body_bytes_in_flight])}.

%% @doc Return the limits in force: every configured one, and for the rest
%% the automatic value, with the budget of the last refresh.
limits_in_force(#state{ limits = {Budget, _, _, _} }) ->
    case configured_limits() of
        {undefined, Reserve, TrustedReserve, PeerLimit} ->
            limits({Budget, Reserve, TrustedReserve, PeerLimit}, undefined, 0);
        Configured ->
            limits(Configured, undefined, 0)
    end.

refresh_limits(State) ->
    Limits = limits(configured_limits(), ar_util:system_memory(),
            expected_memory()),
    case State#state.limits of
        Limits ->
            ok;
        _ ->
            {Budget, Reserve, TrustedReserve, PeerLimit} = Limits,
            ?LOG_INFO([{event, http_body_budget_limits}, {budget, Budget},
                {ranked_peer_reserve, Reserve},
                {trusted_peer_reserve, TrustedReserve},
                {peer_limit, PeerLimit}])
    end,
    erlang:send_after(?REFRESH_INTERVAL_MS, self(), refresh_limits),
    State#state{ limits = Limits }.

%% @doc Return the bytes the node expects to allocate besides the VM's own
%% memory: the RandomX datasets and the caches sized by the configuration.
expected_memory() ->
    ChunkCache =
        try
            ar_chunk_cache:limit() * ar_chunk_cache:reservation_bytes()
                + ar_chunk_cache:interval_limit()
        catch
            _:_ -> 0
        end,
    MiningCache =
        case arweave_config:get([mining, enabled]) of
            true -> ar_mining_server:cache_limit_bytes();
            _ -> 0
        end,
    ?RANDOMX_DATASETS_BYTES + ChunkCache + MiningCache
        + arweave_config:get([packing, entropy, cache_size]) * ?MiB.

%% @doc Return the reservation of the request process Pid, or a new one for
%% a request from the IP address of a peer of the class.
reservation(Pid, IP, PeerClass, #state{ reservations = Reservations }) ->
    maps:get(Pid, Reservations,
        #reservation{ ip = IP, peer_class = PeerClass }).

%% @doc Return the reservation with Bytes more reserved, which the request
%% has yet to receive and which its declared length no longer has pending.
with_bytes(Bytes, Reservation) ->
    #reservation{ bytes = Reserved, unreceived = Unreceived,
                  pending = Pending } = Reservation,
    Reservation#reservation{ bytes = Reserved + Bytes,
                             unreceived = Unreceived + Bytes,
                             pending = max(0, Pending - Bytes) }.

%% @doc Change the reservation of the request process Pid with Fun, if it
%% has one.
update_reservation(Pid, Fun, State) ->
    case maps:get(Pid, State#state.reservations, not_found) of
        not_found ->
            State;
        Reservation ->
            store_reservation(Pid, Reservation, Fun(Reservation), State)
    end.

%% @doc Put Reservation2 in the place of Reservation for the request process
%% Pid, which the server follows from its first reservation on.
store_reservation(Pid, Reservation, Reservation2, State) ->
    Reservation3 =
        case Reservation2#reservation.monitor_ref of
            undefined ->
                Reservation2#reservation{
                    monitor_ref = erlang:monitor(process, Pid) };
            _ ->
                Reservation2
        end,
    State2 = count_change(Reservation, Reservation3, State),
    State2#state{ reservations =
        maps:put(Pid, Reservation3, State2#state.reservations) }.

remove_reservation(Pid, State) ->
    case maps:take(Pid, State#state.reservations) of
        error ->
            State;
        {Reservation, Reservations} ->
            Empty = Reservation#reservation{ bytes = 0, unreceived = 0,
                                             pending = 0 },
            State2 = count_change(Reservation, Empty, State),
            State2#state{ reservations = Reservations }
    end.

%% @doc Count what Reservation2 holds in the place of what Reservation held
%% against the limits of its peer class.
count_change(Reservation, Reservation2, State) ->
    #reservation{ ip = IP, peer_class = PeerClass, bytes = Bytes } =
        Reservation,
    Delta = Reservation2#reservation.bytes - Bytes,
    Used = State#state.used + Delta,
    case Delta of
        0 ->
            ok;
        _ ->
            arweave_metrics:gauge_set(http_server_body_bytes_in_flight, Used)
    end,
    State2 = State#state{ used = Used },
    case PeerClass of
        trusted ->
            State2;
        ranked ->
            State2#state{
                untrusted_used = State2#state.untrusted_used + Delta };
        unranked ->
            #state{ untrusted_used = UntrustedUsed,
                    unranked_used = UnrankedUsed, peers = Peers } = State2,
            Peer = maps:get(IP, Peers, #peer{}),
            Peer2 = Peer#peer{
                bytes = Peer#peer.bytes + Delta,
                unreceived = Peer#peer.unreceived
                    + Reservation2#reservation.unreceived
                    - Reservation#reservation.unreceived,
                pending = Peer#peer.pending
                    + Reservation2#reservation.pending
                    - Reservation#reservation.pending,
                readers = Peer#peer.readers + reader_count(Reservation2)
                    - reader_count(Reservation) },
            Peers2 =
                case Peer2 == #peer{} of
                    true -> maps:remove(IP, Peers);
                    false -> Peers#{ IP => Peer2 }
                end,
            State2#state{ untrusted_used = UntrustedUsed + Delta,
                          unranked_used = UnrankedUsed + Delta,
                          peers = Peers2 }
    end.
