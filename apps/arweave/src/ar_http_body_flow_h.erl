%%% @doc A Cowboy stream handler that leaves it to the request to say how
%%% many bytes of its body the server lets in.
%%%
%%% Cowboy lets in the bytes a body read asks for, and whether a read asks
%%% for any depends on what the server happens to have by then. The node
%%% reserves the bytes of a body in the request body budget before the
%%% server lets them in (see ar_http_req), so it needs the count to be
%%% exact. This handler drops what the reads ask for and lets in what the
%%% request adds with add_flow/2.
%%%
%%% Over HTTP/2 a client may send the initial window of a stream before the
%%% request asks for anything. Cowboy does not count those bytes as let in,
%%% so they use up what the connection lets in for its other streams. This
%%% handler lets them in when the stream starts. Every byte a client may
%%% send is then one the server counts on, on the stream and on the
%%% connection its streams share. The request reserves them in the budget
%%% when the rate limiter lets it in, whether or not it goes on to read its
%%% body (see ar_http_req:reserve_initial_flow/1).
%%%
%%% It goes before cowboy_stream_h in the stream handlers of the listener.
-module(ar_http_body_flow_h).

-behaviour(cowboy_stream).

-export([init/3, data/4, info/3, terminate/3, early_error/5]).
-export([initial_flow/1, min_flow/1, add_flow/2]).

%% The window an HTTP/2 stream starts with, which is the default of the
%% protocol.
-define(HTTP2_INITIAL_STREAM_WINDOW_SIZE, 65535).

%% The least an HTTP/2 client with more to send is sure to send into a
%% window: a client may wait for a window of a full frame, as the client
%% of this node does (stream_window_data_threshold of Gun, 16,384 bytes).
-define(HTTP2_MIN_FLOW_SIZE, 16384).

%%%===================================================================
%%% Public API.
%%%===================================================================

%% @doc Return how many bytes of a body the server lets in before the
%% request adds any, by the HTTP version of the request.
initial_flow('HTTP/2') ->
    ?HTTP2_INITIAL_STREAM_WINDOW_SIZE;
initial_flow(_Version) ->
    %% One byte in fact (see ar_http_iface_server), which lets in one
    %% socket message: the request reserves it when it gets it.
    0.

%% @doc Return the fewest bytes a client with more to send is sure to use
%% when they are all it may send, by the HTTP version of the request.
min_flow('HTTP/2') ->
    ?HTTP2_MIN_FLOW_SIZE;
min_flow(_Version) ->
    1.

%% @doc Let in Bytes more of the body of the request.
add_flow(_Req, 0) ->
    ok;
add_flow(Req, Bytes) when Bytes > 0 ->
    cowboy_req:cast({add_body_flow, Bytes}, Req).

%%%===================================================================
%%% Stream handler callbacks.
%%%===================================================================

init(StreamID, Req, Opts) ->
    {Commands, Next} = cowboy_stream:init(StreamID, Req, Opts),
    {Commands ++ initial_flow_commands(Req), Next}.

data(StreamID, IsFin, Data, Next) ->
    {Commands, Next2} = cowboy_stream:data(StreamID, IsFin, Data, Next),
    {without_flow(Commands), Next2}.

info(_StreamID, {add_body_flow, Bytes}, Next) ->
    {[{flow, Bytes}], Next};
info(StreamID, Info, Next) ->
    {Commands, Next2} = cowboy_stream:info(StreamID, Info, Next),
    {without_flow(Commands), Next2}.

terminate(StreamID, Reason, Next) ->
    cowboy_stream:terminate(StreamID, Reason, Next).

early_error(StreamID, Reason, PartialReq, Resp, Opts) ->
    cowboy_stream:early_error(StreamID, Reason, PartialReq, Resp, Opts).

%%%===================================================================
%%% Private functions.
%%%===================================================================

initial_flow_commands(#{ version := 'HTTP/2', has_body := true }) ->
    [{flow, initial_flow('HTTP/2')}];
initial_flow_commands(_Req) ->
    %% Cowboy lets in the initial bytes of an HTTP/1.1 body itself.
    [].

without_flow(Commands) ->
    lists:filter(
        fun({flow, _Bytes}) -> false;
           (_Command) -> true
        end,
        Commands).
