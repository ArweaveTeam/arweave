%% @doc
%% Cowboy2 handler for exporting prometheus metrics.
%%
%% Scrapes are served from the pre-rendered `arweave_metrics_cache'
%% (plain and gzipped), so nothing is collected or formatted on the
%% request thread. Requests the cache can't answer (an uncached registry,
%% a non-text format, or an encoding other than identity/gzip) fall back
%% to a synchronous render.
%% @end
-module(arweave_metrics_cowboy_handler).

%% -behaviour(cowboy_handler).

-export([init/2, terminate/3]).

-include_lib("arweave/include/ar.hrl").

%% ===================================================================
%% cowboy_handler callbacks
%% ===================================================================

init(Req, _Opts) ->
    handle(Req).

terminate(_Reason, _Req, _State) ->
    ok.

%% ===================================================================
%% Private functions
%% ===================================================================

handle(Request) ->
    Method = cowboy_req:method(Request),
    Request1 = gen_response(Method, Request),
    {ok, Request1, undefined}.

gen_response(<<"HEAD">>, Request) ->
    respond(Request);
gen_response(<<"GET">>, Request) ->
    respond(Request);
gen_response(_, Request) ->
    Request.

respond(Request) ->
    Registry0 = cowboy_req:binding(registry, Request, <<"default">>),
    case prometheus_registry:exists(Registry0) of
        false ->
            cowboy_req:reply(404, #{}, <<"Unknown Registry">>, Request);
        Registry ->
            gen_metrics_response(Registry, Request)
    end.

gen_metrics_response(Registry, Request) ->
    Accept = cowboy_req:header(<<"accept">>, Request, <<"text/plain">>),
    AcceptEncoding = cowboy_req:header(<<"accept-encoding">>, Request),
    maybe
        {ok, Format} ?= arweave_metrics_render:negotiate_format(Accept),
        {ok, Encoding} ?= arweave_metrics_render:negotiate_encoding(
            AcceptEncoding),
        {ok, Headers, Body} ?= cached_response(Registry, Format, Encoding),
        cowboy_req:reply(200, Headers, Body, Request)
    else
        not_acceptable ->
            cowboy_req:reply(406, ?CORS_HEADERS, <<>>, Request);
        fallback ->
            synchronous_response(Registry, Request)
    end.

%% @doc Serve the pre-rendered body when the cache has this registry and
%% the client wants the text format in an encoding we keep ready
%% (identity or gzip). Anything else signals `fallback'.
cached_response(Registry, prometheus_text_format, Encoding) ->
    case {Encoding, arweave_metrics_cache:lookup(Registry)} of
        {<<"identity">>, #{content_type := ContentType, identity := Body}} ->
            {ok, response_headers(ContentType, Encoding), Body};
        {<<"gzip">>, #{content_type := ContentType, gzip := Body}} ->
            {ok, response_headers(ContentType, Encoding), Body};
        _ ->
            fallback
    end;
cached_response(_Registry, _Format, _Encoding) ->
    fallback.

%% @doc Original synchronous path: collect, format, encode and reply on
%% the request thread. Used for anything the cache can't answer.
synchronous_response(Registry, Request) ->
    GetHeader =
        fun(Name, Default) ->
                cowboy_req:header(iolist_to_binary(Name), Request, Default)
        end,
    {Code, RespHeaders, Body} = arweave_metrics_render:reply(Registry, GetHeader),
    Headers = prometheus_cowboy:to_cowboy_headers(RespHeaders),
    Headers2 = maps:merge(?CORS_HEADERS, maps:from_list(Headers)),
    cowboy_req:reply(Code, Headers2, Body, Request).

response_headers(ContentType, Encoding) ->
    Headers = #{
                <<"content-type">> => iolist_to_binary(ContentType),
                <<"content-encoding">> => Encoding
               },
    maps:merge(?CORS_HEADERS, Headers).
