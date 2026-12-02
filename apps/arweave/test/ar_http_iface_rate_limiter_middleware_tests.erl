%%% @doc Tests for the routing of HTTP paths to rate limiter groups.
-module(ar_http_iface_rate_limiter_middleware_tests).
-test_category([fast]).

-include_lib("eunit/include/eunit.hrl").

-define(H, "BNttzDav3jHVnNiV7nYbQv-GY0HQ-4XXsdkE5K9ylHQ").

block_gossip_paths_test() ->
    lists:foreach(
        fun(Path) -> ?assertEqual({Path, block_gossip}, route(Path)) end, [
        "/block_announcement",
        "/block",
        "/block2",
        "/block/hash/" ?H,
        "/block/height/100",
        "/block/hash/" ?H "/timestamp",
        "/block/current",
        "/block2/hash/" ?H,
        "/block2/height/100",
        "/recent_hash_list"
    ]).

gossip_paths_test() ->
    lists:foreach(fun(Path) -> ?assertEqual({Path, gossip}, route(Path)) end, [
        "/tx",
        "/tx/" ?H,
        "/tx/pending",
        "/tx2",
        "/tx2/" ?H,
        "/unconfirmed_tx/" ?H,
        "/unconfirmed_tx2/" ?H
    ]).

other_paths_test() ->
    lists:foreach(fun({Path, Group}) -> ?assertEqual({Path, Group}, route(Path)) end, [
        {"/block/hash/" ?H "/hash_list", block_index},
        {"/block/height/100/wallet_list", wallet_list},
        {"/block/height/100/wallet/" ?H "/balance", general},
        {"/chunk/", post_chunk},
        {"/recent_hash_list_diff", recent_hash_list_diff},
        {"/ecdsa_settled/0", ecdsa_settled},
        {"/tx/" ?H "/data", general},
        {"/tx/" ?H "/offset", general},
        {"/tx/" ?H "/status", general},
        {"/chunk", post_chunk},
        {"/chunk/100", chunk},
        {"/chunk2/100", chunk},
        {"/info", general},
        {"/price/100", general},
        {"/data_roots/100", general},
        {"/coordinated_mining/h1", general}
    ]).

route(Path) ->
    SplitPath = ar_http_iface_server:split_path(list_to_binary(Path)),
    {Path, ar_http_iface_rate_limiter_middleware:path_to_limiter_ref(SplitPath)}.
