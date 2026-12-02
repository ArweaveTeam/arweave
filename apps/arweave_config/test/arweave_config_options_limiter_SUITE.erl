%%% @doc CT coverage for the `limiter` option group. Verifies that
%%% every default group id is registered, that spec defaults are
%%% retrievable via `arweave_config:get/1', that the `local_peers'
%%% bypass default holds, and that operator-supplied values are range
%%% checked on set and cross-checked by `validate/0'.
-module(arweave_config_options_limiter_SUITE).
-test_category([fast]).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

suite() ->
    [{timetrap, {seconds, 60}}].

init_per_suite(Config) -> Config.

end_per_suite(_Config) -> ok.

init_per_testcase(_TestCase, Config) ->
    ok = arweave_config:start(),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = arweave_config:stop().

all() ->
    [
        known_group_ids_are_registered,
        spec_default_round_trip,
        local_peers_no_limit_default_is_true,
        override_only_touches_target_field,
        interval_fields_reject_out_of_range,
        infinity_is_rejected_from_set,
        validate_bypass_group_sentinels,
        local_peers_limits_load_without_the_newer_fields,
        peer_limit_follows_concurrency_limit,
        body_timeout_charge_follows_leaky_rate_limit,
        reserves_follow_reduced_concurrency_limit,
        moved_groups_inherit_set_fields,
        moved_groups_inherit_no_limit
    ].

%%====================================================================
%% Test cases
%%====================================================================

known_group_ids_are_registered(_Config) ->
    IDs = arweave_config_options_limiter:group_ids(),
    true = length(IDs) > 0,
    true = lists:member(general, IDs),
    true = lists:member(chunk, IDs),
    true = lists:member(post_chunk, IDs),
    true = lists:member(gossip, IDs),
    true = lists:member(block_gossip, IDs),
    true = lists:member(local_peers, IDs).

%% Every registered group must have a defined `concurrency_limit'
%% reachable via the canonical key. Picks one field as a smoke check
%% for the round-trip; per-field validation is the spec module's job.
%% Bypass groups (`no_limit => true') sentinel their per-limit fields
%% with `infinity', so the round-trip accepts either a non-negative
%% integer or the `infinity' atom.
spec_default_round_trip(_Config) ->
    [begin
        Value = arweave_config:get([limiter, ID, concurrency_limit]),
        ?assert(Value =:= infinity orelse is_integer(Value))
     end || ID <- arweave_config_options_limiter:group_ids()].

local_peers_no_limit_default_is_true(_Config) ->
    true = arweave_config:get([limiter, local_peers, no_limit]),
    %% Every other registered group defaults to no_limit = false.
    [?assertEqual(
        {ID, false},
        {ID, arweave_config:get([limiter, ID, no_limit])})
     || ID <- arweave_config_options_limiter:group_ids(), ID =/= local_peers].

override_only_touches_target_field(_Config) ->
    DefaultSliding =
        arweave_config:get([limiter, chunk, sliding_window_limit]),
    DefaultGeneralConcurrency =
        arweave_config:get([limiter, general, concurrency_limit]),
    ok = arweave_config:set([limiter, chunk, concurrency_limit], 999),
    999 = arweave_config:get([limiter, chunk, concurrency_limit]),
    %% Sibling field on the same group is untouched.
    DefaultSliding =
        arweave_config:get([limiter, chunk, sliding_window_limit]),
    %% Different group is untouched.
    DefaultGeneralConcurrency =
        arweave_config:get([limiter, general, concurrency_limit]).

%% @doc Every timer-driven field must be between 1 ms and one day.
interval_fields_reject_out_of_range(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        lists:foreach(
            fun(Field) ->
                Key = [limiter, chunk, Field],
                ?assertMatch({error, _}, arweave_config:set(Key, 0), Field),
                ?assertMatch({error, _},
                    arweave_config:set(Key, 86_400_001), Field),
                ?assertEqual(ok, arweave_config:set(Key, 1), Field),
                ?assertEqual(ok, arweave_config:set(Key, 86_400_000), Field),
                ?assertEqual(86_400_000, arweave_config:get(Key), Field)
            end,
            [sliding_window_duration, leaky_tick_ms,
             timestamp_cleanup_tick_ms])
    end),
    ok.

%% @doc `infinity' is a code-only sentinel: an operator can never set
%% it, not even on the bypass group whose default it is.
infinity_is_rejected_from_set(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        lists:foreach(
            fun(Field) ->
                Key = [limiter, chunk, Field],
                ?assertMatch({error, _},
                    arweave_config:set(Key, infinity), Field),
                ?assertMatch({error, _},
                    arweave_config:set(Key, <<"infinity">>), Field)
            end,
            [sliding_window_limit, sliding_window_duration,
             leaky_rate_limit, leaky_tick_ms, tick_reduction,
             concurrency_limit, timestamp_cleanup_tick_ms]),
        ?assertMatch({error, _},
            arweave_config:set([limiter, local_peers, concurrency_limit],
                infinity)),
        ?assertEqual(infinity,
            arweave_config:get([limiter, local_peers, concurrency_limit]))
    end),
    ok.

%% @doc A bypass group keeps its `infinity' sentinels; switching
%% limiting on for it without supplying integers is caught post-load.
validate_bypass_group_sentinels(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        ?assertEqual(ok, arweave_config_validate:run()),
        ok = arweave_config:set([limiter, local_peers, no_limit], false),
        ?assertEqual(
            {error, <<"limiter.local_peers.sliding_window_limit must be "
                      "an integer, not infinity">>},
            arweave_config_validate:run())
    end),
    ok.

%% @doc A configuration that turns limiting on for local peers with the
%% limits that had to be given before the per-peer limit, the reserves and
%% the body timeout charge existed still loads, and leaves those inactive.
local_peers_limits_load_without_the_newer_fields(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n  local_peers:\n    no_limit: false\n"
              "    sliding_window_limit: 10\n"
              "    sliding_window_duration: 1000\n"
              "    leaky_rate_limit: 100\n"
              "    leaky_tick_ms: 30000\n"
              "    tick_reduction: 100\n"
              "    concurrency_limit: 50\n"
              "    timestamp_cleanup_tick_ms: 120000\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_validate:run()),
        Get =
            fun(Field) ->
                arweave_config:get([limiter, local_peers, Field])
            end,
        ?assertEqual(50,
            arweave_config:limiter_peer_reserve(local_peers,
                peer_concurrency_limit, Get(peer_concurrency_limit), 50)),
        ?assertEqual({0, 0, 0},
            {Get(ranked_peer_reserve), Get(trusted_peer_reserve),
             Get(body_timeout_charge)})
    end),
    ok.

%% @doc A group whose per-peer limit is not set gives one address all the
%% slots of the concurrency limit in force. The general and the gossip group
%% keep their own per-peer limits.
body_timeout_charge_follows_leaky_rate_limit(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n  general:\n    leaky_rate_limit: 50\n"
              "  chunk:\n    leaky_rate_limit: 50\n"
              "    body_timeout_charge: 7\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_validate:run()),
        Charge =
            fun(GroupID) ->
                arweave_config:limiter_body_timeout_charge(
                    arweave_config:get(
                        [limiter, GroupID, body_timeout_charge]),
                    arweave_config:get([limiter, GroupID, leaky_rate_limit]))
            end,
        %% A fifth of the limit of 50 the file sets.
        ?assertEqual(10, Charge(general)),
        %% A charge that is set stays as it is.
        ?assertEqual(7, Charge(chunk))
    end),
    ok.

peer_limit_follows_concurrency_limit(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n  chunk:\n    concurrency_limit: 400\n"
              "  general:\n    concurrency_limit: 400\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_validate:run()),
        PeerLimit =
            fun(GroupID) ->
                arweave_config:limiter_peer_reserve(GroupID,
                    peer_concurrency_limit,
                    arweave_config:get(
                        [limiter, GroupID, peer_concurrency_limit]),
                    arweave_config:get([limiter, GroupID, concurrency_limit]))
            end,
        ?assertEqual(400, PeerLimit(chunk)),
        ?assertEqual(32, PeerLimit(general)),
        %% Uploads have a limit of their own.
        ?assertEqual(32, PeerLimit(post_chunk)),
        ok = arweave_config:set([limiter, chunk, peer_concurrency_limit], 25),
        ?assertEqual(25, PeerLimit(chunk))
    end),
    ok.

%% @doc A configuration file that only lowers the concurrency limit of a
%% group, as one written before the reserves existed may, still loads: a
%% reserve that is not set follows the limit. A reserve set above the limit
%% is refused.
reserves_follow_reduced_concurrency_limit(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n  general:\n    concurrency_limit: 20\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_validate:run()),
        Reserve =
            fun(GroupID, Field) ->
                arweave_config:limiter_peer_reserve(GroupID, Field,
                    arweave_config:get([limiter, GroupID, Field]),
                    arweave_config:get([limiter, GroupID, concurrency_limit]))
            end,
        %% A fifth of the 20 slots is kept for ranked peers and a fifteenth
        %% for trusted peers, which leaves 16 for unranked peers.
        ?assertEqual(4, Reserve(general, ranked_peer_reserve)),
        ?assertEqual(1, Reserve(general, trusted_peer_reserve)),
        %% The gossip group keeps its limit of 150: half of it for ranked
        %% peers and a sixth for trusted peers.
        ?assertEqual(75, Reserve(gossip, ranked_peer_reserve)),
        ?assertEqual(25, Reserve(gossip, trusted_peer_reserve)),
        %% So does the block gossip group.
        ?assertEqual(75, Reserve(block_gossip, ranked_peer_reserve)),
        ?assertEqual(25, Reserve(block_gossip, trusted_peer_reserve)),
        %% A group without reserves keeps none.
        ?assertEqual(0, Reserve(chunk, ranked_peer_reserve)),
        ok = arweave_config:set([limiter, general, ranked_peer_reserve], 21),
        ?assertEqual(21, Reserve(general, ranked_peer_reserve)),
        ?assertEqual(
            {error, <<"limiter.general.ranked_peer_reserve must not exceed "
                      "concurrency_limit">>},
            arweave_config_validate:run())
    end),
    ok.

%% @doc A configuration that sets fields of general or chunk, as one written
%% before gossip, block_gossip and post_chunk existed may, sets them for
%% those groups too, except where it sets a value for them itself.
moved_groups_inherit_set_fields(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        Get = fun(GroupID, Field) ->
            arweave_config:get([limiter, GroupID, Field])
        end,
        GossipPeerLimit = Get(gossip, peer_concurrency_limit),
        FootprintsLimit = Get(footprints, leaky_rate_limit),
        PostChunkLimit = Get(post_chunk, leaky_rate_limit),
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n"
              "  general:\n"
              "    leaky_rate_limit: 1000\n"
              "    sliding_window_limit: 7\n"
              "    peer_concurrency_limit: 8\n"
              "  gossip:\n"
              "    sliding_window_limit: 5\n"
              "  chunk:\n"
              "    concurrency_limit: 300\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_normalize:run()),
        ?assertEqual(ok, arweave_config_validate:run()),
        ?assertEqual(1000, Get(gossip, leaky_rate_limit)),
        ?assertEqual(1000, Get(block_gossip, leaky_rate_limit)),
        ?assertEqual(7, Get(block_gossip, sliding_window_limit)),
        ?assertEqual(300, Get(post_chunk, concurrency_limit)),
        %% A value the configuration sets for the group stays.
        ?assertEqual(5, Get(gossip, sliding_window_limit)),
        %% The per-peer limit is newer than the groups and is not inherited.
        ?assertEqual(GossipPeerLimit, Get(gossip, peer_concurrency_limit)),
        %% Fields that are not set and other groups keep their defaults.
        ?assertEqual(PostChunkLimit, Get(post_chunk, leaky_rate_limit)),
        ?assertEqual(FootprintsLimit, Get(footprints, leaky_rate_limit))
    end),
    ok.

%% @doc A configuration that turns limiting off for general turns it off for
%% the transaction and block paths too.
moved_groups_inherit_no_limit(_Config) ->
    arweave_config:internal_with_test_config(fun() ->
        {ok, LeafMap} = arweave_config_format_yaml:parse(
            <<"limiter:\n  general:\n    no_limit: true\n">>),
        ok = arweave_config:load(LeafMap),
        ?assertEqual(ok, arweave_config_normalize:run()),
        ?assertEqual(ok, arweave_config_validate:run()),
        ?assertEqual(true, arweave_config:get([limiter, gossip, no_limit])),
        ?assertEqual(true,
            arweave_config:get([limiter, block_gossip, no_limit])),
        ?assertEqual(false,
            arweave_config:get([limiter, post_chunk, no_limit]))
    end),
    ok.
