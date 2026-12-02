%%% @doc Specs for the `limiter` option group. Each list entry
%%% corresponds to one HTTP API rate-limiter group started by
%%% `arweave_limiter_sup`. A group combines a sliding-window limiter,
%%% a leaky-bucket limiter, a group-wide concurrency cap with a share
%%% reserved for ranked peers and a share reserved for trusted peers, and a
%%% per-peer concurrency cap.
%%%
%%% `default_groups/0` is the single source of truth: it lists every
%%% known group along with the per-field defaults. `specs/0` walks the
%%% map and emits one spec per `[limiter, GroupID, Field]` leaf, so
%%% adding a group is a one-line edit. `groups/0` reverses the
%%% process — it reconstructs the legacy `[#{id => …, ...}]` shape
%%% that `arweave_limiter_sup` consumes.
-module(arweave_config_options_limiter).
-behaviour(arweave_config_options).
-export([
    specs/0,
    group_description/0,
    normalize/0,
    validate/0,
    group_ids/0,
    peer_reserve/4,
    body_timeout_charge/2
]).

-ifdef(AR_TEST).
-export([internal_production_groups/0]).
-endif.

-include_lib("arweave_config/include/arweave_config_deps.hrl").
-include_lib("kernel/include/logger.hrl").

%% Per-group compile-time defaults. A test build raises the limits that
%% are too tight for some test scenarios: ?PRODUCTION_OR_TEST(Production,
%% Test) is the test value there, except while internal_production_groups/0
%% runs.
-ifdef(AR_TEST).
-define(PRODUCTION_OR_TEST(Production, Test),
    case erlang:get(?MODULE) of
        production -> Production;
        _ -> Test
    end).
-else.
-define(PRODUCTION_OR_TEST(Production, Test), Production).
-endif.
-define(LIMITER_TIMESTAMP_CLEANUP_INTERVAL, 120000).
-define(LIMITER_IS_EXTERNAL_REDUCTION_ENABLED, false).

%% A request body timeout costs the peer this share of its leaky bucket, so
%% that five timeouts within a drain interval use it up. The charge follows
%% the leaky rate limit in force unless it is set, see body_timeout_charge/2.
-define(LIMITER_BODY_TIMEOUTS_PER_BUCKET, 5).

%% Upper bound, in milliseconds, for every timer interval: one day.
-define(LIMITER_MAX_INTERVAL_MS, 86_400_000).

%% general
-define(LIMITER_GENERAL_SLIDING_WINDOW_LIMIT, ?PRODUCTION_OR_TEST(3, 0)).
-define(LIMITER_GENERAL_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(450, 45000)).
-define(LIMITER_GENERAL_SLIDING_WINDOW_DURATION, 2000).
-define(LIMITER_GENERAL_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_GENERAL_LEAKY_TICK_REDUCTION, 450).
-define(LIMITER_GENERAL_CONCURRENCY_LIMIT, 150).
%% A node keeps about three general requests in flight to a peer,
%% more only for GET /data_roots, one per storage module. Trusted peers with
%% heavier traffic, such as coordinated mining peers, belong in local peers.
-define(LIMITER_GENERAL_PEER_CONCURRENCY_LIMIT, 32).
%% Ranked peers send little general traffic, so a fifth of the cap is kept
%% for them when the reserve is not set: 30 slots of 150.
-define(LIMITER_GENERAL_RANKED_PEER_RESERVE_DIVISOR, 5).
%% A third of those slots is kept for trusted peers: 10 slots of 150.
-define(LIMITER_GENERAL_TRUSTED_PEER_RESERVE_DIVISOR, 15).

%% gossip
%% Transaction gossip, with a budget of its own. The rate limits match
%% general.
-define(LIMITER_GOSSIP_SLIDING_WINDOW_LIMIT, ?PRODUCTION_OR_TEST(3, 0)).
-define(LIMITER_GOSSIP_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(450, 45000)).
-define(LIMITER_GOSSIP_SLIDING_WINDOW_DURATION, 2000).
-define(LIMITER_GOSSIP_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_GOSSIP_LEAKY_TICK_REDUCTION, 450).
-define(LIMITER_GOSSIP_CONCURRENCY_LIMIT, 150).
%% A node may keep about 30 transaction gossip requests in flight to a peer:
%% 16 transaction emitters when it has few peers, and missing transaction
%% fetches. Typically it keeps one to three.
-define(LIMITER_GOSSIP_PEER_CONCURRENCY_LIMIT, 64).
%% Half of the cap is kept for ranked peers when the reserve is not set: 75
%% slots of 150.
-define(LIMITER_GOSSIP_RANKED_PEER_RESERVE_DIVISOR, 2).
%% A third of those slots is kept for trusted peers: 25 slots of 150.
-define(LIMITER_GOSSIP_TRUSTED_PEER_RESERVE_DIVISOR, 6).

%% block_gossip
%% Block gossip, with a budget of its own, so that the transactions a peer
%% sends do not use up what its blocks need. The limits match gossip.
-define(LIMITER_BLOCK_GOSSIP_SLIDING_WINDOW_LIMIT, ?PRODUCTION_OR_TEST(3, 0)).
-define(LIMITER_BLOCK_GOSSIP_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(450, 45000)).
-define(LIMITER_BLOCK_GOSSIP_SLIDING_WINDOW_DURATION, 2000).
-define(LIMITER_BLOCK_GOSSIP_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_BLOCK_GOSSIP_LEAKY_TICK_REDUCTION, 450).
-define(LIMITER_BLOCK_GOSSIP_CONCURRENCY_LIMIT, 150).
%% A node may keep about 20 block gossip requests in flight to a peer, one
%% per block propagation worker, and more while it fetches blocks from the
%% peer. Typically it keeps one to three.
-define(LIMITER_BLOCK_GOSSIP_PEER_CONCURRENCY_LIMIT, 64).
%% Half of the cap is kept for ranked peers when the reserve is not set: 75
%% slots of 150.
-define(LIMITER_BLOCK_GOSSIP_RANKED_PEER_RESERVE_DIVISOR, 2).
%% A third of those slots is kept for trusted peers: 25 slots of 150.
-define(LIMITER_BLOCK_GOSSIP_TRUSTED_PEER_RESERVE_DIVISOR, 6).

%% chunk
-define(LIMITER_CHUNK_SLIDING_WINDOW_LIMIT, 1000).
-define(LIMITER_CHUNK_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_CHUNK_LEAKY_LIMIT, 6000).
-define(LIMITER_CHUNK_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_CHUNK_LEAKY_TICK_REDUCTION, 6000).
-define(LIMITER_CHUNK_CONCURRENCY_LIMIT, 200).

%% post_chunk
%% Chunk uploads, with slots of their own, so that the uploads of a peer do
%% not hold the slots chunk requests need. The rate limits match chunk.
-define(LIMITER_POST_CHUNK_SLIDING_WINDOW_LIMIT, 1000).
-define(LIMITER_POST_CHUNK_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_POST_CHUNK_LEAKY_LIMIT, 6000).
-define(LIMITER_POST_CHUNK_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_POST_CHUNK_LEAKY_TICK_REDUCTION, 6000).
%% Sized to the default of the post_chunk semaphore, which is how many
%% uploads the node processes at once. The two are set independently, and an
%% upload holds its slot from before its body arrives, so a worker may refuse
%% an upload while the semaphore has room.
-define(LIMITER_POST_CHUNK_CONCURRENCY_LIMIT, 100).
%% The uploads one address may have in flight, so that the other addresses
%% of its worker keep slots.
-define(LIMITER_POST_CHUNK_PEER_CONCURRENCY_LIMIT, 32).

%% get_vdf, get_vdf_session, get_previous_vdf_session
-define(LIMITER_VDF_PEER_NOTE,
    "A configured VDF client or VDF server is counted by its address and "
    "port, and other peers by their address.").

%% data_sync_record
-define(LIMITER_DATA_SYNC_RECORD_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_DATA_SYNC_RECORD_SLIDING_WINDOW_DURATION, 1000).
%% Test build runs unevenly high request rates against this group:
%% e2e suites poll `/data_sync_record' from both the test driver and
%% from the in-cluster sync workers. Upstream commit a7f43d57e also
%% made concurrency group-wide rather than per-peer, so what used to
%% be effectively 40-per-peer is now 40 total. Raise both caps under
%% AR_TEST so the bucket and concurrency budget don't bottleneck.
-define(LIMITER_DATA_SYNC_RECORD_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(20, 10000)).
-define(LIMITER_DATA_SYNC_RECORD_CONCURRENCY_LIMIT,
    ?PRODUCTION_OR_TEST(40, 200)).
-define(LIMITER_DATA_SYNC_RECORD_LEAKY_TICK_REDUCTION,
    ?PRODUCTION_OR_TEST(20, 10000)).
-define(LIMITER_DATA_SYNC_RECORD_LEAKY_TICK_INTERVAL, 30000).

%% footprints
%% The same per-peer budget as general, kept apart so that footprint
%% discovery cannot use up the budget of block and transaction gossip.
-define(LIMITER_FOOTPRINTS_SLIDING_WINDOW_LIMIT, ?PRODUCTION_OR_TEST(3, 0)).
-define(LIMITER_FOOTPRINTS_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(450, 45000)).
-define(LIMITER_FOOTPRINTS_SLIDING_WINDOW_DURATION, 2000).
-define(LIMITER_FOOTPRINTS_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_FOOTPRINTS_LEAKY_TICK_REDUCTION, 450).
-define(LIMITER_FOOTPRINTS_CONCURRENCY_LIMIT, 150).

%% recent_hash_list_diff
-define(LIMITER_RECENT_HASH_LIST_DIFF_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_RECENT_HASH_LIST_DIFF_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_LIMIT, 120).
-define(LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_TICK_REDUCTION, 120).
-define(LIMITER_RECENT_HASH_LIST_DIFF_CONCURRENCY_LIMIT, 240).

%% block_index
-define(LIMITER_BLOCK_INDEX_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_BLOCK_INDEX_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_BLOCK_INDEX_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(1, 10)).
-define(LIMITER_BLOCK_INDEX_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_BLOCK_INDEX_LEAKY_TICK_REDUCTION, 1).
-define(LIMITER_BLOCK_INDEX_CONCURRENCY_LIMIT, 2).

%% wallet_list
-define(LIMITER_WALLET_LIST_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_WALLET_LIST_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_WALLET_LIST_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(1, 10)).
-define(LIMITER_WALLET_LIST_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_WALLET_LIST_LEAKY_TICK_REDUCTION, 1).
-define(LIMITER_WALLET_LIST_CONCURRENCY_LIMIT, 2).

%% ecdsa_settled
%% A joining node pages through the whole set back to back. The bucket admits
%% a burst of 120 chunks (about 3.9M entries) and drains 60 chunks every 30
%% seconds.
-define(LIMITER_ECDSA_SETTLED_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_ECDSA_SETTLED_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_ECDSA_SETTLED_LEAKY_LIMIT, 120).
-define(LIMITER_ECDSA_SETTLED_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_ECDSA_SETTLED_LEAKY_TICK_REDUCTION, 60).
-define(LIMITER_ECDSA_SETTLED_CONCURRENCY_LIMIT, 2).

%% get_vdf
-define(LIMITER_GET_VDF_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_GET_VDF_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_GET_VDF_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(180, 4500)).
-define(LIMITER_GET_VDF_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_GET_VDF_LEAKY_TICK_REDUCTION, 180).
-define(LIMITER_GET_VDF_CONCURRENCY_LIMIT, 90).

%% get_vdf_session
-define(LIMITER_GET_VDF_SESSION_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_GET_VDF_SESSION_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_GET_VDF_SESSION_LEAKY_LIMIT, ?PRODUCTION_OR_TEST(30, 50000)).
-define(LIMITER_GET_VDF_SESSION_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_GET_VDF_SESSION_LEAKY_TICK_REDUCTION, 30).
-define(LIMITER_GET_VDF_SESSION_CONCURRENCY_LIMIT, 30).

%% get_previous_vdf_session
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_LIMIT,
    ?PRODUCTION_OR_TEST(30, 50000)).
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_TICK_INTERVAL, 30000).
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_TICK_REDUCTION, 30).
-define(LIMITER_GET_PREVIOUS_VDF_SESSION_CONCURRENCY_LIMIT, 30).

%% metrics
-define(LIMITER_METRICS_SLIDING_WINDOW_LIMIT, 0).
-define(LIMITER_METRICS_SLIDING_WINDOW_DURATION, 1000).
-define(LIMITER_METRICS_LEAKY_LIMIT, 2).
-define(LIMITER_METRICS_LEAKY_TICK_INTERVAL, 1000).
-define(LIMITER_METRICS_LEAKY_TICK_REDUCTION, 2).
-define(LIMITER_METRICS_CONCURRENCY_LIMIT, 2).

%% Number of worker gen_servers per group. Peers are sharded across
%% workers by `arweave_limiter_util:worker_ref/3'. local_peers and
%% metrics are low-traffic static endpoints and don't benefit from
%% sharding.
-define(LIMITER_DEFAULT_WORKERS, 5).
-define(LIMITER_LOCAL_PEERS_WORKERS, 1).
-define(LIMITER_METRICS_WORKERS, 1).

specs() ->
    [spec_for(GroupID, Field, Default) ||
        {GroupID, Fields} <- maps:to_list(default_groups()),
        {Field, Default} <- maps:to_list(Fields)].

%% Fields that are not runtime-reconfigurable yet: `number_of_workers'
%% sizes the worker pool at sup init, and the timer-driving fields need a
%% timer cancel/re-arm rather than a plain field write. Every other field
%% is read live from worker state, so it can be set at runtime.
non_runtime_fields() ->
    [number_of_workers, no_limit, leaky_tick_ms, timestamp_cleanup_tick_ms].

spec_for(GroupID, Field, Default) ->
    Runtime = not lists:member(Field, non_runtime_fields()),
    #{
        enabled => true,
        option_key => [limiter, GroupID, Field],
        type => type_for(Field),
        default => Default,
        runtime => Runtime,
        handle_set => fun(_K, V, _S, _A) ->
            set_field(GroupID, Field, V, Runtime)
        end,
        short_description => short_description_for(Field),
        long_description => long_description_for(GroupID, Field)
    }.

long_description_for(GroupID, peer_concurrency_limit)
        when GroupID /= general, GroupID /= gossip,
            GroupID /= block_gossip, GroupID /= post_chunk ->
    iolist_to_binary(["Leave unset for the concurrency limit. ",
        group_coverage_for(GroupID)]);
long_description_for(GroupID, body_timeout_charge)
        when GroupID /= local_peers ->
    iolist_to_binary([
        io_lib:format("Leave unset for the leaky rate limit divided by "
            "~B. ", [?LIMITER_BODY_TIMEOUTS_PER_BUCKET]),
        group_coverage_for(GroupID)]);
long_description_for(GroupID, Field) ->
    case peer_reserve_divisor(GroupID, Field) of
        none ->
            iolist_to_binary([inheritance_note(GroupID, Field),
                group_coverage_for(GroupID)]);
        Divisor ->
            iolist_to_binary([
                io_lib:format("Leave unset for the concurrency limit "
                    "divided by ~B. ", [Divisor]),
                group_coverage_for(GroupID)])
    end.

inheritance_note(GroupID, Field) ->
    case {maps:find(GroupID, inheriting_groups()),
            lists:member(Field, inherited_fields())} of
        {{ok, FromGroupID}, true} ->
            io_lib:format("Leave unset for the value limiter.~s.~s is given "
                "at startup, if any. ", [FromGroupID, Field]);
        _ ->
            ""
    end.

%% @doc Validate an operator-supplied value for `Field' and, for a
%% runtime-writable field, push it to the group's workers before it
%% is stored. The cross-field invariants are checked here only once
%% the registry is in runtime mode; during load `validate/0' checks
%% them after every source has been applied.
set_field(GroupID, Field, V, Runtime) ->
    maybe
        ok ?= validate_field(GroupID, Field, V),
        ok ?= validate_group_at_runtime(GroupID, Field, V),
        ok = push_to_workers(GroupID, Field, V, Runtime),
        {store, V}
    end.

push_to_workers(GroupID, Field, V, true) ->
    ?DEP(limiter_group):set_config(GroupID, Field, V);
push_to_workers(_GroupID, _Field, _V, false) ->
    ok.

validate_group_at_runtime(GroupID, Field, V) ->
    case arweave_config:is_runtime() of
        true ->
            validate_group(GroupID, (group_fields(GroupID))#{Field => V});
        false ->
            ok
    end.

type_for(no_limit) -> boolean;
type_for(is_external_reduction_enabled) -> boolean;
type_for(concurrency_limit) -> pos_integer;
type_for(peer_concurrency_limit) -> pos_integer;
type_for(ranked_peer_reserve) -> non_neg_integer;
type_for(trusted_peer_reserve) -> non_neg_integer;
type_for(body_timeout_charge) -> non_neg_integer;
type_for(sliding_window_duration) -> pos_integer;
type_for(leaky_tick_ms) -> pos_integer;
type_for(tick_reduction) -> pos_integer;
type_for(timestamp_cleanup_tick_ms) -> pos_integer;
type_for(_) -> non_neg_integer.

group_coverage_for(chunk) ->
    <<"Group covers: /chunk/{offset}, /chunk2.">>;
group_coverage_for(post_chunk) ->
    <<"Group covers: POST /chunk.">>;
group_coverage_for(data_sync_record) ->
    <<"Group covers: /data_sync_record.">>;
group_coverage_for(footprints) ->
    <<"Group covers: /footprints, /footprint_buckets.">>;
group_coverage_for(recent_hash_list_diff) ->
    <<"Group covers: /recent_hash_list_diff.">>;
group_coverage_for(block_index) ->
    <<"Group covers: /hash_list, /hash_list2, /block_index, "
      "/block_index2, /block/{type}/{id}/hash_list.">>;
group_coverage_for(wallet_list) ->
    <<"Group covers: /wallet_list, "
      "/block/{type}/{id}/wallet_list.">>;
group_coverage_for(ecdsa_settled) ->
    <<"Group covers: /ecdsa_settled and its sub-paths.">>;
group_coverage_for(get_vdf) ->
    <<"Group covers: /vdf, /vdf2. " ?LIMITER_VDF_PEER_NOTE>>;
group_coverage_for(get_vdf_session) ->
    <<"Group covers: /vdf/session, /vdf2/session, "
      "/vdf3/session, /vdf4/session. " ?LIMITER_VDF_PEER_NOTE>>;
group_coverage_for(get_previous_vdf_session) ->
    <<"Group covers: /vdf/previous_session, "
      "/vdf2/previous_session, /vdf4/previous_session. "
      ?LIMITER_VDF_PEER_NOTE>>;
group_coverage_for(metrics) ->
    <<"Group covers: /metrics and its sub-paths.">>;
group_coverage_for(gossip) ->
    <<"Group covers: /tx, /tx/{id}, /tx/pending, /tx2 and its "
      "sub-paths, /unconfirmed_tx/{id}, /unconfirmed_tx2/{id}.">>;
group_coverage_for(block_gossip) ->
    <<"Group covers: /block_announcement, /block and its sub-paths "
      "except those of the block_index and wallet_list groups and "
      "/block/height/{height}/wallet/{address}/balance, /block2 and its "
      "sub-paths, /recent_hash_list.">>;
group_coverage_for(general) ->
    <<"Catch-all group for HTTP endpoints not routed to any other "
      "limiter group.">>;
group_coverage_for(local_peers) ->
    <<"Applies to every request from a peer listed under "
      "[peers, <peer>, local], regardless of path. With "
      "`no_limit` true (the default) these peers bypass rate "
      "limiting entirely.">>;
group_coverage_for(test_limiter) ->
    <<"Test-only group registered under -ifdef(AR_TEST). Provides "
      "a sandbox namespace so eunit tests can mutate limiter "
      "config without disturbing the production groups.">>;
group_coverage_for(test_limiter_2) ->
    <<"Second test-only group. Used by metrics-collector tests "
      "that exercise multi-group / multi-worker behaviour.">>.

short_description_for(sliding_window_limit) ->
    <<"Per-peer request budget within the sliding window; traffic "
      "beyond this falls through to the leaky bucket.">>;
short_description_for(sliding_window_duration) ->
    <<"Sliding window width in milliseconds.">>;
short_description_for(leaky_rate_limit) ->
    <<"Per-peer leaky-bucket capacity; once the sliding window is "
      "exhausted, requests beyond this are rejected.">>;
short_description_for(leaky_tick_ms) ->
    <<"Interval in milliseconds between leaky-bucket drains.">>;
short_description_for(tick_reduction) ->
    <<"Tokens drained from each peer's leaky bucket on every "
      "drain tick.">>;
short_description_for(concurrency_limit) ->
    <<"Maximum simultaneous in-flight requests per worker, shared by "
      "every peer sharded to that worker.">>;
short_description_for(peer_concurrency_limit) ->
    <<"Maximum simultaneous in-flight requests per peer IP address.">>;
short_description_for(ranked_peer_reserve) ->
    <<"Part of the per-worker concurrency cap that only peers ranked by "
      "the node, or trusted peers, may use.">>;
short_description_for(trusted_peer_reserve) ->
    <<"Part of the per-worker concurrency cap that only trusted peers may "
      "use.">>;
short_description_for(body_timeout_charge) ->
    <<"Leaky-bucket tokens charged to a peer that does not send a request "
      "body at the minimum rate.">>;
short_description_for(timestamp_cleanup_tick_ms) ->
    <<"Interval in milliseconds between sweeps that drop idle "
      "peers from the sliding-window map.">>;
short_description_for(is_external_reduction_enabled) ->
    <<"Skip the extra leaky-bucket reduction performed after "
      "each accepted request.">>;
short_description_for(no_limit) ->
    <<"Bypass all rate limiting.">>;
short_description_for(number_of_workers) ->
    <<"Number of worker gen_servers per group; peers are sharded "
      "across them by the last octet of their IP.">>.

group_description() ->
    <<"HTTP API rate-limiter groups — sliding window + leaky bucket "
      "+ concurrency caps.">>.

%% The groups whose paths were in another group before, and that group.
inheriting_groups() ->
    #{gossip => general, block_gossip => general, post_chunk => chunk}.

%% The fields those other groups had then.
inherited_fields() ->
    [
        sliding_window_limit,
        sliding_window_duration,
        leaky_rate_limit,
        leaky_tick_ms,
        tick_reduction,
        concurrency_limit,
        timestamp_cleanup_tick_ms,
        is_external_reduction_enabled,
        no_limit,
        number_of_workers
    ].

%% @doc Give the gossip, block_gossip and post_chunk groups the values the
%% configuration sets for the group their paths were in before, for the
%% fields it does not set for them, so that it keeps covering those paths.
normalize() ->
    lists:foreach(
        fun({GroupID, FromGroupID}) ->
            lists:foreach(
                fun(Field) -> inherit_field(GroupID, FromGroupID, Field) end,
                inherited_fields())
        end,
        maps:to_list(inheriting_groups())).

%% The store holds the values the configuration sets, and no defaults.
inherit_field(GroupID, FromGroupID, Field) ->
    Key = [limiter, GroupID, Field],
    case {arweave_config_store:get([limiter, FromGroupID, Field]),
            arweave_config_store:get(Key)} of
        {{ok, Value}, {error, _}} ->
            ok = arweave_config:set(Key, Value),
            %% A warning, as the node logs nothing less at this point of
            %% its start.
            ?LOG_WARNING([{event, limiter_option_inherited},
                {group, GroupID}, {from_group, FromGroupID},
                {field, Field}, {value, Value}]);
        _ ->
            ok
    end.

%% @doc Cross-cutting: every group's timer and limit fields must hold
%% integers within range once the group actually limits. Bypass
%% groups (`no_limit => true') keep their `infinity' sentinels: they
%% never arm a timer, so nothing reads those values.
validate() ->
    validate_groups(lists:sort(group_ids())).

validate_groups([]) ->
    ok;
validate_groups([GroupID | Rest]) ->
    case validate_group(GroupID, group_fields(GroupID)) of
        ok -> validate_groups(Rest);
        {error, _} = Err -> Err
    end.

%% Fields whose values are checked by `validate_group/2'. `no_limit'
%% is read alongside them to detect bypass groups.
validated_fields() ->
    [
        sliding_window_limit,
        sliding_window_duration,
        leaky_rate_limit,
        leaky_tick_ms,
        tick_reduction,
        concurrency_limit,
        peer_concurrency_limit,
        ranked_peer_reserve,
        trusted_peer_reserve,
        body_timeout_charge,
        timestamp_cleanup_tick_ms
    ].

group_fields(GroupID) ->
    Fields = [no_limit | validated_fields()],
    maps:from_list([
        {Field, arweave_config:get([limiter, GroupID, Field])}
        || Field <- Fields
    ]).

validate_group(_GroupID, #{no_limit := true}) ->
    ok;
validate_group(GroupID, #{
        sliding_window_limit := SlidingLimit,
        leaky_rate_limit := LeakyLimit} = Fields) ->
    maybe
        ok ?= validate_combined_limits(GroupID, SlidingLimit, LeakyLimit),
        ok ?= validate_fields(GroupID, validated_fields(), Fields),
        ok ?= validate_peer_reserve(GroupID, ranked_peer_reserve, Fields),
        ok ?= validate_peer_reserve(GroupID, trusted_peer_reserve, Fields)
    end.

validate_peer_reserve(GroupID, Field, #{concurrency_limit := Limit} = Fields) ->
    Reserve = peer_reserve(GroupID, Field, maps:get(Field, Fields), Limit),
    case Reserve =< Limit of
        true ->
            ok;
        false ->
            field_error(GroupID, Field, "must not exceed concurrency_limit")
    end.

%% We can't have 0 limit in total, so let's validate that.
%% However, at startup we can have 'infinity'.
validate_combined_limits(_GroupID, infinity, infinity) ->
    ok;
validate_combined_limits(_GroupID, SlidingLimit, LeakyLimit)
    when (SlidingLimit + LeakyLimit) > 0 ->
    ok;
validate_combined_limits(GroupID, _, _) ->
    %% Both SlidingLimit, and LeakyLimit is positive integers,
    %% so if one were negative, it would have failed before.
    {error, iolist_to_binary(
        io_lib:format("Both (sliding window and leaky bucket)"
                      "rate limits can't be zero. (~B)", [GroupID]))}.


validate_fields(_GroupID, [], _Fields) ->
    ok;
validate_fields(GroupID, [Field | Rest], Fields) ->
    case validate_field(GroupID, Field, maps:get(Field, Fields)) of
        ok -> validate_fields(GroupID, Rest, Fields);
        {error, _} = Err -> Err
    end.

%% @doc Range check for one field. `infinity' is never accepted from
%% an operator: it is only meaningful as the code default of a bypass
%% group, and those never reach here (their defaults are not `set').
validate_field(GroupID, Field, infinity) ->
    field_error(GroupID, Field, "must be an integer, not infinity");
validate_field(GroupID, Field, V) ->
    case field_bounds(Field) of
        none ->
            ok;
        {Min, Max} when V >= Min, V =< Max ->
            ok;
        {Min, Max} ->
            field_error(GroupID, Field,
                io_lib:format("must be between ~B and ~B", [Min, Max]))
    end.

%% Inclusive bounds for the timer-driven fields. Every one of them is
%% handed to `timer:send_interval/3' or compared against the
%% monotonic clock, so 0 would spin and anything past a day is a
%% misconfiguration. `concurrency_limit' and `tick_reduction' get their
%% lower bound from the `pos_integer' type; the plain limits keep the
%% `non_neg_integer' type's non-negative check.
field_bounds(sliding_window_duration) -> {1, ?LIMITER_MAX_INTERVAL_MS};
field_bounds(leaky_tick_ms) -> {1, ?LIMITER_MAX_INTERVAL_MS};
field_bounds(timestamp_cleanup_tick_ms) -> {1, ?LIMITER_MAX_INTERVAL_MS};
field_bounds(_Field) -> none.

field_error(GroupID, Field, Message) ->
    {error, iolist_to_binary(
        io_lib:format("limiter.~s.~s ~s", [GroupID, Field, Message]))}.

%% @doc Return the slots of the reserve Field of a group whose concurrency
%% limit is ConcurrencyLimit: Configured, or the group's share of the limit
%% when the option is not set and reads auto. The per-peer concurrency
%% limit that is not set is the concurrency limit.
peer_reserve(_GroupID, peer_concurrency_limit, auto, ConcurrencyLimit) ->
    ConcurrencyLimit;
peer_reserve(GroupID, Field, auto, ConcurrencyLimit) ->
    case peer_reserve_divisor(GroupID, Field) of
        none ->
            0;
        Divisor ->
            ConcurrencyLimit div Divisor
    end;
peer_reserve(_GroupID, _Field, Configured, _ConcurrencyLimit) ->
    Configured.

%% @doc Return the tokens a request body timeout costs a peer in a group
%% whose leaky rate limit is LeakyLimit: Configured, or the group's share of
%% the limit when the option is not set and reads auto.
body_timeout_charge(auto, infinity) ->
    %% The limit of a group that does not limit.
    0;
body_timeout_charge(auto, LeakyLimit) ->
    LeakyLimit div ?LIMITER_BODY_TIMEOUTS_PER_BUCKET;
body_timeout_charge(Configured, _LeakyLimit) ->
    Configured.

%% The groups with a reserve that follows the concurrency limit.
peer_reserve_divisor(general, ranked_peer_reserve) ->
    ?LIMITER_GENERAL_RANKED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(general, trusted_peer_reserve) ->
    ?LIMITER_GENERAL_TRUSTED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(gossip, ranked_peer_reserve) ->
    ?LIMITER_GOSSIP_RANKED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(gossip, trusted_peer_reserve) ->
    ?LIMITER_GOSSIP_TRUSTED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(block_gossip, ranked_peer_reserve) ->
    ?LIMITER_BLOCK_GOSSIP_RANKED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(block_gossip, trusted_peer_reserve) ->
    ?LIMITER_BLOCK_GOSSIP_TRUSTED_PEER_RESERVE_DIVISOR;
peer_reserve_divisor(_GroupID, _Field) ->
    none.

%% @doc Return the list of registered limiter group IDs. Per-field
%% values for a given group are read via
%% `arweave_config:get([limiter, GroupID, Field])'.
-spec group_ids() -> [atom()].
group_ids() ->
    maps:keys(default_groups()).

%% @doc Per-group default config. Fields shared by every group come
%% from `common/0`; per-group overrides live in each entry. Adding a
%% new group means one new key here; adding a new field means one new
%% key in `common/0` (or a per-group override).
default_groups() ->
    maps:merge(production_groups(), test_only_groups()).

-ifdef(AR_TEST).
%% @doc Return the limiter groups with the defaults of a production build.
internal_production_groups() ->
    erlang:put(?MODULE, production),
    try
        production_groups()
    after
        erlang:erase(?MODULE)
    end.

test_only_groups() ->
    %% Dedicated sandboxes so eunit tests can mutate limiter config
    %% without affecting production groups. Defaults mirror `general'
    %% with `number_of_workers => 1' (`test_limiter') or the default count
    %% (`test_limiter_2', used by `arweave_limiter_metrics_collector_tests'
    %% to exercise sharded behaviour).
    #{
        test_limiter => (standard(
            ?LIMITER_GENERAL_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GENERAL_SLIDING_WINDOW_DURATION,
            ?LIMITER_GENERAL_LEAKY_LIMIT,
            ?LIMITER_GENERAL_LEAKY_TICK_INTERVAL,
            ?LIMITER_GENERAL_LEAKY_TICK_REDUCTION,
            ?LIMITER_GENERAL_CONCURRENCY_LIMIT))#{
            number_of_workers => 1,
            is_external_reduction_enabled => true
        },
        test_limiter_2 => standard(
            ?LIMITER_GENERAL_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GENERAL_SLIDING_WINDOW_DURATION,
            ?LIMITER_GENERAL_LEAKY_LIMIT,
            ?LIMITER_GENERAL_LEAKY_TICK_INTERVAL,
            ?LIMITER_GENERAL_LEAKY_TICK_REDUCTION,
            ?LIMITER_GENERAL_CONCURRENCY_LIMIT)
    }.
-else.
test_only_groups() -> #{}.
-endif.

production_groups() ->
    #{
        chunk => standard(
            ?LIMITER_CHUNK_SLIDING_WINDOW_LIMIT,
            ?LIMITER_CHUNK_SLIDING_WINDOW_DURATION,
            ?LIMITER_CHUNK_LEAKY_LIMIT,
            ?LIMITER_CHUNK_LEAKY_TICK_INTERVAL,
            ?LIMITER_CHUNK_LEAKY_TICK_REDUCTION,
            ?LIMITER_CHUNK_CONCURRENCY_LIMIT),
        post_chunk => (standard(
            ?LIMITER_POST_CHUNK_SLIDING_WINDOW_LIMIT,
            ?LIMITER_POST_CHUNK_SLIDING_WINDOW_DURATION,
            ?LIMITER_POST_CHUNK_LEAKY_LIMIT,
            ?LIMITER_POST_CHUNK_LEAKY_TICK_INTERVAL,
            ?LIMITER_POST_CHUNK_LEAKY_TICK_REDUCTION,
            ?LIMITER_POST_CHUNK_CONCURRENCY_LIMIT))#{
            peer_concurrency_limit =>
                ?LIMITER_POST_CHUNK_PEER_CONCURRENCY_LIMIT
        },
        data_sync_record => standard(
            ?LIMITER_DATA_SYNC_RECORD_SLIDING_WINDOW_LIMIT,
            ?LIMITER_DATA_SYNC_RECORD_SLIDING_WINDOW_DURATION,
            ?LIMITER_DATA_SYNC_RECORD_LEAKY_LIMIT,
            ?LIMITER_DATA_SYNC_RECORD_LEAKY_TICK_INTERVAL,
            ?LIMITER_DATA_SYNC_RECORD_LEAKY_TICK_REDUCTION,
            ?LIMITER_DATA_SYNC_RECORD_CONCURRENCY_LIMIT),
        footprints => standard(
            ?LIMITER_FOOTPRINTS_SLIDING_WINDOW_LIMIT,
            ?LIMITER_FOOTPRINTS_SLIDING_WINDOW_DURATION,
            ?LIMITER_FOOTPRINTS_LEAKY_LIMIT,
            ?LIMITER_FOOTPRINTS_LEAKY_TICK_INTERVAL,
            ?LIMITER_FOOTPRINTS_LEAKY_TICK_REDUCTION,
            ?LIMITER_FOOTPRINTS_CONCURRENCY_LIMIT),
        recent_hash_list_diff => standard(
            ?LIMITER_RECENT_HASH_LIST_DIFF_SLIDING_WINDOW_LIMIT,
            ?LIMITER_RECENT_HASH_LIST_DIFF_SLIDING_WINDOW_DURATION,
            ?LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_LIMIT,
            ?LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_TICK_INTERVAL,
            ?LIMITER_RECENT_HASH_LIST_DIFF_LEAKY_TICK_REDUCTION,
            ?LIMITER_RECENT_HASH_LIST_DIFF_CONCURRENCY_LIMIT),
        block_index => standard(
            ?LIMITER_BLOCK_INDEX_SLIDING_WINDOW_LIMIT,
            ?LIMITER_BLOCK_INDEX_SLIDING_WINDOW_DURATION,
            ?LIMITER_BLOCK_INDEX_LEAKY_LIMIT,
            ?LIMITER_BLOCK_INDEX_LEAKY_TICK_INTERVAL,
            ?LIMITER_BLOCK_INDEX_LEAKY_TICK_REDUCTION,
            ?LIMITER_BLOCK_INDEX_CONCURRENCY_LIMIT),
        wallet_list => standard(
            ?LIMITER_WALLET_LIST_SLIDING_WINDOW_LIMIT,
            ?LIMITER_WALLET_LIST_SLIDING_WINDOW_DURATION,
            ?LIMITER_WALLET_LIST_LEAKY_LIMIT,
            ?LIMITER_WALLET_LIST_LEAKY_TICK_INTERVAL,
            ?LIMITER_WALLET_LIST_LEAKY_TICK_REDUCTION,
            ?LIMITER_WALLET_LIST_CONCURRENCY_LIMIT),
        ecdsa_settled => standard(
            ?LIMITER_ECDSA_SETTLED_SLIDING_WINDOW_LIMIT,
            ?LIMITER_ECDSA_SETTLED_SLIDING_WINDOW_DURATION,
            ?LIMITER_ECDSA_SETTLED_LEAKY_LIMIT,
            ?LIMITER_ECDSA_SETTLED_LEAKY_TICK_INTERVAL,
            ?LIMITER_ECDSA_SETTLED_LEAKY_TICK_REDUCTION,
            ?LIMITER_ECDSA_SETTLED_CONCURRENCY_LIMIT),
        get_vdf => standard(
            ?LIMITER_GET_VDF_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GET_VDF_SLIDING_WINDOW_DURATION,
            ?LIMITER_GET_VDF_LEAKY_LIMIT,
            ?LIMITER_GET_VDF_LEAKY_TICK_INTERVAL,
            ?LIMITER_GET_VDF_LEAKY_TICK_REDUCTION,
            ?LIMITER_GET_VDF_CONCURRENCY_LIMIT),
        get_vdf_session => standard(
            ?LIMITER_GET_VDF_SESSION_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GET_VDF_SESSION_SLIDING_WINDOW_DURATION,
            ?LIMITER_GET_VDF_SESSION_LEAKY_LIMIT,
            ?LIMITER_GET_VDF_SESSION_LEAKY_TICK_INTERVAL,
            ?LIMITER_GET_VDF_SESSION_LEAKY_TICK_REDUCTION,
            ?LIMITER_GET_VDF_SESSION_CONCURRENCY_LIMIT),
        get_previous_vdf_session => standard(
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_SLIDING_WINDOW_DURATION,
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_LIMIT,
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_TICK_INTERVAL,
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_LEAKY_TICK_REDUCTION,
            ?LIMITER_GET_PREVIOUS_VDF_SESSION_CONCURRENCY_LIMIT),
        general => (standard(
            ?LIMITER_GENERAL_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GENERAL_SLIDING_WINDOW_DURATION,
            ?LIMITER_GENERAL_LEAKY_LIMIT,
            ?LIMITER_GENERAL_LEAKY_TICK_INTERVAL,
            ?LIMITER_GENERAL_LEAKY_TICK_REDUCTION,
            ?LIMITER_GENERAL_CONCURRENCY_LIMIT))#{
            peer_concurrency_limit => ?LIMITER_GENERAL_PEER_CONCURRENCY_LIMIT,
            ranked_peer_reserve => auto,
            trusted_peer_reserve => auto,
            is_external_reduction_enabled => true
        },
        %% Accepted transactions give the token back through
        %% arweave_limiter:reduce_for_peer/2.
        gossip => (standard(
            ?LIMITER_GOSSIP_SLIDING_WINDOW_LIMIT,
            ?LIMITER_GOSSIP_SLIDING_WINDOW_DURATION,
            ?LIMITER_GOSSIP_LEAKY_LIMIT,
            ?LIMITER_GOSSIP_LEAKY_TICK_INTERVAL,
            ?LIMITER_GOSSIP_LEAKY_TICK_REDUCTION,
            ?LIMITER_GOSSIP_CONCURRENCY_LIMIT))#{
            peer_concurrency_limit => ?LIMITER_GOSSIP_PEER_CONCURRENCY_LIMIT,
            ranked_peer_reserve => auto,
            trusted_peer_reserve => auto,
            is_external_reduction_enabled => true
        },
        block_gossip => (standard(
            ?LIMITER_BLOCK_GOSSIP_SLIDING_WINDOW_LIMIT,
            ?LIMITER_BLOCK_GOSSIP_SLIDING_WINDOW_DURATION,
            ?LIMITER_BLOCK_GOSSIP_LEAKY_LIMIT,
            ?LIMITER_BLOCK_GOSSIP_LEAKY_TICK_INTERVAL,
            ?LIMITER_BLOCK_GOSSIP_LEAKY_TICK_REDUCTION,
            ?LIMITER_BLOCK_GOSSIP_CONCURRENCY_LIMIT))#{
            peer_concurrency_limit =>
                ?LIMITER_BLOCK_GOSSIP_PEER_CONCURRENCY_LIMIT,
            ranked_peer_reserve => auto,
            trusted_peer_reserve => auto
        },
        %% Metrics is a static low-traffic endpoint; one worker is enough.
        metrics => (standard(
            ?LIMITER_METRICS_SLIDING_WINDOW_LIMIT,
            ?LIMITER_METRICS_SLIDING_WINDOW_DURATION,
            ?LIMITER_METRICS_LEAKY_LIMIT,
            ?LIMITER_METRICS_LEAKY_TICK_INTERVAL,
            ?LIMITER_METRICS_LEAKY_TICK_REDUCTION,
            ?LIMITER_METRICS_CONCURRENCY_LIMIT))#{
            number_of_workers => ?LIMITER_METRICS_WORKERS
        },
        %% Bypass group: every limit field is moot because no_limit is
        %% true. One worker is plenty for the static low-traffic load.
        local_peers => no_limit(?LIMITER_LOCAL_PEERS_WORKERS)
    }.

%% The per-peer concurrency cap defaults to the group-wide cap and the ranked
%% and trusted peer reserves to zero, which leaves them inactive. Groups that
%% need them override them. A cap or a reserve of auto comes from the
%% concurrency limit in force, see peer_reserve/4, so that it follows a limit
%% an operator changes. The body timeout charge follows the leaky rate limit
%% in force the same way, see body_timeout_charge/2.
standard(SlidingLimit, SlidingDuration, LeakyLimit, LeakyTickMs,
        TickReduction, ConcurrencyLimit) ->
    (common())#{
        sliding_window_limit => SlidingLimit,
        sliding_window_duration => SlidingDuration,
        leaky_rate_limit => LeakyLimit,
        leaky_tick_ms => LeakyTickMs,
        tick_reduction => TickReduction,
        concurrency_limit => ConcurrencyLimit,
        peer_concurrency_limit => auto,
        ranked_peer_reserve => 0,
        trusted_peer_reserve => 0,
        body_timeout_charge => auto
    }.

%% Default set for groups that bypass rate limiting (`no_limit => true').
%% Every limit an operator has to choose to turn limiting on for the group
%% is set to `infinity' to signal "ignored". Only `number_of_workers' and
%% `no_limit' carry meaningful values. `arweave_limiter_group:init/1' skips
%% timer creation when `no_limit' is true, so the `infinity' values are
%% never passed to `timer:send_interval/3'. The per-peer cap, the reserves
%% and the body timeout charge have defaults that keep them inactive, so
%% that a configuration that turns limiting on without them still loads.
no_limit(NumberOfWorkers) ->
    (common())#{
        no_limit => true,
        number_of_workers => NumberOfWorkers,
        sliding_window_limit => infinity,
        sliding_window_duration => infinity,
        leaky_rate_limit => infinity,
        leaky_tick_ms => infinity,
        tick_reduction => infinity,
        concurrency_limit => infinity,
        peer_concurrency_limit => auto,
        ranked_peer_reserve => 0,
        trusted_peer_reserve => 0,
        body_timeout_charge => 0,
        timestamp_cleanup_tick_ms => infinity
    }.

common() ->
    #{
        timestamp_cleanup_tick_ms =>
            ?LIMITER_TIMESTAMP_CLEANUP_INTERVAL,
        is_external_reduction_enabled =>
            ?LIMITER_IS_EXTERNAL_REDUCTION_ENABLED,
        no_limit => false,
        number_of_workers => ?LIMITER_DEFAULT_WORKERS
    }.
