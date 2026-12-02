%%% @doc Public facade and lifecycle coordinator for Arweave configuration.
%%%
%%% The `arweave_config` app owns the node configuration. Most callers
%%% should treat this module as the public boundary.
%%%
%%% == Process topology ==
%%%
%%% Starting the application brings up a one-for-all supervisor with
%%% three long-lived pieces:
%%% - the value store (arweave_config_store)
%%% - the option-spec registry (arweave_config_options_registry)
%%% - the signal handler (arweave_config_signal_handler)
%%%
%%% This module is a pure public facade plus the OTP `application`
%%% callback. The registry owns spec lookup, mutation semantics, and
%%% the load/runtime lifecycle flag; the store owns the actual values.
%%%
%%% Configuration options are declared as maps in the
%%% `arweave_config_options_*` modules. These spec maps define the option
%%% name, defaults, types, read/write hooks, etc...
%%%
%%% == Load and runtime lifecycle ==
%%%
%%% Startup begins in load mode, where every option may be written
%%% freely. `bootstrap/1` loads OS environment variables and then
%%% selects either the legacy CLI / `config.json` path or the new
%%% long-flag + JSON/YAML path. It returns a legacy-shaped
%%% proplist because the surrounding `ar` application still starts from
%%% that shape.
%%%
%%% `ar:start/1` loads that proplist back through this facade,
%%% normalizes the assembled state, starts the rest of the node, and
%%% then calls `runtime/0`. The runtime transition runs all contributor
%%% validators once and flips a one-way lifecycle flag. After that,
%%% only `runtime => true` specs accept writes; the rest reject them.
%%% Each successful runtime write is followed by validation and is
%%% rolled back if the full configuration becomes invalid.
%%%
%%% == Compatibility and list-backed values ==
%%%
%%% Much of the node still speaks the historical config language.
%%% Specs with a `legacy` field map old atom names to canonical
%%% option_keys. List-backed values (peers, storage modules, webhooks)
%%% are stored under their canonical roots and validated by their specs.
%%%
%%% In short: parsers and legacy bridges translate input into canonical
%%% option_keys; the registry enforces specs; the store holds values;
%%% normalization and validation turn the loaded state into a runtime
%%% contract for the rest of the node.
%%%
-module(arweave_config).
-compile(warnings_as_errors).
-vsn(1).
-behavior(application).
-export([
    get/1,
    get_all_with_prefix/1,
    is_runtime/0,
    runtime/0,
    set/2,
    load/1,
    start/0,
    stop/0
]).

%% Public API: webhooks, semaphores, features, limiter
-export([
    feature_enabled/1,
    limiter_groups/0,
    limiter_peer_reserve/4,
    limiter_body_timeout_charge/2
]).

%% Public API: peer parsing
-export([
    safe_parse_peer/1,
    safe_parse_peer/2
]).

%% Public API: serialization / logging
-export([
    log/0
]).
%% Public API: bootstrap and orchestration helpers
-export([
    bootstrap/1,
    normalize/0,
    show_cli_help/0,
    parse_storage_module_arg/1,
    storage_modules/0,
    defrag_storage_modules/0,
    storage_module_footprint_limit/1,
    repack_modules/1,
    is_legacy_launch/0,
    convert_config/3
]).
% application behavior callbacks.
-export([start/2, stop/1]).
-ifdef(AR_TEST).
-export([
    internal_force_config/1,
    internal_restore/1,
    internal_snapshot/0,
    internal_with_test_config/1
]).
-endif.
-compile({no_auto_import,[get/1]}).
-include_lib("kernel/include/logger.hrl").

%% @doc Start the `arweave_config` application and its dependencies.
-spec start() -> ok | {error, term()}.
start() ->
    case application:ensure_all_started(?MODULE, permanent) of
        {ok, Dependencies} ->
            ?LOG_DEBUG("arweave_config started dependencies: ~p", Dependencies),
            ok;
        Else ->
            Else
    end.

%% @doc Stop the `arweave_config` application.
-spec stop() -> ok.
stop() ->
    application:stop(?MODULE).

%% @doc Read a configuration value by its canonical option_key.
%%
%% Returns the raw value, or the spec's `default` if the store has no
%% entry, or `undefined` if the key is not registered.
%%
%% == Examples ==
%%
%% ```
%% > arweave_config:get([rocksdb, flush_interval]).
%% 1800
%%
%% > arweave_config:get([does, not, exist]).
%% undefined
%% '''
-spec get(OptionKey) -> Return when
    OptionKey :: [atom() | integer() | binary()],
    Return :: term() | undefined.
get(Option) when is_list(Option) ->
    case arweave_config_options_registry:get(Option) of
        {ok, Value} -> Value;
        _ -> undefined
    end.

%% @doc Set a configuration value using a key.
%%
%% == Examples==
%%
%% ```
%% > set(<<"global.debug">>, <<"true">>).
%% ok
%%
%% > set([global, debug], true).
%% ok
%%
%% > set("global.debug", "true").
%% ok
%%
%% > set("global.debug", 1234).
%% {error, #{ reason => not_boolean }}
%% '''
%%
-spec set(OptionKey, Value) -> Return when
    OptionKey :: atom() | string() | binary() | list(),
    Value :: term(),
    Return :: ok | {error, term()}.
set(Key, Value) ->
    case arweave_config_parser:key(Key) of
        {ok, Option} ->
            case arweave_config_options_registry:set(Option, Value) of
                {ok, _NewValue} -> ok;
                Else -> Else
            end;
        Else ->
            Else
    end.

%% @doc Boot-time bulk mutator. Apply a leaf map emitted by the format
%% parsers to the options registry.
%%
%% Only canonical option_key paths are accepted, except that a renamed or
%% removed option is replaced by arweave_config_deprecated first. Legacy field
%% names are handled by the legacy parsers before values reach this function.
%%
%% Fails fast on the first set that returns an error and reports the
%% offending key. Map iteration order is unspecified, so when more
%% than one entry would fail the specific one surfaced may vary
%% between runs — callers must not rely on a particular failure being
%% reported first.
%%
%% Load-only specs are locked once `runtime/0` has flipped the
%% lifecycle flag; callers that need to mutate config after that point
%% should use `internal_with_test_config/1` (tests only).
-spec load(Map) -> Return when
    Map :: #{[term()] => term()},
    Return :: ok | {error, {[term()], term()}}.
load(Map) when is_map(Map) ->
    maps:fold(
        fun(_, _, {error, _} = Err) -> Err;
           (Key, Value, ok) ->
                case set(Key, Value) of
                    ok -> ok;
                    Else -> {error, {Key, Else}}
                end
        end, ok, arweave_config_deprecated:translate_map(Map)).

%% @doc Switch to runtime mode. Validators run against the assembled
%% config first; if any rejects, the transition is refused and the
%% system stays in load mode. Once flipped, the transition is
%% one-way.
-spec runtime() -> ok | {error, term()}.
runtime() ->
    case arweave_config_validate:run() of
        ok ->
            arweave_config_options_registry:set_runtime(true);
        {error, _} = Err ->
            Err
    end.

%% @doc Whether arweave_config is in runtime mode.
-spec is_runtime() -> boolean().
is_runtime() ->
    arweave_config_options_registry:is_runtime().

%% @doc Return `[{OptionKey, Value}]` for every registered spec whose
%% option_key starts with `Prefix`. Defaults fill in for unset options.
%% Wildcard specs are skipped (see registry's `get_all_with_prefix/1').
-spec get_all_with_prefix(list()) -> [{list(), term()}].
get_all_with_prefix(Prefix) ->
    arweave_config_options_registry:get_all_with_prefix(Prefix).

%% @doc Whether `Flag` is enabled. Reads `[features, Flag]` from the
%% options registry with fallback to the catalog default for the flag.
%% Unknown flags return `false`.
-spec feature_enabled(atom()) -> boolean().
feature_enabled(Flag) ->
    arweave_config_features:enabled(Flag).

%% @doc Return the list of rate-limiter group IDs used by
%% `arweave_limiter_sup` to build one supervisor branch per group.
%% Per-field values for a given group are read via
%% `arweave_config:get([limiter, GroupID, Field])'.
-spec limiter_groups() -> [atom()].
limiter_groups() ->
    arweave_config_options_limiter:group_ids().

%% @doc Return the slots of the reserve or the per-peer limit Field of a
%% limiter group whose concurrency limit is ConcurrencyLimit, given the
%% Configured value of the option, which is auto when it is not set.
limiter_peer_reserve(GroupID, Field, Configured, ConcurrencyLimit) ->
    arweave_config_options_limiter:peer_reserve(GroupID, Field, Configured,
        ConcurrencyLimit).

%% @doc Return the tokens a request body timeout costs a peer in a limiter
%% group whose leaky rate limit is LeakyLimit, given the Configured value of
%% the option, which is auto when it is not set.
limiter_body_timeout_charge(Configured, LeakyLimit) ->
    arweave_config_options_limiter:body_timeout_charge(Configured,
        LeakyLimit).

%% @doc Parse a peer string into peer tuples, resolving host names, or return
%% {error, invalid}.
safe_parse_peer(Peer) ->
    arweave_config_peer:safe_parse_peer(Peer).

%% @doc Parse a peer like safe_parse_peer/1. Opts may name a module_resolve to
%% use instead of inet.
safe_parse_peer(Peer, Opts) ->
    arweave_config_peer:safe_parse_peer(Peer, Opts).

%% @doc Log the current configuration to `?LOG_INFO`.
-spec log() -> ok.
log() ->
    arweave_config_store:log().

%% @doc Bootstrap arweave_config from a list of CLI arguments. Loads
%% the environment, parses the config file, parses CLI arguments, and
%% writes the assembled state into the options registry. The `ar` application
%% calls `normalize/0` and `runtime/0` later in its boot sequence.
-spec bootstrap([string() | binary()]) -> ok | {error, term()}.
bootstrap(Args) ->
    arweave_config_bootstrap:start(Args).

%% @doc Normalize the assembled configuration. Promotes legacy
%% enable/disable lists into per-flag `[features, Flag]` entries and
%% performs other post-parse fixups.
-spec normalize() -> ok.
normalize() ->
    arweave_config_normalize:run().

%% @doc Print the command-line help text to standard output.
show_cli_help() ->
    arweave_config_help:print().

%% @doc Parse a single CLI storage_module argument (data doctor): a
%% JSON object with the same fields as a `storage_modules` config
%% entry, e.g. `{"partition": 0, ...}` or
%% `{"range_start": ..., "range_end": ..., ...}`. Returns
%% `{ok, Entry}` where Entry can be passed to
%% `set([storage_modules], [Entry])`, or `{error, Reason}`.
parse_storage_module_arg(Arg) ->
    case arweave_config_format_json:decode_maybe(Arg) of
        Map when is_map(Map) ->
            {ok, Map};
        _ ->
            {error, invalid_storage_module}
    end.

%% @doc Return the configured storage modules as runtime tuples
%% `{RangeStart, RangeEnd, Packing}`.
storage_modules() ->
    arweave_config_options_storage_modules:storage_modules().

%% @doc Return the storage modules flagged for defragmentation, as
%% runtime tuples.
defrag_storage_modules() ->
    arweave_config_options_storage_modules:defrag_storage_modules().

%% @doc Return the `footprint_limit` of the given runtime storage module
%% or repack-in-place source module, or `not_set`. A module is in one of
%% the two lists at most, so the second lookup only runs when the first
%% finds nothing.
storage_module_footprint_limit(Module) ->
    case arweave_config_options_storage_modules:footprint_limit(Module) of
        not_set ->
            arweave_config_options_repack_modules:footprint_limit(Module);
        Limit ->
            Limit
    end.

%% @doc Return the configured repack-in-place modules. With
%% `module_only' only the source storage module of each entry is
%% returned (`{RangeStart, RangeEnd, FromPacking}`); with `full' the
%% full repack spec pairs
%% `{{RangeStart, RangeEnd, FromPacking}, ToPacking}`.
repack_modules(Shape) ->
    arweave_config_options_repack_modules:repack_modules(Shape).

%% @doc Whether this node was configured using the legacy notation
%% (space-separated arguments / flat config.json). Stamped at
%% bootstrap; false when bootstrap has not run. Drives the legacy
%% bucket-notation directory naming in
%% the `disk_dir_name` field of `arweave_storage:store_info/1`.
is_legacy_launch() ->
    arweave_config:get([config_dialect]) =:= legacy.


-spec convert_config(term(), term(), term()) -> ok | {error, term()}.
convert_config(Format, InputFile, OutputFile) ->
    arweave_config_convert:convert(Format, InputFile, OutputFile).

%% @doc `application` callback.
start(_StartType, _StartArgs) ->
    ?LOG_INFO("arweave_config application starting"),
    arweave_config_sup:start_link().

%% @doc `application` callback.
stop(_Args) ->
    ?LOG_INFO("arweave_config application stopped"),
    ok.


%%%===================================================================
%%% Test-only API gated under `-ifdef(AR_TEST)`.
%%%===================================================================

-ifdef(AR_TEST).

%% @doc Capture the store and runtime flag as an opaque snapshot for
%% restoration via `internal_restore/1`, so tests can mutate config without
%% leaking into siblings.
internal_snapshot() ->
    #{
        store => arweave_config_store:snapshot(),
        runtime => is_runtime()
    }.

%% @doc Restore an `internal_snapshot/0`: replace every store row with the
%% snapshot's rows and restore the captured runtime flag.
internal_restore(#{store := StoreSnapshot, runtime := Runtime}) when
    is_boolean(Runtime)
->
    ok = arweave_config_store:restore(StoreSnapshot),
    ok = arweave_config_options_registry:set_runtime(Runtime).

%% @doc Test-only scaffolding. Snapshot the store, run `Fun`, and
%% restore the snapshot on exit (even when `Fun` raises). Changed
%% options with `handle_set` callbacks are restored through the normal
%% setter first so their runtime side effects are restored as well.
%%
%% Single-threaded: concurrent setters during an `internal_with_test_config/1`
%% call are not safe.
%%
%% Example:
%% ```
%% arweave_config:internal_with_test_config(fun() ->
%%     ok = arweave_config:internal_force_config(#{[storage_modules] => [...]}),
%%     %% test body
%% end).
%% '''
internal_with_test_config(Fun) when is_function(Fun, 0) ->
    Snapshot = internal_snapshot(),
    OriginalValues = maps:from_list(
        arweave_config_store:items_with_prefix([])),
    try
        Fun()
    after
        restore_test_config(Snapshot, OriginalValues)
    end.

restore_test_config(Snapshot, OriginalValues) ->
    CurrentValues = maps:from_list(
        arweave_config_store:items_with_prefix([])),
    SideEffectValues = restored_side_effect_values(
        OriginalValues, CurrentValues),
    try
        ValuesToSet = restore_limiter_side_effects(SideEffectValues),
        case map_size(ValuesToSet) of
            0 -> ok;
            _ -> ok = internal_force_config(ValuesToSet)
        end
    after
        %% Replaying a default can create a row that was absent in the
        %% snapshot. Restore once more to preserve the exact store state.
        internal_restore(Snapshot)
    end.

restore_limiter_side_effects(Values) ->
    maps:fold(fun
        ([limiter, GroupID, Field] = Key, Value, Acc) ->
            %% Bypass defaults contain infinity, which operator setters reject.
            case arweave_config_options_registry:resolve(Key) of
                {ok, Key, #{runtime := true}, _Bindings} ->
                    LimiterGroup = arweave_config_deps:limiter_group(),
                    ok = LimiterGroup:set_config(GroupID, Field, Value);
                _ -> ok
            end,
            Acc;
        (Key, Value, Acc) ->
            maps:put(Key, Value, Acc)
    end, #{}, Values).

restored_side_effect_values(OriginalValues, CurrentValues) ->
    Keys = lists:usort(
        maps:keys(OriginalValues) ++ maps:keys(CurrentValues)),
    maps:from_list(lists:filtermap(fun(Key) ->
        case maps:find(Key, OriginalValues) =:=
                maps:find(Key, CurrentValues) of
            true ->
                false;
            false ->
                original_side_effect_value(Key, OriginalValues)
        end
    end, Keys)).

original_side_effect_value(Key, OriginalValues) ->
    case arweave_config_options_registry:resolve(Key) of
        {ok, Key, #{ set := _ } = Spec, _Bindings} ->
            Value = maps:get(Key, OriginalValues,
                maps:get(default, Spec, undefined)),
            {true, {Key, Value}};
        _ ->
            false
    end.

%% @doc Apply overrides via `load/1` with the runtime guard
%% temporarily disabled. The flag is snapshotted, flipped to `false`
%% for the duration of the load, then restored (even on raise).
%%
%% Map must contain per-leaf option_keys only (lists of segments).
%% Legacy list shorthands (`storage_modules => [...]`,
%% `{peers, Role} => [...]`, etc.) are NOT accepted — callers should
%% use canonical option paths such as `[peers, trusted]`.
%%
%% Use `internal_with_test_config/1` when the store contents must also be
%% snapshotted and restored.
internal_force_config(Map) when is_map(Map) ->
    WasRuntime = is_runtime(),
    case WasRuntime of
        true -> ok = arweave_config_options_registry:set_runtime(false);
        false -> ok
    end,
    try
        load(Map)
    after
        case WasRuntime of
            true -> ok = arweave_config_options_registry:set_runtime(true);
            false -> ok
        end
    end.

-endif.
