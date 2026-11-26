-module(arweave_throttling_path).

-export([path_to_path_key/1, path_to_group_id/2]).

%% @doc get a simplified version of the path (no variables).
path_to_path_key(Path) ->
    split_path_to_path_key(split_path(Path)).

%% @doc find throttling group ID for a certain request (Peer, Path) pair.
%%
path_to_group_id(Peer, Path) ->
    case path_to_path_key(Path) of
        {error, skip} ->
            {error, skip};
        PathKey when is_list(PathKey) ->
            case arweave_throttling_router:lookup_path(Peer, PathKey) of
                {error, _} = E ->
                    %% any error is passed, including unknown_key
                    E;
                {ok, _GroupID} = G ->
                    G
            end
    end.
%% Private
split_path(Path) ->
    %% The server drops the empty segments of a path too, so /chunk/ is
    %% /chunk to both.
    [Segment || Segment <- string:split(Path, "/", all), Segment /= []].

%% @doc Remove variable parameters from paths.
%% Some paths need to have their keys processed to no produce 100s or 1000s
%% of ETS entries.
%% Note: After a few tests, and looking at the endpoints the server (ar_http_iface_server)
%%       provides, the best seems to be just taking the first element from the list usually,
%%       and handle the exceptions (where we skip or likely have different limiting groups depending
%%       on a component after variables).
%%       We also have to keep an eye on the case where the path starts with a hash.
split_path_to_path_key(["tx"]) -> {error, skip};
%% The server has one group for /tx/{id} and /tx/pending, and another for
%% the paths below /tx/{id}. /tx2/... is keyed by its first segment.
split_path_to_path_key(["tx", _ID]) -> ["tx", "id"];
split_path_to_path_key(["tx", _ID, _Field | _]) -> ["tx", "id", "field"];
split_path_to_path_key(["block", _Type, _ID, "hash_list"]) -> ["block", "hash_list"];
split_path_to_path_key(["block", _Type, _ID, "wallet_list"]) -> ["block", "wallet_list"];
split_path_to_path_key(["block", "height", _Height, "wallet", _Addr,
        "balance"]) ->
    ["block", "balance"];
%% The server has one group for the VDF steps, one for the session and one for
%% the previous session, under the same first segment.
split_path_to_path_key(["vdf" ++ _ = First, "session"]) ->
    [First, "session"];
split_path_to_path_key(["vdf" ++ _ = First, "previous_session"]) ->
    [First, "previous_session"];
%% The server has one group for /chunk alone, which is the upload route, and
%% another for /chunk/....
split_path_to_path_key(["chunk"]) -> ["chunk", "upload"];
%% The server has one group for each of the paths below alone and counts the
%% paths under them against another.
split_path_to_path_key(["wallet_list", _ | _]) -> ["wallet_list", "root"];
split_path_to_path_key(["block_index" ++ _ = First, _ | _]) ->
    [First, "range"];
split_path_to_path_key(["hash_list" ++ _ = First, _ | _]) ->
    [First, "range"];
split_path_to_path_key([First | _])-> [First];
split_path_to_path_key([]) -> [""].
