%% node_utils_ffi.erl
%% Erlang FFI for node name conversion
-module(node_utils_ffi).
-export([from_string/1]).

from_string(Name) ->
    list_to_atom(Name).
