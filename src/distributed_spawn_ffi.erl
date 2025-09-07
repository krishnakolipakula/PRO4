%% distributed_spawn_ffi.erl
%% Erlang FFI module for remote process spawning
-module(distributed_spawn_ffi).
-export([spawn_remote/3]).

spawn_remote(Node, Module, Function) ->
    %% Spawns a process on the given node, calling Module:Function/0
    %% Returns the PID
    {ok, Pid} = rpc:call(Node, erlang, spawn, [Module, Function, []]),
    Pid.
