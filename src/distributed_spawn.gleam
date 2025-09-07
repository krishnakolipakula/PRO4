// distributed_spawn.gleam
// FFI for remote process spawning using :erlang.spawn/4
import gleam/erlang/node
import gleam/erlang/process

pub type Subject(a) =
  process.Subject(a)

@external(erlang, "distributed_spawn_ffi", "spawn_remote")
pub fn spawn_remote(
  node: node.Node,
  module: String,
  function: String,
) -> process.Pid
