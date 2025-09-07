// node_utils.gleam
@external(erlang, "node_utils_ffi", "from_string")
pub fn from_string(name: String) -> dynamic
