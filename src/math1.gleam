pub fn find_root_recursive(n: Int, low: Int, high: Int) -> Int {
  case low > high {
    True -> high
    False -> {
      let mid = low + { high - low } / 2
      let mid_sq = mid * mid

      case mid_sq {
        _ if mid_sq == n -> mid
        _ if mid_sq > n -> find_root_recursive(n, low, mid - 1)
        _ -> find_root_recursive(n, mid + 1, high)
      }
    }
  }
}

pub fn find_integer_square_root(n: Int) -> Int {
  case n {
    0 -> 0
    1 -> 1
    _ -> {
      let end = n / 2 + 1
      find_root_recursive(n, 0, end)
    }
  }
}

pub fn check_perfect_square(n: Int) -> Bool {
  case n < 0 {
    True -> False
    False ->
      case n == 0 {
        True -> True
        False -> {
          let root = find_integer_square_root(n)
          root * root == n
        }
      }
  }
}
