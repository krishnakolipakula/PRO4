import gleam/list
import math1

pub fn sum_of_squares_sequence(seq_start: Int, window_size: Int) -> Int {
  let values = list.range(seq_start, seq_start + window_size - 1)
  let total = list.fold(values, 0, fn(accum, val) { accum + val * val })
  total
}

fn add_if_perfect_square(
  candidate: Int,
  candidate_sum: Int,
  found: List(Int),
) -> List(Int) {
  case math1.check_perfect_square(candidate_sum) {
    True -> list.append(found, [candidate])
    False -> found
  }
}

fn update_sum_sliding_window(
  prev_total: Int,
  prev_first: Int,
  new_last: Int,
) -> Int {
  prev_total - { prev_first * prev_first } + { new_last * new_last }
}

pub fn search_for_solutions(
  pos: Int,
  limit: Int,
  window_size: Int,
  prev_total: Int,
  found: List(Int),
) -> List(Int) {
  case pos > limit {
    True -> found
    False -> {
      let curr_total =
        update_sum_sliding_window(prev_total, pos - 1, pos + window_size - 1)
      let updated_found = add_if_perfect_square(pos, curr_total, found)
      search_for_solutions(
        pos + 1,
        limit,
        window_size,
        curr_total,
        updated_found,
      )
    }
  }
}

pub fn find_solutions_in_range(
  range_start: Int,
  range_end: Int,
  window_size: Int,
) -> List(Int) {
  case range_start > range_end {
    True -> []
    False -> {
      let first_total = sum_of_squares_sequence(range_start, window_size)
      let first_found = add_if_perfect_square(range_start, first_total, [])
      search_for_solutions(
        range_start + 1,
        range_end,
        window_size,
        first_total,
        first_found,
      )
    }
  }
}
