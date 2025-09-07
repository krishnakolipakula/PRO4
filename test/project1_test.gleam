import gleeunit
import gleeunit/should
import solver1

pub fn test_sum_of_squares_sequence() {
  should.equal(14, solver1.sum_of_squares_sequence(1, 3))
}

pub fn main() {
  gleeunit.main()
}
