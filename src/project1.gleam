import argv
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/list
import solver1

const practically_infinite_timeout = 999_999_999

fn spawn_and_register_workers(
  boss_subject: process.Subject(BossMessage),
  k: Int,
  n: Int,
) -> List(process.Subject(WorkerMessage)) {
  accumulate_worker_subjects(boss_subject, k, n, [])
}

fn all_workers_spawned(remaining: Int) -> Bool {
  remaining == 0
}

fn handle_worker_registration(
  boss_subject: process.Subject(BossMessage),
  k: Int,
  remaining: Int,
  acc: List(process.Subject(WorkerMessage)),
  worker_subject: process.Subject(WorkerMessage),
) -> List(process.Subject(WorkerMessage)) {
  accumulate_worker_subjects(
    boss_subject,
    k,
    remaining - 1,
    list.append(acc, [worker_subject]),
  )
}

fn handle_chunk_result_message(
  boss_subject: process.Subject(BossMessage),
  k: Int,
  remaining: Int,
  acc: List(process.Subject(WorkerMessage)),
) -> List(process.Subject(WorkerMessage)) {
  accumulate_worker_subjects(boss_subject, k, remaining, acc)
}

fn handle_worker_receive_error(
  acc: List(process.Subject(WorkerMessage)),
) -> List(process.Subject(WorkerMessage)) {
  acc
}

fn accumulate_worker_subjects(
  boss_subject: process.Subject(BossMessage),
  k: Int,
  remaining: Int,
  acc: List(process.Subject(WorkerMessage)),
) -> List(process.Subject(WorkerMessage)) {
  case all_workers_spawned(remaining) {
    True -> acc
    False -> {
      process.spawn(fn() { worker_register(boss_subject, k) })
      case process.receive(boss_subject, practically_infinite_timeout) {
        Ok(WorkerRegistered(worker_subject)) ->
          handle_worker_registration(
            boss_subject,
            k,
            remaining,
            acc,
            worker_subject,
          )
        Ok(ChunkResult(_)) ->
          handle_chunk_result_message(boss_subject, k, remaining, acc)
        Error(_) -> handle_worker_receive_error(acc)
      }
    }
  }
}

fn chunk_ranges_from_starts(
  start: Int,
  last_start: Int,
  chunk_size: Int,
) -> List(#(Int, Int)) {
  case start > last_start {
    True -> []
    False -> {
      let chunk_end = case start + chunk_size - 1 <= last_start {
        True -> start + chunk_size - 1
        False -> last_start
      }
      list.append(
        [#(start, chunk_end)],
        chunk_ranges_from_starts(chunk_end + 1, last_start, chunk_size),
      )
    }
  }
}

type WorkerMessage {
  SolveChunk(Int, Int, Int, process.Subject(BossMessage))
}

fn worker_register(boss_subject: process.Subject(BossMessage), k: Int) {
  let subject = process.new_subject()
  process.send(boss_subject, WorkerRegistered(subject))
  worker_loop(subject, boss_subject, k)
}

type BossMessage {
  ChunkResult(List(Int))
  WorkerRegistered(process.Subject(WorkerMessage))
}

fn worker_loop(
  subject: process.Subject(WorkerMessage),
  _boss_subject: process.Subject(BossMessage),
  _k: Int,
) -> Nil {
  case process.receive(subject, practically_infinite_timeout) {
    Ok(msg) ->
      case msg {
        SolveChunk(start, end_, k, boss_subject) -> {
          let solutions = solver1.find_solutions_in_range(start, end_, k)
          process.send(boss_subject, ChunkResult(solutions))
          worker_loop(subject, boss_subject, k)
        }
      }
    Error(_) -> Nil
  }
  Nil
}

fn all_chunks_processed(remaining: Int) -> Bool {
  remaining == 0
}

fn handle_chunk_result(acc: List(Int), chunk_solutions: List(Int)) -> List(Int) {
  list.append(acc, chunk_solutions)
}

fn handle_worker_registered(
  acc: List(Int),
  remaining: Int,
  main_subject: process.Subject(List(Int)),
  subject: process.Subject(BossMessage),
) -> Nil {
  handle_final_results(subject, acc, remaining, main_subject)
}

fn handle_boss_message(
  msg: BossMessage,
  acc: List(Int),
  remaining: Int,
  main_subject: process.Subject(List(Int)),
  subject: process.Subject(BossMessage),
) -> Nil {
  case msg {
    ChunkResult(chunk_solutions) ->
      handle_final_results(
        subject,
        handle_chunk_result(acc, chunk_solutions),
        remaining - 1,
        main_subject,
      )
    WorkerRegistered(_) ->
      handle_worker_registered(acc, remaining, main_subject, subject)
  }
}

fn handle_receive_error(
  acc: List(Int),
  main_subject: process.Subject(List(Int)),
) -> Nil {
  process.send(main_subject, acc)
}

fn handle_final_results(
  subject: process.Subject(BossMessage),
  acc: List(Int),
  remaining: Int,
  main_subject: process.Subject(List(Int)),
) -> Nil {
  case all_chunks_processed(remaining) {
    True -> process.send(main_subject, acc)
    False ->
      case process.receive(subject, practically_infinite_timeout) {
        Ok(msg) ->
          handle_boss_message(msg, acc, remaining, main_subject, subject)
        Error(_) -> handle_receive_error(acc, main_subject)
      }
  }
  Nil
}

fn boss(
  start: Int,
  end_: Int,
  k: Int,
  chunk_size: Int,
  main_subject: process.Subject(List(Int)),
) -> Nil {
  let boss_subject = process.new_subject()
  let last_start = end_
  let chunk_ranges = chunk_ranges_from_starts(start, last_start, chunk_size)
  let worker_subjects =
    spawn_and_register_workers(boss_subject, k, list.length(chunk_ranges))
  list.zip(chunk_ranges, worker_subjects)
  |> list.each(fn(pair) {
    let chunk = pair.0
    let worker_subject = pair.1
    process.send(worker_subject, SolveChunk(chunk.0, chunk.1, k, boss_subject))
  })
  handle_final_results(
    boss_subject,
    [],
    list.length(chunk_ranges),
    main_subject,
  )
  Nil
}

pub fn run_actor_model(
  start: Int,
  end_: Int,
  k: Int,
  chunk_size: Int,
) -> List(Int) {
  let main_subject = process.new_subject()
  process.spawn(fn() { boss(start, end_, k, chunk_size, main_subject) })

  case process.receive(main_subject, practically_infinite_timeout) {
    Ok(result) -> result
    Error(_) -> []
  }
}

fn parse_args(args: List(String)) -> Result(#(Int, Int), String) {
  case args {
    [n_str, k_str] ->
      case int.parse(n_str) {
        Ok(end_) ->
          case int.parse(k_str) {
            Ok(k) -> Ok(#(end_, k))
            Error(_) -> Error("Error: k must be an integer.")
          }
        Error(_) -> Error("Error: N must be an integer.")
      }
    _ -> Error("Usage: gleam run <N> <k>")
  }
}

fn compute_and_sort_solutions(
  start: Int,
  end_: Int,
  k: Int,
  chunk_size: Int,
) -> List(Int) {
  let solutions = run_actor_model(start, end_, k, chunk_size)
  list.sort(solutions, int.compare)
}

fn print_results(end_: Int, k: Int, sorted_solutions: List(Int)) {
  io.println(
    "Actor model solutions for chunk = 57000 N="
    <> int.to_string(end_)
    <> ", k="
    <> int.to_string(k)
    <> ":",
  )
  case sorted_solutions {
    [] -> io.println("No Solution")
    _ ->
      sorted_solutions |> list.each(fn(sol) { io.println(int.to_string(sol)) })
  }
}

pub fn main() {
  let args = argv.load().arguments
  case parse_args(args) {
    Ok(#(end_, k)) -> {
      let start = 1
      let chunk_size = 250_000
      let sorted_solutions =
        compute_and_sort_solutions(start, end_, k, chunk_size)
      print_results(end_, k, sorted_solutions)
    }
    Error(msg) -> io.println(msg)
  }
}
