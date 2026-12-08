use std::process::ExitCode;
use std::time::Duration;

use pp_lab::scenarios;

fn number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("аргумент {name}: ожидалось неотрицательное целое, получено {text:?}"))
}

fn error(error: std::io::Error) -> String {
    error.to_string()
}

fn run(args: &[&str]) -> Result<(), String> {
    match args {
        ["info"] => println!(r#"{{"lab":4,"language":"Rust","cancellation":"CancelToken"}}"#),
        [command @ ("sum" | "stress" | "bench"), workers, tasks] => {
            let tasks = number(tasks, "tasks")?;
            let result = scenarios::sum(number(workers, "W")?, tasks).map_err(error)?;
            if *command == "bench" {
                let tasks = result.completed;
                let seconds = result.elapsed.as_secs_f64().max(1e-9);
                let tasks_per_sec = tasks as f64 / seconds;
                println!(
                    r#"{{"tasks":{tasks},"seconds":{seconds},"tasks_per_sec":{tasks_per_sec}}}"#
                );
            } else {
                let scenarios::SumResult {
                    completed,
                    total,
                    expected,
                    rejected,
                    ..
                } = result;
                println!(
                    r#"{{"completed":{completed},"total":{total},"expected":{expected},"rejected":{rejected}}}"#
                );
            }
        }
        ["futures", workers, tasks] => {
            let scenarios::FutureResult {
                sum,
                expected,
                abandoned,
            } = scenarios::futures(number(workers, "W")?, number(tasks, "tasks")?)
                .map_err(error)?;
            println!(r#"{{"sum":{sum},"expected":{expected},"abandoned":{abandoned}}}"#);
        }
        [
            command @ ("shutdown-wait" | "shutdown-now"),
            workers,
            tasks,
            time,
        ] => {
            let scenarios::ShutdownResult {
                submitted,
                completed,
                elapsed,
            } = scenarios::shutdown(
                number(workers, "W")?,
                number(tasks, "tasks")?,
                Duration::from_millis(number(time, "task_ms")?),
                *command == "shutdown-wait",
            )
            .map_err(error)?;
            let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
            println!(
                r#"{{"submitted":{submitted},"completed":{completed},"elapsed_ms":{elapsed_ms}}}"#
            );
        }
        ["reject", workers] => {
            let (accepted_before, accepted_after, rejected) =
                scenarios::reject(number(workers, "W")?).map_err(error)?;
            println!(
                r#"{{"accepted_before":{accepted_before},"accepted_after":{accepted_after},"rejected":{rejected}}}"#
            );
        }
        ["nested", workers, depth] => {
            let (completed, expected) =
                scenarios::nested(number(workers, "W")?, number(depth, "depth")?).map_err(error)?;
            println!(r#"{{"completed":{completed},"expected":{expected}}}"#);
        }
        _ => {
            return Err("неизвестная команда или неверные аргументы\n\
            Использование:\n\
            harness info\n\
            harness sum <W> <tasks>\n\
            harness futures <W> <tasks>\n\
            harness shutdown-wait <W> <tasks> <task_ms>\n\
            harness shutdown-now <W> <tasks> <task_ms>\n\
            harness reject <W>\n\
            harness nested <W> <depth>\n\
            harness stress <W> <tasks>\n\
            harness bench <W> <tasks>"
                .into());
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ошибка: {error}");
            ExitCode::from(2)
        }
    }
}
