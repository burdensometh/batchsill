use std::process::ExitCode;

fn main() -> ExitCode {
    match batchsill::client::run(std::env::args().skip(1)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("batchsill: {problem}");
            ExitCode::FAILURE
        }
    }
}
