use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match pacer::cli::run().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("pacer: {err:#}");
            ExitCode::FAILURE
        }
    }
}
