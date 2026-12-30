use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match nix_pacer::cli::run().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("nix-pacer: {err:#}");
            ExitCode::FAILURE
        }
    }
}
