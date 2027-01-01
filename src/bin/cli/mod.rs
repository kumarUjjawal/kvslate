use std::ffi::{OsStr, OsString};
use std::process::ExitCode;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
const PROGRAM: &str = env!("CARGO_BIN_NAME");

pub fn text(arg: &OsStr) -> Result<&str, &'static str> {
    arg.to_str().ok_or("argument is not valid UTF-8")
}

#[derive(Debug, PartialEq, Eq)]
enum Request<T> {
    Help,
    Version,
    Command(T),
}

fn parse<T>(
    args: &[OsString],
    command: impl FnOnce(&[OsString]) -> Result<T, &'static str>,
) -> Result<Request<T>, &'static str> {
    match args {
        [arg] if arg == "--help" || arg == "-h" => Ok(Request::Help),
        [arg] if arg == "--version" || arg == "-V" => Ok(Request::Version),
        _ => command(args).map(Request::Command),
    }
}

pub fn command<T>(
    help: &str,
    storage_format: Option<u8>,
    parse_command: impl FnOnce(&[OsString]) -> Result<T, &'static str>,
) -> Result<T, ExitCode> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match parse(&args, parse_command) {
        Ok(Request::Command(command)) => Ok(command),
        Ok(Request::Help) => {
            print!("{help}");
            Err(ExitCode::SUCCESS)
        }
        Ok(Request::Version) => {
            println!("{PROGRAM} {VERSION}");
            if let Some(format) = storage_format {
                println!("Storage format: {format}");
            }
            Err(ExitCode::SUCCESS)
        }
        Err(error) => {
            eprintln!(
                "{PROGRAM}: {error}\n{}\nRun {PROGRAM} --help for details.",
                help.lines().next().unwrap_or_default(),
            );
            Err(ExitCode::from(2))
        }
    }
}

#[cfg(test)]
pub fn args(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_and_version_are_standalone() {
        let command = |_: &[OsString]| Err::<(), _>("invalid command");
        for flag in ["--help", "-h"] {
            assert_eq!(parse(&args(&[flag]), command), Ok(Request::Help));
        }
        for flag in ["--version", "-V"] {
            assert_eq!(parse(&args(&[flag]), command), Ok(Request::Version));
        }
        assert_eq!(
            parse(&args(&["-h", "extra"]), command),
            Err("invalid command")
        );
        assert_eq!(parse(&args(&["run"]), |_| Ok(1)), Ok(Request::Command(1)));
    }
}
