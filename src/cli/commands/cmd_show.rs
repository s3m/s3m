use clap::Command;

pub fn command() -> Command {
    Command::new("show")
        .about("Show configured hosts and where each one points")
        .after_long_help(
            "Example:\n  s3m show\n\nA host with an endpoint is shown with that endpoint.\nA host with only a region is shown as AWS - <region>.\nCredentials are not printed.",
        )
}
