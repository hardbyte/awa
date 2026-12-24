//! An option the server can't run with is refused by name while the command
//! line is read, before anything connects. No database is needed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use assert_cmd::Command;

fn stderr(args: &[&str]) -> (i32, String) {
    let output = Command::cargo_bin("awa")
        .expect("awa binary")
        // Port 1 refuses connections, so an accepted option fails differently.
        .env("DATABASE_URL", "postgres://nobody@127.0.0.1:1/none")
        .args(args)
        .output()
        .expect("run awa");
    (
        output.status.code().expect("awa exits by itself"),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn options_out_of_range_are_usage_errors() {
    let huge = u64::MAX.to_string();
    for (command, option, value) in [
        (&["serve"][..], "--pool-max", "0"),
        (&["serve"], "--pool-idle-timeout", huge.as_str()),
        (&["serve"], "--pool-max-lifetime", &huge),
        (&["serve"], "--pool-acquire-timeout", &huge),
        (&["serve"], "--pool-acquire-timeout", "0"),
        (&["serve"], "--statement-timeout", "2147484"),
        (&["serve"], "--cache-ttl", &huge),
        (&["callbacks", "serve"], "--pool-max", "0"),
        (&["callbacks", "serve"], "--pool-acquire-timeout", &huge),
        (&["health"], "--connect-timeout", &huge),
        (&["health"], "--connect-timeout", "0"),
    ] {
        let (code, message) = stderr(&[command, &[option, value]].concat());
        assert_eq!(code, 2, "{command:?} {option} {value}: {message}");
        assert!(message.contains(option), "{option} {value}: {message}");
    }
}

#[test]
fn the_longest_times_are_accepted() {
    let longest = (100u64 * 365 * 24 * 60 * 60).to_string();
    let (code, message) = stderr(&[
        "serve",
        "--port",
        "0",
        "--pool-idle-timeout",
        &longest,
        "--pool-max-lifetime",
        &longest,
        "--pool-acquire-timeout",
        "1",
        "--statement-timeout",
        "2147483",
        "--cache-ttl",
        &longest,
    ]);
    assert_eq!(code, 1, "{message}");
    assert!(!message.contains("panicked"), "{message}");
}
