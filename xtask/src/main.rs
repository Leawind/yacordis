use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use clap::{Arg, ArgAction, Command as Cli};

fn main() -> ExitCode {
    let cli = Cli::new("xtask")
        .about("Workspace build and verification tasks for yacordis")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            Cli::new("build-sdk")
                .about("Build @yacordis/sdk runtime artifacts into crates/yacordis-node/sdk/dist")
                .arg(
                    Arg::new("ci")
                        .long("ci")
                        .action(ArgAction::SetTrue)
                        .help("Run `npm ci` even if node_modules already exists"),
                ),
        )
        .subcommand(
            Cli::new("check-sdk")
                .about("Run @yacordis/sdk build, typecheck, lint, and unit tests")
                .arg(
                    Arg::new("ci")
                        .long("ci")
                        .action(ArgAction::SetTrue)
                        .help("Run `npm ci` even if node_modules already exists"),
                ),
        )
        .subcommand(
            Cli::new("test")
                .about("Build @yacordis/sdk and run Rust workspace tests")
                .arg(
                    Arg::new("all")
                        .long("all")
                        .action(ArgAction::SetTrue)
                        .help("Include ignored slow tests (`-- --include-ignored`)"),
                ),
        )
        .subcommand(
            Cli::new("check")
                .about(
                    "Run full local verification gate (SDK, format, clippy, MSRV, rustdoc, tests)",
                )
                .arg(
                    Arg::new("all")
                        .long("all")
                        .action(ArgAction::SetTrue)
                        .help("Include ignored slow tests"),
                ),
        );

    let matches = cli.get_matches();
    let root = workspace_root();

    let result = match matches.subcommand() {
        Some(("build-sdk", sub)) => build_sdk(&root, sub.get_flag("ci")),
        Some(("check-sdk", sub)) => check_sdk(&root, sub.get_flag("ci")),
        Some(("test", sub)) => run_tests(&root, sub.get_flag("all")),
        Some(("check", sub)) => run_check(&root, sub.get_flag("all")),
        _ => unreachable!("subcommand_required is set"),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask crate must live directly under workspace root")
        .to_path_buf()
}

fn sdk_dir(root: &Path) -> PathBuf {
    root.join("crates/yacordis-node/sdk")
}

fn ensure_sdk_deps(root: &Path, force_ci: bool) -> Result<(), String> {
    let dir = sdk_dir(root);
    if force_ci || !dir.join("node_modules").is_dir() {
        run_tool("npm", &["ci"], &dir, &[])?;
    }
    Ok(())
}

fn build_sdk(root: &Path, force_ci: bool) -> Result<(), String> {
    ensure_sdk_deps(root, force_ci)?;
    run_tool("npm", &["run", "build"], &sdk_dir(root), &[])
}

fn check_sdk(root: &Path, force_ci: bool) -> Result<(), String> {
    ensure_sdk_deps(root, force_ci)?;
    run_tool("npm", &["run", "check"], &sdk_dir(root), &[])
}

fn run_tests(root: &Path, include_ignored: bool) -> Result<(), String> {
    build_sdk(root, false)?;
    run_cargo_tests(root, include_ignored)
}

fn run_cargo_tests(root: &Path, include_ignored: bool) -> Result<(), String> {
    let cargo = cargo_program();
    let mut args = vec!["test", "--workspace", "--locked"];
    if include_ignored {
        args.extend(["--", "--include-ignored"]);
    }
    run_cmd(&cargo, &args, root, &[])
}

fn run_check(root: &Path, include_ignored: bool) -> Result<(), String> {
    check_sdk(root, false)?;
    run_dprint_check(root)?;

    let cargo = cargo_program();
    run_cmd(
        &cargo,
        &[
            "clippy",
            "--workspace",
            "--all-features",
            "--all-targets",
            "--locked",
            "--",
            "-D",
            "warnings",
        ],
        root,
        &[],
    )?;

    // Use the rustup proxy on PATH rather than $CARGO so `+1.85.0` is resolved.
    run_cmd(
        "cargo",
        &[
            "+1.85.0",
            "check",
            "--workspace",
            "--all-targets",
            "--locked",
        ],
        root,
        &[],
    )?;

    run_cmd(
        &cargo,
        &["doc", "--workspace", "--no-deps", "--locked"],
        root,
        &[("RUSTDOCFLAGS", "-D warnings")],
    )?;

    run_cargo_tests(root, include_ignored)
}

fn cargo_program() -> PathBuf {
    std::env::var_os("CARGO")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("cargo"))
}

fn run_dprint_check(root: &Path) -> Result<(), String> {
    run_tool("dprint", &["check"], root, &[])
}

fn run_tool(name: &str, args: &[&str], cwd: &Path, envs: &[(&str, &str)]) -> Result<(), String> {
    match run_cmd_inner(name, args, cwd, envs) {
        Err(CmdError::NotFound(_)) if cfg!(windows) => {
            let cmd_name = format!("{name}.cmd");
            run_cmd(&cmd_name, args, cwd, envs)
        }
        other => other.map_err(CmdError::into_message),
    }
}

enum CmdError {
    NotFound(String),
    Message(String),
}

impl CmdError {
    fn into_message(self) -> String {
        match self {
            Self::NotFound(program) => format!("executable `{program}` not found on PATH"),
            Self::Message(msg) => msg,
        }
    }
}

fn run_cmd<S: AsRef<OsStr>>(
    program: S,
    args: &[&str],
    cwd: &Path,
    envs: &[(&str, &str)],
) -> Result<(), String> {
    run_cmd_inner(program, args, cwd, envs).map_err(CmdError::into_message)
}

fn run_cmd_inner<S: AsRef<OsStr>>(
    program: S,
    args: &[&str],
    cwd: &Path,
    envs: &[(&str, &str)],
) -> Result<(), CmdError> {
    let program_ref = program.as_ref();
    let mut cmd = Command::new(program_ref);
    cmd.args(args).current_dir(cwd);
    for (k, v) in envs {
        cmd.env(k, v);
    }

    let status = cmd.status().map_err(|err| {
        let display = Path::new(program_ref).display().to_string();
        if err.kind() == std::io::ErrorKind::NotFound {
            CmdError::NotFound(display)
        } else {
            CmdError::Message(format!("failed to spawn `{display}`: {err}"))
        }
    })?;

    if !status.success() {
        return Err(CmdError::Message(format!(
            "`{} {}` exited with {status}",
            Path::new(program_ref).display(),
            args.join(" ")
        )));
    }

    Ok(())
}
