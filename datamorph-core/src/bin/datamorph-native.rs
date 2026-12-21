use std::{
    collections::BTreeMap,
    env,
    ffi::{OsStr, OsString},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

use polars_arrow::datatypes::{ArrowDataType, TimeUnit};
use rust::{
    config_file::ConfigurationFile, edifact_native::EdifactDirectory, execution::FilePipeline,
    native_plugins::NativePlugins, run_budget::RunCancellation,
};

#[path = "datamorph_native/failure.rs"]
mod failure;

use failure::{CliResult, Exit, Failure, Operation};

const HELP: &str = "usage: datamorph-native <run|validate|explain> CONFIG [HOST OPTIONS]
       datamorph-native plugins list [PLUGIN OPTIONS]
       datamorph-native plugins inspect ID [PLUGIN OPTIONS]
       datamorph-native schema
       datamorph-native cleanup PARENT [--min-age-seconds SECONDS]
       datamorph-native recover MANIFEST
       datamorph-native version

Host options: --source-root DIR --output-root DIR --scratch-root DIR --diagnostic-key-file PATH
Plugin options: --pseudonymization-key-file PATH --edifact-archive PATH --edifact-version 96A
External plugins: --allow-plugin ID --trust-distribution NAME==VERSION
                  Set DATAMORPH_PYTHON to the absolute path of the Python interpreter.";

// Keep import failures in the CLI error envelope without exposing host paths.
const PYTHON_CLI: &str = "
import sys
failure = sys.argv.pop(1)
try:
    from chooong.datamorph.adapters.cli import main
except ImportError:
    sys.stderr.write(failure + '\\n')
    raise SystemExit(2) from None
raise SystemExit(main())
";

static CANCELLATION: RunCancellation = RunCancellation::new();

const SCHEMAS: &str = include_str!("../../data/cli-v1.json");

#[derive(Default)]
struct Options {
    pseudonymization: Option<PathBuf>,
    edifact: Option<PathBuf>,
    edifact_version: Option<OsString>,
    diagnostic: Option<PathBuf>,
    roots: [Vec<PathBuf>; 3],
    allowed: Vec<OsString>,
    trusted_distributions: Vec<Vec<u8>>,
    min_age: Option<u128>,
}

impl Options {
    fn uses_python(&self, registration_exit: Exit) -> CliResult<bool> {
        rust::registry::parse_distribution_pins(&self.trusted_distributions)
            .map_err(|_| Failure::configuration())?;
        if self.allowed.is_empty() {
            return Ok(false);
        }
        if self.trusted_distributions.is_empty() {
            return Err(Failure::new(
                registration_exit,
                "PLUGIN_REGISTRATION_ERROR",
                None,
            ));
        }
        Ok(true)
    }

    fn registry(&self, exit: Exit) -> CliResult<NativePlugins> {
        let mut plugins = NativePlugins::default();
        if let Some(path) = self.pseudonymization.as_ref() {
            let key = load(ConfigurationFile::Key, path, exit)?;
            plugins
                .enable_pseudonymization(&key)
                .map_err(|_| Failure::configuration())?;
        }
        if let Some(path) = self.edifact.as_ref() {
            if self
                .edifact_version
                .as_deref()
                .is_some_and(|version| version != "96A")
            {
                return Err(Failure::new(
                    Exit::Configuration,
                    "EDI_DIRECTORY_VERSION_UNSUPPORTED",
                    None,
                ));
            }
            let directory = EdifactDirectory::open_d96a(path)
                .map_err(|_| Failure::new(Exit::Configuration, "EDI_DIRECTORY_INVALID", None))?;
            plugins
                .enable_edifact(directory, None)
                .map_err(|_| Failure::configuration())?;
        }
        Ok(plugins)
    }
}

fn load(kind: ConfigurationFile, path: &Path, limit_exit: Exit) -> CliResult<Vec<u8>> {
    kind.load(path)
        .map_err(|error| Failure::config_file(&error, path.to_owned(), limit_exit))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Pipeline,
    Plugins,
    Cleanup,
}

fn options<'a>(
    args: impl IntoIterator<Item = &'a OsString>,
    scope: Scope,
) -> CliResult<(Vec<OsString>, Options)> {
    let mut args = args.into_iter();
    let mut positional = Vec::new();
    let mut result = Options::default();
    while let Some(argument) = args.next() {
        if argument == "--" {
            positional.extend(args.cloned());
            break;
        }
        if !argument.as_encoded_bytes().starts_with(b"-") || argument == "-" {
            positional.push(argument.clone());
            continue;
        }
        let flag = argument.to_str().ok_or_else(Failure::usage)?;
        let (flag, inline) = flag
            .split_once('=')
            .map_or((flag, None), |(key, value)| (key, Some(OsStr::new(value))));
        let value = inline
            .or_else(|| args.next().map(OsString::as_os_str))
            .filter(|value| inline.is_some() || !value.as_encoded_bytes().starts_with(b"--"))
            .ok_or_else(Failure::usage)?;
        match (scope, flag) {
            (Scope::Pipeline, "--source-root") => result.roots[0].push(value.into()),
            (Scope::Pipeline, "--output-root") => result.roots[1].push(value.into()),
            (Scope::Pipeline, "--scratch-root") => result.roots[2].push(value.into()),
            (Scope::Pipeline, "--diagnostic-key-file") => result.diagnostic = Some(value.into()),
            (Scope::Plugins | Scope::Pipeline, "--pseudonymization-key-file") => {
                result.pseudonymization = Some(value.into())
            }
            (Scope::Plugins | Scope::Pipeline, "--edifact-archive") => {
                result.edifact = Some(value.into())
            }
            (Scope::Plugins | Scope::Pipeline, "--edifact-version") => {
                result.edifact_version = Some(value.into())
            }
            (Scope::Plugins | Scope::Pipeline, "--allow-plugin") => {
                result.allowed.push(value.into())
            }
            (Scope::Plugins | Scope::Pipeline, "--trust-distribution") => result
                .trusted_distributions
                .push(value.as_encoded_bytes().to_vec()),
            (Scope::Cleanup, "--min-age-seconds") => {
                let value = value.to_str().ok_or_else(Failure::usage)?;
                let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
                if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(Failure::usage());
                }
                if value.starts_with('-') && digits.bytes().any(|byte| byte != b'0') {
                    return Err(Failure::configuration());
                }
                result.min_age = Some(digits.parse().unwrap_or(u128::MAX));
            }
            _ => return Err(Failure::usage()),
        }
    }
    Ok((positional, result))
}

fn schemas() -> CliResult<serde_json::Value> {
    serde_json::from_str(SCHEMAS).map_err(|_| Failure::new(Exit::Failed, "CLI_SCHEMA_ERROR", None))
}

fn plugin_command(command: &OsStr, args: &[OsString]) -> CliResult<ExitCode> {
    let (subcommand, tail) = args.split_first().ok_or_else(Failure::usage)?;
    let (positional, options) = options(tail, Scope::Plugins)?;
    let registration_exit = match (subcommand.to_str(), positional.as_slice()) {
        (Some("list"), []) => Exit::Failed,
        (Some("inspect"), [_]) => Exit::Configuration,
        _ => return Err(Failure::usage()),
    };
    if options.uses_python(registration_exit)? {
        return python_cli(command, args);
    }
    match (subcommand.to_str(), positional.as_slice()) {
        (Some("list"), []) => {
            let registry = options.registry(registration_exit)?;
            let mut plugins = registry.ids().collect::<Vec<_>>();
            plugins.sort_unstable();
            print_json(&serde_json::json!({"plugins": plugins}))
        }
        (Some("inspect"), [id]) => {
            let id = id.to_str().ok_or_else(Failure::configuration)?;
            let registry = options.registry(registration_exit)?;
            let manifest = registry.manifest(id).ok_or_else(Failure::configuration)?;
            let schema = schemas()?;
            let parameters = schema["parameters"]
                .get(id)
                .ok_or_else(|| Failure::new(Exit::Failed, "CLI_SCHEMA_ERROR", None))?;
            let kind = match manifest.kind() {
                rust::plugin_contract::PluginKind::Expression => "expression",
                rust::plugin_contract::PluginKind::Pipeline => "pipeline",
            };
            let roles = manifest.inputs().map(|(role, _)| role).collect::<Vec<_>>();
            let dtypes = manifest
                .inputs()
                .filter_map(|(role, dtype)| dtype.map(|dtype| (role, dtype_name(dtype))))
                .collect::<BTreeMap<_, _>>();
            print_json(&serde_json::json!({
                "id": manifest.id(), "api_version": manifest.api_version(), "kind": kind,
                "backend": "rust", "distribution": null, "input_roles": roles, "input_dtypes": dtypes,
                "row_preserving": manifest.row_preserving(), "streamable": manifest.streamable(),
                "deterministic": manifest.deterministic(), "emits_issues": manifest.emits_issues(),
                "parameters_schema": parameters,
            }))
        }
        _ => Err(Failure::usage()),
    }?;
    Ok(ExitCode::SUCCESS)
}

fn recover(path: &Path) -> CliResult<()> {
    #[cfg(unix)]
    {
        let manifest = rust::execution::PublicationManifest::recover(path)
            .map_err(|error| Failure::recover(error, path.to_owned()))?;
        print_json(&manifest)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(Failure::configuration())
    }
}

fn cleanup(args: &[OsString]) -> CliResult<()> {
    let (positional, options) = options(args, Scope::Cleanup)?;
    let [path] = positional.as_slice() else {
        return Err(Failure::usage());
    };
    #[cfg(unix)]
    {
        let removed =
            rust::workspace::cleanup_workspaces(Path::new(path), options.min_age.unwrap_or(86_400))
                .map_err(|error| {
                    match error.downcast_ref::<rust::path_policy::PathPolicyError>() {
                        Some(rust::path_policy::PathPolicyError::Io { .. }) | None => {
                            Failure::cleanup_io()
                        }
                        Some(_) => Failure::new(Exit::Failed, "PATH_POLICY_ERROR", None),
                    }
                })?;
        print_json(&serde_json::json!({"removed": removed}))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, options);
        Err(Failure::configuration())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PipelineCommand {
    Run,
    Validate,
    Explain,
}

fn pipeline(command: PipelineCommand, name: &OsStr, args: &[OsString]) -> CliResult<ExitCode> {
    let (positional, options) = options(args, Scope::Pipeline)?;
    let [file] = positional.as_slice() else {
        return Err(Failure::usage());
    };
    let exit = if command == PipelineCommand::Run {
        Exit::Failed
    } else {
        Exit::Configuration
    };
    if options.uses_python(exit)? {
        return python_cli(name, args);
    }
    let data = load(ConfigurationFile::Pipeline, Path::new(file), exit)?;
    let diagnostic = options
        .diagnostic
        .as_deref()
        .map(|path| load(ConfigurationFile::Key, path, exit))
        .transpose()?;
    let current = env::current_dir().map_err(|error| {
        Failure::io(
            &error,
            Exit::Configuration,
            Some(Operation::Configure),
            None,
        )
    })?;
    let pipeline = FilePipeline::from_json(&data, &current, diagnostic.as_deref())
        .map_err(|error| Failure::execution(error, Operation::Configure, exit))?;
    if options.roots.iter().any(|paths| !paths.is_empty()) {
        #[cfg(unix)]
        pipeline
            .check_paths(&options.roots[0], &options.roots[1], &options.roots[2])
            .map_err(|_| {
                Failure::new(
                    Exit::Configuration,
                    "PATH_POLICY_ERROR",
                    Some(Operation::Configure),
                )
            })?;
        #[cfg(not(unix))]
        return Err(Failure::new(
            Exit::Configuration,
            "PATH_POLICY_ERROR",
            Some(Operation::Configure),
        ));
    }
    let plugins = options.registry(exit)?;
    let plan = pipeline
        .compile(&plugins)
        .map_err(|error| Failure::execution(error, Operation::Compile, exit))?;
    match command {
        PipelineCommand::Run => {
            let report = plan
                .run_with_cancellation(Some(&CANCELLATION))
                .map_err(|error| Failure::execution(error, Operation::Run, Exit::Failed))?;
            print_json(&report)
        }
        PipelineCommand::Explain => print_json(&serde_json::json!({"plan": plan.explain()})),
        PipelineCommand::Validate => {
            let output_schema = plan
                .output_schema()
                .iter()
                .map(|field| (field.name.as_str(), dtype_name(field.dtype())))
                .collect();
            print_json(&Validation {
                valid: true,
                output_schema,
            })
        }
    }?;
    Ok(ExitCode::SUCCESS)
}

fn python_cli(command: &OsStr, args: &[OsString]) -> CliResult<ExitCode> {
    let failure = || Failure::new(Exit::Configuration, "PYTHON_RUNTIME_UNAVAILABLE", None);
    let interpreter = env::var_os("DATAMORPH_PYTHON")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(failure)?;
    #[cfg(windows)]
    if !interpreter
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("exe"))
    {
        return Err(failure());
    }
    let json = serde_json::to_string(&ErrorEnvelope { error: &failure() })
        .expect("static CLI error is serializable");
    // Execute the installed compatibility CLI for explicit Python invocations.
    // R-008 will move Python plugin execution into the shared Rust plan.
    let mut python = Command::new(interpreter);
    python
        .args(["-I", "-X", "utf8", "-c", PYTHON_CLI, &json])
        .arg(command)
        .args(args);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Keep the process ID and forward standard streams and signals directly.
        let _ = python.exec();
        Err(failure())
    }
    #[cfg(not(unix))]
    {
        let status = python.status().map_err(|_| failure())?;
        let code = status.code().and_then(|code| u8::try_from(code).ok());
        match (code, CANCELLATION.requested()) {
            (Some(code @ (0..=4 | 130 | 143)), _) => Ok(ExitCode::from(code)),
            (_, Some(reason)) => Err(Failure::interrupted(reason)),
            _ => Err(Failure::new(Exit::Failed, "PYTHON_RUNTIME_FAILED", None)),
        }
    }
}

fn run() -> CliResult<ExitCode> {
    let args = env::args_os().skip(1).collect::<Vec<_>>();
    let (command, args) = args.split_first().ok_or_else(Failure::usage)?;
    if command == "--help"
        || command == "-h"
        || args
            .iter()
            .take_while(|arg| *arg != "--")
            .any(|arg| arg == "--help" || arg == "-h")
    {
        println!("{HELP}");
        return Ok(ExitCode::SUCCESS);
    }
    match (command.to_str(), args) {
        (Some("version"), []) => {
            print_json(&serde_json::json!({"version": env!("CARGO_PKG_VERSION")}))
        }
        (Some("schema"), []) => print_json(&schemas()?["pipeline"]),
        (Some("recover"), [path]) => recover(Path::new(path)),
        (Some("cleanup"), args) => cleanup(args),
        (Some("plugins"), args) => return plugin_command(command, args),
        (Some("run"), args) => return pipeline(PipelineCommand::Run, command, args),
        (Some("validate"), args) => return pipeline(PipelineCommand::Validate, command, args),
        (Some("explain"), args) => return pipeline(PipelineCommand::Explain, command, args),
        _ => Err(Failure::usage()),
    }?;
    Ok(ExitCode::SUCCESS)
}

#[derive(serde::Serialize)]
struct Validation<'a> {
    valid: bool,
    output_schema: BTreeMap<&'a str, String>,
}

fn time_unit(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

fn dtype_name(dtype: &ArrowDataType) -> String {
    use ArrowDataType as Dtype;
    match dtype {
        Dtype::Utf8 | Dtype::LargeUtf8 | Dtype::Utf8View => "String".to_owned(),
        Dtype::Binary | Dtype::LargeBinary | Dtype::BinaryView | Dtype::FixedSizeBinary(_) => {
            "Binary".to_owned()
        }
        Dtype::Date32 => "Date".to_owned(),
        Dtype::Time32(_) | Dtype::Time64(_) => "Time".to_owned(),
        Dtype::Timestamp(unit, zone) => {
            let zone = zone
                .as_ref()
                .map_or_else(|| "None".to_owned(), |zone| format!("'{zone}'"));
            format!(
                "Datetime(time_unit='{}', time_zone={zone})",
                time_unit(*unit)
            )
        }
        Dtype::Duration(unit) => format!("Duration(time_unit='{}')", time_unit(*unit)),
        Dtype::Decimal(precision, scale)
        | Dtype::Decimal32(precision, scale)
        | Dtype::Decimal64(precision, scale) => {
            format!("Decimal(precision={precision}, scale={scale})")
        }
        Dtype::List(item) | Dtype::LargeList(item) => format!("List({})", dtype_name(item.dtype())),
        Dtype::FixedSizeList(item, count) => {
            let mut element = item.dtype();
            let mut shape = vec![count.to_string()];
            while let Dtype::FixedSizeList(item, count) = element {
                shape.push(count.to_string());
                element = item.dtype();
            }
            let trailing = if shape.len() == 1 { "," } else { "" };
            format!(
                "Array({}, shape=({}{trailing}))",
                dtype_name(element),
                shape.join(", ")
            )
        }
        Dtype::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| format!("'{}': {}", field.name, dtype_name(field.dtype())))
                .collect::<Vec<_>>();
            format!("Struct({{{}}})", fields.join(", "))
        }
        other => format!("{other:?}"),
    }
}

fn print_json(value: &impl serde::Serialize) -> CliResult<()> {
    let mut stdout = io::stdout().lock();
    let failure = || Failure::new(Exit::Failed, "CLI_OUTPUT_ERROR", None);
    serde_json::to_writer(&mut stdout, value).map_err(|_| failure())?;
    stdout.write_all(b"\n").map_err(|_| failure())
}

#[derive(serde::Serialize)]
struct ErrorEnvelope<'a> {
    error: &'a Failure,
}

#[cfg(unix)]
fn install_signals() -> io::Result<()> {
    extern "C" fn cancel(signal: libc::c_int) {
        use rust::run_budget::Interruption;
        let reason = if signal == libc::SIGINT {
            Interruption::Keyboard
        } else {
            Interruption::Terminate
        };
        CANCELLATION.request(reason);
    }
    // SAFETY: all fields of sigaction are integers, a signal mask or a nullable handler.
    let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
    action.sa_sigaction = cancel as *const () as usize;
    // SAFETY: action is writable and contains a valid signal handler with static lifetime.
    if unsafe { libc::sigemptyset(&mut action.sa_mask) } != 0 {
        return Err(io::Error::last_os_error());
    }
    for signal in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: action and its mask are initialized, and no old action is requested.
        if unsafe { libc::sigaction(signal, &action, std::ptr::null_mut()) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(windows)]
fn install_signals() -> io::Result<()> {
    use windows_sys::Win32::System::Console::{
        CTRL_BREAK_EVENT, CTRL_C_EVENT, SetConsoleCtrlHandler,
    };
    unsafe extern "system" fn cancel(event: u32) -> i32 {
        if matches!(event, CTRL_C_EVENT | CTRL_BREAK_EVENT) {
            CANCELLATION.request(rust::run_budget::Interruption::Keyboard);
            1
        } else {
            0
        }
    }

    // SAFETY: cancel has the required calling convention and uses only static atomic state.
    if unsafe { SetConsoleCtrlHandler(Some(cancel), 1) } == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(windows_sys::Win32::Foundation::ERROR_INVALID_HANDLE as i32)
        {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn install_signals() -> io::Result<()> {
    Ok(())
}

fn main() -> ExitCode {
    let invocation = install_signals()
        .map_err(|error| Failure::io(&error, Exit::Failed, None, None))
        .and_then(|()| run());
    match invocation {
        Ok(code) => code,
        Err(mut error) => {
            if error.exit != Exit::Publication
                && let Some(reason) = CANCELLATION.requested()
            {
                error = Failure::interrupted(reason);
            }
            let mut stderr = io::stderr().lock();
            let _ = serde_json::to_writer(&mut stderr, &ErrorEnvelope { error: &error });
            let _ = stderr.write_all(b"\n");
            error.exit.into()
        }
    }
}
