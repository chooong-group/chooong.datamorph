use std::{
    collections::BTreeMap,
    env,
    error::Error,
    ffi::{OsStr, OsString},
    io,
    path::PathBuf,
    process::ExitCode,
};

use polars_arrow::datatypes::{ArrowDataType, TimeUnit};

use rust::{
    config_file::ConfigurationFile, edifact_native::EdifactDirectory, execution::FilePipeline,
    native_plugins::NativePlugins,
};

const RUN_USAGE: &str = "datamorph-native <run|validate|explain> CONFIG [--diagnostic-key-file PATH] [--pseudonymization-key-file PATH] [--edifact-archive PATH] [--source-root DIR --output-root DIR --scratch-root DIR]";

const LIST_USAGE: &str =
    "datamorph-native plugins list [--pseudonymization-key-file PATH] [--edifact-archive PATH]";

#[derive(Default)]
struct PluginOptions {
    pseudonymization: Option<PathBuf>,
    edifact: Option<PathBuf>,
}

impl PluginOptions {
    fn option(&mut self, flag: &OsStr) -> Option<&mut Option<PathBuf>> {
        match flag.to_str() {
            Some("--pseudonymization-key-file") => Some(&mut self.pseudonymization),
            Some("--edifact-archive") => Some(&mut self.edifact),
            _ => None,
        }
    }

    fn registry(self) -> Result<NativePlugins, Box<dyn Error>> {
        let mut plugins = NativePlugins::default();
        if let Some(path) = self.pseudonymization {
            plugins.enable_pseudonymization(&ConfigurationFile::Key.load(&path)?)?;
        }
        if let Some(path) = self.edifact {
            plugins.enable_edifact(EdifactDirectory::open_d96a(&path)?, None)?;
        }
        Ok(plugins)
    }
}

fn list_plugins(mut args: impl Iterator<Item = OsString>) -> Result<(), Box<dyn Error>> {
    if args.next().as_deref() != Some(OsStr::new("list")) {
        return Err(LIST_USAGE.into());
    }
    let mut options = PluginOptions::default();
    while let Some(flag) = args.next() {
        let target = options
            .option(&flag)
            .filter(|target| target.is_none())
            .ok_or(LIST_USAGE)?;
        *target = Some(PathBuf::from(args.next().ok_or(LIST_USAGE)?));
    }
    let registry = options.registry()?;
    let mut plugins = registry.ids().collect::<Vec<_>>();
    plugins.sort_unstable();
    print_json(&serde_json::json!({"plugins": plugins}))
}

fn run() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let command = args.next();
    if command.as_deref() == Some(OsStr::new("--help")) {
        println!("{RUN_USAGE}");
        println!("{LIST_USAGE}");
        println!("datamorph-native version");
        #[cfg(unix)]
        println!("datamorph-native recover MANIFEST");
        return Ok(());
    }
    if command.as_deref() == Some(OsStr::new("version")) && args.len() == 0 {
        return print_json(&serde_json::json!({"version": env!("CARGO_PKG_VERSION")}));
    }
    if command.as_deref() == Some(OsStr::new("plugins")) {
        return list_plugins(args);
    }
    let file = PathBuf::from(args.next().ok_or(RUN_USAGE)?);
    #[cfg(unix)]
    if command.as_deref() == Some(OsStr::new("recover")) && args.len() == 0 {
        return print_json(&rust::execution::PublicationManifest::recover(&file)?);
    }
    let command = match command.as_deref().and_then(OsStr::to_str) {
        Some("run") => PipelineCommand::Run,
        Some("validate") => PipelineCommand::Validate,
        Some("explain") => PipelineCommand::Explain,
        _ => return Err(RUN_USAGE.into()),
    };
    let mut roots = [Vec::new(), Vec::new(), Vec::new()];
    let mut diagnostic = None;
    let mut plugins = PluginOptions::default();
    while let Some(flag) = args.next() {
        let path = PathBuf::from(args.next().ok_or(RUN_USAGE)?);
        if let Some(index) = match flag.to_str() {
            Some("--source-root") => Some(0),
            Some("--output-root") => Some(1),
            Some("--scratch-root") => Some(2),
            _ => None,
        } {
            roots[index].push(path);
            continue;
        }
        let target = if flag == "--diagnostic-key-file" {
            &mut diagnostic
        } else {
            plugins.option(&flag).ok_or(RUN_USAGE)?
        };
        if target.is_some() {
            return Err(RUN_USAGE.into());
        }
        *target = Some(path);
    }
    let diagnostic = diagnostic
        .as_deref()
        .map(|path| ConfigurationFile::Key.load(path))
        .transpose()?;
    let data = ConfigurationFile::Pipeline.load(&file)?;
    let pipeline = FilePipeline::from_json(&data, &env::current_dir()?, diagnostic.as_deref())?;
    if roots.iter().any(|paths| !paths.is_empty()) {
        #[cfg(unix)]
        pipeline.check_paths(&roots[0], &roots[1], &roots[2])?;
        #[cfg(not(unix))]
        return Err("restricted filesystem mode requires Linux".into());
    }
    let plan = pipeline.compile(&plugins.registry()?)?;
    match command {
        PipelineCommand::Run => print_json(&plan.run()?),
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
    }
}

enum PipelineCommand {
    Run,
    Validate,
    Explain,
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

fn print_json(value: &impl serde::Serialize) -> Result<(), Box<dyn Error>> {
    serde_json::to_writer(io::stdout().lock(), value)?;
    println!();
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
