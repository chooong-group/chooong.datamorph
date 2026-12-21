use std::{env, error::Error, ffi::OsStr, fs::File, io, path::PathBuf, process::ExitCode};

use rust::{
    config_file::ConfigurationFile, edifact_native::EdifactDirectory, execution::FilePipeline,
    native_plugins::NativePlugins,
};

const RUN_USAGE: &str = "datamorph-native run CONFIG [--diagnostic-key-file PATH] [--pseudonymization-key-file PATH] [--edifact-archive PATH] [--source-root DIR --output-root DIR --scratch-root DIR]";

fn run() -> Result<(), Box<dyn Error>> {
    let mut args = env::args_os().skip(1);
    let command = args.next();
    if command.as_deref() == Some(OsStr::new("--help")) {
        println!("{RUN_USAGE}");
        #[cfg(unix)]
        println!("datamorph-native recover MANIFEST");
        return Ok(());
    }
    let file = PathBuf::from(args.next().ok_or(RUN_USAGE)?);
    #[cfg(unix)]
    if command.as_deref() == Some(OsStr::new("recover")) && args.len() == 0 {
        return print_json(&rust::execution::PublicationManifest::recover(&file)?);
    }
    if command.as_deref() != Some(OsStr::new("run")) {
        return Err(RUN_USAGE.into());
    }
    let mut roots = [Vec::new(), Vec::new(), Vec::new()];
    let (mut diagnostic, mut pseudonymization, mut edifact) = (None, None, None);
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
        let target = match flag.to_str() {
            Some("--diagnostic-key-file") => &mut diagnostic,
            Some("--pseudonymization-key-file") => &mut pseudonymization,
            Some("--edifact-archive") => &mut edifact,
            _ => return Err(RUN_USAGE.into()),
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
    let mut plugins = NativePlugins::default();
    if let Some(path) = pseudonymization {
        plugins.enable_pseudonymization(&ConfigurationFile::Key.load(&path)?)?;
    }
    if let Some(path) = edifact {
        plugins.enable_edifact(EdifactDirectory::from_d96a(File::open(path)?)?, None)?;
    }
    print_json(&pipeline.run(&plugins)?)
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
