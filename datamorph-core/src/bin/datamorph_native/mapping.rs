use std::{collections::BTreeMap, ffi::OsString, num::NonZeroU32, path::Path, process::ExitCode};

use rust::{
    ai_gate::contract::Registry,
    config_file::{ConfigurationFile, MAX_CONFIG_BYTES},
    mapping_assistant::{self, Draft, Error, Project},
};
use serde::de::DeserializeOwned;

use super::{CANCELLATION, CliResult, Exit, Failure, Operation, load, print_json};

pub(super) const HELP: &str = "Mapping assistant (ai-gate):
       datamorph-native mapping suggest PROJECT [--provider REGISTRY ID]
       datamorph-native mapping validate DRAFT
       datamorph-native mapping dry-run DRAFT
       datamorph-native mapping diff BEFORE AFTER
       datamorph-native mapping approve DRAFT STORE
       datamorph-native mapping export STORE REVISION
       datamorph-native mapping rollback STORE CURRENT PREVIOUS";

fn read<T: DeserializeOwned>(path: &OsString) -> CliResult<T> {
    let bytes = load(
        ConfigurationFile::Pipeline,
        Path::new(path),
        Exit::Configuration,
    )?;
    serde_json::from_slice(&bytes).map_err(|_| Failure::configuration())
}

fn failure(error: Error) -> Box<Failure> {
    match error {
        Error::Execution(error) => {
            Failure::execution(*error, Operation::Compile, Exit::Configuration)
        }
        Error::Run(error) => Failure::execution(*error, Operation::Run, Exit::Failed),
        Error::Io(error) => Failure::io(&error, Exit::Failed, Some(Operation::Configure), None),
        Error::Unresolved => Failure::new(
            Exit::Configuration,
            "MAPPING_UNRESOLVED",
            Some(Operation::Compile),
        ),
        Error::Invalid => Failure::new(
            Exit::Configuration,
            "MAPPING_INVALID",
            Some(Operation::Configure),
        ),
        Error::Provider(_) => Failure::new(
            Exit::Failed,
            "MAPPING_PROVIDER_ERROR",
            Some(Operation::Configure),
        ),
    }
}

pub(super) fn command(args: &[OsString]) -> CliResult<ExitCode> {
    let (command, args) = args.split_first().ok_or_else(Failure::usage)?;
    let base = std::env::current_dir().map_err(|error| {
        Failure::io(
            &error,
            Exit::Configuration,
            Some(Operation::Configure),
            None,
        )
    })?;
    match (command.to_str(), args) {
        (Some("suggest"), [project]) => {
            let project: Project = read(project)?;
            print_json(
                &project
                    .suggest(&base, None, Some(&CANCELLATION))
                    .map_err(failure)?,
            )?;
        }
        (Some("suggest"), [project, flag, registry, id]) if flag == "--provider" => {
            let project: Project = read(project)?;
            let bytes = load(
                ConfigurationFile::Pipeline,
                Path::new(registry),
                Exit::Configuration,
            )?;
            let maximum =
                NonZeroU32::new(MAX_CONFIG_BYTES as u32).expect("configuration size limit");
            let registry = Registry::from_offline_config(&bytes, maximum, BTreeMap::new())
                .map_err(|_| Failure::configuration())?;
            let id = id.to_str().ok_or_else(Failure::usage)?;
            let proposal = project
                .suggest(&base, Some((&registry, id)), Some(&CANCELLATION))
                .map_err(failure)?;
            print_json(&proposal)?;
        }
        (Some("validate"), [draft]) => {
            print_json(&read::<Draft>(draft)?.validate(&base).map_err(failure)?)?;
        }
        (Some("dry-run"), [draft]) => {
            let report = read::<Draft>(draft)?
                .dry_run(&base, Some(&CANCELLATION))
                .map_err(failure)?;
            print_json(&report)?;
        }
        (Some("diff"), [before, after]) => {
            print_json(&mapping_assistant::diff(&read(before)?, &read(after)?).map_err(failure)?)?;
        }
        (Some("approve"), [draft, store]) => {
            let revision = mapping_assistant::approve(
                &read(draft)?,
                &base,
                Path::new(store),
                Some(&CANCELLATION),
            )
            .map_err(failure)?;
            print_json(&revision)?;
        }
        (Some("export"), [store, revision]) => {
            let revision = revision.to_str().ok_or_else(Failure::usage)?;
            print_json(
                &mapping_assistant::read_revision(Path::new(store), revision).map_err(failure)?,
            )?;
        }
        (Some("rollback"), [store, current, previous]) => {
            let current = current.to_str().ok_or_else(Failure::usage)?;
            let previous = previous.to_str().ok_or_else(Failure::usage)?;
            print_json(
                &mapping_assistant::rollback(Path::new(store), current, previous)
                    .map_err(failure)?,
            )?;
        }
        _ => return Err(Failure::usage()),
    }
    Ok(ExitCode::SUCCESS)
}
