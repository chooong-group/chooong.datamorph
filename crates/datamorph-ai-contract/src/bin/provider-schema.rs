use std::io::{self, Write};

use datamorph_ai_contract::{Capabilities, Request, Response};
use schemars::schema_for;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let schema = match args.as_slice() {
        [arg] if arg == "capabilities" => schema_for!(Capabilities),
        [arg] if arg == "request" => schema_for!(Request),
        [arg] if arg == "response" => schema_for!(Response),
        _ => return Err("usage: provider-schema <capabilities|request|response>".into()),
    };
    let mut output = io::stdout().lock();
    serde_json::to_writer_pretty(&mut output, &schema)?;
    writeln!(output)?;
    Ok(())
}
