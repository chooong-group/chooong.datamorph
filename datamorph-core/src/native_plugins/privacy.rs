use ring::hmac;
use serde::Deserialize;

use super::*;

const ID: &str = "privacy.pseudonymize";
const DOMAIN: &[u8] = b"chooong.datamorph/privacy.pseudonymize/v1\0";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    scope: String,
}

pub(super) fn register(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    key: &[u8],
) -> Result<(), NativePluginError> {
    if key.len() < 32 {
        return Err(execution("pseudonymization_key requires at least 32 bytes"));
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let bind = Box::new(
        move |params: &Parameters,
              _: &BoundFields,
              _: &[Field]|
              -> Result<Box<Kernel>, NativePluginError> {
            let params: Params = decode_parameters(params)?;
            let mut scope = params.scope.bytes();
            if params.scope.len() > 128
                || !scope
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
                || !scope.all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'/' | b'-')
                })
            {
                return Err(NativePluginError::InvalidParameters);
            }
            let mut base = hmac::Context::with_key(&key);
            base.update(DOMAIN);
            base.update(params.scope.as_bytes());
            base.update(b"\0");
            Ok(Box::new(move |_, inputs| {
                let source = inputs[0].array::<Utf8ViewArray>()?;
                let mut output = MutableBinaryViewArray::<str>::with_capacity(source.len());
                for value in source.iter() {
                    if let Some(value) = value {
                        let mut mac = base.clone();
                        mac.update(value.as_bytes());
                        let signed = mac.sign();
                        let mut hex = [0; 64];
                        let digits = b"0123456789abcdef";
                        for (&byte, pair) in signed.as_ref().iter().zip(hex.chunks_exact_mut(2)) {
                            pair[0] = digits[usize::from(byte >> 4)];
                            pair[1] = digits[usize::from(byte & 15)];
                        }
                        output.push_value(std::str::from_utf8(&hex).expect("hex digits are ASCII"));
                    } else {
                        output.push_null();
                    }
                }
                Ok(plain_value(Utf8ViewArray::from(output)))
            }))
        },
    );
    let manifest = super::NativePluginManifest::new(
        ID,
        PluginKind::Expression,
        VALUE_STRING,
        super::RowContract::PreserveBatch,
        super::IssueMode::None,
    )?;
    if !super::register_definition(registry, manifest, bind) {
        return Err(execution("privacy.pseudonymize is already registered"));
    }
    Ok(())
}
