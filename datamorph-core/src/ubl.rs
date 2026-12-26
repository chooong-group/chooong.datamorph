//! Offline validation using the bundled normative OASIS UBL 2.1 schemas.

use std::{
    collections::HashMap,
    ffi::{CString, c_char, c_int, c_void},
    fs::{self, File},
    io::{self, Cursor},
    path::{Component, Path},
    ptr::NonNull,
    sync::OnceLock,
};

pub(crate) const ARCHIVE: &[u8] = include_bytes!("../data/ubl_2_1.zip");
pub(crate) const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
pub(crate) const CAC: &str =
    "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
pub(crate) const ORDER: &str = "Order";
const NAMESPACE_PREFIX: &str = "urn:oasis:names:specification:ubl:schema:xsd:";

type Context = *mut c_void;
type Destructor = unsafe extern "C" fn(Context);
type ErrorHandler = unsafe extern "C" fn(Context, *const c_void);
type SetErrorHandler = unsafe extern "C" fn(Context, Option<ErrorHandler>, Context);

unsafe extern "C" fn ignore_error(_: Context, _: *const c_void) {}

pub(crate) struct Library {
    _handle: libloading::Library,
    parser: unsafe extern "C" fn(*const c_char) -> Context,
    parser_errors: SetErrorHandler,
    free_parser: Destructor,
    compile: unsafe extern "C" fn(Context) -> Context,
    free_schema: Destructor,
    validator: unsafe extern "C" fn(Context) -> Context,
    validator_errors: SetErrorHandler,
    free_validator: Destructor,
    validate: unsafe extern "C" fn(Context, Context) -> c_int,
    read:
        unsafe extern "C" fn(*const c_char, c_int, *const c_char, *const c_char, c_int) -> Context,
    free_document: Destructor,
}

struct Resource {
    raw: NonNull<c_void>,
    free: Destructor,
}

impl Resource {
    fn new(raw: Context, free: Destructor) -> Option<Self> {
        NonNull::new(raw).map(|raw| Self { raw, free })
    }
}

impl Drop for Resource {
    fn drop(&mut self) {
        // SAFETY: Each successful constructor hands its owned pointer to a single
        // Resource paired with the matching libxml2 destructor.
        unsafe { (self.free)(self.raw.as_ptr()) };
    }
}

pub(crate) struct Schema<'a> {
    library: &'a Library,
    schema: Resource,
}

impl Library {
    pub(crate) fn load() -> Result<&'static Self, &'static str> {
        static LOADED: OnceLock<Result<Library, &'static str>> = OnceLock::new();
        LOADED
            .get_or_init(Self::open)
            .as_ref()
            .map_err(|error| *error)
    }

    fn open() -> Result<Self, &'static str> {
        let handle = load_system()?;
        macro_rules! symbol {
            ($name:literal) => {{
                // SAFETY: These are public C symbols from libxml2. Every field
                // declares its matching ABI signature. Library holds the handle
                // for at least as long as all of the copied function pointers.
                unsafe { handle.get(concat!($name, "\0").as_bytes()) }.map(|symbol| *symbol)
            }};
        }
        // Resolve all required symbols before attempting to compile a schema.
        let result = (|| -> Result<Self, libloading::Error> {
            let init: unsafe extern "C" fn() = symbol!("xmlInitParser")?;
            // SAFETY: libxml2 permits this initialization without arguments.
            unsafe { init() };
            Ok(Self {
                parser: symbol!("xmlSchemaNewParserCtxt")?,
                parser_errors: symbol!("xmlSchemaSetParserStructuredErrors")?,
                free_parser: symbol!("xmlSchemaFreeParserCtxt")?,
                compile: symbol!("xmlSchemaParse")?,
                free_schema: symbol!("xmlSchemaFree")?,
                validator: symbol!("xmlSchemaNewValidCtxt")?,
                validator_errors: symbol!("xmlSchemaSetValidStructuredErrors")?,
                free_validator: symbol!("xmlSchemaFreeValidCtxt")?,
                validate: symbol!("xmlSchemaValidateDoc")?,
                read: symbol!("xmlReadMemory")?,
                free_document: symbol!("xmlFreeDoc")?,
                _handle: handle,
            })
        })();
        result.map_err(|_| "libxml2 does not provide the required UBL schema functions")
    }

    pub(crate) fn compile(&self, path: &Path) -> Result<Schema<'_>, &'static str> {
        let path = path
            .to_str()
            .and_then(|path| CString::new(path).ok())
            .ok_or("cannot address the bundled UBL schema catalog")?;
        // SAFETY: path is a NUL-terminated path to one of the bundled normative
        // schemas extracted into a private directory by Catalog.
        let parser = unsafe { (self.parser)(path.as_ptr()) };
        let parser = Resource::new(parser, self.free_parser)
            .ok_or("cannot initialize the UBL schema parser")?;
        // SAFETY: parser is live and uniquely owned here. The callback never
        // dereferences its arguments and its code is valid for the entire call.
        let raw = unsafe {
            (self.parser_errors)(
                parser.raw.as_ptr(),
                Some(ignore_error),
                std::ptr::null_mut(),
            );
            (self.compile)(parser.raw.as_ptr())
        };
        let schema =
            Resource::new(raw, self.free_schema).ok_or("cannot compile the bundled UBL schema")?;
        Ok(Schema {
            library: self,
            schema,
        })
    }
}

#[cfg(unix)]
fn load_system() -> Result<libloading::Library, &'static str> {
    let names: &[&str] = if cfg!(target_os = "macos") {
        &["/usr/lib/libxml2.2.dylib"]
    } else {
        &["libxml2.so.16", "libxml2.so.2"]
    };
    for &name in names {
        // SAFETY: These fixed names identify the platform libxml2 library from
        // the system loader. No path or library name comes from a data row.
        if let Ok(handle) = unsafe { libloading::Library::new(name) } {
            return Ok(handle);
        }
    }
    Err("native UBL validation requires the platform libxml2 library")
}

#[cfg(windows)]
fn load_system() -> Result<libloading::Library, &'static str> {
    use libloading::os::windows::{LOAD_LIBRARY_SEARCH_DEFAULT_DIRS, Library};
    for name in ["libxml2.dll", "libxml2-2.dll"] {
        // SAFETY: Only fixed system library names and safe loader directories
        // are used. The current directory and PATH are excluded from lookup.
        if let Ok(handle) =
            unsafe { Library::load_with_flags(name, LOAD_LIBRARY_SEARCH_DEFAULT_DIRS) }
        {
            return Ok(handle.into());
        }
    }
    Err("native UBL validation requires the platform libxml2 library")
}

#[cfg(not(any(unix, windows)))]
fn load_system() -> Result<libloading::Library, &'static str> {
    Err("native UBL validation requires the platform libxml2 library")
}

impl Schema<'_> {
    /// Validate the same UTF-8 text that has already passed closed XML parsing.
    pub(crate) fn valid(&self, document: &str) -> Result<bool, &'static str> {
        const NONET: c_int = 1 << 11;
        const NOERROR: c_int = 1 << 5;
        const NOWARNING: c_int = 1 << 6;
        let library = self.library;
        let size = c_int::try_from(document.len()).map_err(|_| "invalid UBL document length")?;
        // SAFETY: The buffer is alive for the call and its exact length is given.
        // The text was parsed with DTDs forbidden. NONET is active and no
        // entity substitution, DTD loading or XInclude option is enabled.
        let raw = unsafe {
            (library.read)(
                document.as_ptr().cast(),
                size,
                std::ptr::null(),
                c"UTF-8".as_ptr(),
                NONET | NOERROR | NOWARNING,
            )
        };
        let Some(document) = Resource::new(raw, library.free_document) else {
            return Ok(false);
        };
        // SAFETY: The context borrows a live compiled schema for this call and
        // is dropped before either the schema or the document can be freed.
        let raw_validator = unsafe { (library.validator)(self.schema.raw.as_ptr()) };
        let validator = Resource::new(raw_validator, library.free_validator)
            .ok_or("cannot initialize UBL schema validation")?;
        // SAFETY: Both pointers are live and owned here. Diagnostics are deliberately
        // discarded to avoid including document data in an application error.
        let code = unsafe {
            (library.validator_errors)(
                validator.raw.as_ptr(),
                Some(ignore_error),
                std::ptr::null_mut(),
            );
            (library.validate)(validator.raw.as_ptr(), document.raw.as_ptr())
        };
        if code < 0 {
            Err("internal UBL schema validation failure")
        } else {
            Ok(code == 0)
        }
    }
}

pub(crate) struct Catalog {
    directory: tempfile::TempDir,
    roots: HashMap<String, String>,
}

impl Catalog {
    pub(crate) fn new() -> Result<Self, &'static str> {
        const CATALOG_FAILURE: &str = "cannot load the bundled UBL 2.1 schema catalog";
        let mut builder = tempfile::Builder::new();
        builder.prefix("datamorph-ubl-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(fs::Permissions::from_mode(0o700));
        }
        let directory = builder.tempdir().map_err(|_| CATALOG_FAILURE)?;
        fs::create_dir_all(directory.path().join("xsd/common")).map_err(|_| CATALOG_FAILURE)?;
        fs::create_dir_all(directory.path().join("xsd/maindoc")).map_err(|_| CATALOG_FAILURE)?;
        let mut archive =
            zip::ZipArchive::new(Cursor::new(ARCHIVE)).map_err(|_| CATALOG_FAILURE)?;
        if archive.len() != 79 {
            return Err(CATALOG_FAILURE);
        }
        let mut roots = HashMap::new();
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).map_err(|_| CATALOG_FAILURE)?;
            let path = entry.enclosed_name().ok_or(CATALOG_FAILURE)?;
            let components: Vec<_> = path.components().collect();
            let [
                Component::Normal(root),
                Component::Normal(folder),
                Component::Normal(file),
            ] = components.as_slice()
            else {
                return Err(CATALOG_FAILURE);
            };
            let name = file.to_str().ok_or(CATALOG_FAILURE)?;
            if *root != "xsd"
                || (*folder != "common" && *folder != "maindoc")
                || !name.ends_with(".xsd")
                || !entry.is_file()
            {
                return Err(CATALOG_FAILURE);
            }
            if *folder == "maindoc" {
                let root = name
                    .strip_prefix("UBL-")
                    .and_then(|name| name.strip_suffix("-2.1.xsd"))
                    .ok_or(CATALOG_FAILURE)?;
                if roots
                    .insert(root.to_owned(), format!("xsd/maindoc/{name}"))
                    .is_some()
                {
                    return Err(CATALOG_FAILURE);
                }
            }
            let mut file =
                File::create_new(directory.path().join(path)).map_err(|_| CATALOG_FAILURE)?;
            io::copy(&mut entry, &mut file).map_err(|_| CATALOG_FAILURE)?;
        }
        if roots.len() != 65 {
            return Err(CATALOG_FAILURE);
        }
        Ok(Self { directory, roots })
    }

    pub(crate) fn contains(&self, tag: &str, namespace: Option<&str>) -> bool {
        namespace
            .and_then(|uri| uri.strip_prefix(NAMESPACE_PREFIX))
            .and_then(|uri| uri.strip_suffix("-2"))
            == Some(tag)
            && self.roots.contains_key(tag)
    }

    pub(crate) fn schema<'a>(
        &self,
        library: &'a Library,
        tag: &str,
    ) -> Result<Schema<'a>, &'static str> {
        let path = self.roots.get(tag).ok_or("unknown UBL schema")?;
        library.compile(&self.directory.path().join(path))
    }
}
