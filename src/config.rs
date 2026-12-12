use crate::error::{Error, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sonic_rs::{JsonValueMutTrait, JsonValueTrait, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    path::{Path, PathBuf},
};
use yaml_rust2::{
    Yaml,
    parser::{Event, Parser},
    scanner::{Marker, TScalarStyle},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    pub file: PathBuf,
    pub line: usize,
    pub column: usize,
}
impl std::fmt::Display for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}:{}", self.file.display(), self.line, self.column)
    }
}
#[derive(Clone, Debug)]
enum Kind {
    Scalar(Value),
    Sequence(Vec<Node>),
    Mapping(BTreeMap<String, Node>),
}
#[derive(Clone, Debug)]
struct Node {
    kind: Kind,
    origin: Origin,
    number_text: Option<String>,
    cli_path: Option<PathBuf>,
}
impl Node {
    fn value(&self) -> Value {
        match &self.kind {
            Kind::Scalar(v) => v.clone(),
            Kind::Sequence(v) => v.iter().map(Node::value).collect(),
            Kind::Mapping(v) => {
                let mut object = sonic_rs::Object::with_capacity(v.len());
                for (key, node) in v {
                    object.insert(key, node.value());
                }
                object.into()
            }
        }
    }
    fn get(&self, key: &str) -> Option<&Node> {
        if let Kind::Mapping(m) = &self.kind {
            m.get(key)
        } else {
            None
        }
    }
    fn decode<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        sonic_rs::from_value(&self.value())
            .map_err(|e| Error::config(e.to_string()).context(&self.origin))
    }
}

fn parse_node(events: &[(Event, Marker)], index: &mut usize, file: &Path) -> Result<Node> {
    let (event, mark) = &events[*index];
    let origin = Origin {
        file: file.into(),
        line: mark.line(),
        column: mark.col() + 1,
    };
    *index += 1;
    let forbidden =
        || Error::config("YAML tags, anchors and aliases are forbidden").context(&origin);
    let mut number_text = None;
    let kind = match event {
        Event::Scalar(s, style, anchor, tag) => {
            if *anchor != 0 || tag.is_some() {
                return Err(forbidden());
            }
            let value = if *style != TScalarStyle::Plain {
                Value::from(s.as_str())
            } else {
                match Yaml::from_str(s) {
                    Yaml::Null => Value::new_null(),
                    Yaml::Boolean(v) => Value::from(v),
                    Yaml::Integer(v) => Value::from(v),
                    Yaml::Real(v) => {
                        number_text = Some(v.clone());
                        v.parse::<f64>()
                            .ok()
                            .and_then(Value::new_f64)
                            .ok_or_else(|| {
                                Error::config("non-finite YAML number").context(&origin)
                            })?
                    }
                    _ => Value::from(s.as_str()),
                }
            };
            Kind::Scalar(value)
        }
        Event::SequenceStart(anchor, tag) => {
            if *anchor != 0 || tag.is_some() {
                return Err(forbidden());
            }
            let mut nodes = vec![];
            while !matches!(events[*index].0, Event::SequenceEnd) {
                nodes.push(parse_node(events, index, file)?);
            }
            *index += 1;
            Kind::Sequence(nodes)
        }
        Event::MappingStart(anchor, tag) => {
            if *anchor != 0 || tag.is_some() {
                return Err(forbidden());
            }
            let mut nodes = BTreeMap::new();
            while !matches!(events[*index].0, Event::MappingEnd) {
                let key = parse_node(events, index, file)?;
                let key_value = key.value();
                let Some(k) = key_value.as_str() else {
                    return Err(Error::config("mapping key must be a string").context(&key.origin));
                };
                let value = parse_node(events, index, file)?;
                if nodes.insert(k.to_owned(), value).is_some() {
                    return Err(
                        Error::config(format!("duplicate YAML key '{k}'")).context(&key.origin)
                    );
                }
            }
            *index += 1;
            Kind::Mapping(nodes)
        }
        _ => return Err(forbidden()),
    };
    Ok(Node {
        kind,
        origin,
        number_text,
        cli_path: None,
    })
}

fn parse(text: &str, file: &Path) -> Result<Node> {
    let mut parser = Parser::new_from_str(text);
    let mut events = vec![];
    loop {
        let e = parser
            .next_token()
            .map_err(|e| Error::config(e.to_string()).context(file.display()))?;
        let end = e.0 == Event::StreamEnd;
        events.push(e);
        if end {
            break;
        }
    }
    if events
        .iter()
        .filter(|(e, _)| *e == Event::DocumentStart)
        .count()
        != 1
    {
        return Err(Error::config("exactly one YAML document is required").context(file.display()));
    }
    let mut index = 2;
    parse_node(&events, &mut index, file)
}
fn merge(base: &mut Node, local: Node) {
    if let (Kind::Mapping(a), Kind::Mapping(b)) = (&mut base.kind, &local.kind) {
        for (k, v) in b {
            if let Some(old) = a.get_mut(k) {
                merge(old, v.clone());
            } else {
                a.insert(k.clone(), v.clone());
            }
        }
    } else {
        *base = local;
    }
}

#[derive(Default)]
struct Loader {
    cache: BTreeMap<PathBuf, Node>,
    hashes: BTreeMap<PathBuf, String>,
    stack: Vec<PathBuf>,
}
impl Loader {
    fn file(&mut self, path: &Path) -> Result<Node> {
        let path = fs::canonicalize(path).map_err(|e| {
            Error::config(format!(
                "{}: {e}; import chain: {:?}",
                path.display(),
                self.stack
            ))
        })?;
        if self.stack.contains(&path) || self.stack.len() >= 64 {
            return Err(Error::config(format!(
                "cyclic import or depth exceeds 64: {:?} -> {}",
                self.stack,
                path.display()
            )));
        }
        let node = if let Some(n) = self.cache.get(&path) {
            n.clone()
        } else {
            let bytes = fs::read(&path)
                .map_err(|e| Error::config(e.to_string()).context(path.display()))?;
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| Error::config("YAML must be UTF-8").context(path.display()))?;
            let n = parse(text, &path)?;
            self.hashes
                .insert(path.clone(), hex::encode(Sha256::digest(&bytes)));
            self.cache.insert(path.clone(), n.clone());
            n
        };
        self.stack.push(path);
        let result = self.expand(node);
        self.stack.pop();
        result
    }
    fn expand(&mut self, mut node: Node) -> Result<Node> {
        match &mut node.kind {
            Kind::Mapping(map) => {
                let imported = map.remove("import");
                for child in map.values_mut() {
                    *child = self.expand(child.clone())?;
                }
                if let Some(import) = imported {
                    let import_value = import.value();
                    let Some(path) = import_value.as_str() else {
                        return Err(
                            Error::config("import must be a file path").context(import.origin)
                        );
                    };
                    if path.contains("://") {
                        return Err(
                            Error::config("remote imports are forbidden").context(import.origin)
                        );
                    }
                    let path = import.origin.file.parent().unwrap().join(path);
                    let mut base = self
                        .file(&path)
                        .map_err(|e| e.context(format!("{} import", import.origin)))?;
                    if map.is_empty() {
                        return Ok(base);
                    }
                    if !matches!(base.kind, Kind::Mapping(_)) {
                        return Err(Error::config("cannot merge keys into a non-mapping import")
                            .context(import.origin));
                    }
                    merge(&mut base, node);
                    return Ok(base);
                }
            }
            Kind::Sequence(nodes) => {
                for n in nodes {
                    *n = self.expand(n.clone())?;
                }
            }
            _ => (),
        }
        Ok(node)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Csv,
    Jsonl,
    Apache,
    Fixed,
    Lines,
    Rdw,
    Parquet,
    Lua,
}
#[derive(Clone, Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Lua {
    pub description: Option<String>,
    #[serde(default)]
    pub libraries: BTreeMap<String, String>,
    #[serde(default)]
    pub options: BTreeMap<String, Value>,
    #[serde(skip)]
    pub base_dir: PathBuf,
    #[serde(skip)]
    pub(crate) job: Option<std::sync::Arc<crate::lua::JobState>>,
    #[serde(skip)]
    pub(crate) allow_unsafe: bool,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobLua {
    pub description: Option<String>,
    pub path: Option<PathBuf>,
    #[serde(default)]
    pub variables: BTreeMap<String, Value>,
    #[serde(default)]
    pub libraries: BTreeMap<String, String>,
    #[serde(default)]
    pub options: BTreeMap<String, Value>,
    #[serde(skip)]
    pub base_dir: PathBuf,
}
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    Gzip,
    Zstd,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parquet {
    pub description: Option<String>,
    #[serde(default = "parquet_compression")]
    pub compression: String,
    #[serde(default = "parquet_row_group_size")]
    pub row_group_size: usize,
}
fn parquet_compression() -> String {
    "snappy".into()
}
fn parquet_row_group_size() -> usize {
    8192
}
impl Default for Parquet {
    fn default() -> Self {
        Self {
            description: None,
            compression: parquet_compression(),
            row_group_size: parquet_row_group_size(),
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Csv {
    pub description: Option<String>,
    #[serde(default = "yes")]
    pub header: bool,
    #[serde(default = "comma")]
    pub delimiter: String,
    #[serde(default = "quote")]
    pub quote: String,
    #[serde(default)]
    pub line_ending: Option<String>,
    #[serde(default)]
    pub quote_style: Option<String>,
}
fn yes() -> bool {
    true
}
fn comma() -> String {
    ",".into()
}
fn quote() -> String {
    "\"".into()
}
impl Default for Csv {
    fn default() -> Self {
        Self {
            description: None,
            header: true,
            delimiter: comma(),
            quote: quote(),
            line_ending: None,
            quote_style: None,
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Apache {
    pub description: Option<String>,
    pub format: String,
    pub log_format: Option<String>,
}
impl Default for Apache {
    fn default() -> Self {
        Self {
            description: None,
            format: "combined".into(),
            log_format: None,
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fixed {
    pub description: Option<String>,
    pub record_separator: String,
    pub record_length: Option<usize>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Lines {
    pub description: Option<String>,
    pub line_ending: String,
    pub record_length: Option<usize>,
    pub trim_trailing_spaces: bool,
}
impl Default for Lines {
    fn default() -> Self {
        Self {
            description: None,
            line_ending: "lf".into(),
            record_length: None,
            trim_trailing_spaces: true,
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rdw {
    pub description: Option<String>,
    #[serde(default)]
    pub bdw: bool,
    #[serde(default)]
    pub spanned: bool,
    #[serde(default = "rdw_max")]
    pub max_record_length: usize,
    #[serde(default = "rdw_max")]
    pub max_block_length: usize,
}
fn rdw_max() -> usize {
    32760
}
impl Default for Rdw {
    fn default() -> Self {
        Self {
            description: None,
            bdw: false,
            spanned: false,
            max_record_length: rdw_max(),
            max_block_length: rdw_max(),
        }
    }
}
impl Rdw {
    pub(crate) fn validate(&self) -> Result<()> {
        let minimum = if self.spanned { 5 } else { 4 };
        let maximum = if self.spanned {
            crate::framing::MAX_RECORD + 4
        } else {
            65535
        };
        if !(minimum..=maximum).contains(&self.max_record_length) {
            return Err(Error::config(format!(
                "rdw.max_record_length must be {minimum}..{maximum}"
            )));
        }
        let minimum_block = if self.spanned && self.bdw { 9 } else { 8 };
        if !(minimum_block..=32760).contains(&self.max_block_length) {
            return Err(Error::config(format!(
                "rdw.max_block_length must be {minimum_block}..32760"
            )));
        }
        Ok(())
    }

    pub(crate) fn record_limit(&self) -> usize {
        if self.bdw && !self.spanned {
            self.max_record_length.min(self.max_block_length - 4)
        } else {
            self.max_record_length
        }
    }
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Length {
    Fixed(usize),
    Rest(String),
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Bit {
    pub description: Option<String>,
    pub name: String,
    pub bit: usize,
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Repeat {
    Fixed(usize),
    Variable(VariableRepeat),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VariableRepeat {
    pub count_field: String,
    #[serde(default)]
    pub min: usize,
    pub max: usize,
}

#[derive(Clone, Debug, Deserialize, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub description: Option<String>,
    pub name: Option<String>,
    pub source_name: Option<String>,
    pub when: Option<String>,
    pub repeat: Option<Repeat>,
    pub fields: Option<Vec<Field>>,
    pub offset: Option<usize>,
    pub length: Option<Length>,
    #[serde(rename = "type")]
    pub kind: Option<String>,
    pub precision: Option<u8>,
    pub scale: Option<i8>,
    pub zone: Option<String>,
    pub nullable: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_trim")]
    pub trim: Option<String>,
    pub space_char: Option<String>,
    pub null_if: Option<Vec<String>>,
    pub null_if_pattern: Option<String>,
    pub null_output: Option<String>,
    pub null_bytes: Option<String>,
    pub max_length: Option<usize>,
    pub fill_byte: Option<u8>,
    pub true_values: Option<Vec<String>>,
    pub false_values: Option<Vec<String>>,
    pub true_output: Option<String>,
    pub false_output: Option<String>,
    pub datetime_pattern: Option<String>,
    pub two_digit_year_start: Option<i32>,
    pub unit: Option<String>,
    pub timezone: Option<String>,
    pub binary_encoding: Option<String>,
    pub quote_style: Option<String>,
    pub bits: Option<Vec<Bit>>,
    pub bit_order: Option<String>,
    #[serde(skip)]
    pub timezone_set: bool,
    #[serde(skip)]
    pub origin: Option<Origin>,
    #[serde(skip)]
    pub origins: BTreeMap<String, Origin>,
}

fn deserialize_trim<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TrimSetting {
        Side(String),
        Disabled(bool),
    }
    match Option::<TrimSetting>::deserialize(deserializer)? {
        // Keep the existing string representation and the legacy `none` spelling.
        Some(TrimSetting::Disabled(false)) => Ok(Some("none".into())),
        Some(TrimSetting::Disabled(true)) => Err(serde::de::Error::custom(
            "trim must be false, left, right or both",
        )),
        Some(TrimSetting::Side(side)) => Ok(Some(side)),
        None => Ok(None),
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub description: Option<String>,
    pub from: Option<String>,
    pub when: String,
    pub level: CheckLevel,
    pub message: String,
    #[serde(skip)]
    pub origin: Option<Origin>,
    #[serde(skip)]
    pub when_origin: Option<Origin>,
}
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckLevel {
    Error,
    Warn,
    Info,
}
fn checks<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<Check>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Checks {
        Single(Check),
        Many(Vec<Check>),
    }
    Ok(match Checks::deserialize(deserializer)? {
        Checks::Single(check) => vec![check],
        Checks::Many(checks) => checks,
    })
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dataset {
    pub description: Option<String>,
    pub id: String,
    pub format: Format,
    #[serde(default)]
    pub path: PathBuf,
    #[serde(skip)]
    pub(crate) additional_paths: VecDeque<PathBuf>,
    #[serde(skip)]
    pub(crate) path_templates: Vec<(usize, PathTemplate)>,
    pub compression: Option<Compression>,
    #[serde(default)]
    pub encoding: String,
    #[serde(default)]
    pub fields: Vec<Field>,
    #[serde(default, deserialize_with = "checks")]
    pub check: Vec<Check>,
    #[serde(default, deserialize_with = "checks")]
    pub before: Vec<Check>,
    #[serde(default, deserialize_with = "checks")]
    pub after: Vec<Check>,
    pub csv: Option<Csv>,
    pub apache: Option<Apache>,
    pub fixed: Option<Fixed>,
    pub lines: Option<Lines>,
    pub rdw: Option<Rdw>,
    pub parquet: Option<Parquet>,
    pub lua: Option<Lua>,
    pub sql: Option<String>,
    pub mode: Option<String>,
    #[serde(skip)]
    pub origin: Option<Origin>,
    #[serde(skip)]
    pub sql_origin: Option<Origin>,
}

#[derive(Clone, Debug)]
pub(crate) struct PathTemplate {
    pub raw: String,
    pub base: PathBuf,
    pub origin: Origin,
}
impl PathTemplate {
    fn applies(path: &Path) -> bool {
        path.to_str().is_some_and(|text| text.contains("${"))
    }
}
impl Dataset {
    /// Dataset paths in declaration order.
    pub fn paths(&self) -> impl Iterator<Item = &PathBuf> {
        std::iter::once(&self.path).chain(&self.additional_paths)
    }

    /// Allow this standalone dataset to execute trusted Lua with process privileges.
    /// This also permits top-level execution during metadata validation.
    /// For datasets belonging to a job, use `Job::allow_unsafe_lua` instead.
    pub fn allow_unsafe_lua(&mut self) {
        if self.format == Format::Lua {
            self.lua.get_or_insert_default().allow_unsafe = true;
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Process {
    pub description: Option<String>,
    pub id: String,
    pub sql: String,
    #[serde(default, deserialize_with = "checks")]
    pub before: Vec<Check>,
    #[serde(default, deserialize_with = "checks")]
    pub after: Vec<Check>,
    #[serde(skip)]
    pub origin: Option<Origin>,
}
#[derive(Clone, Debug)]
pub struct Job {
    pub description: Option<String>,
    pub(crate) definition: Value,
    pub exit_codes: ExitCodes,
    pub cobol: Option<Cobol>,
    pub params: BTreeMap<String, Param>,
    pub(crate) params_bound: bool,
    pub lua: Option<JobLua>,
    pub(crate) lua_runtime: crate::lua::Runtime,
    pub input: Vec<Dataset>,
    pub process: Vec<Process>,
    pub output: Vec<Dataset>,
    pub hashes: BTreeMap<PathBuf, String>,
    pub expanded_hash: String,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cobol {
    pub mode: CobolMode,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash)]
pub enum CobolMode {
    #[serde(rename = "standard-2002")]
    Standard2002,
    #[serde(rename = "ibm-compat")]
    IbmCompat,
    #[serde(rename = "ibm-extend")]
    IbmExtend,
    #[serde(rename = "fujitsu-18")]
    Fujitsu18,
    #[serde(rename = "fujitsu-31")]
    Fujitsu31,
}

impl CobolMode {
    pub(crate) fn result_precision(self) -> u8 {
        match self {
            Self::Standard2002 => 38,
            Self::IbmCompat | Self::Fujitsu18 => 18,
            Self::IbmExtend | Self::Fujitsu31 => 31,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Param {
    pub description: Option<String>,
    #[serde(rename = "type")]
    pub kind: Option<ParamType>,
    #[serde(default, deserialize_with = "sql_default")]
    pub default: Option<String>,
    #[serde(skip)]
    pub origin: Option<Origin>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    String,
    Decimal,
    Date,
    Time,
    Timestamp,
    Boolean,
}

fn sql_default<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    match Value::deserialize(deserializer)? {
        value if value.is_str() => Ok(Some(value.as_str().unwrap().to_owned())),
        value if value.is_number() || value.is_boolean() => Ok(Some(value.to_string())),
        _ => Err(serde::de::Error::custom(
            "parameter default must be a SQL expression",
        )),
    }
}

#[derive(Clone, Debug, Default)]
pub struct ExitCodes(BTreeMap<u8, u8>);
impl ExitCodes {
    pub fn resolve(&self, original: u8) -> u8 {
        self.0.get(&original).copied().unwrap_or(original)
    }

    fn parse(node: Option<&Node>) -> Result<Self> {
        let Some(node) = node else {
            return Ok(Self::default());
        };
        let Kind::Mapping(entries) = &node.kind else {
            return Err(Error::config("exit_codes must be a mapping").context(&node.origin));
        };
        let mut replacements = BTreeMap::new();
        for (key, value) in entries {
            let original = match key.as_str() {
                "0" => 0,
                "2" => 2,
                "3" => 3,
                "4" => 4,
                "5" => 5,
                _ => {
                    return Err(Error::config(
                        "exit_codes keys must be \"0\", \"2\", \"3\", \"4\" or \"5\"",
                    )
                    .context(&value.origin));
                }
            };
            let replacement = value
                .value()
                .as_u64()
                .and_then(|code| u8::try_from(code).ok())
                .ok_or_else(|| {
                    Error::config("exit_codes replacements must be integers in 0..255")
                        .context(&value.origin)
                })?;
            replacements.insert(original, replacement);
        }
        Ok(Self(replacements))
    }
}
impl Job {
    /// Bind business parameters, converting CLI text or SQL defaults to any declared type.
    pub async fn with_params(mut self, values: &[String]) -> Result<Self> {
        crate::params::bind(&mut self, values).await?;
        Ok(self)
    }
    /// Explicitly trust all Lua code and native dependencies used by this job.
    /// Call only for operator-approved code; YAML cannot grant this permission.
    pub fn allow_unsafe_lua(&mut self) {
        self.lua_runtime.allow_unsafe_lua();
        for dataset in self.input.iter_mut().chain(&mut self.output) {
            dataset.allow_unsafe_lua();
        }
    }
    pub(crate) fn check_lua_permission(&self) -> Result<()> {
        if (self.lua.is_some() && !self.lua_runtime.is_allowed())
            || self.input.iter().chain(&self.output).any(|d| {
                d.format == Format::Lua && !d.lua.as_ref().is_some_and(|lua| lua.allow_unsafe)
            })
        {
            return Err(Error::config(
                "Lua execution is disabled; --allow-lua is required for trusted scripts, including check/explain. Lua and FFI run with the process's full privileges",
            ));
        }
        Ok(())
    }
}
#[derive(Default, Debug)]
pub struct PathOverrides {
    pub input: BTreeMap<String, PathBuf>,
    pub output: BTreeMap<String, PathBuf>,
}
impl PathOverrides {
    fn apply(&self, root: &mut Node) -> Result<()> {
        for (section, paths) in [("input", &self.input), ("output", &self.output)] {
            if paths.is_empty() {
                continue;
            }
            let Kind::Mapping(map) = &mut root.kind else {
                unreachable!("job root was validated");
            };
            let node = map.get_mut(section).unwrap();
            let Kind::Sequence(datasets) = &mut node.kind else {
                return Err(Error::config("expected array").context(&node.origin));
            };
            for (id, path) in paths {
                let option = format!("--{section}.{id}.path");
                if path.as_os_str().is_empty() {
                    return Err(Error::config(format!("{option}: path must not be empty")));
                }
                let dataset = datasets
                    .iter_mut()
                    .find(|n| n.get("id").is_some_and(|n| n.value().as_str() == Some(id)))
                    .ok_or_else(|| {
                        Error::config(format!("{option}: unknown {section} id '{id}'"))
                    })?;
                let cli_path = path.clone();
                let path = if path.is_absolute() || PathTemplate::applies(path) {
                    path.clone()
                } else {
                    std::env::current_dir()
                        .map_err(|e| Error::config(e.to_string()).context(&option))?
                        .join(path)
                };
                let value = sonic_rs::to_value(&path)
                    .map_err(|e| Error::config(e.to_string()).context(&option))?;
                let Kind::Mapping(map) = &mut dataset.kind else {
                    unreachable!("dataset has an id");
                };
                map.insert(
                    "path".into(),
                    Node {
                        kind: Kind::Scalar(value),
                        number_text: None,
                        cli_path: Some(cli_path),
                        origin: Origin {
                            file: "<command line>".into(),
                            line: 1,
                            column: 1,
                        },
                    },
                );
            }
        }
        Ok(())
    }
}
pub fn identifier(name: &str) -> bool {
    let mut chars = name.bytes();
    matches!(chars.next(), Some(b'a'..=b'z'))
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}
fn field_origins(fields: &mut [Field], raw: &[Node]) {
    for (field, raw) in fields.iter_mut().zip(raw) {
        field.origin = Some(raw.origin.clone());
        if let Kind::Mapping(map) = &raw.kind {
            field.origins = map
                .iter()
                .map(|(k, v)| (k.clone(), v.origin.clone()))
                .collect();
        }
        field.timezone_set = raw.get("timezone").is_some();
        if let (
            Some(children),
            Some(Node {
                kind: Kind::Sequence(raw_children),
                ..
            }),
        ) = (&mut field.fields, raw.get("fields"))
        {
            field_origins(children, raw_children);
        }
    }
}
fn datasets(node: &Node, output: bool, documentation: bool) -> Result<Vec<Dataset>> {
    let Kind::Sequence(seq) = &node.kind else {
        return Err(Error::config("expected array").context(&node.origin));
    };
    seq.iter()
        .map(|n| {
            let path = n.get("path");
            if path.is_none() && !documentation {
                let section = if output { "output" } else { "input" };
                let id = n.get("id").map(Node::value).unwrap_or_default();
                let id = id.as_str().unwrap_or("<id>");
                return Err(Error::config(format!(
                    "{section}.{id}.path is required in YAML or via --{section}.{id}.path"
                ))
                .context(&n.origin));
            }
            // Decode paths separately to preserve each imported element's origin.
            let mut value = n.value();
            if let Some(map) = value.as_object_mut() {
                map.remove(&"path");
            }
            let mut d: Dataset = sonic_rs::from_value(&value)
                .map_err(|e| Error::config(e.to_string()).context(&n.origin))?;
            let paths = match path {
                Some(Node {
                    kind: Kind::Sequence(items),
                    origin,
                    ..
                }) => {
                    if d.format == Format::Lua {
                        return Err(
                            Error::config("Lua path must be a single string").context(origin)
                        );
                    }
                    if items.is_empty() {
                        return Err(Error::config("path array must not be empty").context(origin));
                    }
                    items.as_slice()
                }
                Some(single) => std::slice::from_ref(single),
                None => &[],
            };
            d.origin = Some(n.origin.clone());
            d.sql_origin = n.get("sql").map(|n| n.origin.clone());
            check_origins(&mut d.check, n.get("check"));
            check_origins(&mut d.before, n.get("before"));
            check_origins(&mut d.after, n.get("after"));
            if (!output && n.get("before").is_some()) || (output && n.get("after").is_some()) {
                return Err(
                    Error::config("input supports after; output supports before")
                        .context(&n.origin),
                );
            }
            for (index, path) in paths.iter().enumerate() {
                let file: PathBuf = path.decode()?;
                if file.as_os_str().is_empty() {
                    return Err(Error::config("path must not be empty").context(&path.origin));
                }
                // Inspect the original CLI value so ${...} in the CWD remains literal.
                let raw_path = path.cli_path.as_ref().unwrap_or(&file);
                let templated = PathTemplate::applies(raw_path);
                let base = if templated && path.origin.file == Path::new("<command line>") {
                    std::env::current_dir().map_err(|e| Error::config(e.to_string()))?
                } else {
                    path.origin.file.parent().unwrap().to_owned()
                };
                if templated {
                    d.path_templates.push((
                        index,
                        PathTemplate {
                            raw: raw_path.to_str().unwrap().to_owned(),
                            base: base.clone(),
                            origin: path.origin.clone(),
                        },
                    ));
                }
                let resolved = base.join(file);
                if index == 0 {
                    d.path = resolved;
                } else {
                    d.additional_paths.push_back(resolved);
                }
            }
            if let Some(lua) = &mut d.lua {
                let raw = n.get("lua").unwrap();
                lua.base_dir = raw
                    .get("options")
                    .unwrap_or(raw)
                    .origin
                    .file
                    .parent()
                    .unwrap()
                    .into();
                if let Some(Node {
                    kind: Kind::Mapping(libraries),
                    ..
                }) = raw.get("libraries")
                {
                    for (name, library) in &mut lua.libraries {
                        if library.is_empty() {
                            return Err(Error::config("lua library must not be empty")
                                .context(&libraries[name].origin));
                        }
                        if library.contains('/') || library.contains('\\') {
                            *library = libraries[name]
                                .origin
                                .file
                                .parent()
                                .unwrap()
                                .join(&*library)
                                .to_str()
                                .ok_or_else(|| Error::config("lua library path must be UTF-8"))?
                                .into();
                        }
                    }
                }
            }
            if let Some(Node {
                kind: Kind::Sequence(fields),
                ..
            }) = n.get("fields")
            {
                field_origins(&mut d.fields, fields);
            }
            if !identifier(&d.id) {
                return Err(Error::config("invalid dataset id").context(&n.origin));
            }
            if output && d.sql.is_none() {
                return Err(Error::config("output.sql is required").context(&n.origin));
            }
            if output && d.format == Format::Apache {
                return Err(Error::config("apache is an input-only format").context(&n.origin));
            }
            if !output && (d.sql.is_some() || d.mode.is_some()) {
                return Err(Error::config("sql/mode are output-only").context(&n.origin));
            }
            if d.format == Format::Parquet {
                for key in ["encoding", "fields"] {
                    if let Some(node) = n.get(key) {
                        return Err(Error::config(format!(
                            "parquet {key} is read from the file or SQL schema; do not specify it"
                        ))
                        .context(&node.origin));
                    }
                }
            } else if d.format == Format::Jsonl {
                if let Some(node) = n.get("encoding") {
                    let encoding = crate::encoding::TextEncoding::resolve(&d.encoding)
                        .map_err(|e| e.context(&node.origin))?;
                    if !encoding.is_utf8() {
                        return Err(Error::config("JSONL requires UTF-8").context(&node.origin));
                    }
                } else {
                    d.encoding = "utf-8".into();
                }
                if output && let Some(node) = n.get("fields") {
                    return Err(
                        Error::config("JSONL output fields come from SQL").context(&node.origin)
                    );
                }
            } else if d.format != Format::Lua && n.get("encoding").is_none() {
                return Err(Error::config("encoding is required").context(&n.origin));
            }
            if !output && d.format != Format::Parquet && d.fields.is_empty() {
                return Err(Error::config("input.fields must not be empty").context(&n.origin));
            }
            Ok(d)
        })
        .collect()
}
fn check_origins(checks: &mut [Check], node: Option<&Node>) {
    let Some(raw) = node else {
        return;
    };
    let nodes = match &raw.kind {
        Kind::Sequence(nodes) => nodes.iter().collect::<Vec<_>>(),
        _ => vec![raw],
    };
    for (check, raw) in checks.iter_mut().zip(nodes) {
        check.origin = Some(raw.origin.clone());
        check.when_origin = raw.get("when").map(|n| n.origin.clone());
    }
}
fn job_lua(node: Option<&Node>) -> Result<Option<JobLua>> {
    let Some(raw) = node else {
        return Ok(None);
    };
    let mut definition: JobLua = raw.decode()?;
    if let Some(path) = &mut definition.path {
        let origin = &raw.get("path").unwrap().origin;
        if path.as_os_str().is_empty() {
            return Err(Error::config("job lua.path must not be empty").context(origin));
        }
        *path = origin.file.parent().unwrap().join(&*path);
    }
    definition.base_dir = raw
        .get("options")
        .unwrap_or(raw)
        .origin
        .file
        .parent()
        .unwrap()
        .into();
    for (key, library) in &mut definition.libraries {
        let origin = &raw.get("libraries").unwrap().get(key).unwrap().origin;
        if library.is_empty() {
            return Err(Error::config("job lua library must not be empty").context(origin));
        }
        if library.contains('/') || library.contains('\\') {
            *library = origin
                .file
                .parent()
                .unwrap()
                .join(&*library)
                .to_str()
                .ok_or_else(|| Error::config("job lua library path must be UTF-8"))?
                .into();
        }
    }
    Ok(Some(definition))
}
pub fn load(path: &Path) -> Result<Job> {
    load_with_paths(path, &PathOverrides::default())
}
pub fn load_with_paths(path: &Path, paths: &PathOverrides) -> Result<Job> {
    load_with_paths_and_exit_codes(path, paths, &mut ExitCodes::default())
}
pub(crate) fn load_with_paths_and_exit_codes(
    path: &Path,
    paths: &PathOverrides,
    exit_codes: &mut ExitCodes,
) -> Result<Job> {
    load_job(path, paths, exit_codes, false)
}
pub(crate) fn load_for_documentation(
    path: &Path,
    paths: &PathOverrides,
    exit_codes: &mut ExitCodes,
) -> Result<Job> {
    load_job(path, paths, exit_codes, true)
}
fn load_job(
    path: &Path,
    paths: &PathOverrides,
    exit_codes: &mut ExitCodes,
    documentation: bool,
) -> Result<Job> {
    *exit_codes = ExitCodes::default();
    let mut loader = Loader::default();
    let mut root = loader.file(path)?;
    *exit_codes = ExitCodes::parse(root.get("exit_codes"))?;
    fn validate_nulls(node: &Node, allow: bool) -> Result<()> {
        match &node.kind {
            Kind::Scalar(value) if !allow && value.is_null() => {
                return Err(
                    Error::config("null is only allowed for timezone").context(&node.origin)
                );
            }
            Kind::Mapping(m) => {
                for (k, v) in m {
                    validate_nulls(v, k == "timezone")?;
                }
            }
            Kind::Sequence(s) => {
                for v in s {
                    validate_nulls(v, false)?;
                }
            }
            _ => (),
        };
        Ok(())
    }
    validate_nulls(&root, false)?;
    let Kind::Mapping(m) = &root.kind else {
        return Err(Error::config("job must be a mapping").context(&root.origin));
    };
    if !m.contains_key("input")
        || !m.contains_key("output")
        || m.keys().any(|k| {
            !matches!(
                k.as_str(),
                "description"
                    | "exit_codes"
                    | "cobol"
                    | "params"
                    | "lua"
                    | "input"
                    | "process"
                    | "output"
            )
        })
    {
        return Err(Error::config(
            "job requires input and output; description, exit_codes, cobol, params, lua and process are optional and other keys are forbidden",
        )
        .context(&root.origin));
    }
    paths.apply(&mut root)?;
    let Kind::Mapping(m) = &root.kind else {
        unreachable!("job root was validated");
    };
    let cobol = m.get("cobol").map(Node::decode).transpose()?;
    let lua = job_lua(m.get("lua"))?;
    let mut params: BTreeMap<String, Param> = m
        .get("params")
        .map(Node::decode)
        .transpose()?
        .unwrap_or_default();
    for (name, param) in &mut params {
        let raw = m["params"].get(name).unwrap();
        param.origin = Some(raw.origin.clone());
        if let Some(text) = raw
            .get("default")
            .and_then(|node| node.number_text.as_ref())
        {
            // SQL defaults retain their decimal digits instead of a YAML f64 roundtrip.
            param.default = Some(text.clone());
        }
        if !crate::params::identifier(name) {
            return Err(
                Error::config(format!("invalid parameter name '{name}'")).context(&raw.origin)
            );
        }
    }
    let lua_runtime = crate::lua::Runtime::new(lua.as_ref());
    let mut input = datasets(&m["input"], false, documentation)?;
    let mut output = datasets(&m["output"], true, documentation)?;
    for dataset in input.iter_mut().chain(&mut output) {
        if dataset.format == Format::Lua
            && let Some(state) = lua_runtime.state()
        {
            dataset.lua.get_or_insert_default().job = Some(state);
        }
    }
    let mut process: Vec<Process> = m
        .get("process")
        .map(Node::decode)
        .transpose()?
        .unwrap_or_default();
    if let Some(Node {
        kind: Kind::Sequence(nodes),
        ..
    }) = m.get("process")
    {
        for (p, n) in process.iter_mut().zip(nodes) {
            p.origin = n.get("sql").map(|n| n.origin.clone());
            check_origins(&mut p.before, n.get("before"));
            check_origins(&mut p.after, n.get("after"));
        }
    }
    if input.is_empty() || output.is_empty() {
        return Err(Error::config("input and output must not be empty"));
    }
    let mut ids = BTreeSet::new();
    for id in input
        .iter()
        .map(|d| &d.id)
        .chain(process.iter().map(|d| &d.id))
    {
        if !identifier(id) || !ids.insert(id) {
            return Err(Error::config(format!(
                "invalid or duplicate table id '{id}'"
            )));
        }
    }
    ids.clear();
    for d in &output {
        if !ids.insert(&d.id) {
            return Err(Error::config(format!("duplicate output id '{}'", d.id)));
        }
    }
    let description = m.get("description").map(Node::decode).transpose()?;
    let definition = root.value();
    let expanded_hash = hex::encode(Sha256::digest(sonic_rs::to_vec(&definition).unwrap()));
    Ok(Job {
        description,
        definition,
        exit_codes: exit_codes.clone(),
        cobol,
        params,
        params_bound: false,
        lua,
        lua_runtime,
        input,
        process,
        output,
        hashes: loader.hashes,
        expanded_hash,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_rs::JsonValueMutTrait;

    fn minimal_job() -> Value {
        sonic_rs::json!({
            "input": [{
                "id": "data", "format": "csv", "path": "in.csv",
                "encoding": "utf-8", "fields": [{"name": "value"}]
            }],
            "output": [{
                "id": "result", "format": "csv", "path": "out.csv",
                "encoding": "utf-8", "sql": "SELECT * FROM data"
            }]
        })
    }

    #[test]
    fn process_is_optional_in_direct_and_imported_jobs() {
        let directory = tempfile::tempdir().unwrap();
        let base = directory.path().join("base.yml");
        let imported = directory.path().join("job.yml");
        fs::write(&imported, "import: base.yml\n").unwrap();
        for process in [None, Some(sonic_rs::json!([]))] {
            let mut value = minimal_job();
            if let Some(process) = process {
                value["process"] = process;
            }
            fs::write(&base, sonic_rs::to_vec(&value).unwrap()).unwrap();
            for path in [&base, &imported] {
                let job = load(path).unwrap();
                assert_eq!(job.input.len(), 1);
                assert_eq!(job.output.len(), 1);
                assert!(job.process.is_empty());
            }
        }
    }

    #[test]
    fn optional_process_keeps_root_keys_and_types_strict() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("job.yml");
        let mut invalid = Vec::new();
        for process in [
            Value::new_null(),
            sonic_rs::json!({}),
            sonic_rs::json!(""),
            sonic_rs::json!(false),
            sonic_rs::json!(1),
        ] {
            let mut value = minimal_job();
            value["process"] = process;
            invalid.push(value);
        }
        for required in ["input", "output"] {
            let mut value = minimal_job();
            value.as_object_mut().unwrap().remove(&required);
            invalid.push(value);
            let mut value = minimal_job();
            value[required] = sonic_rs::json!([]);
            invalid.push(value);
        }
        let mut unknown = minimal_job();
        unknown["proces"] = sonic_rs::json!([]);
        invalid.push(unknown);
        for value in invalid {
            fs::write(&path, sonic_rs::to_vec(&value).unwrap()).unwrap();
            assert_eq!(load(&path).unwrap_err().code, 2, "{value}");
        }
    }

    #[test]
    fn path_overrides_are_included_in_the_expanded_hash() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("job.yml");
        fs::write(&path, sonic_rs::to_vec(&minimal_job()).unwrap()).unwrap();
        let original = load(&path).unwrap();
        let mut paths = PathOverrides::default();
        paths.input.insert("data".into(), "actual.csv".into());
        let overridden = load_with_paths(&path, &paths).unwrap();
        assert_eq!(original.hashes, overridden.hashes);
        assert_ne!(original.expanded_hash, overridden.expanded_hash);
        assert_eq!(
            overridden.input[0].path,
            std::env::current_dir().unwrap().join("actual.csv")
        );
        assert_eq!(overridden.output[0].path, original.output[0].path);
        assert_eq!(
            overridden.expanded_hash,
            load_with_paths(&path, &paths).unwrap().expanded_hash
        );
        paths.input.insert("data".into(), "another.csv".into());
        assert_ne!(
            overridden.expanded_hash,
            load_with_paths(&path, &paths).unwrap().expanded_hash
        );
    }

    #[test]
    fn rejects_yaml_extensions_and_duplicates() {
        for s in ["a: 1\na: 2", "a: &x 1", "a: !foo x", "a: 1\n---\na: 2"] {
            assert!(parse(s, Path::new("job.yml")).is_err(), "{s}");
        }
    }
    #[test]
    fn yaml12() {
        let n = parse("a: yes\nb: true\nc: 012", Path::new("j")).unwrap();
        assert_eq!(n.value()["a"], "yes");
        assert_eq!(n.value()["b"], true);
    }
}
