//! Agent Skills (`agentskills.io` `SKILL.md` bundles): Layer 1 immutable skill data,
//! validation, YAML frontmatter codec, and bounded filesystem loaders, plus Layer 2
//! progressive catalogs, deterministic activation rules, and the in-memory `read_skill` tool.

use crate::context::encoded_len;
use crate::store::canonical_json;
#[cfg(feature = "skills")]
use crate::types::check_json_depth;
use crate::{Error, Execution, Result, RetryPolicy, Tool, ToolContext, ToolOutput, ToolSpec};
use async_trait::async_trait;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};
use unicode_normalization::UnicodeNormalization;

#[cfg(feature = "skills")]
use std::{borrow::Cow, fs, io::Read, path::Path};

/// Maximum Unicode scalar values in a skill name.
const MAX_SKILL_NAME_CHARS: usize = 64;
/// Maximum UTF-8 bytes in a skill name.
const MAX_SKILL_NAME_BYTES: usize = 128;
/// Maximum Unicode scalar values in a skill description.
const MAX_SKILL_DESCRIPTION_CHARS: usize = 1_024;
/// Maximum UTF-8 bytes in a skill description.
const MAX_SKILL_DESCRIPTION_BYTES: usize = 4_096;
/// Maximum Unicode scalar values in a compatibility note.
const MAX_SKILL_COMPATIBILITY_CHARS: usize = 500;
/// Maximum UTF-8 bytes in a compatibility note.
const MAX_SKILL_COMPATIBILITY_BYTES: usize = 2_048;
/// Maximum UTF-8 bytes in a license string.
const MAX_SKILL_LICENSE_BYTES: usize = 1_024;
/// Maximum entries in `allowed_tools`.
const MAX_ALLOWED_TOOLS: usize = 64;
/// Maximum UTF-8 bytes per `allowed_tools` entry.
const MAX_ALLOWED_TOOL_BYTES: usize = 256;
/// Maximum entries in `metadata`.
const MAX_METADATA_KEYS: usize = 64;
/// Maximum UTF-8 bytes per metadata key.
const MAX_METADATA_KEY_BYTES: usize = 256;
/// Maximum UTF-8 bytes per metadata value.
const MAX_METADATA_VALUE_BYTES: usize = 4_096;
/// Maximum unknown frontmatter keys stored in `extensions`.
#[cfg(feature = "skills")]
const MAX_EXTENSION_KEYS: usize = 64;
/// Maximum bytes for `instructions`, a single supporting file, or YAML frontmatter input (128 KiB).
const MAX_SKILL_FILE_BYTES: usize = 128 * 1024;
/// Maximum raw bytes for `SKILL.md` (frontmatter + delimiters + instructions).
#[cfg(feature = "skills")]
const MAX_SKILL_MD_BYTES: usize = MAX_SKILL_FILE_BYTES * 2 + 64;
/// Maximum supporting files bundled with one skill.
const MAX_SKILL_FILES: usize = 64;
/// Maximum total bytes across a skill's instructions and supporting files (1 MiB).
const MAX_SKILL_TOTAL_BYTES: usize = 1024 * 1024;
/// Maximum UTF-8 bytes in a supporting file path.
const MAX_SKILL_PATH_BYTES: usize = 256;
/// Maximum YAML frontmatter nesting depth.
#[cfg(feature = "skills")]
const MAX_YAML_DEPTH: usize = 16;
/// Maximum YAML parser events accepted in frontmatter.
#[cfg(feature = "skills")]
const MAX_YAML_EVENTS: usize = 1_024;
/// Maximum directory entries inspected when loading a skill directory.
#[cfg(feature = "skills")]
const MAX_DIR_ENTRIES: usize = 256;
/// Maximum subdirectory nesting depth inside a skill directory.
#[cfg(feature = "skills")]
const MAX_DIR_DEPTH: usize = 8;
/// Maximum skills registered in one [`Skills`] catalog.
const MAX_CATALOG_SKILLS: usize = 128;
/// Default byte cap on the rendered `<available_skills>` index (32 KiB).
const DEFAULT_MAX_CATALOG_BYTES: usize = 32 * 1024;
/// Maximum bytes in a custom reader tool name.
const MAX_TOOL_NAME_BYTES: usize = 64;
/// Maximum bytes in an activation rule version string.
const MAX_RULE_VERSION_BYTES: usize = 256;
/// Maximum file paths previewed in a `read_skill` missing-file error.
const MAX_ERROR_FILE_PREVIEW_COUNT: usize = 16;
/// Maximum total bytes of file paths previewed in a `read_skill` missing-file error.
const MAX_ERROR_FILE_PREVIEW_BYTES: usize = 512;

/// Default name of the skill reader tool.
const DEFAULT_TOOL_NAME: &str = "read_skill";

/// Shared preamble for `<skills>` and `<active_skills>` blocks.
const SKILL_SECTION_PREAMBLE: &str = "Apply these skill instructions to tasks; if asked for a conversation checkpoint summary, follow the summary format instead.";

/// Parsed `SKILL.md` frontmatter metadata for a [`Skill`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SkillFrontmatter {
    /// NFKC-normalized skill identifier (`1..=64` chars, lowercase alphanumeric and single `-`).
    pub name: String,
    /// Concise summary shown in `<available_skills>` when registered on demand (`1..=1,024` chars).
    pub description: String,
    /// Optional license identifier or summary.
    pub license: Option<String>,
    /// Optional environment or tool compatibility note (`1..=500` chars).
    pub compatibility: Option<String>,
    /// Advisory tool allowlist from `allowed-tools`. Never grants permissions or bypasses approvals.
    pub allowed_tools: Vec<String>,
    /// When `true`, the model may not self-invoke or preload this skill; register it via
    /// [`Skills::manual`] or clear this flag explicitly with
    /// [`Skill::with_disable_model_invocation`].
    pub disable_model_invocation: bool,
    /// Arbitrary string key-value metadata from the `metadata` frontmatter mapping.
    pub metadata: BTreeMap<String, String>,
    /// Unknown top-level frontmatter keys preserved as JSON values.
    pub extensions: BTreeMap<String, Value>,
}

/// One supporting file bundled alongside `SKILL.md` inside a [`Skill`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SkillFile {
    /// UTF-8 text file readable by the skill reader tool.
    Text(String),
    /// Binary file retained in the skill bundle and digest; never returned as text by the reader tool.
    Bytes(Vec<u8>),
}

impl SkillFile {
    /// Byte length of the file contents.
    pub fn len(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Bytes(bytes) => bytes.len(),
        }
    }

    /// Whether the file is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The text contents when this file is [`SkillFile::Text`].
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text.as_str()),
            Self::Bytes(_) => None,
        }
    }

    /// The raw bytes of the file.
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Bytes(bytes) => bytes.as_slice(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SkillInner {
    frontmatter: SkillFrontmatter,
    instructions: String,
    files: BTreeMap<String, SkillFile>,
    digest: String,
}

/// An immutable, validated Agent Skill (`SKILL.md` instructions plus optional bundled files).
///
/// Construct programmatically with [`Skill::new`] (available without optional features), parse from
/// `SKILL.md` text with [`Skill::parse`], convert to/from file maps with [`Skill::from_files`] and
/// [`Skill::to_files`], or load a local skill directory with [`Skill::from_dir`] (under the
/// default `skills` feature). Cloning is O(1) via `Arc`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Skill {
    inner: Arc<SkillInner>,
}

impl Skill {
    /// Builds a validated skill from its name, description, and Markdown instructions.
    ///
    /// Fails with [`Error::Config`] if any field violates skill naming or size bounds.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        instructions: impl Into<String>,
    ) -> Result<Self> {
        let name = validate_skill_name(&name.into())?;
        let description = validate_description(description.into())?;
        let instructions = validate_instructions(instructions.into())?;
        let frontmatter = SkillFrontmatter {
            name,
            description,
            license: None,
            compatibility: None,
            allowed_tools: Vec::new(),
            disable_model_invocation: false,
            metadata: BTreeMap::new(),
            extensions: BTreeMap::new(),
        };
        Self::from_validated(frontmatter, instructions, BTreeMap::new())
    }

    /// Returns a new skill with one supporting file added or replaced, refreshing [`digest`](Self::digest).
    ///
    /// Fails with [`Error::Config`] if `path` is invalid, equals or collides case-insensitively
    /// with `SKILL.md` or another file in this skill, or exceeds per-file, file-count, or total
    /// byte bounds.
    pub fn with_file(self, path: impl Into<String>, file: SkillFile) -> Result<Self> {
        let path = path.into();
        validate_file_path(&path)?;
        if file.len() > MAX_SKILL_FILE_BYTES {
            return Err(Error::config(format!(
                "supporting file `{path}` exceeds {MAX_SKILL_FILE_BYTES} bytes"
            )));
        }
        let mut files = self.inner.files.clone();
        let lower = path.to_ascii_lowercase();
        for existing in files.keys() {
            if existing != &path && existing.to_ascii_lowercase() == lower {
                return Err(Error::config(format!(
                    "supporting file `{path}` collides case-insensitively with `{existing}`"
                )));
            }
        }
        files.insert(path, file);
        if files.len() > MAX_SKILL_FILES {
            return Err(Error::config(format!(
                "skill may bundle at most {MAX_SKILL_FILES} supporting files"
            )));
        }
        validate_total_bytes(&self.inner.instructions, &files)?;
        Self::from_validated(
            self.inner.frontmatter.clone(),
            self.inner.instructions.clone(),
            files,
        )
    }

    /// Returns a new skill with [`SkillFrontmatter::disable_model_invocation`] set to `disable`,
    /// refreshing [`digest`](Self::digest).
    pub fn with_disable_model_invocation(self, disable: bool) -> Self {
        let mut frontmatter = self.inner.frontmatter.clone();
        frontmatter.disable_model_invocation = disable;
        Self::from_validated(
            frontmatter,
            self.inner.instructions.clone(),
            self.inner.files.clone(),
        )
        .expect("toggling disable_model_invocation preserves all bounds")
    }

    /// Returns a new skill with [`SkillFrontmatter::license`] set, refreshing [`digest`](Self::digest).
    pub fn with_license(self, license: impl Into<String>) -> Result<Self> {
        let license = validate_license(license.into())?;
        let mut frontmatter = self.inner.frontmatter.clone();
        frontmatter.license = Some(license);
        Self::from_validated(
            frontmatter,
            self.inner.instructions.clone(),
            self.inner.files.clone(),
        )
    }

    /// Returns a new skill with [`SkillFrontmatter::compatibility`] set, refreshing [`digest`](Self::digest).
    pub fn with_compatibility(self, compatibility: impl Into<String>) -> Result<Self> {
        let compatibility = validate_compatibility(compatibility.into())?;
        let mut frontmatter = self.inner.frontmatter.clone();
        frontmatter.compatibility = Some(compatibility);
        Self::from_validated(
            frontmatter,
            self.inner.instructions.clone(),
            self.inner.files.clone(),
        )
    }

    /// Returns a new skill with [`SkillFrontmatter::allowed_tools`] set, refreshing [`digest`](Self::digest).
    ///
    /// This field is advisory metadata only and never grants permissions or bypasses approvals.
    pub fn with_allowed_tools(
        self,
        tools: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let allowed_tools = validate_allowed_tools(tools.into_iter().map(Into::into).collect())?;
        let mut frontmatter = self.inner.frontmatter.clone();
        frontmatter.allowed_tools = allowed_tools;
        Self::from_validated(
            frontmatter,
            self.inner.instructions.clone(),
            self.inner.files.clone(),
        )
    }

    /// Returns a new skill with [`SkillFrontmatter::metadata`] set, refreshing [`digest`](Self::digest).
    pub fn with_metadata(self, metadata: BTreeMap<String, String>) -> Result<Self> {
        let metadata = validate_metadata(metadata)?;
        let mut frontmatter = self.inner.frontmatter.clone();
        frontmatter.metadata = metadata;
        Self::from_validated(
            frontmatter,
            self.inner.instructions.clone(),
            self.inner.files.clone(),
        )
    }

    /// The NFKC-normalized skill name.
    pub fn name(&self) -> &str {
        &self.inner.frontmatter.name
    }

    /// The skill's short description.
    pub fn description(&self) -> &str {
        &self.inner.frontmatter.description
    }

    /// The skill's Markdown body instructions.
    pub fn instructions(&self) -> &str {
        &self.inner.instructions
    }

    /// The validated frontmatter metadata.
    pub fn frontmatter(&self) -> &SkillFrontmatter {
        &self.inner.frontmatter
    }

    /// The bundled supporting files keyed by normalized relative `/` path.
    pub fn files(&self) -> &BTreeMap<String, SkillFile> {
        &self.inner.files
    }

    /// Returns the bundled supporting file at `path`, if present.
    pub fn file(&self, path: &str) -> Option<&SkillFile> {
        self.inner.files.get(path)
    }

    /// Lowercase hex SHA-256 digest over canonical binary framing of all semantic fields and files,
    /// independent of YAML formatting or JSON key order.
    pub fn digest(&self) -> &str {
        &self.inner.digest
    }

    fn from_validated(
        frontmatter: SkillFrontmatter,
        instructions: String,
        files: BTreeMap<String, SkillFile>,
    ) -> Result<Self> {
        validate_total_bytes(&instructions, &files)?;
        let digest = compute_skill_digest(&frontmatter, &instructions, &files);
        Ok(Self {
            inner: Arc::new(SkillInner {
                frontmatter,
                instructions,
                files,
                digest,
            }),
        })
    }

    /// Parses a `SKILL.md` document (YAML frontmatter delimited by `---` plus Markdown body).
    ///
    /// Strips an optional UTF-8 BOM, normalizes CRLF line endings, enforces strict YAML bounds
    /// (size, nesting depth, event count, duplicate keys, and no aliases, anchors, or tags), and
    /// validates all frontmatter fields.
    #[cfg(feature = "skills")]
    #[cfg_attr(docsrs, doc(cfg(feature = "skills")))]
    pub fn parse(skill_md: &str) -> Result<Self> {
        let (frontmatter, instructions) = parse_skill_md(skill_md)?;
        Self::from_validated(frontmatter, instructions, BTreeMap::new())
    }

    /// Constructs a skill from an in-memory file map containing `"SKILL.md"` and any bundled
    /// supporting files.
    ///
    /// Rejects missing `"SKILL.md"`, non-text `"SKILL.md"`, duplicate or case-insensitively
    /// colliding paths (including `"skill.md"`), and any invalid path or size bound.
    #[cfg(feature = "skills")]
    #[cfg_attr(docsrs, doc(cfg(feature = "skills")))]
    pub fn from_files<K, I>(files: I) -> Result<Self>
    where
        K: Into<String>,
        I: IntoIterator<Item = (K, SkillFile)>,
    {
        let mut skill_md: Option<String> = None;
        let mut supporting = BTreeMap::new();
        let mut seen_lower = BTreeSet::new();

        for (raw_path, file) in files {
            let path = raw_path.into();
            if path == "SKILL.md" {
                if !seen_lower.insert("skill.md".to_owned()) {
                    return Err(Error::config("duplicate or colliding SKILL.md entry"));
                }
                match file {
                    SkillFile::Text(text) => {
                        if text.len() > MAX_SKILL_MD_BYTES {
                            return Err(Error::config(format!(
                                "SKILL.md exceeds {MAX_SKILL_MD_BYTES} bytes"
                            )));
                        }
                        skill_md = Some(text);
                    }
                    SkillFile::Bytes(_) => {
                        return Err(Error::config("SKILL.md must be UTF-8 text"));
                    }
                }
                continue;
            }
            if path.eq_ignore_ascii_case("skill.md") {
                return Err(Error::config(format!(
                    "skill entry `{path}` collides case-insensitively with `SKILL.md`"
                )));
            }
            validate_file_path(&path)?;
            let lower = path.to_ascii_lowercase();
            if !seen_lower.insert(lower) {
                return Err(Error::config(format!(
                    "supporting file `{path}` collides case-insensitively with another entry"
                )));
            }
            if file.len() > MAX_SKILL_FILE_BYTES {
                return Err(Error::config(format!(
                    "supporting file `{path}` exceeds {MAX_SKILL_FILE_BYTES} bytes"
                )));
            }
            supporting.insert(path, file);
            if supporting.len() > MAX_SKILL_FILES {
                return Err(Error::config(format!(
                    "skill may bundle at most {MAX_SKILL_FILES} supporting files"
                )));
            }
        }

        let Some(skill_md) = skill_md else {
            return Err(Error::config("skill bundle is missing `SKILL.md`"));
        };
        let (frontmatter, instructions) = parse_skill_md(&skill_md)?;
        Self::from_validated(frontmatter, instructions, supporting)
    }

    /// Exports this skill as a file map containing `"SKILL.md"` and every bundled supporting file.
    ///
    /// `"SKILL.md"` is emitted with block-style YAML mappings, quoted keys, and JSON-quoted string
    /// scalars so the output round-trips through both YAML 1.2 parsers and StrictYAML parsers.
    #[cfg(feature = "skills")]
    #[cfg_attr(docsrs, doc(cfg(feature = "skills")))]
    pub fn to_files(&self) -> BTreeMap<String, SkillFile> {
        let mut out = BTreeMap::new();
        out.insert(
            "SKILL.md".to_owned(),
            SkillFile::Text(render_skill_md(
                &self.inner.frontmatter,
                &self.inner.instructions,
            )),
        );
        for (path, file) in &self.inner.files {
            out.insert(path.clone(), file.clone());
        }
        out
    }

    /// Loads one skill directory synchronously from disk.
    ///
    /// `path` itself may be a symlink to a directory. Inside the directory, dot-prefixed hidden
    /// entries are skipped, interior symlinks and non-regular files (FIFOs, sockets, devices) are
    /// rejected before opening, regular files are read with bounded sizes (and `O_NOFOLLOW` on
    /// Unix), and parent directory names are not required to match `frontmatter.name`.
    #[cfg(feature = "skills")]
    #[cfg_attr(docsrs, doc(cfg(feature = "skills")))]
    pub fn from_dir(path: impl AsRef<Path>) -> Result<Self> {
        let root_path = path.as_ref();
        let meta = fs::metadata(root_path).map_err(|err| {
            Error::config(format!(
                "cannot read skill directory `{}`: {err}",
                root_path.display()
            ))
        })?;
        if !meta.is_dir() {
            return Err(Error::config(format!(
                "skill path `{}` is not a directory",
                root_path.display()
            )));
        }
        let canonical_root = fs::canonicalize(root_path).map_err(|err| {
            Error::config(format!(
                "cannot resolve skill directory `{}`: {err}",
                root_path.display()
            ))
        })?;

        let mut collector = DirCollector {
            files: Vec::new(),
            visited_entries: 0,
            total_bytes: 0,
        };
        collector.walk(&canonical_root, "", 0)?;
        Self::from_files(collector.files)
    }
}

/// Request context passed to [`Skills::activate_when`] predicates and [`Skills::active_for`].
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct SkillRequest<'a> {
    /// The conversation the run belongs to.
    pub conversation_id: &'a str,
    /// The run's input JSON value.
    pub input: &'a Value,
    /// Applied steering instructions recorded on the run, in chronological order.
    pub steering: &'a [&'a str],
    /// `true` for root runs (`state.parent.is_none()`); `false` for attached subagent child runs
    /// whose `input` was authored by a parent model's tool call.
    pub is_root: bool,
}

impl<'a> SkillRequest<'a> {
    /// Constructs a [`SkillRequest`], for example when unit-testing routing rules with
    /// [`Skills::active_for`].
    pub fn new(
        conversation_id: &'a str,
        input: &'a Value,
        steering: &'a [&'a str],
        is_root: bool,
    ) -> Self {
        Self {
            conversation_id,
            input,
            steering,
            is_root,
        }
    }

    /// Yields `input.as_str()` (when the run input is a JSON string) followed by each entry of
    /// `steering`.
    pub fn texts(&self) -> impl Iterator<Item = &'a str> {
        self.input
            .as_str()
            .into_iter()
            .chain(self.steering.iter().copied())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SkillMode {
    Preload,
    OnDemand,
    Manual,
}

impl SkillMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Preload => "preload",
            Self::OnDemand => "on_demand",
            Self::Manual => "manual",
        }
    }
}

#[derive(Clone, Debug)]
struct SkillEntry {
    skill: Skill,
    mode: SkillMode,
}

type ActivationPredicate = Arc<dyn for<'a> Fn(SkillRequest<'a>) -> bool + Send + Sync>;

#[derive(Clone)]
struct ActivationRule {
    skill: String,
    version: String,
    predicate: ActivationPredicate,
}

impl fmt::Debug for ActivationRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActivationRule")
            .field("skill", &self.skill)
            .field("version", &self.version)
            .finish()
    }
}

/// A validated catalog of [`Skill`]s attached to an agent with [`AgentBuilder::skills`](crate::AgentBuilder::skills).
///
/// Combines three loading modes:
/// - **Preload** ([`preload`](Self::preload)): always rendered into `<skills>` in the agent's
///   static instructions.
/// - **On-demand** ([`on_demand`](Self::on_demand)): advertised in `<available_skills>` and
///   loaded via the reader tool (or deterministically activated by rules).
/// - **Manual** ([`manual`](Self::manual)): hidden from `<available_skills>` and never advertised
///   to the model; activated only on root runs via slash commands or `activate_when` rules.
#[derive(Clone, Debug)]
#[must_use]
pub struct Skills {
    entries: BTreeMap<String, SkillEntry>,
    slash_commands: bool,
    rules: Vec<ActivationRule>,
    tool_name: String,
    without_reader_tool: bool,
    max_catalog_bytes: usize,
}

impl Default for Skills {
    fn default() -> Self {
        Self::new()
    }
}

impl Skills {
    /// Creates an empty skill catalog with default settings (`read_skill` tool name, 32 KiB
    /// `<available_skills>` cap, slash commands disabled).
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            slash_commands: false,
            rules: Vec::new(),
            tool_name: DEFAULT_TOOL_NAME.to_owned(),
            without_reader_tool: false,
            max_catalog_bytes: DEFAULT_MAX_CATALOG_BYTES,
        }
    }

    /// Discovers immediate skill subdirectories under `root`, sorted deterministically.
    ///
    /// Only immediate non-hidden child entries that are directories (or symlinks to directories)
    /// are loaded via [`Skill::from_dir`]. Skills with `disable_model_invocation == true` are
    /// registered as [`manual`](Self::manual); all others are registered as
    /// [`on_demand`](Self::on_demand). Duplicate normalized skill names fail with [`Error::Config`].
    #[cfg(feature = "skills")]
    #[cfg_attr(docsrs, doc(cfg(feature = "skills")))]
    pub fn discover_dir(root: impl AsRef<Path>) -> Result<Self> {
        let root_path = root.as_ref();
        let meta = fs::metadata(root_path).map_err(|err| {
            Error::config(format!(
                "cannot read skills root directory `{}`: {err}",
                root_path.display()
            ))
        })?;
        if !meta.is_dir() {
            return Err(Error::config(format!(
                "skills root `{}` is not a directory",
                root_path.display()
            )));
        }

        let mut names = Vec::new();
        for entry in fs::read_dir(root_path).map_err(|err| {
            Error::config(format!(
                "cannot list skills root directory `{}`: {err}",
                root_path.display()
            ))
        })? {
            let entry = entry.map_err(Error::config)?;
            let raw_name = entry.file_name();
            let Some(name) = raw_name.to_str() else {
                return Err(Error::config(
                    "skills root contains a non-UTF-8 directory entry name",
                ));
            };
            if name.starts_with('.') {
                continue;
            }
            names.push((name.to_owned(), entry.path()));
        }
        names.sort_by(|a, b| a.0.cmp(&b.0));

        let mut catalog = Self::new();
        for (_, entry_path) in names {
            let sym_meta = fs::symlink_metadata(&entry_path).map_err(Error::config)?;
            let is_dir = if sym_meta.file_type().is_dir() {
                true
            } else if sym_meta.file_type().is_symlink() {
                fs::metadata(&entry_path).is_ok_and(|target| target.is_dir())
            } else {
                false
            };
            if !is_dir {
                continue;
            }
            let skill = Skill::from_dir(&entry_path)?;
            if skill.frontmatter().disable_model_invocation {
                catalog = catalog.manual([skill])?;
            } else {
                catalog = catalog.on_demand([skill])?;
            }
        }
        Ok(catalog)
    }

    /// Registers skills to inject statically into `<skills>` on every turn.
    ///
    /// Fails with [`Error::Config`] if any skill has `disable_model_invocation == true`, has a
    /// duplicate name, or pushes the catalog over 128 skills.
    pub fn preload(mut self, skills: impl IntoIterator<Item = Skill>) -> Result<Self> {
        for skill in skills {
            if skill.frontmatter().disable_model_invocation {
                return Err(Error::config(format!(
                    "skill `{}` sets disable-model-invocation and cannot be preloaded unless cleared",
                    skill.name()
                )));
            }
            self.insert(skill, SkillMode::Preload)?;
        }
        Ok(self)
    }

    /// Registers skills to advertise in `<available_skills>` for progressive loading via the
    /// reader tool (or deterministic activation).
    ///
    /// Fails with [`Error::Config`] if any skill has `disable_model_invocation == true`, has a
    /// duplicate name, or pushes the catalog over 128 skills.
    pub fn on_demand(mut self, skills: impl IntoIterator<Item = Skill>) -> Result<Self> {
        for skill in skills {
            if skill.frontmatter().disable_model_invocation {
                return Err(Error::config(format!(
                    "skill `{}` sets disable-model-invocation and cannot be registered on demand",
                    skill.name()
                )));
            }
            self.insert(skill, SkillMode::OnDemand)?;
        }
        Ok(self)
    }

    /// Registers skills as manual-only: hidden from `<available_skills>` and the reader tool
    /// schema, and activatable only on root runs via slash commands or `activate_when` rules.
    pub fn manual(mut self, skills: impl IntoIterator<Item = Skill>) -> Result<Self> {
        for skill in skills {
            self.insert(skill, SkillMode::Manual)?;
        }
        Ok(self)
    }

    /// Opts into leading `/<skill-name>` slash-command activation on root run inputs and applied
    /// root steering entries.
    pub fn activate_slash_commands(mut self) -> Self {
        self.slash_commands = true;
        self
    }

    /// Registers a deterministic activation predicate for an already-registered skill.
    ///
    /// `rule_version` must be 1..=256 non-blank bytes and is recorded in `Agent::binding()` so
    /// rule logic changes invalidate incompatible bindings. `Manual` skills are still never
    /// activated on non-root (subagent child) runs even if `predicate` would return `true`.
    pub fn activate_when<F>(
        mut self,
        skill_name: impl Into<String>,
        rule_version: impl Into<String>,
        predicate: F,
    ) -> Result<Self>
    where
        F: for<'a> Fn(SkillRequest<'a>) -> bool + Send + Sync + 'static,
    {
        let raw_name = skill_name.into();
        let normalized: String = raw_name.nfkc().collect();
        if !self.entries.contains_key(&normalized) {
            return Err(Error::config(format!(
                "activation rule targets unknown skill `{raw_name}`"
            )));
        }
        let version = rule_version.into();
        if version.trim().is_empty() || version.len() > MAX_RULE_VERSION_BYTES {
            return Err(Error::config(format!(
                "activation rule version must be 1..={MAX_RULE_VERSION_BYTES} non-blank bytes"
            )));
        }
        self.rules.push(ActivationRule {
            skill: normalized,
            version,
            predicate: Arc::new(predicate),
        });
        Ok(self)
    }

    /// Sets a custom name for the reader tool (default `"read_skill"`).
    ///
    /// Validated against `1..=64` ASCII `[A-Za-z0-9_-]` characters.
    pub fn with_tool_name(mut self, name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        validate_tool_name(&name)?;
        self.tool_name = name;
        Ok(self)
    }

    /// Suppresses registering the reader tool even when skills bundle supporting files.
    ///
    /// Valid only when no skill in this catalog is registered as [`on_demand`](Self::on_demand);
    /// [`AgentBuilder::build`](crate::AgentBuilder::build) fails with [`Error::Config`] otherwise.
    pub fn without_reader_tool(mut self) -> Self {
        self.without_reader_tool = true;
        self
    }

    /// Sets the maximum rendered byte size of `<available_skills>` (default 32 KiB).
    pub fn with_max_catalog_bytes(mut self, bytes: usize) -> Self {
        self.max_catalog_bytes = bytes;
        self
    }

    /// Returns whether no skills are registered.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of registered skills across all modes.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Looks up a registered skill by name (NFKC-normalized).
    pub fn get(&self, name: &str) -> Option<&Skill> {
        if name.len() > MAX_SKILL_NAME_BYTES * 2 {
            return None;
        }
        let normalized: String = name.nfkc().collect();
        self.entries.get(&normalized).map(|entry| &entry.skill)
    }

    /// Returns the non-preloaded skills (`OnDemand` and `Manual`) deterministically activated for
    /// `request` by slash commands or [`activate_when`](Self::activate_when) rules, in name order.
    ///
    /// `Manual` skills are never returned when `request.is_root` is `false`.
    pub fn active_for(&self, request: &SkillRequest<'_>) -> Vec<&Skill> {
        self.active_names(request)
            .into_iter()
            .filter_map(|name| self.entries.get(&name).map(|entry| &entry.skill))
            .collect()
    }

    fn insert(&mut self, skill: Skill, mode: SkillMode) -> Result<()> {
        if self.entries.len() >= MAX_CATALOG_SKILLS {
            return Err(Error::config(format!(
                "skill catalog may contain at most {MAX_CATALOG_SKILLS} skills"
            )));
        }
        let name = skill.name().to_owned();
        if self.entries.contains_key(&name) {
            return Err(Error::config(format!("duplicate skill name `{name}`")));
        }
        self.entries.insert(name, SkillEntry { skill, mode });
        Ok(())
    }

    pub(crate) fn has_on_demand(&self) -> bool {
        self.entries
            .values()
            .any(|entry| entry.mode == SkillMode::OnDemand)
    }

    pub(crate) fn has_dynamic_activation(&self) -> bool {
        self.slash_commands || !self.rules.is_empty()
    }

    pub(crate) fn registers_reader_tool(&self) -> bool {
        if self.without_reader_tool {
            return false;
        }
        self.entries
            .values()
            .any(|entry| entry.mode == SkillMode::OnDemand || !entry.skill.files().is_empty())
    }

    pub(crate) fn tool_name(&self) -> &str {
        &self.tool_name
    }

    /// Validates catalog-level build invariants and renders the static instruction sections
    /// (`<skills>` for preloaded skills and `<available_skills>` for on-demand skills).
    pub(crate) fn validate_and_render_static(&self, base_instructions: &str) -> Result<String> {
        if self.max_catalog_bytes == 0 {
            return Err(Error::config("max_catalog_bytes must be positive"));
        }
        if self.without_reader_tool && self.has_on_demand() {
            return Err(Error::config(
                "without_reader_tool cannot be used when on-demand skills are registered",
            ));
        }

        let has_reader = self.registers_reader_tool();
        let preload_skills: Vec<&Skill> = self
            .entries
            .values()
            .filter(|entry| entry.mode == SkillMode::Preload)
            .map(|entry| &entry.skill)
            .collect();
        let on_demand_skills: Vec<&Skill> = self
            .entries
            .values()
            .filter(|entry| entry.mode == SkillMode::OnDemand)
            .map(|entry| &entry.skill)
            .collect();

        let mut parts: Vec<String> = Vec::new();
        if !base_instructions.is_empty() {
            parts.push(base_instructions.to_owned());
        }
        if !preload_skills.is_empty() {
            parts.push(render_skill_block("skills", &preload_skills, has_reader));
        }
        if !on_demand_skills.is_empty() {
            let catalog = render_available_skills(&on_demand_skills, &self.tool_name);
            if catalog.len() > self.max_catalog_bytes {
                return Err(Error::config(format!(
                    "rendered <available_skills> catalog ({} bytes) exceeds max_catalog_bytes ({})",
                    catalog.len(),
                    self.max_catalog_bytes
                )));
            }
            parts.push(catalog);
        }
        Ok(parts.join("\n\n"))
    }

    /// Computes the active non-preloaded skill set for `request`.
    pub(crate) fn active_names(&self, request: &SkillRequest<'_>) -> BTreeSet<String> {
        let mut active = BTreeSet::new();

        if self.slash_commands && request.is_root {
            for text in request.texts() {
                if let Some(rest) = text.trim_start().strip_prefix('/') {
                    let token = rest
                        .split(|c: char| c.is_ascii_whitespace())
                        .next()
                        .unwrap_or("");
                    if !token.is_empty() && token.len() <= MAX_SKILL_NAME_BYTES * 2 {
                        let normalized: String = token.nfkc().collect();
                        if let Some(entry) = self.entries.get(&normalized)
                            && entry.mode != SkillMode::Preload
                        {
                            active.insert(normalized);
                        }
                    }
                }
            }
        }

        for rule in &self.rules {
            let Some(entry) = self.entries.get(&rule.skill) else {
                continue;
            };
            if entry.mode == SkillMode::Preload {
                continue;
            }
            if entry.mode == SkillMode::Manual && !request.is_root {
                continue;
            }
            if (rule.predicate)(*request) {
                active.insert(rule.skill.clone());
            }
        }

        active
    }

    /// Evaluates active skills and the `ContextWindow` usage-anchor floor purely from `state`.
    pub(crate) fn evaluate_run(&self, state: &crate::RunState) -> TurnSkills {
        if !self.has_dynamic_activation() {
            return TurnSkills::default();
        }
        let is_root = state.parent.is_none();
        let mut min_anchor_index = state.prior_context.len();
        let initial_req = SkillRequest::new(&state.conversation_id, &state.input, &[], is_root);
        let mut current = self.active_names(&initial_req);
        let mut steering: Vec<&str> = Vec::new();
        for (own_idx, entry) in state.history.iter().enumerate() {
            if let crate::HistoryEntry::Steering { instruction, .. } = entry {
                steering.push(instruction.as_str());
                let req =
                    SkillRequest::new(&state.conversation_id, &state.input, &steering, is_root);
                let next = self.active_names(&req);
                if next != current {
                    min_anchor_index = state.prior_context.len() + own_idx;
                    current = next;
                }
            }
        }

        let active_block = if current.is_empty() {
            None
        } else {
            let skills: Vec<&Skill> = current
                .iter()
                .filter_map(|name| self.entries.get(name).map(|entry| &entry.skill))
                .collect();
            Some(render_skill_block(
                "active_skills",
                &skills,
                self.registers_reader_tool(),
            ))
        };

        TurnSkills {
            active_names: current,
            active_block,
            min_anchor_index,
        }
    }

    /// Durable binding payload recorded under `binding["skills"]`.
    pub(crate) fn binding(&self) -> Value {
        let reader_tool = if self.registers_reader_tool() {
            Value::String(self.tool_name.clone())
        } else {
            Value::Null
        };
        let rules: Vec<Value> = self
            .rules
            .iter()
            .map(|rule| json!({"skill": rule.skill, "version": rule.version}))
            .collect();
        let catalog: Vec<Value> = self
            .entries
            .values()
            .map(|entry| {
                json!({
                    "name": entry.skill.name(),
                    "mode": entry.mode.as_str(),
                    "digest": entry.skill.digest(),
                })
            })
            .collect();
        json!({
            "version": 1,
            "reader_tool": reader_tool,
            "slash_commands": self.slash_commands,
            "rules": rules,
            "catalog": catalog,
        })
    }

    /// Builds the `read_skill` [`Tool`] when [`registers_reader_tool`](Self::registers_reader_tool)
    /// is `true`.
    pub(crate) fn reader_tool(&self) -> Option<Arc<dyn Tool>> {
        if !self.registers_reader_tool() {
            return None;
        }
        let has_manual_with_files = self
            .entries
            .values()
            .any(|entry| entry.mode == SkillMode::Manual && !entry.skill.files().is_empty());

        let skill_prop = if has_manual_with_files {
            json!({
                "type": "string",
                "description": "Name of the skill to read."
            })
        } else {
            let names: Vec<&str> = self
                .entries
                .values()
                .filter(|entry| {
                    entry.mode == SkillMode::OnDemand
                        || (entry.mode == SkillMode::Preload && !entry.skill.files().is_empty())
                })
                .map(|entry| entry.skill.name())
                .collect();
            json!({
                "type": "string",
                "enum": names,
                "description": "Name of the skill to read."
            })
        };

        let input_schema = json!({
            "type": "object",
            "properties": {
                "skill": skill_prop,
                "path": {
                    "type": "string",
                    "description": "Optional relative path of a bundled supporting file. Omit or pass \"SKILL.md\" to read the skill instructions."
                }
            },
            "required": ["skill"],
            "additionalProperties": false
        });

        let version = self.reader_contract_digest(&input_schema);
        let spec = ToolSpec::new(self.tool_name.clone(), version)
            .with_description(
                "Read a skill's SKILL.md instructions or one of its bundled supporting text files.",
            )
            .with_input_schema(input_schema)
            .with_retry(RetryPolicy::ReadOnly)
            .with_execution(Execution::Parallel)
            .with_requires_approval(false);

        Some(Arc::new(ReadSkillTool {
            spec,
            entries: Arc::new(self.entries.clone()),
        }))
    }

    fn reader_contract_digest(&self, input_schema: &Value) -> String {
        let mut h = Sha256::new();
        h.update(b"agent-rs-read-skill-v1");
        hash_bytes(&mut h, self.tool_name.as_bytes());
        let schema_json = canonical_json(input_schema).expect("schema serializes");
        hash_bytes(&mut h, schema_json.as_bytes());
        h.update((self.entries.len() as u64).to_be_bytes());
        for entry in self.entries.values() {
            hash_bytes(&mut h, entry.skill.name().as_bytes());
            hash_bytes(&mut h, entry.mode.as_str().as_bytes());
            hash_bytes(&mut h, entry.skill.digest().as_bytes());
        }
        hex_lower(&h.finalize())
    }
}

/// Per-turn evaluated skill state reconstructed purely from `RunState`.
#[derive(Clone, Debug, Default)]
pub(crate) struct TurnSkills {
    pub active_names: BTreeSet<String>,
    pub active_block: Option<String>,
    pub min_anchor_index: usize,
}

impl TurnSkills {
    /// Additional bytes appended onto `base_instructions` for this turn.
    pub(crate) fn added_bytes(&self, base_instructions: &str) -> usize {
        match &self.active_block {
            None => 0,
            Some(block) => block.len() + if base_instructions.is_empty() { 0 } else { 2 },
        }
    }

    /// Composes `base_instructions` with `<active_skills>` if any skills are dynamically active,
    /// or returns `None` when `base_instructions` should be reused directly with zero allocation.
    pub(crate) fn compose_instructions(&self, base_instructions: &str) -> Option<Arc<str>> {
        let block = self.active_block.as_deref()?;
        if base_instructions.is_empty() {
            Some(Arc::from(block))
        } else {
            let mut full = String::with_capacity(base_instructions.len() + 2 + block.len());
            full.push_str(base_instructions);
            full.push_str("\n\n");
            full.push_str(block);
            Some(Arc::from(full))
        }
    }
}

/// Immutable per-batch runtime context scoped around a tool window for `read_skill`.
#[derive(Clone, Debug, Default)]
pub(crate) struct SkillRuntimeContext {
    pub active_skills: BTreeSet<String>,
    pub loaded_skills: BTreeSet<String>,
}

tokio::task_local! {
    static SKILL_RUNTIME: Arc<SkillRuntimeContext>;
}

/// Scopes `runtime` for the duration of `future` so `read_skill` can inspect the current run's
/// active and uncompacted-loaded skill sets without adding fields to [`ToolContext`].
pub(crate) async fn scope_skill_runtime<F: std::future::Future>(
    runtime: Arc<SkillRuntimeContext>,
    future: F,
) -> F::Output {
    SKILL_RUNTIME.scope(runtime, future).await
}

fn current_skill_runtime() -> Option<Arc<SkillRuntimeContext>> {
    SKILL_RUNTIME.try_with(Arc::clone).ok()
}

/// The built-in `read_skill` tool registered when a catalog needs progressive or file access.
struct ReadSkillTool {
    spec: ToolSpec,
    entries: Arc<BTreeMap<String, SkillEntry>>,
}

#[async_trait]
impl Tool for ReadSkillTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn validate(&self, arguments: &Value) -> Result<()> {
        if arguments.is_object() {
            Ok(())
        } else {
            Err(Error::model_output(format!(
                "{} arguments must be a JSON object",
                self.spec.name
            )))
        }
    }

    async fn execute(&self, arguments: Value, context: ToolContext) -> Result<ToolOutput<Value>> {
        let max_bytes = context.max_output_bytes;
        let Some(obj) = arguments.as_object() else {
            return Ok(bounded_failed(
                json!({"error": "arguments must be a JSON object"}),
                max_bytes,
            ));
        };

        for key in obj.keys() {
            if key != "skill" && key != "path" {
                return Ok(bounded_failed(
                    json!({"error": format!("unexpected argument `{key}`")}),
                    max_bytes,
                ));
            }
        }

        let Some(raw_skill) = obj.get("skill").and_then(Value::as_str) else {
            return Ok(bounded_failed(
                json!({"error": "missing or invalid `skill` string argument"}),
                max_bytes,
            ));
        };
        if raw_skill.is_empty() || raw_skill.len() > MAX_SKILL_NAME_BYTES * 2 {
            return Ok(bounded_failed(
                json!({"error": "unknown or inactive skill"}),
                max_bytes,
            ));
        }

        let path = match obj.get("path") {
            None | Some(Value::Null) => "SKILL.md",
            Some(Value::String(path)) => path.as_str(),
            Some(_) => {
                return Ok(bounded_failed(
                    json!({"error": "invalid `path` argument: expected string"}),
                    max_bytes,
                ));
            }
        };

        let normalized_name: String = raw_skill.nfkc().collect();
        let runtime = current_skill_runtime();
        let is_active = runtime
            .as_deref()
            .is_some_and(|rt| rt.active_skills.contains(&normalized_name));
        let is_loaded = runtime
            .as_deref()
            .is_some_and(|rt| rt.loaded_skills.contains(&normalized_name));

        let Some(entry) = self.entries.get(&normalized_name) else {
            return Ok(bounded_failed(
                json!({"error": "unknown or inactive skill"}),
                max_bytes,
            ));
        };

        // Check Manual skill active status first so inactive Manual skills never disclose existence
        // or bundled file lists.
        if entry.mode == SkillMode::Manual && !is_active {
            return Ok(bounded_failed(
                json!({"error": "unknown or inactive skill"}),
                max_bytes,
            ));
        }

        let skill = &entry.skill;
        if path == "SKILL.md" {
            let already = entry.mode == SkillMode::Preload || is_active || is_loaded;
            let mut payload = Map::new();
            payload.insert("skill".into(), Value::String(skill.name().to_owned()));
            payload.insert("path".into(), Value::String("SKILL.md".to_owned()));
            if already {
                payload.insert("already_active".into(), Value::Bool(true));
            } else {
                payload.insert(
                    "instructions".into(),
                    Value::String(skill.instructions().to_owned()),
                );
            }
            if !skill.files().is_empty() {
                payload.insert(
                    "files".into(),
                    Value::Array(
                        skill
                            .files()
                            .keys()
                            .map(|p| Value::String(p.clone()))
                            .collect(),
                    ),
                );
            }
            let value = Value::Object(payload);
            return Ok(fit_complete_or_fail(value, max_bytes));
        }

        if validate_file_path(path).is_err() {
            return Ok(missing_file_failed(
                "invalid supporting file path",
                skill,
                max_bytes,
            ));
        }

        match skill.file(path) {
            None => Ok(missing_file_failed(
                "supporting file not found",
                skill,
                max_bytes,
            )),
            Some(SkillFile::Bytes(_)) => Ok(bounded_failed(
                json!({"error": "supporting file is binary and cannot be read as text"}),
                max_bytes,
            )),
            Some(SkillFile::Text(content)) => {
                let mut payload = Map::new();
                payload.insert("skill".into(), Value::String(skill.name().to_owned()));
                payload.insert("path".into(), Value::String(path.to_owned()));
                payload.insert("content".into(), Value::String(content.clone()));
                Ok(fit_complete_or_fail(Value::Object(payload), max_bytes))
            }
        }
    }
}

fn fit_complete_or_fail(payload: Value, max_bytes: usize) -> ToolOutput<Value> {
    let len = encoded_len(&payload);
    if len <= max_bytes {
        ToolOutput::Complete(payload)
    } else {
        bounded_failed(
            json!({
                "error": format!(
                    "skill payload ({len} bytes) exceeds available tool output budget ({max_bytes} bytes)"
                )
            }),
            max_bytes,
        )
    }
}

fn missing_file_failed(message: &str, skill: &Skill, max_bytes: usize) -> ToolOutput<Value> {
    let mut payload = Map::new();
    payload.insert("error".into(), Value::String(message.to_owned()));
    if !skill.files().is_empty() {
        let mut preview = Vec::new();
        let mut preview_bytes = 0usize;
        for path in skill.files().keys() {
            if preview.len() >= MAX_ERROR_FILE_PREVIEW_COUNT {
                break;
            }
            if preview_bytes.saturating_add(path.len()) > MAX_ERROR_FILE_PREVIEW_BYTES {
                break;
            }
            preview_bytes += path.len();
            preview.push(Value::String(path.clone()));
        }
        if !preview.is_empty() {
            payload.insert("available_files".into(), Value::Array(preview));
        }
    }
    bounded_failed(Value::Object(payload), max_bytes)
}

fn bounded_failed(payload: Value, max_bytes: usize) -> ToolOutput<Value> {
    if encoded_len(&payload) <= max_bytes {
        return ToolOutput::Failed(payload);
    }
    if let Some(message) = payload.get("error").and_then(Value::as_str) {
        let minimal = json!({"error": message});
        if encoded_len(&minimal) <= max_bytes {
            return ToolOutput::Failed(minimal);
        }
    }
    let short = json!({"error": "output exceeds limit"});
    if encoded_len(&short) <= max_bytes {
        return ToolOutput::Failed(short);
    }
    let tiny = json!({"error": "err"});
    if encoded_len(&tiny) <= max_bytes {
        return ToolOutput::Failed(tiny);
    }
    if max_bytes >= 4 {
        ToolOutput::Failed(Value::Null)
    } else {
        ToolOutput::Failed(Value::String(String::new()))
    }
}

/// Renders `<skills>` or `<active_skills>` with CommonMark backtick fences and JSON headers.
fn render_skill_block(tag: &str, skills: &[&Skill], has_reader_tool: bool) -> String {
    let mut out = String::new();
    out.push('<');
    out.push_str(tag);
    out.push_str(">\n");
    out.push_str(SKILL_SECTION_PREAMBLE);
    for skill in skills {
        out.push_str("\n\n");
        let mut header = Map::new();
        header.insert("name".into(), Value::String(skill.name().to_owned()));
        if has_reader_tool && !skill.files().is_empty() {
            header.insert(
                "files".into(),
                Value::Array(
                    skill
                        .files()
                        .keys()
                        .map(|path| Value::String(path.clone()))
                        .collect(),
                ),
            );
        }
        out.push_str(
            &serde_json::to_string(&Value::Object(header)).expect("skill header serializes"),
        );
        out.push('\n');
        let fence = backtick_fence(skill.instructions());
        out.push_str(&fence);
        out.push_str("markdown\n");
        out.push_str(skill.instructions());
        if !skill.instructions().ends_with('\n') {
            out.push('\n');
        }
        out.push_str(&fence);
    }
    out.push_str("\n</");
    out.push_str(tag);
    out.push('>');
    out
}

/// Renders `<available_skills>` with single-line JSON-escaped names and descriptions.
fn render_available_skills(skills: &[&Skill], tool_name: &str) -> String {
    let mut out = String::new();
    out.push_str("<available_skills>\n");
    out.push_str("Call `");
    out.push_str(tool_name);
    out.push_str("` with a skill name to load its instructions when relevant to the task.");
    for skill in skills {
        out.push_str("\n- ");
        out.push_str(&serde_json::to_string(skill.name()).expect("string serializes"));
        out.push_str(": ");
        out.push_str(&serde_json::to_string(skill.description()).expect("string serializes"));
    }
    out.push_str("\n</available_skills>");
    out
}

/// Returns a CommonMark backtick fence strictly longer than any contiguous backtick run in
/// `content`, and at least 3 backticks long.
fn backtick_fence(content: &str) -> String {
    let mut max_run = 0usize;
    let mut current = 0usize;
    for byte in content.bytes() {
        if byte == b'`' {
            current += 1;
            max_run = max_run.max(current);
        } else {
            current = 0;
        }
    }
    "`".repeat(max_run.max(2) + 1)
}

fn validate_skill_name(raw: &str) -> Result<String> {
    let normalized: String = raw.nfkc().collect();
    let chars = normalized.chars().count();
    if chars == 0 || chars > MAX_SKILL_NAME_CHARS || normalized.len() > MAX_SKILL_NAME_BYTES {
        return Err(Error::config(format!(
            "skill name must be 1..={MAX_SKILL_NAME_CHARS} characters and <= {MAX_SKILL_NAME_BYTES} bytes"
        )));
    }
    if normalized.starts_with('-') || normalized.ends_with('-') || normalized.contains("--") {
        return Err(Error::config(
            "skill name cannot start or end with `-` or contain `--`",
        ));
    }
    if !normalized
        .chars()
        .all(|c| c.is_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(Error::config(
            "skill name may contain only lowercase letters, ASCII digits, and `-`",
        ));
    }
    Ok(normalized)
}

fn validate_description(description: String) -> Result<String> {
    if description.trim().is_empty()
        || description.chars().count() > MAX_SKILL_DESCRIPTION_CHARS
        || description.len() > MAX_SKILL_DESCRIPTION_BYTES
    {
        return Err(Error::config(format!(
            "skill description must be non-empty, 1..={MAX_SKILL_DESCRIPTION_CHARS} characters, and <= {MAX_SKILL_DESCRIPTION_BYTES} bytes"
        )));
    }
    Ok(description)
}

fn validate_instructions(instructions: String) -> Result<String> {
    if instructions.trim().is_empty() || instructions.len() > MAX_SKILL_FILE_BYTES {
        return Err(Error::config(format!(
            "skill instructions must be non-empty and <= {MAX_SKILL_FILE_BYTES} bytes"
        )));
    }
    Ok(instructions)
}

fn validate_license(license: String) -> Result<String> {
    if license.trim().is_empty() || license.len() > MAX_SKILL_LICENSE_BYTES {
        return Err(Error::config(format!(
            "skill license must be non-empty and <= {MAX_SKILL_LICENSE_BYTES} bytes"
        )));
    }
    Ok(license)
}

fn validate_compatibility(compatibility: String) -> Result<String> {
    if compatibility.trim().is_empty()
        || compatibility.chars().count() > MAX_SKILL_COMPATIBILITY_CHARS
        || compatibility.len() > MAX_SKILL_COMPATIBILITY_BYTES
    {
        return Err(Error::config(format!(
            "skill compatibility must be non-empty, 1..={MAX_SKILL_COMPATIBILITY_CHARS} characters, and <= {MAX_SKILL_COMPATIBILITY_BYTES} bytes"
        )));
    }
    Ok(compatibility)
}

fn validate_allowed_tools(tools: Vec<String>) -> Result<Vec<String>> {
    if tools.len() > MAX_ALLOWED_TOOLS {
        return Err(Error::config(format!(
            "skill allowed-tools may list at most {MAX_ALLOWED_TOOLS} entries"
        )));
    }
    for tool in &tools {
        if tool.trim().is_empty()
            || tool.len() > MAX_ALLOWED_TOOL_BYTES
            || tool.chars().any(char::is_control)
        {
            return Err(Error::config(format!(
                "skill allowed-tools entries must be 1..={MAX_ALLOWED_TOOL_BYTES} non-control bytes"
            )));
        }
    }
    Ok(tools)
}

fn validate_metadata(metadata: BTreeMap<String, String>) -> Result<BTreeMap<String, String>> {
    if metadata.len() > MAX_METADATA_KEYS {
        return Err(Error::config(format!(
            "skill metadata may contain at most {MAX_METADATA_KEYS} keys"
        )));
    }
    for (k, v) in &metadata {
        if k.is_empty() || k.len() > MAX_METADATA_KEY_BYTES {
            return Err(Error::config(format!(
                "skill metadata keys must be 1..={MAX_METADATA_KEY_BYTES} bytes"
            )));
        }
        if v.len() > MAX_METADATA_VALUE_BYTES {
            return Err(Error::config(format!(
                "skill metadata values must be <= {MAX_METADATA_VALUE_BYTES} bytes"
            )));
        }
    }
    Ok(metadata)
}

fn validate_file_path(path: &str) -> Result<()> {
    if path.is_empty() || path.len() > MAX_SKILL_PATH_BYTES {
        return Err(Error::config(format!(
            "supporting file path must be 1..={MAX_SKILL_PATH_BYTES} bytes"
        )));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(Error::config(format!(
            "supporting file path `{path}` must be relative without leading or trailing `/`"
        )));
    }
    if path.contains('\\') || path.contains(':') || path.chars().any(char::is_control) {
        return Err(Error::config(format!(
            "supporting file path `{path}` contains forbidden characters"
        )));
    }
    if path.eq_ignore_ascii_case("skill.md") {
        return Err(Error::config(
            "supporting file path cannot be `SKILL.md` (case-insensitive)",
        ));
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(Error::config(format!(
                "supporting file path `{path}` contains an invalid segment"
            )));
        }
    }
    Ok(())
}

fn validate_total_bytes(instructions: &str, files: &BTreeMap<String, SkillFile>) -> Result<()> {
    let mut total = instructions.len();
    for file in files.values() {
        total = total.saturating_add(file.len());
        if total > MAX_SKILL_TOTAL_BYTES {
            return Err(Error::config(format!(
                "skill total size exceeds {MAX_SKILL_TOTAL_BYTES} bytes"
            )));
        }
    }
    Ok(())
}

fn validate_tool_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_TOOL_NAME_BYTES
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(Error::config(format!(
            "skill tool name must be 1..={MAX_TOOL_NAME_BYTES} ASCII [A-Za-z0-9_-] characters"
        )));
    }
    Ok(())
}

fn hash_bytes(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn hash_opt_str(hasher: &mut Sha256, opt: Option<&str>) {
    match opt {
        None => hasher.update([0u8]),
        Some(text) => {
            hasher.update([1u8]);
            hash_bytes(hasher, text.as_bytes());
        }
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn compute_skill_digest(
    fm: &SkillFrontmatter,
    instructions: &str,
    files: &BTreeMap<String, SkillFile>,
) -> String {
    let mut h = Sha256::new();
    h.update(b"agent-rs-skill-v1");
    hash_bytes(&mut h, fm.name.as_bytes());
    hash_bytes(&mut h, fm.description.as_bytes());
    hash_opt_str(&mut h, fm.license.as_deref());
    hash_opt_str(&mut h, fm.compatibility.as_deref());
    h.update((fm.allowed_tools.len() as u64).to_be_bytes());
    for tool in &fm.allowed_tools {
        hash_bytes(&mut h, tool.as_bytes());
    }
    h.update([u8::from(fm.disable_model_invocation)]);

    let metadata_obj = Value::Object(
        fm.metadata
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect(),
    );
    let metadata_json = canonical_json(&metadata_obj).expect("metadata serializes");
    hash_bytes(&mut h, metadata_json.as_bytes());

    let extensions_obj = Value::Object(
        fm.extensions
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    );
    let extensions_json = canonical_json(&extensions_obj).expect("extensions serialize");
    hash_bytes(&mut h, extensions_json.as_bytes());

    hash_bytes(&mut h, instructions.as_bytes());

    h.update((files.len() as u64).to_be_bytes());
    for (path, file) in files {
        hash_bytes(&mut h, path.as_bytes());
        match file {
            SkillFile::Text(text) => {
                h.update([0x01u8]);
                hash_bytes(&mut h, text.as_bytes());
            }
            SkillFile::Bytes(bytes) => {
                h.update([0x02u8]);
                hash_bytes(&mut h, bytes);
            }
        }
    }

    hex_lower(&h.finalize())
}

// ================================================================================================
// Feature-gated `skills`: SKILL.md YAML 1.2 codec and bounded filesystem loaders
// ================================================================================================

#[cfg(feature = "skills")]
fn parse_skill_md(skill_md: &str) -> Result<(SkillFrontmatter, String)> {
    let stripped = skill_md.strip_prefix('\u{feff}').unwrap_or(skill_md);
    let normalized: Cow<'_, str> = if stripped.contains("\r\n") {
        Cow::Owned(stripped.replace("\r\n", "\n"))
    } else {
        Cow::Borrowed(stripped)
    };

    let Some(after_open) = strip_frontmatter_fence_line(&normalized) else {
        return Err(Error::config(
            "SKILL.md must begin with YAML frontmatter delimited by `---`",
        ));
    };

    let mut yaml_end = None;
    let mut body_start = None;
    let mut offset = 0usize;
    for line in after_open.split_inclusive('\n') {
        let trimmed_line = line.strip_suffix('\n').unwrap_or(line);
        if trimmed_line.trim_end_matches([' ', '\t']) == "---" {
            yaml_end = Some(offset);
            body_start = Some(offset + line.len());
            break;
        }
        offset += line.len();
    }

    let (Some(yaml_end), Some(body_start)) = (yaml_end, body_start) else {
        return Err(Error::config(
            "SKILL.md YAML frontmatter is missing a closing `---` delimiter",
        ));
    };

    let yaml_src = &after_open[..yaml_end];
    if yaml_src.len() > MAX_SKILL_FILE_BYTES {
        return Err(Error::config(format!(
            "SKILL.md YAML frontmatter exceeds {MAX_SKILL_FILE_BYTES} bytes"
        )));
    }

    let raw_body = &after_open[body_start..];
    let instructions = raw_body.strip_prefix('\n').unwrap_or(raw_body);
    let instructions = validate_instructions(instructions.to_owned())?;

    let root = parse_bounded_yaml_mapping(yaml_src)?;
    let frontmatter = build_frontmatter(root)?;
    Ok((frontmatter, instructions))
}

#[cfg(feature = "skills")]
fn strip_frontmatter_fence_line(input: &str) -> Option<&str> {
    let line_end = input.find('\n')?;
    let first_line = &input[..line_end];
    if first_line.trim_end_matches([' ', '\t']) == "---" {
        Some(&input[line_end + 1..])
    } else {
        None
    }
}

#[cfg(feature = "skills")]
struct BoundedYamlParser<'a> {
    parser: yaml_rust2::parser::Parser<std::str::Chars<'a>>,
    events: usize,
}

#[cfg(feature = "skills")]
impl<'a> BoundedYamlParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            parser: yaml_rust2::parser::Parser::new_from_str(src),
            events: 0,
        }
    }

    fn next_event(&mut self) -> Result<yaml_rust2::parser::Event> {
        self.events += 1;
        if self.events > MAX_YAML_EVENTS {
            return Err(Error::config(format!(
                "SKILL.md YAML frontmatter exceeds {MAX_YAML_EVENTS} parser events"
            )));
        }
        let (event, _) = self
            .parser
            .next_token()
            .map_err(|err| Error::config(format!("invalid SKILL.md YAML frontmatter: {err}")))?;
        Ok(event)
    }

    fn parse_mapping(&mut self, depth: usize) -> Result<BTreeMap<String, Value>> {
        use yaml_rust2::parser::Event;
        if depth > MAX_YAML_DEPTH {
            return Err(Error::config(format!(
                "SKILL.md YAML frontmatter exceeds maximum nesting depth ({MAX_YAML_DEPTH})"
            )));
        }
        let mut map = BTreeMap::new();
        loop {
            match self.next_event()? {
                Event::MappingEnd => return Ok(map),
                Event::Scalar(key, _style, anchor, tag) => {
                    check_no_anchor_or_tag(anchor, tag.as_ref())?;
                    if map.contains_key(&key) {
                        return Err(Error::config(format!(
                            "duplicate key `{key}` in SKILL.md YAML frontmatter"
                        )));
                    }
                    let val_event = self.next_event()?;
                    let value = self.parse_value(val_event, depth)?;
                    map.insert(key, value);
                }
                Event::Alias(_) => {
                    return Err(Error::config(
                        "YAML aliases are not allowed in SKILL.md frontmatter",
                    ));
                }
                _ => {
                    return Err(Error::config(
                        "SKILL.md YAML frontmatter mappings require scalar string keys",
                    ));
                }
            }
        }
    }

    fn parse_sequence(&mut self, depth: usize) -> Result<Vec<Value>> {
        use yaml_rust2::parser::Event;
        if depth > MAX_YAML_DEPTH {
            return Err(Error::config(format!(
                "SKILL.md YAML frontmatter exceeds maximum nesting depth ({MAX_YAML_DEPTH})"
            )));
        }
        let mut items = Vec::new();
        loop {
            match self.next_event()? {
                Event::SequenceEnd => return Ok(items),
                other => items.push(self.parse_value(other, depth)?),
            }
        }
    }

    fn parse_value(&mut self, event: yaml_rust2::parser::Event, depth: usize) -> Result<Value> {
        use yaml_rust2::parser::Event;
        match event {
            Event::Alias(_) => Err(Error::config(
                "YAML aliases are not allowed in SKILL.md frontmatter",
            )),
            Event::Scalar(raw, style, anchor, tag) => {
                check_no_anchor_or_tag(anchor, tag.as_ref())?;
                scalar_to_json(raw, style)
            }
            Event::SequenceStart(anchor, tag) => {
                check_no_anchor_or_tag(anchor, tag.as_ref())?;
                Ok(Value::Array(self.parse_sequence(depth + 1)?))
            }
            Event::MappingStart(anchor, tag) => {
                check_no_anchor_or_tag(anchor, tag.as_ref())?;
                let map = self.parse_mapping(depth + 1)?;
                Ok(Value::Object(map.into_iter().collect()))
            }
            _ => Err(Error::config(
                "unexpected YAML event in SKILL.md frontmatter",
            )),
        }
    }
}

#[cfg(feature = "skills")]
fn check_no_anchor_or_tag(anchor: usize, tag: Option<&yaml_rust2::parser::Tag>) -> Result<()> {
    if anchor != 0 {
        return Err(Error::config(
            "YAML anchors are not allowed in SKILL.md frontmatter",
        ));
    }
    if tag.is_some() {
        return Err(Error::config(
            "YAML tags are not allowed in SKILL.md frontmatter",
        ));
    }
    Ok(())
}

#[cfg(feature = "skills")]
fn parse_bounded_yaml_mapping(yaml_src: &str) -> Result<BTreeMap<String, Value>> {
    use yaml_rust2::parser::Event;
    let mut parser = BoundedYamlParser::new(yaml_src);
    if !matches!(parser.next_event()?, Event::StreamStart) {
        return Err(Error::config("invalid YAML stream start"));
    }
    match parser.next_event()? {
        Event::DocumentStart => {}
        Event::StreamEnd => {
            return Err(Error::config("SKILL.md YAML frontmatter cannot be empty"));
        }
        _ => return Err(Error::config("expected YAML frontmatter document")),
    }
    let root = match parser.next_event()? {
        Event::MappingStart(anchor, tag) => {
            check_no_anchor_or_tag(anchor, tag.as_ref())?;
            parser.parse_mapping(1)?
        }
        Event::Alias(_) => {
            return Err(Error::config(
                "YAML aliases are not allowed in SKILL.md frontmatter",
            ));
        }
        _ => {
            return Err(Error::config("SKILL.md YAML frontmatter must be a mapping"));
        }
    };
    if !matches!(parser.next_event()?, Event::DocumentEnd) {
        return Err(Error::config(
            "unexpected trailing content in SKILL.md YAML frontmatter",
        ));
    }
    if !matches!(parser.next_event()?, Event::StreamEnd) {
        return Err(Error::config(
            "SKILL.md YAML frontmatter must contain a single YAML document",
        ));
    }
    Ok(root)
}

#[cfg(feature = "skills")]
fn scalar_to_json(raw: String, style: yaml_rust2::scanner::TScalarStyle) -> Result<Value> {
    use yaml_rust2::scanner::TScalarStyle;
    if style != TScalarStyle::Plain {
        return Ok(Value::String(raw));
    }
    match raw.as_str() {
        "" | "~" | "null" | "Null" | "NULL" => return Ok(Value::Null),
        "true" | "True" | "TRUE" => return Ok(Value::Bool(true)),
        "false" | "False" | "FALSE" => return Ok(Value::Bool(false)),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" | "-.inf" | "-.Inf" | "-.INF"
        | ".nan" | ".NaN" | ".NAN" => {
            return Err(Error::config(
                "non-finite YAML floats (.inf/.nan) are not allowed in SKILL.md frontmatter",
            ));
        }
        _ => {}
    }
    if let Some(hex) = raw.strip_prefix("0x") {
        if let Ok(v) = i64::from_str_radix(hex, 16) {
            return Ok(Value::Number(v.into()));
        }
        if let Ok(v) = u64::from_str_radix(hex, 16) {
            return Ok(Value::Number(v.into()));
        }
    } else if let Some(oct) = raw.strip_prefix("0o") {
        if let Ok(v) = i64::from_str_radix(oct, 8) {
            return Ok(Value::Number(v.into()));
        }
        if let Ok(v) = u64::from_str_radix(oct, 8) {
            return Ok(Value::Number(v.into()));
        }
    }
    if let Ok(v) = raw.parse::<i64>() {
        return Ok(Value::Number(v.into()));
    }
    if let Ok(v) = raw.parse::<u64>() {
        return Ok(Value::Number(v.into()));
    }
    if looks_like_yaml_float(&raw)
        && let Ok(f) = raw.parse::<f64>()
    {
        let Some(num) = serde_json::Number::from_f64(f) else {
            return Err(Error::config(
                "non-finite numeric value in SKILL.md YAML frontmatter",
            ));
        };
        return Ok(Value::Number(num));
    }
    Ok(Value::String(raw))
}

#[cfg(feature = "skills")]
fn looks_like_yaml_float(s: &str) -> bool {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    if s.is_empty() {
        return false;
    }
    let mut has_dot_or_exp = false;
    let mut has_digit = false;
    for b in s.bytes() {
        match b {
            b'0'..=b'9' => has_digit = true,
            b'.' | b'e' | b'E' => has_dot_or_exp = true,
            b'+' | b'-' => {}
            _ => return false,
        }
    }
    has_digit && has_dot_or_exp
}

#[cfg(feature = "skills")]
fn build_frontmatter(mut root: BTreeMap<String, Value>) -> Result<SkillFrontmatter> {
    let raw_name = match root.remove("name") {
        Some(Value::String(s)) => s,
        Some(_) => return Err(Error::config("frontmatter `name` must be a string")),
        None => return Err(Error::config("frontmatter is missing required `name`")),
    };
    let name = validate_skill_name(&raw_name)?;

    let raw_desc = match root.remove("description") {
        Some(Value::String(s)) => s,
        Some(_) => return Err(Error::config("frontmatter `description` must be a string")),
        None => {
            return Err(Error::config(
                "frontmatter is missing required `description`",
            ));
        }
    };
    let description = validate_description(raw_desc)?;

    let license = match root.remove("license") {
        None => None,
        Some(Value::String(s)) => Some(validate_license(s)?),
        Some(_) => return Err(Error::config("frontmatter `license` must be a string")),
    };

    let compatibility = match root.remove("compatibility") {
        None => None,
        Some(Value::String(s)) => Some(validate_compatibility(s)?),
        Some(_) => {
            return Err(Error::config(
                "frontmatter `compatibility` must be a string",
            ));
        }
    };

    let allowed_tools = match root.remove("allowed-tools") {
        None => Vec::new(),
        Some(Value::String(s)) => {
            let items: Vec<String> = s.split_ascii_whitespace().map(str::to_owned).collect();
            validate_allowed_tools(items)?
        }
        Some(Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::String(s) => out.push(s),
                    _ => {
                        return Err(Error::config(
                            "frontmatter `allowed-tools` entries must be strings",
                        ));
                    }
                }
            }
            validate_allowed_tools(out)?
        }
        Some(_) => {
            return Err(Error::config(
                "frontmatter `allowed-tools` must be a string or list of strings",
            ));
        }
    };

    let disable_model_invocation = match root.remove("disable-model-invocation") {
        None => false,
        Some(Value::Bool(flag)) => flag,
        Some(_) => {
            return Err(Error::config(
                "frontmatter `disable-model-invocation` must be a boolean (`true` or `false`)",
            ));
        }
    };

    let metadata = match root.remove("metadata") {
        None => BTreeMap::new(),
        Some(Value::Object(map)) => {
            let mut parsed = BTreeMap::new();
            for (k, v) in map {
                let s = match v {
                    Value::String(s) => s,
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    _ => {
                        return Err(Error::config(format!(
                            "frontmatter `metadata.{k}` must be a scalar value"
                        )));
                    }
                };
                parsed.insert(k, s);
            }
            validate_metadata(parsed)?
        }
        Some(_) => return Err(Error::config("frontmatter `metadata` must be a mapping")),
    };

    if root.len() > MAX_EXTENSION_KEYS {
        return Err(Error::config(format!(
            "frontmatter may contain at most {MAX_EXTENSION_KEYS} extension keys"
        )));
    }
    for (k, v) in &root {
        if k.is_empty() || k.len() > MAX_METADATA_KEY_BYTES {
            return Err(Error::config(format!(
                "frontmatter extension keys must be 1..={MAX_METADATA_KEY_BYTES} bytes"
            )));
        }
        check_json_depth(v).map_err(Error::config)?;
    }

    Ok(SkillFrontmatter {
        name,
        description,
        license,
        compatibility,
        allowed_tools,
        disable_model_invocation,
        metadata,
        extensions: root,
    })
}

#[cfg(feature = "skills")]
fn render_skill_md(fm: &SkillFrontmatter, instructions: &str) -> String {
    let mut out = String::new();
    out.push_str("---\n");
    write_yaml_kv_str(&mut out, 0, "name", &fm.name);
    write_yaml_kv_str(&mut out, 0, "description", &fm.description);
    if let Some(license) = &fm.license {
        write_yaml_kv_str(&mut out, 0, "license", license);
    }
    if let Some(compatibility) = &fm.compatibility {
        write_yaml_kv_str(&mut out, 0, "compatibility", compatibility);
    }
    if !fm.allowed_tools.is_empty() {
        if fm
            .allowed_tools
            .iter()
            .any(|tool| tool.chars().any(char::is_whitespace))
        {
            write_yaml_key(&mut out, 0, "allowed-tools");
            out.push('\n');
            for tool in &fm.allowed_tools {
                out.push_str("  - ");
                out.push_str(&serde_json::to_string(tool).expect("string serializes"));
                out.push('\n');
            }
        } else {
            write_yaml_kv_str(&mut out, 0, "allowed-tools", &fm.allowed_tools.join(" "));
        }
    }
    if fm.disable_model_invocation {
        write_yaml_key(&mut out, 0, "disable-model-invocation");
        out.push_str(" true\n");
    }
    if !fm.metadata.is_empty() {
        write_yaml_key(&mut out, 0, "metadata");
        out.push('\n');
        for (k, v) in &fm.metadata {
            write_yaml_kv_str(&mut out, 2, k, v);
        }
    }
    for (k, v) in &fm.extensions {
        write_yaml_kv_value(&mut out, 0, k, v);
    }
    out.push_str("---\n\n");
    out.push_str(instructions);
    out
}

#[cfg(feature = "skills")]
fn write_indent(out: &mut String, indent: usize) {
    for _ in 0..indent {
        out.push(' ');
    }
}

#[cfg(feature = "skills")]
fn write_yaml_key(out: &mut String, indent: usize, key: &str) {
    write_indent(out, indent);
    out.push_str(&serde_json::to_string(key).expect("key serializes"));
    out.push(':');
}

#[cfg(feature = "skills")]
fn write_yaml_kv_str(out: &mut String, indent: usize, key: &str, value: &str) {
    write_yaml_key(out, indent, key);
    out.push(' ');
    out.push_str(&serde_json::to_string(value).expect("string serializes"));
    out.push('\n');
}

#[cfg(feature = "skills")]
fn write_yaml_kv_value(out: &mut String, indent: usize, key: &str, value: &Value) {
    write_yaml_key(out, indent, key);
    match value {
        Value::Null => out.push_str(" null\n"),
        Value::Bool(b) => {
            out.push(' ');
            out.push_str(if *b { "true" } else { "false" });
            out.push('\n');
        }
        Value::Number(n) => {
            out.push(' ');
            out.push_str(&n.to_string());
            out.push('\n');
        }
        Value::String(s) => {
            out.push(' ');
            out.push_str(&serde_json::to_string(s).expect("string serializes"));
            out.push('\n');
        }
        Value::Array(items) if items.is_empty() => out.push_str(" []\n"),
        Value::Array(items) => {
            out.push('\n');
            write_yaml_seq(out, indent + 2, items);
        }
        Value::Object(map) if map.is_empty() => out.push_str(" {}\n"),
        Value::Object(map) => {
            out.push('\n');
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_unstable_by_key(|(k, _)| *k);
            for (k, v) in entries {
                write_yaml_kv_value(out, indent + 2, k, v);
            }
        }
    }
}

#[cfg(feature = "skills")]
fn write_yaml_seq(out: &mut String, indent: usize, items: &[Value]) {
    for item in items {
        write_indent(out, indent);
        match item {
            Value::Null => out.push_str("- null\n"),
            Value::Bool(b) => {
                out.push_str(if *b { "- true\n" } else { "- false\n" });
            }
            Value::Number(n) => {
                out.push_str("- ");
                out.push_str(&n.to_string());
                out.push('\n');
            }
            Value::String(s) => {
                out.push_str("- ");
                out.push_str(&serde_json::to_string(s).expect("string serializes"));
                out.push('\n');
            }
            Value::Array(sub) if sub.is_empty() => out.push_str("- []\n"),
            Value::Array(sub) => {
                out.push_str("-\n");
                write_yaml_seq(out, indent + 2, sub);
            }
            Value::Object(map) if map.is_empty() => out.push_str("- {}\n"),
            Value::Object(map) => {
                out.push_str("-\n");
                let mut entries: Vec<_> = map.iter().collect();
                entries.sort_unstable_by_key(|(k, _)| *k);
                for (k, v) in entries {
                    write_yaml_kv_value(out, indent + 2, k, v);
                }
            }
        }
    }
}

#[cfg(feature = "skills")]
struct DirCollector {
    files: Vec<(String, SkillFile)>,
    visited_entries: usize,
    total_bytes: usize,
}

#[cfg(feature = "skills")]
impl DirCollector {
    fn walk(&mut self, dir: &Path, prefix: &str, depth: usize) -> Result<()> {
        if depth > MAX_DIR_DEPTH {
            return Err(Error::config(format!(
                "skill directory exceeds maximum nesting depth ({MAX_DIR_DEPTH})"
            )));
        }

        let mut entries = Vec::new();
        for entry in fs::read_dir(dir).map_err(|err| {
            Error::config(format!(
                "cannot read skill directory `{}`: {err}",
                dir.display()
            ))
        })? {
            self.visited_entries += 1;
            if self.visited_entries > MAX_DIR_ENTRIES {
                return Err(Error::config(format!(
                    "skill directory exceeds maximum entry count ({MAX_DIR_ENTRIES})"
                )));
            }
            let entry = entry.map_err(Error::config)?;
            let raw_name = entry.file_name();
            let Some(name) = raw_name.to_str() else {
                return Err(Error::config(
                    "skill directory contains a non-UTF-8 entry name",
                ));
            };
            if name.starts_with('.') {
                continue;
            }
            entries.push((name.to_owned(), entry.path()));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));

        for (name, path) in entries {
            let meta = fs::symlink_metadata(&path).map_err(Error::config)?;
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(Error::config(format!(
                    "interior symlinks are not allowed in skill directories: `{}`",
                    path.display()
                )));
            }
            let rel = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if ft.is_dir() {
                self.walk(&path, &rel, depth + 1)?;
            } else if ft.is_file() {
                let limit = if rel == "SKILL.md" {
                    MAX_SKILL_MD_BYTES
                } else {
                    MAX_SKILL_FILE_BYTES
                };
                let bytes = read_bounded_regular_file(&path, limit)?;
                self.total_bytes = self.total_bytes.saturating_add(bytes.len());
                if self.total_bytes > MAX_SKILL_TOTAL_BYTES + MAX_SKILL_FILE_BYTES + 64 {
                    return Err(Error::config(format!(
                        "skill directory total size exceeds {MAX_SKILL_TOTAL_BYTES} bytes"
                    )));
                }
                let file = if rel == "SKILL.md" {
                    let text = String::from_utf8(bytes)
                        .map_err(|_| Error::config("SKILL.md must be valid UTF-8 text"))?;
                    SkillFile::Text(text)
                } else if !bytes.contains(&0) {
                    match String::from_utf8(bytes) {
                        Ok(text) => SkillFile::Text(text),
                        Err(err) => SkillFile::Bytes(err.into_bytes()),
                    }
                } else {
                    SkillFile::Bytes(bytes)
                };
                self.files.push((rel, file));
                if self.files.len() > MAX_SKILL_FILES + 1 {
                    return Err(Error::config(format!(
                        "skill may bundle at most {MAX_SKILL_FILES} supporting files"
                    )));
                }
            } else {
                return Err(Error::config(format!(
                    "non-regular file is not allowed in skill directories: `{}`",
                    path.display()
                )));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "skills")]
fn read_bounded_regular_file(path: &Path, max_bytes: usize) -> Result<Vec<u8>> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|err| {
        Error::config(format!(
            "cannot open skill file `{}`: {err}",
            path.display()
        ))
    })?;
    let meta = file.metadata().map_err(Error::config)?;
    if !meta.file_type().is_file() {
        return Err(Error::config(format!(
            "skill entry `{}` is not a regular file",
            path.display()
        )));
    }
    let mut buf = Vec::new();
    file.take(max_bytes as u64 + 1)
        .read_to_end(&mut buf)
        .map_err(|err| {
            Error::config(format!(
                "cannot read skill file `{}`: {err}",
                path.display()
            ))
        })?;
    if buf.len() > max_bytes {
        return Err(Error::config(format!(
            "skill file `{}` exceeds {max_bytes} bytes",
            path.display()
        )));
    }
    Ok(buf)
}
