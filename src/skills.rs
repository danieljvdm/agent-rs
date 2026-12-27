//! Agent Skills (`SKILL.md`) loading, catalog rendering, and the `read_skill` tool, behind the
//! `skills` feature.
//!
//! A [`Skill`] is validated text (instructions plus optional bundled UTF-8 files), and [`Skills`]
//! is a sorted collection of them. They connect directly to `agent-rs`'s existing seams:
//!
//! - **Progressive discovery:** put [`Skills::catalog`] in
//!   [`AgentBuilder::instructions`](crate::AgentBuilder::instructions) and register
//!   [`Skills::tool`] (`read_skill`) with [`AgentBuilder::tool`](crate::AgentBuilder::tool).
//! - **Always-on preload:** include [`Skill::prompt`] in
//!   [`AgentBuilder::instructions`](crate::AgentBuilder::instructions).
//! - **Per-run or mid-run injection:** pass [`Skill::prompt`] in run input
//!   ([`Agent::run`](crate::Agent::run) / [`Host::submit`](crate::Host::submit)) or via
//!   [`Host::steer`](crate::Host::steer).
//!
//! ```
//! # use std::sync::Arc;
//! # use agent_rs::{Agent, ScriptedModel, skills::{Skill, Skills}};
//! # fn main() -> agent_rs::Result<()> {
//! let review = Skill::new(
//!     "code-review",
//!     "Review pull requests for correctness and tests.",
//!     "Check edge cases, error handling, and missing tests.",
//! )?;
//! let skills = Skills::new([review])?;
//! let _agent = Agent::builder("assistant", Arc::new(ScriptedModel::new(vec![])))
//!     .instructions(skills.catalog())
//!     .tool(skills.tool())
//!     .build()?;
//! # Ok(())
//! # }
//! ```

use crate::{Error, Execution, Result, RetryPolicy, Tool, ToolContext, ToolOutput, ToolSpec};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashSet},
    fmt::Write as _,
    fs,
    io::Read as _,
    path::{Path, PathBuf},
    sync::Arc,
};
use yaml_rust2::{Yaml, YamlLoader};

const MAX_SKILL_BYTES: usize = 1_048_576;

/// One validated Agent Skill: metadata, Markdown instructions, and optional bundled UTF-8 files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Skill(Arc<SkillInner>);

#[derive(Clone, Debug, PartialEq, Eq)]
struct SkillInner {
    name: String,
    description: String,
    instructions: String,
    disable_model_invocation: bool,
    files: BTreeMap<String, String>,
}

impl Skill {
    /// Creates a skill from its name, short description, and Markdown instructions.
    ///
    /// Fails with [`Error::Config`] if `name` is not 1..=64 `[a-z0-9-]` bytes (no leading,
    /// trailing, or `--`), if `description` is blank or exceeds 1,024 characters, or if
    /// `instructions` is blank or exceeds 1 MiB.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        instructions: impl Into<String>,
    ) -> Result<Self> {
        let (name, description, instructions) =
            (name.into(), description.into(), instructions.into());
        if !is_valid_name(&name) {
            return Err(Error::config(format!("invalid skill name {name:?}")));
        }
        if description.trim().is_empty() || description.chars().count() > 1_024 {
            return Err(Error::config("skill description must be 1..=1024 chars"));
        }
        if instructions.trim().is_empty() || instructions.len() > MAX_SKILL_BYTES {
            return Err(Error::config(
                "skill instructions must be non-empty and <= 1 MiB",
            ));
        }
        Ok(Self(Arc::new(SkillInner {
            name,
            description,
            instructions,
            disable_model_invocation: false,
            files: BTreeMap::new(),
        })))
    }

    /// Attaches a bundled UTF-8 text file at a relative `/`-separated `path` (1..=256 bytes, not
    /// `SKILL.md`). Fails with [`Error::Config`] on invalid paths or bundles over 1 MiB.
    pub fn with_file(self, path: impl Into<String>, text: impl Into<String>) -> Result<Self> {
        let (path, text) = (path.into(), text.into());
        if !is_valid_path(&path) {
            return Err(Error::config(format!("invalid skill file path {path:?}")));
        }
        let mut inner = Arc::unwrap_or_clone(self.0);
        let used = inner
            .files
            .iter()
            .fold(inner.instructions.len(), |n, (k, v)| {
                if k == &path {
                    n
                } else {
                    n.saturating_add(k.len()).saturating_add(v.len())
                }
            });
        if used.saturating_add(path.len()).saturating_add(text.len()) > MAX_SKILL_BYTES {
            return Err(Error::config("skill exceeds maximum size of 1 MiB"));
        }
        inner.files.insert(path, text);
        Ok(Self(Arc::new(inner)))
    }

    /// Sets whether the skill is hidden from [`Skills::catalog`] and automatic model discovery.
    #[must_use]
    pub fn with_disable_model_invocation(mut self, disable: bool) -> Self {
        Arc::make_mut(&mut self.0).disable_model_invocation = disable;
        self
    }

    /// Parses a `SKILL.md` document (optional UTF-8 BOM, `\r\n` normalized to `\n`, leading `---`
    /// YAML frontmatter with required `name`/`description` and optional `disable-model-invocation`,
    /// ignoring unknown keys). Fails with [`Error::Config`] if malformed or over 1 MiB.
    pub fn parse(skill_md: &str) -> Result<Self> {
        if skill_md.len() > MAX_SKILL_BYTES {
            return Err(Error::config("SKILL.md exceeds maximum size of 1 MiB"));
        }
        let s = skill_md.strip_prefix('\u{feff}').unwrap_or(skill_md);
        let text = if s.contains("\r\n") {
            Cow::Owned(s.replace("\r\n", "\n"))
        } else {
            Cow::Borrowed(s)
        };
        let (frontmatter, body) = split_frontmatter(&text)?;
        let docs = YamlLoader::load_from_str(frontmatter).map_err(Error::config)?;
        let [Yaml::Hash(map)] = docs.as_slice() else {
            return Err(Error::config("SKILL.md frontmatter must be a YAML mapping"));
        };
        let req_str = |key: &str| match map.get(&Yaml::String(key.into())) {
            Some(Yaml::String(v)) => Ok(v.as_str()),
            _ => Err(Error::config(format!("SKILL.md `{key}` must be a string"))),
        };
        let disable = match map.get(&Yaml::String("disable-model-invocation".into())) {
            None => false,
            Some(Yaml::Boolean(v)) => *v,
            Some(_) => {
                return Err(Error::config(
                    "`disable-model-invocation` must be a boolean",
                ));
            }
        };
        Ok(Self::new(
            req_str("name")?,
            req_str("description")?.trim(),
            body.trim(),
        )?
        .with_disable_model_invocation(disable))
    }

    /// Loads a skill from `dir`, reading `SKILL.md` and bundled UTF-8 text files beneath it.
    ///
    /// Dot-prefixed entries and non-UTF-8 binary files are skipped. Symlinks or entries resolving
    /// outside the canonicalized `dir`, symlink cycles, or bundles over 1 MiB fail with
    /// [`Error::Config`].
    pub fn from_dir(dir: impl AsRef<Path>) -> Result<Self> {
        let root = fs::canonicalize(dir.as_ref()).map_err(Error::config)?;
        if !root.is_dir() {
            return Err(Error::config("skill path is not a directory"));
        }
        let md = fs::canonicalize(root.join("SKILL.md")).map_err(Error::config)?;
        if !md.starts_with(&root) || !md.is_file() {
            return Err(Error::config(
                "SKILL.md must be a regular file inside the skill directory",
            ));
        }
        let md_text = String::from_utf8(read_bounded(&md)?)
            .map_err(|_| Error::config("SKILL.md must be valid UTF-8"))?;
        let mut skill = Self::parse(&md_text)?;
        let mut visited = HashSet::from([root.clone()]);
        collect_files(&root, &root, "", &mut visited, &mut skill)?;
        Ok(skill)
    }

    /// The skill's identifier.
    pub fn name(&self) -> &str {
        &self.0.name
    }
    /// Short description of when to use the skill.
    pub fn description(&self) -> &str {
        &self.0.description
    }
    /// Markdown instructions for the skill.
    pub fn instructions(&self) -> &str {
        &self.0.instructions
    }
    /// Whether the skill is omitted from [`Skills::catalog`] and automatic model discovery.
    pub fn disable_model_invocation(&self) -> bool {
        self.0.disable_model_invocation
    }
    /// Bundled UTF-8 text files keyed by relative `/`-separated path.
    pub fn files(&self) -> &BTreeMap<String, String> {
        &self.0.files
    }
    /// Looks up one bundled file by its relative `/`-separated `path`.
    pub fn file(&self, path: &str) -> Option<&str> {
        self.0.files.get(path).map(String::as_str)
    }

    /// Renders this skill as a `<skill name="...">` block for instructions, run input, or steering.
    pub fn prompt(&self) -> String {
        let mut out = format!("<skill name=\"{}\">\n{}", self.name(), self.instructions());
        if !self.0.files.is_empty() {
            out.push_str("\n\nBundled files:");
            for path in self.0.files.keys() {
                let _ = write!(out, "\n- {path}");
            }
        }
        out.push_str("\n</skill>");
        out
    }
}

/// A sorted, deduplicated collection of [`Skill`]s that renders a catalog and a `read_skill` tool.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Skills(Arc<BTreeMap<String, Skill>>);

impl Skills {
    /// Collects `skills` by name. Fails with [`Error::Config`] on duplicate names.
    pub fn new(skills: impl IntoIterator<Item = Skill>) -> Result<Self> {
        let mut map = BTreeMap::new();
        for skill in skills {
            if map.insert(skill.name().to_owned(), skill).is_some() {
                return Err(Error::config("duplicate skill name"));
            }
        }
        Ok(Self(Arc::new(map)))
    }

    /// Loads every non-hidden child directory of `root` containing `SKILL.md`, in sorted order.
    pub fn from_dir(root: impl AsRef<Path>) -> Result<Self> {
        let mut skills = Vec::new();
        for entry in sorted_entries(root.as_ref())? {
            let path = entry.path();
            if !entry.file_name().as_encoded_bytes().starts_with(b".")
                && path.is_dir()
                && fs::symlink_metadata(path.join("SKILL.md")).is_ok()
            {
                skills.push(Skill::from_dir(path)?);
            }
        }
        Self::new(skills)
    }

    /// Looks up a skill by exact `name`.
    pub fn get(&self, name: &str) -> Option<&Skill> {
        self.0.get(name)
    }
    /// Iterates over all skills in ascending name order.
    pub fn iter(&self) -> impl Iterator<Item = &Skill> {
        self.0.values()
    }
    /// Number of registered skills.
    pub fn len(&self) -> usize {
        self.0.len()
    }
    /// Whether no skills are registered.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Renders an `<available_skills>` index for auto-invocable skills, or `""` when none exist.
    pub fn catalog(&self) -> String {
        let mut auto = self
            .0
            .values()
            .filter(|s| !s.disable_model_invocation())
            .peekable();
        if auto.peek().is_none() {
            return String::new();
        }
        let mut out = String::from(
            "<available_skills>\nWhen a task matches a skill below, call `read_skill` with its \
             `name` to load its instructions (and optional `path` for bundled files).",
        );
        for skill in auto {
            let _ = write!(out, "\n- {}: ", skill.name());
            for (i, word) in skill.description().split_whitespace().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                out.push_str(word);
            }
        }
        out.push_str("\n</available_skills>");
        out
    }

    /// Builds a stateless read-only [`Tool`] named `read_skill` backed by this collection.
    ///
    /// Invalid arguments, unknown names, or unknown paths return [`ToolOutput::Failed`] listing
    /// valid options so the model can self-correct without failing the run.
    pub fn tool(&self) -> Arc<dyn Tool> {
        let auto = self.auto_names();
        let mut name_schema = json!({ "type": "string", "description": "The skill name to load." });
        if !self.0.values().any(Skill::disable_model_invocation) && !auto.is_empty() {
            name_schema["enum"] = json!(auto);
        }
        let spec = ToolSpec::new("read_skill", "1")
            .with_description("Load a skill's instructions or one of its bundled files by name.")
            .with_input_schema(json!({
                "type": "object",
                "properties": {
                    "name": name_schema,
                    "path": {
                        "type": "string",
                        "description": "Optional relative path of a bundled file. Omit or pass \"SKILL.md\" for instructions.",
                    },
                },
                "required": ["name"],
            }))
            .with_retry(RetryPolicy::ReadOnly)
            .with_execution(Execution::Parallel)
            .with_requires_approval(false);
        Arc::new(ReadSkillTool {
            skills: self.clone(),
            spec,
        })
    }

    fn auto_names(&self) -> Vec<&str> {
        self.0
            .values()
            .filter(|s| !s.disable_model_invocation())
            .map(Skill::name)
            .collect()
    }
}

struct ReadSkillTool {
    skills: Skills,
    spec: ToolSpec,
}

#[async_trait]
impl Tool for ReadSkillTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    fn validate(&self, _: &Value) -> Result<()> {
        Ok(())
    }

    async fn execute(&self, arguments: Value, _: ToolContext) -> Result<ToolOutput<Value>> {
        let fail_skill = |error: String| {
            Ok(ToolOutput::Failed(
                json!({ "error": error, "available_skills": self.skills.auto_names() }),
            ))
        };
        let Some(obj) = arguments.as_object() else {
            return fail_skill("arguments must be a JSON object with a string `name` field".into());
        };
        let Some(name) = obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return fail_skill("missing required non-empty string field `name`".into());
        };
        let path = match obj.get("path") {
            None | Some(Value::Null) => None,
            Some(Value::String(p)) if !p.is_empty() => Some(p.as_str()),
            Some(_) => {
                return Ok(ToolOutput::Failed(
                    json!({ "error": "`path` must be a non-empty string" }),
                ));
            }
        };
        let Some(skill) = self.skills.get(name) else {
            return fail_skill(format!("unknown skill `{name}`"));
        };
        if let Some(path) = path.filter(|p| !p.eq_ignore_ascii_case("SKILL.md")) {
            return Ok(match skill.file(path) {
                Some(content) => ToolOutput::Complete(
                    json!({ "name": skill.name(), "path": path, "content": content }),
                ),
                None => ToolOutput::Failed(json!({
                    "error": format!("skill `{name}` has no bundled file `{path}`"),
                    "files": skill.files().keys().collect::<Vec<_>>(),
                })),
            });
        }
        let mut out = json!({ "name": skill.name(), "instructions": skill.instructions() });
        if !skill.files().is_empty() {
            out["files"] = json!(skill.files().keys().collect::<Vec<_>>());
        }
        Ok(ToolOutput::Complete(out))
    }
}

fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 256
        && !path.starts_with('/')
        && !path.ends_with('/')
        && !path.contains('\\')
        && !path.chars().any(char::is_control)
        && !path.eq_ignore_ascii_case("SKILL.md")
        && path
            .split('/')
            .all(|s| !s.is_empty() && s != "." && s != "..")
}

fn split_frontmatter(text: &str) -> Result<(&str, &str)> {
    let Some((first, rest)) = text.split_once('\n') else {
        return Err(Error::config(
            "SKILL.md must begin with a `---` frontmatter block",
        ));
    };
    if first.trim_end_matches([' ', '\t']) != "---" {
        return Err(Error::config(
            "SKILL.md must begin with a `---` frontmatter block",
        ));
    }
    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        if line
            .strip_suffix('\n')
            .unwrap_or(line)
            .trim_end_matches([' ', '\t'])
            == "---"
        {
            return Ok((&rest[..offset], &rest[offset + line.len()..]));
        }
        offset += line.len();
    }
    Err(Error::config(
        "SKILL.md frontmatter is missing a closing `---`",
    ))
}

fn sorted_entries(dir: &Path) -> Result<Vec<fs::DirEntry>> {
    let mut entries = fs::read_dir(dir)
        .map_err(Error::config)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Error::config)?;
    entries.sort_by_key(fs::DirEntry::file_name);
    Ok(entries)
}

fn read_bounded(path: &Path) -> Result<Vec<u8>> {
    if fs::metadata(path).map_err(Error::config)?.len() > MAX_SKILL_BYTES as u64 {
        return Err(Error::config("skill exceeds maximum size of 1 MiB"));
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .map_err(Error::config)?
        .take(MAX_SKILL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(Error::config)?;
    if bytes.len() > MAX_SKILL_BYTES {
        return Err(Error::config("skill exceeds maximum size of 1 MiB"));
    }
    Ok(bytes)
}

fn collect_files(
    root: &Path,
    dir: &Path,
    prefix: &str,
    visited: &mut HashSet<PathBuf>,
    skill: &mut Skill,
) -> Result<()> {
    for entry in sorted_entries(dir)? {
        if entry.file_name().as_encoded_bytes().starts_with(b".") {
            continue;
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| Error::config("non-UTF-8 file name"))?;
        if prefix.is_empty() && name.eq_ignore_ascii_case("SKILL.md") {
            continue;
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let resolved = fs::canonicalize(entry.path()).map_err(Error::config)?;
        if !resolved.starts_with(root) {
            return Err(Error::config(format!(
                "skill entry `{rel}` resolves outside skill directory"
            )));
        }
        if resolved.is_dir() {
            if !visited.insert(resolved.clone()) {
                return Err(Error::config(format!(
                    "skill directory symlink cycle at `{rel}`"
                )));
            }
            collect_files(root, &resolved, &rel, visited, skill)?;
        } else if resolved.is_file()
            && let Ok(text) = String::from_utf8(read_bounded(&resolved)?)
        {
            *skill = skill.clone().with_file(rel, text)?;
        }
    }
    Ok(())
}
