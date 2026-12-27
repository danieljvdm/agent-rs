#![cfg(feature = "skills")]

use agent_rs::{
    Agent, Conversation, Error, HistoryEntry, Host, HostOptions, MemoryStore, Model, ModelEvent,
    ModelRequest, ModelResponse, ModelStream, Phase, Result, ScriptedModel, Settlement, ToolCall,
    ToolContext, ToolOutput,
    skills::{Skill, Skills},
};
use async_trait::async_trait;
use futures::stream;
use serde_json::{Value, json};
use std::{
    fs,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

struct RecordingModel {
    inner: ScriptedModel,
    requests: Mutex<Vec<ModelRequest>>,
}
impl RecordingModel {
    fn new(responses: Vec<ModelResponse>) -> Arc<Self> {
        Arc::new(Self {
            inner: ScriptedModel::new(responses),
            requests: Mutex::new(Vec::new()),
        })
    }
    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}
#[async_trait]
impl Model for RecordingModel {
    async fn stream(&self, req: ModelRequest, cancel: CancellationToken) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(req.clone());
        self.inner.stream(req, cancel).await
    }
}

struct Turn {
    request: ModelRequest,
    respond: oneshot::Sender<ModelResponse>,
}
struct GatedModel(mpsc::UnboundedSender<Turn>);
#[async_trait]
impl Model for GatedModel {
    async fn stream(&self, request: ModelRequest, _: CancellationToken) -> Result<ModelStream> {
        let (respond, response) = oneshot::channel();
        self.0.send(Turn { request, respond }).unwrap();
        let response = response.await.map_err(|_| Error::Interrupted)?;
        Ok(Box::pin(stream::once(async {
            Ok(ModelEvent::Response(response))
        })))
    }
}

#[test]
fn skill_validation_and_parse() {
    for bad in ["", "Upper", "-lead", "trail-", "a--b", &"a".repeat(65)] {
        assert!(matches!(Skill::new(bad, "d", "b"), Err(Error::Config(_))));
    }
    assert!(matches!(Skill::new("ok", " ", "b"), Err(Error::Config(_))));
    assert!(matches!(
        Skill::new("ok", "x".repeat(1_025), "b"),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        Skill::new("ok", "d", " \n "),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        Skill::new("ok", "d", "a".repeat(1_048_577)),
        Err(Error::Config(_))
    ));

    let base = Skill::new("code-review", "Review code", "Check tests.").unwrap();
    for bad in [
        "",
        "/abs.md",
        "dir/",
        "a\\b.md",
        "a//b",
        "./a",
        "../a",
        "a\nb",
        "SKILL.md",
        "skill.md",
        &"a".repeat(257),
    ] {
        assert!(matches!(
            base.clone().with_file(bad, "text"),
            Err(Error::Config(_))
        ));
    }
    assert!(matches!(
        base.with_file("big.txt", "x".repeat(1_048_576)),
        Err(Error::Config(_))
    ));

    let md = "\u{feff}---\r\nname: release-check\r\ndescription: >-\r\n  Verify releases\r\n  before tagging.\r\ndisable-model-invocation: true\r\nlicense: MIT\r\n---\r\n\r\n# Release\r\nRun checks.\r\n";
    let parsed = Skill::parse(md).unwrap();
    assert_eq!(parsed.name(), "release-check");
    assert_eq!(parsed.description(), "Verify releases before tagging.");
    assert_eq!(parsed.instructions(), "# Release\nRun checks.");
    assert!(parsed.disable_model_invocation());
    assert!(matches!(
        Skill::parse("no frontmatter"),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        Skill::parse("---\nname: a\ndescription: b\ndisable-model-invocation: yes\n---\nbody"),
        Err(Error::Config(_))
    ));
}

#[test]
fn dir_loading_skips_hidden_and_binary_and_rejects_escape() {
    let dir = tempfile::tempdir().unwrap();
    let review = dir.path().join("code-review");
    fs::create_dir_all(review.join("references")).unwrap();
    fs::create_dir_all(review.join(".hidden")).unwrap();
    fs::write(
        review.join("SKILL.md"),
        "---\nname: code-review\ndescription: Review   PRs\n  carefully.\n---\nCheck diffs.",
    )
    .unwrap();
    fs::write(review.join("references/checklist.md"), "- tests pass").unwrap();
    fs::write(review.join(".DS_Store"), "ignored").unwrap();
    fs::write(review.join(".hidden/secret.txt"), "ignored").unwrap();
    fs::write(review.join("logo.bin"), [0xff, 0xfe, 0x00, 0x80]).unwrap();
    fs::create_dir_all(dir.path().join("notes")).unwrap();
    fs::create_dir_all(dir.path().join(".git")).unwrap();
    let manual = dir.path().join("deploy");
    fs::create_dir_all(&manual).unwrap();
    fs::write(manual.join("SKILL.md"), "---\nname: deploy\ndescription: Ship.\ndisable-model-invocation: true\n---\nConfirm first.").unwrap();

    let skills = Skills::from_dir(dir.path()).unwrap();
    assert_eq!(skills.len(), 2);
    assert_eq!(
        skills
            .get("code-review")
            .unwrap()
            .file("references/checklist.md"),
        Some("- tests pass")
    );
    assert_eq!(skills.get("code-review").unwrap().files().len(), 1);
    assert!(
        skills
            .catalog()
            .contains("- code-review: Review PRs carefully.")
    );
    assert!(!skills.catalog().contains("deploy"));

    let dup = dir.path().join("z-duplicate");
    fs::create_dir_all(&dup).unwrap();
    fs::write(
        dup.join("SKILL.md"),
        "---\nname: code-review\ndescription: Dup.\n---\nDup.",
    )
    .unwrap();
    assert!(matches!(
        Skills::from_dir(dir.path()),
        Err(Error::Config(_))
    ));

    #[cfg(unix)]
    {
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("secret.txt");
        fs::write(&secret, "top-secret").unwrap();
        std::os::unix::fs::symlink(&secret, review.join("escape.txt")).unwrap();
        assert!(matches!(Skill::from_dir(&review), Err(Error::Config(_))));
    }
}

#[tokio::test]
async fn read_skill_tool_schema_and_self_correcting_failures() {
    let auto = Skill::new("sql-tuning", "Tune SQL.", "Inspect EXPLAIN.")
        .unwrap()
        .with_file("references/indexes.md", "Use composite indexes.")
        .unwrap();
    let manual = Skill::new("deploy", "Deploy.", "Run migrations.")
        .unwrap()
        .with_file("references/runbook.md", "Step 1: backup.")
        .unwrap()
        .with_disable_model_invocation(true);

    let auto_only = Skills::new([auto.clone()]).unwrap().tool();
    assert_eq!(
        auto_only.spec().input_schema["properties"]["name"]["enum"],
        json!(["sql-tuning"])
    );
    assert_eq!(Skills::new([manual.clone()]).unwrap().catalog(), "");

    let tool = Skills::new([auto, manual]).unwrap().tool();
    assert!(
        tool.spec().input_schema["properties"]["name"]
            .get("enum")
            .is_none()
    );
    let ctx = || ToolContext::new(agent_rs::RunId::nil(), "c1", "k1");

    assert!(tool.validate(&json!(42)).is_ok());
    assert!(
        matches!(tool.execute(json!({}), ctx()).await.unwrap(), ToolOutput::Failed(v) if v["available_skills"] == json!(["sql-tuning"]))
    );
    assert!(
        matches!(tool.execute(json!({"name": "nope"}), ctx()).await.unwrap(), ToolOutput::Failed(v) if v["available_skills"] == json!(["sql-tuning"]))
    );
    assert!(
        matches!(tool.execute(json!({"name": "sql-tuning", "path": "missing.md"}), ctx()).await.unwrap(), ToolOutput::Failed(v) if v["files"] == json!(["references/indexes.md"]))
    );
    assert!(
        matches!(tool.execute(json!({"name": "sql-tuning", "path": "SKILL.md"}), ctx()).await.unwrap(), ToolOutput::Complete(v) if v["instructions"] == "Inspect EXPLAIN." && v["files"] == json!(["references/indexes.md"]))
    );
    assert!(
        matches!(tool.execute(json!({"name": "deploy", "path": "references/runbook.md"}), ctx()).await.unwrap(), ToolOutput::Complete(v) if v["content"] == "Step 1: backup.")
    );
    let plain = Skills::new([Skill::new("plain", "Plain.", "Body.").unwrap()])
        .unwrap()
        .tool();
    assert!(
        matches!(plain.execute(json!({"name": "plain"}), ctx()).await.unwrap(), ToolOutput::Complete(v) if v["instructions"] == "Body." && v.get("files").is_none())
    );
}

#[tokio::test]
async fn agent_patterns_progressive_preload_and_deterministic_injection() {
    let review = Skill::new("code-review", "Review pull requests.", "Check edge cases.")
        .unwrap()
        .with_file("references/checklist.md", "Verify error paths.")
        .unwrap();
    let skills = Skills::new([review.clone()]).unwrap();

    // 1. Progressive discovery via skills.catalog() + skills.tool().
    let model = RecordingModel::new(vec![
        ModelResponse::tools(vec![ToolCall {
            id: "c1".into(),
            name: "read_skill".into(),
            arguments: json!({"name": "typo"}),
        }]),
        ModelResponse::tools(vec![
            ToolCall {
                id: "c2".into(),
                name: "read_skill".into(),
                arguments: json!({"name": "code-review"}),
            },
            ToolCall {
                id: "c3".into(),
                name: "read_skill".into(),
                arguments: json!({"name": "code-review", "path": "references/checklist.md"}),
            },
        ]),
        ModelResponse::final_output(json!("reviewed")),
    ]);
    let agent = Agent::builder("progressive", model.clone())
        .instructions(format!("Base rules.\n\n{}", skills.catalog()))
        .tool(skills.tool())
        .input::<String>()
        .output::<String>()
        .build()
        .unwrap();
    assert_eq!(
        agent
            .run(&mut Conversation::default(), "Review this PR")
            .await
            .unwrap(),
        "reviewed"
    );
    let reqs = model.requests();
    assert!(reqs[0].instructions.contains("<available_skills>"));
    assert!(reqs[2].history.iter().any(|e| matches!(e, HistoryEntry::Exchange { results, .. } if results.len() == 2 && results.iter().all(|r| !r.is_error))));

    // 2. Always-on deterministic preload via skill.prompt() in instructions.
    let preload_model = RecordingModel::new(vec![ModelResponse::final_output(json!("ok"))]);
    Agent::builder("preload", preload_model.clone())
        .instructions(review.prompt())
        .input::<String>()
        .output::<String>()
        .build()
        .unwrap()
        .run(&mut Conversation::default(), "Audit diff")
        .await
        .unwrap();
    assert!(
        preload_model.requests()[0]
            .instructions
            .contains("<skill name=\"code-review\">")
    );
    assert!(
        preload_model.requests()[0]
            .instructions
            .contains("- references/checklist.md")
    );

    // 3a. Per-run deterministic injection via skill.prompt() in agent.run input.
    let run_model = RecordingModel::new(vec![ModelResponse::final_output(json!("done"))]);
    Agent::builder("per-run", run_model.clone())
        .input::<String>()
        .output::<String>()
        .build()
        .unwrap()
        .run(
            &mut Conversation::default(),
            format!("{}\n\nCheck patch.", review.prompt()),
        )
        .await
        .unwrap();
    assert!(
        matches!(&run_model.requests()[0].history[0], HistoryEntry::Input(Value::String(s)) if s.contains("<skill name=\"code-review\">"))
    );

    // 3b. Mid-run deterministic injection via Host::steer.
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut host = Host::start(
        Arc::new(MemoryStore::default()),
        Agent::builder("steered", Arc::new(GatedModel(tx)))
            .instructions("Assistant.")
            .build()
            .unwrap(),
        HostOptions::default().with_poll_interval(Duration::from_millis(2)),
    )
    .unwrap();
    let run_id = host
        .submit("conv-1", "req-1", json!("Start task"), None)
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    host.steer(run_id, "inject-skill", review.prompt())
        .await
        .unwrap();
    first
        .respond
        .send(ModelResponse::final_output(json!("initial")))
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second.request.history.iter().any(|e| matches!(e, HistoryEntry::Steering { instruction, .. } if instruction == &review.prompt())));
    second
        .respond
        .send(ModelResponse::final_output(json!("steered-done")))
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let phase = loop {
        let state = host.status(run_id).await.unwrap();
        if matches!(state.phase, Phase::Settled(_)) {
            break state.phase;
        }
        assert!(tokio::time::Instant::now() < deadline, "run did not settle");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(
        phase,
        Phase::Settled(Settlement::Completed(json!("steered-done")))
    );
    host.shutdown().await.unwrap();
}
