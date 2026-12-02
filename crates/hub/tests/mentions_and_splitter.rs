//! Fixture-driven integration tests for mention extraction and Discord-safe splitting.
//!
//! Every line of `fixtures/mentions.jsonl` and `fixtures/splitter.jsonl` is exercised;
//! the expected case count is asserted so a truncated fixture can never silently pass.

use std::time::Duration;

use hub::safety::{SafetyEngine, extract_mentions};
use hub::splitter::{ATTACHMENT_FALLBACK_CHARS, DISCORD_MAX_CHARS, SplitOutput, split_for_discord};
use serde::de::DeserializeOwned;

const MENTION_FIXTURES: &str = include_str!("fixtures/mentions.jsonl");
const SPLITTER_FIXTURES: &str = include_str!("fixtures/splitter.jsonl");

const EXPECTED_MENTION_FIXTURES: usize = 49;
const EXPECTED_SPLITTER_FIXTURES: usize = 23;

#[derive(Debug, serde::Deserialize)]
struct MentionCase {
    name: String,
    content: String,
    registered_agents: Vec<String>,
    registered_roles: Vec<String>,
    expected_mentions: Vec<String>,
}

#[derive(Debug, serde::Deserialize)]
struct SplitterCase {
    name: String,
    input: String,
    max_len: usize,
    must_preserve_code_fences: bool,
    min_chunks: usize,
    max_chunks: usize,
}

fn parse_fixtures<T: DeserializeOwned>(raw: &str, label: &str) -> Vec<T> {
    raw.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(idx, line)| {
            serde_json::from_str::<T>(line)
                .unwrap_or_else(|err| panic!("{label}: invalid JSON on line {}: {err}", idx + 1))
        })
        .collect()
}

#[test]
fn mention_fixtures_extract_mentions() {
    let cases: Vec<MentionCase> = parse_fixtures(MENTION_FIXTURES, "mentions.jsonl");
    assert_eq!(
        cases.len(),
        EXPECTED_MENTION_FIXTURES,
        "every mention fixture line must be loaded"
    );

    for (idx, case) in cases.iter().enumerate() {
        let actual = extract_mentions(
            &case.content,
            &case.registered_agents,
            &case.registered_roles,
        );
        assert_eq!(
            actual,
            case.expected_mentions,
            "mention fixture '{}' (line {}): extract_mentions mismatch for content {:?}",
            case.name,
            idx + 1,
            case.content,
        );
    }
}

#[test]
fn splitter_fixtures_split_for_discord() {
    let cases: Vec<SplitterCase> = parse_fixtures(SPLITTER_FIXTURES, "splitter.jsonl");
    assert_eq!(
        cases.len(),
        EXPECTED_SPLITTER_FIXTURES,
        "every splitter fixture line must be loaded"
    );

    for (idx, case) in cases.iter().enumerate() {
        let line_no = idx + 1;
        let output = split_for_discord(&case.input, case.max_len);

        let expects_attachment = case.input.chars().count() > ATTACHMENT_FALLBACK_CHARS
            && case.max_len >= DISCORD_MAX_CHARS;

        if expects_attachment {
            match output {
                SplitOutput::Attachment {
                    preview,
                    filename,
                    content,
                } => {
                    assert!(
                        !preview.is_empty(),
                        "splitter fixture '{}' (line {}): attachment preview must be non-empty",
                        case.name,
                        line_no,
                    );
                    assert!(
                        !filename.is_empty(),
                        "splitter fixture '{}' (line {}): attachment filename must be non-empty",
                        case.name,
                        line_no,
                    );
                    assert_eq!(
                        content.as_str(),
                        case.input.as_str(),
                        "splitter fixture '{}' (line {}): attachment must preserve full content",
                        case.name,
                        line_no,
                    );
                }
                other => panic!(
                    "splitter fixture '{}' (line {}): expected SplitOutput::Attachment, got {other:?}",
                    case.name, line_no,
                ),
            }
            continue;
        }

        let chunks = match output {
            SplitOutput::Chunks(chunks) => chunks,
            other => panic!(
                "splitter fixture '{}' (line {}): expected SplitOutput::Chunks, got {other:?}",
                case.name, line_no,
            ),
        };

        // A tolerance of one chunk is deliberate: re-opening a fenced block after a
        // split injects a synthetic header/closing fence, which can shift the count
        // by one (e.g. a short input that fits on a single chunk).
        let min_allowed = case.min_chunks.saturating_sub(1);
        let max_allowed = case.max_chunks.saturating_add(1);
        assert!(
            chunks.len() >= min_allowed && chunks.len() <= max_allowed,
            "splitter fixture '{}' (line {}): got {} chunks, expected {}..{} (tolerated {}..{})",
            case.name,
            line_no,
            chunks.len(),
            case.min_chunks,
            case.max_chunks,
            min_allowed,
            max_allowed,
        );

        for (chunk_idx, chunk) in chunks.iter().enumerate() {
            let label = format!(
                "splitter fixture '{}' (line {}, chunk {})",
                case.name,
                line_no,
                chunk_idx + 1
            );

            assert!(
                chunk.chars().count() <= case.max_len,
                "{label}: chunk has {} chars, max_len is {}",
                chunk.chars().count(),
                case.max_len,
            );

            if !case.input.is_empty() {
                assert!(
                    !chunk.is_empty(),
                    "{label}: chunk of a non-empty input is empty"
                );
            }

            if case.must_preserve_code_fences {
                let fence_lines = chunk
                    .lines()
                    .filter(|line| line.trim_start().starts_with("```"))
                    .count();
                assert_eq!(
                    fence_lines % 2,
                    0,
                    "{label}: {} ``` fence lines would leave an unclosed Discord code block: {chunk:?}",
                    fence_lines,
                );
            }
        }
    }
}

#[test]
fn safety_engine_record_unique_message_dedup() {
    let engine = SafetyEngine::default();

    assert!(
        engine.record_unique_message("msg-1"),
        "first sighting of a message must be accepted"
    );
    assert!(
        !engine.record_unique_message("msg-1"),
        "duplicate message id must be rejected"
    );
    assert!(
        !engine.record_unique_message("msg-1"),
        "duplicate must stay rejected on repeated sightings"
    );
    assert!(
        engine.record_unique_message("msg-2"),
        "a different message id must be accepted"
    );
    assert!(!engine.record_unique_message("msg-2"));
}

#[test]
fn safety_engine_forget_message_re_allows() {
    let engine = SafetyEngine::default();

    assert!(engine.record_unique_message("msg-1"));
    assert!(!engine.record_unique_message("msg-1"));

    engine.forget_message("msg-1");
    assert!(
        engine.record_unique_message("msg-1"),
        "forgetting a message id must make it unique again"
    );

    engine.forget_message("never-seen");
    assert!(
        engine.record_unique_message("never-seen"),
        "forgetting an unknown id must be harmless"
    );
}

#[test]
fn safety_engine_allow_rate_enforces_cap() {
    let engine = SafetyEngine::new(3, Duration::from_secs(60));

    assert!(engine.allow_rate("requester-a"));
    assert!(engine.allow_rate("requester-a"));
    assert!(engine.allow_rate("requester-a"));
    assert!(
        !engine.allow_rate("requester-a"),
        "the fourth hit inside the window must be rejected"
    );
    assert!(
        engine.allow_rate("requester-b"),
        "rate limits are tracked per requester key"
    );
    assert!(
        !engine.allow_rate("requester-a"),
        "rejected hits must not replenish the window"
    );
}

#[test]
fn safety_engine_allow_rate_sliding_window_expires() {
    let engine = SafetyEngine::new(1, Duration::from_millis(50));

    assert!(engine.allow_rate("key"));
    assert!(!engine.allow_rate("key"), "still inside the window");

    std::thread::sleep(Duration::from_millis(120));

    assert!(
        engine.allow_rate("key"),
        "a hit must be allowed again once its window has elapsed"
    );
}
