use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use dashmap::DashMap;

/// Strips fenced code blocks (3+ backticks, including inside `>` blockquotes),
/// inline code spans, and backslash-escaped `\@` mentions while preserving `>` blockquotes,
/// mirroring Discord's actual mention-parsing rules.
pub fn extract_mentions(
    content: &str,
    registered_agents: &[String],
    registered_roles: &[String],
) -> Vec<String> {
    let stripped = strip_code_and_escapes(content);

    // Map lowercase canonical names -> original registered casing.
    let mut lookup: HashMap<String, String> = HashMap::new();
    for a in registered_agents {
        lookup.insert(a.to_ascii_lowercase(), a.clone());
    }
    for r in registered_roles {
        lookup
            .entry(r.to_ascii_lowercase())
            .or_insert_with(|| r.clone());
    }
    lookup.insert("all".to_string(), "all".to_string());

    let mut found = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    let chars: Vec<char> = stripped.chars().collect();
    let len = chars.len();
    let mut i = 0;

    while i < len {
        if chars[i] == '@' {
            // Email-like guard: if immediately preceded by ASCII alphanumeric/._%+-, skip!
            let preceded_by_word = i > 0
                && (chars[i - 1].is_ascii_alphanumeric()
                    || matches!(chars[i - 1], '.' | '_' | '%' | '+' | '-'));
            if !preceded_by_word {
                let start = i + 1;
                let mut end = start;
                while end < len
                    && (chars[end].is_ascii_alphanumeric() || matches!(chars[end], '_' | '-'))
                {
                    end += 1;
                }
                if end > start {
                    // Reject domain-like suffix like `@Atlas.com` (immediately followed by `.` + ascii alpha)
                    let looks_like_domain =
                        end + 1 < len && chars[end] == '.' && chars[end + 1].is_ascii_alphabetic();
                    if !looks_like_domain {
                        let token: String = chars[start..end].iter().collect();
                        let lower = token.to_ascii_lowercase();
                        if let Some(canonical) = lookup.get(&lower)
                            && seen.insert(lower)
                        {
                            found.push(canonical.clone());
                        }
                    }
                    i = end;
                    continue;
                }
            }
        }
        i += 1;
    }

    found
}

fn strip_code_and_escapes(input: &str) -> String {
    // Pass 1: strip fenced code blocks line by line (respecting 3+ backticks and > blockquote prefixes).
    let mut outside_fences = String::with_capacity(input.len());
    let mut open_fence_ticks: Option<usize> = None;

    for line in input.split('\n') {
        let after_quote = strip_blockquote_prefix(line);
        let trimmed = after_quote.trim_start();

        if let Some(ticks_needed) = open_fence_ticks {
            let leading_ticks = trimmed.chars().take_while(|&c| c == '`').count();
            let rest = trimmed[leading_ticks..].trim();
            if leading_ticks >= ticks_needed && rest.is_empty() {
                open_fence_ticks = None;
            }
            outside_fences.push('\n');
            continue;
        }

        if trimmed.starts_with("```") {
            let ticks = trimmed.chars().take_while(|&c| c == '`').count();
            let rest = &trimmed[ticks..];
            // Same-line fenced snippet like ```@Atlas``` -> strip only the fenced segment, keep remainder.
            let closing_marker = "`".repeat(ticks);
            if let Some(close_pos) = rest.find(&closing_marker) {
                let after_close = &rest[close_pos + ticks..];
                outside_fences.push_str(after_close);
                outside_fences.push('\n');
            } else {
                open_fence_ticks = Some(ticks);
                outside_fences.push('\n');
            }
            continue;
        }

        outside_fences.push_str(line);
        outside_fences.push('\n');
    }

    // Pass 2: strip inline code spans (`...`, ``...``) and `\@` backslash escapes.
    let chars: Vec<char> = outside_fences.chars().collect();
    let len = chars.len();
    let mut out = String::with_capacity(outside_fences.len());
    let mut i = 0;

    while i < len {
        // Backslash escape before `@` suppresses mention.
        if chars[i] == '\\' && i + 1 < len && chars[i + 1] == '@' {
            out.push(' ');
            i += 2;
            continue;
        }
        // Inline backtick code span.
        if chars[i] == '`' {
            let mut ticks = 0;
            while i + ticks < len && chars[i + ticks] == '`' {
                ticks += 1;
            }
            // Find matching run of exact `ticks` backticks.
            let mut j = i + ticks;
            let mut matched_end = None;
            while j < len {
                if chars[j] == '`' {
                    let mut run = 0;
                    while j + run < len && chars[j + run] == '`' {
                        run += 1;
                    }
                    if run == ticks {
                        matched_end = Some(j + run);
                        break;
                    }
                    j += run;
                } else {
                    j += 1;
                }
            }
            if let Some(end) = matched_end {
                out.push(' ');
                i = end;
                continue;
            }
        }

        out.push(chars[i]);
        i += 1;
    }

    out
}

fn strip_blockquote_prefix(line: &str) -> &str {
    let trimmed = line.trim_start();
    if let Some(rest) = trimmed.strip_prefix(">>>") {
        rest.trim_start()
    } else if let Some(rest) = trimmed.strip_prefix('>') {
        rest.trim_start()
    } else {
        line
    }
}

/// In-memory fast safety state for duplicate suppression & per-requester rate limiting.
pub struct SafetyEngine {
    seen_messages: DashMap<String, Instant>,
    requester_hits: DashMap<String, Vec<Instant>>,
    max_hits_per_window: usize,
    window: Duration,
}

impl Default for SafetyEngine {
    fn default() -> Self {
        Self::new(20, Duration::from_secs(10))
    }
}

impl SafetyEngine {
    pub fn new(max_hits_per_window: usize, window: Duration) -> Self {
        Self {
            seen_messages: DashMap::new(),
            requester_hits: DashMap::new(),
            max_hits_per_window,
            window,
        }
    }

    /// Returns `true` if `msg_id` has NOT been seen recently (and records it).
    pub fn record_unique_message(&self, msg_id: &str) -> bool {
        let now = Instant::now();
        // Opportunistic prune if large.
        if self.seen_messages.len() > 4096 {
            let cutoff = now.checked_sub(Duration::from_secs(300)).unwrap_or(now);
            self.seen_messages.retain(|_, ts| *ts >= cutoff);
        }
        // One atomic insert, so two copies of an event racing in cannot both win.
        self.seen_messages.insert(msg_id.to_string(), now).is_none()
    }

    /// Drops rate-limit buckets nobody has touched recently.
    pub fn prune(&self) {
        let cutoff = Instant::now()
            .checked_sub(self.window)
            .unwrap_or_else(Instant::now);
        self.requester_hits
            .retain(|_, hits| hits.iter().any(|ts| *ts >= cutoff));
    }

    /// Removes a deleted message from the dedup cache.
    pub fn forget_message(&self, msg_id: &str) {
        self.seen_messages.remove(msg_id);
    }

    /// Sliding-window rate limiter per requester/IP/agent. Returns `true` if allowed.
    pub fn allow_rate(&self, key: &str) -> bool {
        let now = Instant::now();
        let cutoff = now.checked_sub(self.window).unwrap_or(now);
        let mut entry = self.requester_hits.entry(key.to_string()).or_default();
        entry.retain(|ts| *ts >= cutoff);
        if entry.len() >= self.max_hits_per_window {
            return false;
        }
        entry.push(now);
        true
    }
}
