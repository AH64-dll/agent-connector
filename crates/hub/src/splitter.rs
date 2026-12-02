//! Discord 2,000-char code-fence-safe message splitter with >6,000-char `.md` attachment fallback.

pub const DISCORD_MAX_CHARS: usize = 2000;
pub const ATTACHMENT_FALLBACK_CHARS: usize = 6000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitOutput {
    Chunks(Vec<String>),
    Attachment {
        preview: String,
        filename: String,
        content: String,
    },
}

/// Splits a message safely for Discord without panicking on UTF-8 boundaries and
/// preserving fenced code blocks across chunks.
pub fn split_for_discord(input: &str, max_len: usize) -> SplitOutput {
    let max_len = max_len.max(16);
    let char_count = input.chars().count();

    if char_count > ATTACHMENT_FALLBACK_CHARS && max_len >= DISCORD_MAX_CHARS {
        let preview_chars: String = input.chars().take(300).collect();
        return SplitOutput::Attachment {
            preview: format!(
                "{preview_chars}...\n*(Full response attached as `response.md` — {char_count} chars)*"
            ),
            filename: "response.md".to_string(),
            content: input.to_string(),
        };
    }

    if char_count <= max_len {
        return SplitOutput::Chunks(vec![input.to_string()]);
    }

    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut open_fence_header: Option<String> = None;

    let lines: Vec<&str> = input.split('\n').collect();
    let total_lines = lines.len();

    for (idx, raw_line) in lines.into_iter().enumerate() {
        let has_trailing_nl = idx + 1 < total_lines;
        let line_with_nl = if has_trailing_nl {
            format!("{raw_line}\n")
        } else {
            raw_line.to_string()
        };

        let close_overhead = if open_fence_header.is_some() { 4 } else { 0 }; // "\n```"
        let current_chars = current.chars().count();
        let line_chars = line_with_nl.chars().count();

        if current_chars + line_chars + close_overhead <= max_len {
            current.push_str(&line_with_nl);
            update_fence_state(raw_line, &mut open_fence_header);
            continue;
        }

        // Flush existing non-empty chunk first if adding this line would overflow.
        if !current.is_empty() {
            let mut finished = current.trim_end_matches('\n').to_string();
            if open_fence_header.is_some() {
                finished.push_str("\n```");
            }
            chunks.push(finished);
            current = match &open_fence_header {
                Some(header) => format!("{header}\n"),
                None => String::new(),
            };
        }

        // If the single line itself fits now, append it.
        let close_overhead = if open_fence_header.is_some() { 4 } else { 0 };
        if current.chars().count() + line_chars + close_overhead <= max_len {
            current.push_str(&line_with_nl);
            update_fence_state(raw_line, &mut open_fence_header);
            continue;
        }

        // Very long single line: split safely on UTF-8 char boundaries.
        let mut remaining = raw_line;
        while !remaining.is_empty() {
            let close_overhead = if open_fence_header.is_some() { 4 } else { 0 };
            let cur_len = current.chars().count();
            let avail = max_len.saturating_sub(cur_len + close_overhead).max(1);

            let (take, rest) = split_at_char_limit(remaining, avail);
            current.push_str(take);
            remaining = rest;

            if !remaining.is_empty() {
                if open_fence_header.is_some() {
                    current.push_str("\n```");
                }
                chunks.push(current);
                current = match &open_fence_header {
                    Some(header) => format!("{header}\n"),
                    None => String::new(),
                };
            }
        }
        if has_trailing_nl && current.chars().count() < max_len {
            current.push('\n');
        }
        update_fence_state(raw_line, &mut open_fence_header);
    }

    if !current.is_empty() {
        let mut last = current.trim_end_matches('\n').to_string();
        if open_fence_header.is_some() {
            // Ensure unclosed fence ends cleanly inside last chunk if room allows.
            if last.chars().count() + 4 <= max_len {
                last.push_str("\n```");
            }
        }
        if !last.is_empty() {
            chunks.push(last);
        }
    }

    if chunks.is_empty() {
        chunks.push(String::new());
    }

    SplitOutput::Chunks(chunks)
}

fn update_fence_state(line: &str, open_fence: &mut Option<String>) {
    let trimmed = line.trim_start();
    if trimmed.starts_with("```") {
        let ticks = trimmed.chars().take_while(|&c| c == '`').count();
        if ticks >= 3 {
            if open_fence.is_some() {
                *open_fence = None;
            } else {
                // Keep clean ```lang header (strip excessive trailing text).
                let header: String = trimmed.chars().take(24).collect();
                *open_fence = Some(header.trim_end().to_string());
            }
        }
    }
}

fn split_at_char_limit(s: &str, max_chars: usize) -> (&str, &str) {
    match s.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => (&s[..byte_idx], &s[byte_idx..]),
        None => (s, ""),
    }
}
