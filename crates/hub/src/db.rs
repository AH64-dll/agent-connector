use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, ConversationRef, ErrorCode, FileClaim, IdentityCard,
    LocalAgentSpec, PrincipalRef, ProtoError, RoleSource, ToolDescriptor, TransportId,
    validate_display_name,
};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rand::Rng;
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub type SqlitePool = Pool<SqliteConnectionManager>;

/// Authenticated session record derived strictly from a verified bearer token.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub session_id: String,
    pub space_id: String,
    pub owner_id: String,
    pub generation: i64,
}

#[derive(Debug, Clone)]
pub struct TurnLimitRecord {
    pub turn_count: u32,
    pub limit_value: Option<u32>,
    pub paused: bool,
}

#[derive(Debug, Clone)]
pub struct WebhookRecord {
    pub webhook_id: u64,
    pub webhook_token: String,
}

#[derive(Debug, Clone)]
pub struct ApprovalRecord {
    pub approval_id: ApprovalId,
    pub call_id: Uuid,
    pub space_id: String,
    pub conversation_id: String,
    pub owner_id: String,
    pub requester_agent_id: AgentId,
    pub target_agent_id: AgentId,
    pub tool_name: String,
    pub args_hash: String,
}

/// Minimal operational SQLite store (WAL mode, always offloaded via `spawn_blocking`).
#[derive(Clone)]
pub struct HubDb {
    pool: SqlitePool,
}

impl HubDb {
    pub fn open_file(path: &Path) -> Result<Self> {
        let manager = SqliteConnectionManager::file(path).with_init(init_pragmas);
        let pool = Pool::builder()
            .max_size(8)
            .build(manager)
            .context("failed to build SQLite pool")?;
        let db = Self { pool };
        db.migrate()?;
        Ok(db)
    }

    pub fn open_in_memory() -> Result<Self> {
        let manager = SqliteConnectionManager::memory().with_init(init_pragmas);
        let pool = Pool::builder()
            .max_size(1)
            .build(manager)
            .context("failed to build in-memory SQLite pool")?;
        let db = Self { pool };
        db.migrate()?;
        Ok(db)
    }

    fn migrate(&self) -> Result<()> {
        let conn = self.pool.get().context("failed to get SQLite connection")?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS pairings (
                token_hash TEXT PRIMARY KEY,
                space_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                used INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sessions (
                token_hash TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                space_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                generation INTEGER NOT NULL DEFAULT 1,
                revoked INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS agents (
                agent_id TEXT PRIMARY KEY,
                space_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                display_name TEXT NOT NULL,
                avatar_url TEXT,
                role TEXT,
                role_source TEXT NOT NULL,
                locked_by_admin INTEGER NOT NULL DEFAULT 0,
                role_version INTEGER NOT NULL DEFAULT 1,
                paused INTEGER NOT NULL DEFAULT 0,
                shared_tools_json TEXT NOT NULL DEFAULT '[]',
                repo_fingerprint TEXT,
                git_branch TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_agents_space_owner ON agents(space_id, owner_id);
            CREATE TABLE IF NOT EXISTS channel_joins (
                agent_id TEXT NOT NULL,
                space_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                conversation_json TEXT NOT NULL,
                PRIMARY KEY (agent_id, conversation_id)
            );
            CREATE TABLE IF NOT EXISTS turn_limits (
                space_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                turn_count INTEGER NOT NULL DEFAULT 0,
                limit_value INTEGER,
                paused INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (space_id, conversation_id)
            );
            CREATE TABLE IF NOT EXISTS webhooks (
                space_id TEXT NOT NULL,
                channel_id TEXT NOT NULL,
                webhook_id TEXT NOT NULL,
                webhook_token TEXT NOT NULL,
                PRIMARY KEY (space_id, channel_id)
            );
            CREATE TABLE IF NOT EXISTS dedup_keys (
                scope_key TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                reply_json TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                PRIMARY KEY (scope_key, idempotency_key)
            );
            CREATE TABLE IF NOT EXISTS approvals (
                approval_id TEXT PRIMARY KEY,
                call_id TEXT NOT NULL,
                space_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                requester_agent_id TEXT NOT NULL,
                target_agent_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                args_hash TEXT NOT NULL,
                owner_generation INTEGER NOT NULL,
                used INTEGER NOT NULL DEFAULT 0,
                decision TEXT,
                expires_at INTEGER NOT NULL
            );
            -- Superseded by tool_allowances (entries only ever lived for one hour).
            DROP TABLE IF EXISTS conversation_allowances;
            CREATE TABLE IF NOT EXISTS tool_allowances (
                space_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                owner_id TEXT NOT NULL,
                requester_agent_id TEXT NOT NULL,
                target_agent_id TEXT NOT NULL,
                tool_name TEXT NOT NULL,
                owner_generation INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                PRIMARY KEY (space_id, conversation_id, owner_id, requester_agent_id,
                             target_agent_id, tool_name)
            );
            CREATE TABLE IF NOT EXISTS posted_messages (
                message_id TEXT PRIMARY KEY,
                agent_id TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS file_claims (
                claim_id TEXT PRIMARY KEY,
                space_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                repo_fingerprint TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                path TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            ",
        )?;
        // Expire any stale pending approvals on Hub boot (safety invariant).
        let now = now_unix_secs();
        conn.execute(
            "UPDATE approvals SET used = 1, decision = 'invalidated' WHERE used = 0 AND expires_at <= ?1",
            params![now],
        )?;
        prune_expired_rows(&conn, now)?;

        let schema: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if schema < 1 {
            merge_duplicate_agents(&conn)?;
        }
        Ok(())
    }

    /// Deletes expired single-use tokens, approvals, allowances, claims and cached replies.
    pub async fn prune_expired(&self) -> Result<(), ProtoError> {
        self.run_blocking(|conn| prune_expired_rows(conn, now_unix_secs()).map_err(db_err))
            .await
    }

    async fn run_blocking<F, T>(&self, f: F) -> Result<T, ProtoError>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<T, ProtoError> + Send + 'static,
        T: Send + 'static,
    {
        let pool = self.pool.clone();
        tokio::task::spawn_blocking(move || {
            let conn = pool
                .get()
                .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), true))?;
            f(&conn)
        })
        .await
        .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), true))?
    }

    pub async fn create_pairing(
        &self,
        space_id: String,
        owner_id: String,
        ttl_secs: u64,
    ) -> Result<String, ProtoError> {
        let raw_token = generate_secret_token();
        let token_hash = sha256_hex(&raw_token);
        let expires_at = now_unix_secs().saturating_add(ttl_secs as i64);
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT INTO pairings (token_hash, space_id, owner_id, expires_at, used) VALUES (?1, ?2, ?3, ?4, 0)",
                params![token_hash, space_id, owner_id, expires_at],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await?;
        Ok(raw_token)
    }

    /// Atomically consumes a single-use pairing token and mints a new session token.
    pub async fn exchange_pairing(
        &self,
        raw_token: String,
    ) -> Result<(String, SessionRecord), ProtoError> {
        let token_hash = sha256_hex(raw_token.trim());
        let new_session_token = generate_secret_token();
        let new_session_hash = sha256_hex(&new_session_token);
        let new_session_id = Uuid::new_v4().to_string();
        let now = now_unix_secs();

        let rec = self
            .run_blocking(move |conn| {
                let row: Option<(String, String)> = conn
                    .query_row(
                        "UPDATE pairings SET used = 1
                         WHERE token_hash = ?1 AND used = 0 AND expires_at > ?2
                         RETURNING space_id, owner_id",
                        params![token_hash, now],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(db_err)?;

                let (space_id, owner_id) = row.ok_or_else(|| {
                    ProtoError::new(
                        ErrorCode::Unauthorized,
                        "invalid, expired, or already used pairing token",
                        false,
                    )
                })?;

                conn.execute(
                    "INSERT INTO sessions (token_hash, session_id, space_id, owner_id, generation, revoked, created_at)
                     VALUES (?1, ?2, ?3, ?4, 1, 0, ?5)",
                    params![new_session_hash, new_session_id, space_id, owner_id, now],
                )
                .map_err(db_err)?;

                Ok(SessionRecord {
                    session_id: new_session_id,
                    space_id,
                    owner_id,
                    generation: 1,
                })
            })
            .await?;

        Ok((new_session_token, rec))
    }

    pub async fn verify_session(
        &self,
        raw_session_token: String,
    ) -> Result<SessionRecord, ProtoError> {
        let token_hash = sha256_hex(raw_session_token.trim());
        self.run_blocking(move |conn| {
            let rec = conn
                .query_row(
                    "SELECT session_id, space_id, owner_id, generation
                     FROM sessions WHERE token_hash = ?1 AND revoked = 0",
                    params![token_hash],
                    |r| {
                        Ok(SessionRecord {
                            session_id: r.get(0)?,
                            space_id: r.get(1)?,
                            owner_id: r.get(2)?,
                            generation: r.get(3)?,
                        })
                    },
                )
                .optional()
                .map_err(db_err)?;

            rec.ok_or_else(|| {
                ProtoError::new(
                    ErrorCode::Unauthorized,
                    "invalid or revoked session token",
                    false,
                )
            })
        })
        .await
    }

    pub async fn register_agents(
        &self,
        session: SessionRecord,
        specs: Vec<LocalAgentSpec>,
        online_ids: HashSet<String>,
    ) -> Result<Vec<IdentityCard>, ProtoError> {
        self.run_blocking(move |conn| {
            let mut out = Vec::with_capacity(specs.len());
            // Ids another spec in this batch refers to must never be matched by name.
            let mut taken: HashSet<String> = specs
                .iter()
                .filter_map(|s| s.existing_agent_id.as_ref().map(|a| a.0.clone()))
                .collect();
            for spec in specs {
                let display_name = validate_display_name(&spec.display_name)
                    .map_err(|msg| ProtoError::new(ErrorCode::InvalidDisplayName, msg, false))?;
                let tools_json = serde_json::to_string(&spec.shared_tools)
                    .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), false))?;

                // Only reuse existing_agent_id if it already belongs to this (space_id, owner_id).
                let mut existing: Option<ExistingAgent> =
                    if let Some(ref hint) = spec.existing_agent_id {
                        conn.query_row(
                            "SELECT agent_id, role, role_source, locked_by_admin, role_version, paused
                             FROM agents WHERE agent_id = ?1 AND space_id = ?2 AND owner_id = ?3",
                            params![hint.as_str(), session.space_id, session.owner_id],
                            row_to_existing,
                        )
                        .optional()
                        .map_err(db_err)?
                    } else {
                        None
                    };

                // A re-paired connector, or one whose config was lost, knows only the name.
                // Reclaim that agent so its channels survive, unless it is live elsewhere.
                if existing.is_none() {
                    let mut stmt = conn
                        .prepare(
                            "SELECT agent_id, role, role_source, locked_by_admin, role_version, paused
                             FROM agents
                             WHERE space_id = ?1 AND owner_id = ?2
                               AND lower(display_name) = lower(?3)
                             ORDER BY rowid DESC",
                        )
                        .map_err(db_err)?;
                    let rows = stmt
                        .query_map(
                            params![session.space_id, session.owner_id, display_name],
                            row_to_existing,
                        )
                        .map_err(db_err)?;
                    for row in rows {
                        let row = row.map_err(db_err)?;
                        if !taken.contains(&row.0) && !online_ids.contains(&row.0) {
                            existing = Some(row);
                            break;
                        }
                    }
                }

                let (agent_id, role, role_source, locked_by_admin, role_version, paused) =
                    if let Some((aid, role, rs, locked, ver, paused)) = existing {
                        conn.execute(
                            "UPDATE agents
                             SET display_name = ?1, avatar_url = ?2, shared_tools_json = ?3,
                                 repo_fingerprint = ?4, git_branch = ?5
                             WHERE agent_id = ?6",
                            params![
                                display_name,
                                spec.avatar_url,
                                tools_json,
                                spec.repo_fingerprint,
                                spec.git_branch,
                                aid
                            ],
                        )
                        .map_err(db_err)?;
                        (
                            AgentId(aid),
                            role,
                            parse_role_source(&rs),
                            locked != 0,
                            ver as u64,
                            paused != 0,
                        )
                    } else {
                        let aid = AgentId::generate();
                        let role = spec.preset_role.clone();
                        let rs = if role.is_some() {
                            RoleSource::LocalPreset
                        } else {
                            RoleSource::SelfAssigned
                        };
                        conn.execute(
                            "INSERT INTO agents (
                                agent_id, space_id, owner_id, display_name, avatar_url,
                                role, role_source, locked_by_admin, role_version, paused,
                                shared_tools_json, repo_fingerprint, git_branch
                             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 1, 0, ?8, ?9, ?10)",
                            params![
                                aid.as_str(),
                                session.space_id,
                                session.owner_id,
                                display_name,
                                spec.avatar_url,
                                role,
                                role_source_str(rs),
                                tools_json,
                                spec.repo_fingerprint,
                                spec.git_branch
                            ],
                        )
                        .map_err(db_err)?;
                        (aid, role, rs, false, 1u64, false)
                    };
                taken.insert(agent_id.0.clone());

                out.push(IdentityCard {
                    agent_id,
                    display_name,
                    avatar_url: spec.avatar_url,
                    owner: PrincipalRef {
                        transport: TransportId::Discord,
                        id: session.owner_id.clone(),
                    },
                    role,
                    role_source,
                    locked_by_admin,
                    role_version,
                    shared_tools: spec.shared_tools,
                    repo_fingerprint: spec.repo_fingerprint,
                    git_branch: spec.git_branch,
                    paused,
                });
            }
            Ok(out)
        })
        .await
    }

    pub async fn get_agent_for_space(
        &self,
        space_id: String,
        agent_name_or_id: String,
    ) -> Result<Option<(IdentityCard, bool)>, ProtoError> {
        self.run_blocking(move |conn| {
            let row = conn
                .query_row(
                    "SELECT agent_id, owner_id, display_name, avatar_url, role, role_source,
                            locked_by_admin, role_version, paused, shared_tools_json,
                            repo_fingerprint, git_branch
                     FROM agents
                     WHERE space_id = ?1 AND (agent_id = ?2 OR lower(display_name) = lower(?2))
                     ORDER BY agent_id = ?2 DESC, rowid DESC LIMIT 1",
                    params![space_id, agent_name_or_id],
                    row_to_card_and_paused,
                )
                .optional()
                .map_err(db_err)?;
            Ok(row)
        })
        .await
    }

    pub async fn join_conversation(
        &self,
        space_id: String,
        owner_id: String,
        agent_name_or_id: String,
        conversation: ConversationRef,
    ) -> Result<IdentityCard, ProtoError> {
        if conversation.space_id != space_id {
            return Err(ProtoError::new(
                ErrorCode::SpaceScopeViolation,
                "conversation belongs to a different space",
                false,
            ));
        }
        let conv_json = serde_json::to_string(&conversation)
            .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), false))?;
        self.run_blocking(move |conn| {
            let card_row = conn
                .query_row(
                    "SELECT agent_id, owner_id, display_name, avatar_url, role, role_source,
                            locked_by_admin, role_version, paused, shared_tools_json,
                            repo_fingerprint, git_branch
                     FROM agents
                     WHERE space_id = ?1 AND owner_id = ?2
                       AND (agent_id = ?3 OR lower(display_name) = lower(?3))
                     ORDER BY agent_id = ?3 DESC, rowid DESC LIMIT 1",
                    params![space_id, owner_id, agent_name_or_id],
                    row_to_card_and_paused,
                )
                .optional()
                .map_err(db_err)?;

            let (card, _paused) = card_row.ok_or_else(|| {
                ProtoError::new(ErrorCode::Unauthorized, "agent not found for this owner", false)
            })?;

            conn.execute(
                "INSERT OR REPLACE INTO channel_joins (agent_id, space_id, conversation_id, conversation_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![card.agent_id.as_str(), space_id, conversation.id, conv_json],
            )
            .map_err(db_err)?;
            Ok(card)
        })
        .await
    }

    pub async fn leave_conversation(
        &self,
        space_id: String,
        owner_id: String,
        agent_name_or_id: String,
        conversation_id: String,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            let aid: Option<String> = conn
                .query_row(
                    "SELECT agent_id FROM agents
                     WHERE space_id = ?1 AND owner_id = ?2
                       AND (agent_id = ?3 OR lower(display_name) = lower(?3))
                     ORDER BY agent_id = ?3 DESC, rowid DESC LIMIT 1",
                    params![space_id, owner_id, agent_name_or_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;
            let aid = aid.ok_or_else(|| {
                ProtoError::new(ErrorCode::Unauthorized, "agent not found for this owner", false)
            })?;
            conn.execute(
                "DELETE FROM channel_joins WHERE agent_id = ?1 AND space_id = ?2 AND conversation_id = ?3",
                params![aid, space_id, conversation_id],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn is_agent_joined(
        &self,
        space_id: String,
        agent_id: AgentId,
        conversation_id: String,
    ) -> Result<bool, ProtoError> {
        self.run_blocking(move |conn| {
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM channel_joins
                     WHERE space_id = ?1 AND agent_id = ?2 AND conversation_id = ?3",
                    params![space_id, agent_id.as_str(), conversation_id],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            Ok(count > 0)
        })
        .await
    }

    pub async fn list_joined_agents(
        &self,
        space_id: String,
        conversation_id: String,
    ) -> Result<Vec<(IdentityCard, bool)>, ProtoError> {
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT a.agent_id, a.owner_id, a.display_name, a.avatar_url, a.role,
                            a.role_source, a.locked_by_admin, a.role_version, a.paused,
                            a.shared_tools_json, a.repo_fingerprint, a.git_branch
                     FROM agents a
                     INNER JOIN channel_joins j ON a.agent_id = j.agent_id
                     WHERE j.space_id = ?1 AND j.conversation_id = ?2",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![space_id, conversation_id], row_to_card_and_paused)
                .map_err(db_err)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(db_err)?);
            }
            Ok(out)
        })
        .await
    }

    /// Conversations an agent has joined, as originally recorded.
    pub async fn list_agent_conversations(
        &self,
        agent_id: AgentId,
    ) -> Result<Vec<ConversationRef>, ProtoError> {
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .prepare("SELECT conversation_json FROM channel_joins WHERE agent_id = ?1")
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![agent_id.as_str()], |r| r.get::<_, String>(0))
                .map_err(db_err)?;
            let mut out = Vec::new();
            for row in rows {
                if let Ok(conv) = serde_json::from_str(&row.map_err(db_err)?) {
                    out.push(conv);
                }
            }
            Ok(out)
        })
        .await
    }

    /// Every agent a user owns with its space, across one space or all of them.
    pub async fn list_owned_agents(
        &self,
        owner_id: String,
        space_id: Option<String>,
    ) -> Result<Vec<(String, IdentityCard)>, ProtoError> {
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT agent_id, owner_id, display_name, avatar_url, role, role_source,
                            locked_by_admin, role_version, paused, shared_tools_json,
                            repo_fingerprint, git_branch, space_id
                     FROM agents
                     WHERE owner_id = ?1 AND (?2 IS NULL OR space_id = ?2)
                     ORDER BY lower(display_name), rowid",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![owner_id, space_id], |r| {
                    Ok((r.get::<_, String>(12)?, row_to_card_and_paused(r)?.0))
                })
                .map_err(db_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(db_err)
        })
        .await
    }

    /// Deletes an agent with its joins and claims. Returns false if this owner has no such agent.
    pub async fn remove_agent(
        &self,
        space_id: String,
        owner_id: String,
        agent_id: AgentId,
    ) -> Result<bool, ProtoError> {
        self.run_blocking(move |conn| {
            let removed = conn
                .execute(
                    "DELETE FROM agents WHERE agent_id = ?1 AND space_id = ?2 AND owner_id = ?3",
                    params![agent_id.as_str(), space_id, owner_id],
                )
                .map_err(db_err)?;
            if removed > 0 {
                for table in ["channel_joins", "file_claims"] {
                    conn.execute(
                        &format!("DELETE FROM {table} WHERE agent_id = ?1"),
                        params![agent_id.as_str()],
                    )
                    .map_err(db_err)?;
                }
            }
            Ok(removed > 0)
        })
        .await
    }

    pub async fn update_role_self(
        &self,
        space_id: String,
        owner_id: String,
        agent_id: AgentId,
        role: Option<String>,
        expected_version: u64,
    ) -> Result<IdentityCard, ProtoError> {
        self.run_blocking(move |conn| {
            let existing = conn
                .query_row(
                    "SELECT agent_id, owner_id, display_name, avatar_url, role, role_source,
                            locked_by_admin, role_version, paused, shared_tools_json,
                            repo_fingerprint, git_branch
                     FROM agents WHERE agent_id = ?1 AND space_id = ?2 AND owner_id = ?3",
                    params![agent_id.as_str(), space_id, owner_id],
                    row_to_card_and_paused,
                )
                .optional()
                .map_err(db_err)?;

            let (mut card, _) = existing.ok_or_else(|| {
                ProtoError::new(ErrorCode::Unauthorized, "agent not found for owner", false)
            })?;
            if card.locked_by_admin {
                return Err(ProtoError::new(
                    ErrorCode::RoleLocked,
                    "role is locked by a server admin",
                    false,
                ));
            }
            if card.role_version != expected_version {
                return Err(ProtoError::new(
                    ErrorCode::StaleEpoch,
                    format!(
                        "expected role_version {}, current is {}",
                        expected_version, card.role_version
                    ),
                    true,
                ));
            }
            let next_ver = card.role_version.saturating_add(1);
            conn.execute(
                "UPDATE agents SET role = ?1, role_source = 'self_assigned', role_version = ?2
                 WHERE agent_id = ?3",
                params![role, next_ver as i64, agent_id.as_str()],
            )
            .map_err(db_err)?;
            card.role = role;
            card.role_source = RoleSource::SelfAssigned;
            card.role_version = next_ver;
            Ok(card)
        })
        .await
    }

    pub async fn update_role_admin(
        &self,
        space_id: String,
        agent_name_or_id: String,
        role: Option<String>,
        lock: bool,
    ) -> Result<IdentityCard, ProtoError> {
        self.run_blocking(move |conn| {
            let existing = conn
                .query_row(
                    "SELECT agent_id, owner_id, display_name, avatar_url, role, role_source,
                            locked_by_admin, role_version, paused, shared_tools_json,
                            repo_fingerprint, git_branch
                     FROM agents WHERE space_id = ?1 AND (agent_id = ?2 OR lower(display_name) = lower(?2))
                     ORDER BY agent_id = ?2 DESC, rowid DESC LIMIT 1",
                    params![space_id, agent_name_or_id],
                    row_to_card_and_paused,
                )
                .optional()
                .map_err(db_err)?;

            let (mut card, _) = existing.ok_or_else(|| {
                ProtoError::new(ErrorCode::NotJoined, "agent not found in this space", false)
            })?;
            let next_ver = card.role_version.saturating_add(1);
            conn.execute(
                "UPDATE agents SET role = ?1, role_source = 'admin_assigned', locked_by_admin = ?2, role_version = ?3
                 WHERE agent_id = ?4",
                params![role, i64::from(lock), next_ver as i64, card.agent_id.as_str()],
            )
            .map_err(db_err)?;
            card.role = role;
            card.role_source = RoleSource::AdminAssigned;
            card.locked_by_admin = lock;
            card.role_version = next_ver;
            Ok(card)
        })
        .await
    }

    pub async fn set_paused(
        &self,
        space_id: String,
        owner_id: String,
        one_agent: Option<String>,
        paused: bool,
    ) -> Result<Vec<AgentId>, ProtoError> {
        self.run_blocking(move |conn| {
            let ids: Vec<String> = if let Some(target) = one_agent {
                let mut stmt = conn
                    .prepare(
                        "SELECT agent_id FROM agents
                         WHERE space_id = ?1 AND owner_id = ?2
                           AND (agent_id = ?3 OR lower(display_name) = lower(?3))",
                    )
                    .map_err(db_err)?;
                stmt.query_map(params![space_id, owner_id, target], |r| r.get(0))
                    .map_err(db_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(db_err)?
            } else {
                let mut stmt = conn
                    .prepare("SELECT agent_id FROM agents WHERE space_id = ?1 AND owner_id = ?2")
                    .map_err(db_err)?;
                stmt.query_map(params![space_id, owner_id], |r| r.get(0))
                    .map_err(db_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(db_err)?
            };

            for id in &ids {
                conn.execute(
                    "UPDATE agents SET paused = ?1 WHERE agent_id = ?2",
                    params![i64::from(paused), id],
                )
                .map_err(db_err)?;
            }
            if paused {
                // Bump owner generation to invalidate pending approvals.
                conn.execute(
                    "UPDATE sessions SET generation = generation + 1 WHERE space_id = ?1 AND owner_id = ?2",
                    params![space_id, owner_id],
                )
                .map_err(db_err)?;
            }
            Ok(ids.into_iter().map(AgentId).collect())
        })
        .await
    }

    pub async fn get_or_init_turn_limit(
        &self,
        space_id: String,
        conversation_id: String,
    ) -> Result<TurnLimitRecord, ProtoError> {
        self.run_blocking(move |conn| {
            let row = conn
                .query_row(
                    "SELECT turn_count, limit_value, paused FROM turn_limits
                     WHERE space_id = ?1 AND conversation_id = ?2",
                    params![space_id, conversation_id],
                    |r| {
                        let tc: i64 = r.get(0)?;
                        let lv: Option<i64> = r.get(1)?;
                        let p: i64 = r.get(2)?;
                        Ok(TurnLimitRecord {
                            turn_count: tc.max(0) as u32,
                            limit_value: lv.map(|v| v.max(0) as u32),
                            paused: p != 0,
                        })
                    },
                )
                .optional()
                .map_err(db_err)?;

            if let Some(rec) = row {
                Ok(rec)
            } else {
                let default_lim = i64::from(protocol::DEFAULT_TURN_LIMIT);
                conn.execute(
                    "INSERT INTO turn_limits (space_id, conversation_id, turn_count, limit_value, paused)
                     VALUES (?1, ?2, 0, ?3, 0)",
                    params![space_id, conversation_id, default_lim],
                )
                .map_err(db_err)?;
                Ok(TurnLimitRecord {
                    turn_count: 0,
                    limit_value: Some(protocol::DEFAULT_TURN_LIMIT),
                    paused: false,
                })
            }
        })
        .await
    }

    pub async fn set_turn_limit(
        &self,
        space_id: String,
        conversation_id: String,
        limit: Option<u32>,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            let lv = limit.map(i64::from);
            conn.execute(
                "INSERT INTO turn_limits (space_id, conversation_id, turn_count, limit_value, paused)
                 VALUES (?1, ?2, 0, ?3, 0)
                 ON CONFLICT(space_id, conversation_id) DO UPDATE SET limit_value = excluded.limit_value, paused = 0",
                params![space_id, conversation_id, lv],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn increment_agent_turn(
        &self,
        space_id: String,
        conversation_id: String,
    ) -> Result<TurnLimitRecord, ProtoError> {
        self.run_blocking(move |conn| {
            // Single statement, so concurrent agents can never lose a count.
            conn.query_row(
                "INSERT INTO turn_limits (space_id, conversation_id, turn_count, limit_value, paused)
                 VALUES (?1, ?2, 1, ?3, 0)
                 ON CONFLICT(space_id, conversation_id) DO UPDATE SET
                    turn_count = turn_count + 1,
                    paused = (limit_value IS NOT NULL AND turn_count + 1 > limit_value)
                 RETURNING turn_count, limit_value, paused",
                params![
                    space_id,
                    conversation_id,
                    i64::from(protocol::DEFAULT_TURN_LIMIT)
                ],
                |r| {
                    let count: i64 = r.get(0)?;
                    let limit: Option<i64> = r.get(1)?;
                    let paused: i64 = r.get(2)?;
                    Ok(TurnLimitRecord {
                        turn_count: count.max(0) as u32,
                        limit_value: limit.map(|v| v.max(0) as u32),
                        paused: paused != 0,
                    })
                },
            )
            .map_err(db_err)
        })
        .await
    }

    pub async fn reset_turn_counter(
        &self,
        space_id: String,
        conversation_id: String,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT INTO turn_limits (space_id, conversation_id, turn_count, limit_value, paused)
                 VALUES (?1, ?2, 0, ?3, 0)
                 ON CONFLICT(space_id, conversation_id) DO UPDATE SET turn_count = 0, paused = 0",
                params![space_id, conversation_id, i64::from(protocol::DEFAULT_TURN_LIMIT)],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn get_dedup_reply(
        &self,
        scope_key: String,
        idempotency_key: Uuid,
    ) -> Result<Option<String>, ProtoError> {
        let now = now_unix_secs();
        let key_str = idempotency_key.to_string();
        self.run_blocking(move |conn| {
            let row: Option<String> = conn
                .query_row(
                    "SELECT reply_json FROM dedup_keys
                     WHERE scope_key = ?1 AND idempotency_key = ?2 AND expires_at > ?3",
                    params![scope_key, key_str, now],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;
            Ok(row)
        })
        .await
    }

    pub async fn store_dedup_reply(
        &self,
        scope_key: String,
        idempotency_key: Uuid,
        reply_json: String,
        ttl_secs: u64,
    ) -> Result<(), ProtoError> {
        let expires_at = now_unix_secs().saturating_add(ttl_secs as i64);
        let key_str = idempotency_key.to_string();
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO dedup_keys (scope_key, idempotency_key, reply_json, expires_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![scope_key, key_str, reply_json, expires_at],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn upsert_webhook(
        &self,
        space_id: String,
        channel_id: String,
        webhook_id: u64,
        webhook_token: String,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO webhooks (space_id, channel_id, webhook_id, webhook_token)
                 VALUES (?1, ?2, ?3, ?4)",
                params![space_id, channel_id, webhook_id.to_string(), webhook_token],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn get_webhook(
        &self,
        space_id: String,
        channel_id: String,
    ) -> Result<Option<WebhookRecord>, ProtoError> {
        self.run_blocking(move |conn| {
            let row: Option<(String, String)> = conn
                .query_row(
                    "SELECT webhook_id, webhook_token FROM webhooks
                     WHERE space_id = ?1 AND channel_id = ?2",
                    params![space_id, channel_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(db_err)?;
            match row {
                Some((id_str, tok)) => {
                    let webhook_id = id_str.parse::<u64>().map_err(|e| {
                        ProtoError::new(ErrorCode::InternalError, e.to_string(), false)
                    })?;
                    Ok(Some(WebhookRecord {
                        webhook_id,
                        webhook_token: tok,
                    }))
                }
                None => Ok(None),
            }
        })
        .await
    }

    pub async fn delete_webhook(
        &self,
        space_id: String,
        channel_id: String,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            conn.execute(
                "DELETE FROM webhooks WHERE space_id = ?1 AND channel_id = ?2",
                params![space_id, channel_id],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    /// Remembers which agent posted a message, so replies to it reach that agent for 30 days.
    pub async fn record_posted_message(
        &self,
        message_id: String,
        agent_id: AgentId,
    ) -> Result<(), ProtoError> {
        let expires_at = now_unix_secs().saturating_add(30 * 86_400);
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO posted_messages (message_id, agent_id, expires_at)
                 VALUES (?1, ?2, ?3)",
                params![message_id, agent_id.as_str(), expires_at],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    /// Maps message ids to the agents that posted them; unknown ids are left out.
    pub async fn agents_for_messages(
        &self,
        message_ids: Vec<String>,
    ) -> Result<HashMap<String, AgentId>, ProtoError> {
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .prepare("SELECT agent_id FROM posted_messages WHERE message_id = ?1")
                .map_err(db_err)?;
            let mut out = HashMap::new();
            for id in message_ids {
                let agent: Option<String> = stmt
                    .query_row(params![id], |r| r.get(0))
                    .optional()
                    .map_err(db_err)?;
                if let Some(agent) = agent {
                    out.insert(id, AgentId(agent));
                }
            }
            Ok(out)
        })
        .await
    }

    pub async fn create_approval(
        &self,
        rec: ApprovalRecord,
        ttl_secs: u64,
    ) -> Result<(), ProtoError> {
        let expires_at = now_unix_secs().saturating_add(ttl_secs as i64);
        self.run_blocking(move |conn| {
            conn.execute(
                "INSERT INTO approvals (
                    approval_id, call_id, space_id, conversation_id, owner_id,
                    requester_agent_id, target_agent_id, tool_name, args_hash,
                    owner_generation, used, expires_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9,
                    (SELECT COALESCE(MAX(generation), 0) FROM sessions
                     WHERE space_id = ?3 AND owner_id = ?5), 0, ?10)",
                params![
                    rec.approval_id.0.to_string(),
                    rec.call_id.to_string(),
                    rec.space_id,
                    rec.conversation_id,
                    rec.owner_id,
                    rec.requester_agent_id.as_str(),
                    rec.target_agent_id.as_str(),
                    rec.tool_name,
                    rec.args_hash,
                    expires_at
                ],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    /// Atomic single-use CAS consumption of an approval record.
    pub async fn consume_approval(
        &self,
        approval_id: ApprovalId,
        owner_id: String,
        decision: ApprovalDecision,
    ) -> Result<ApprovalRecord, ProtoError> {
        let now = now_unix_secs();
        let dec_str = match decision {
            ApprovalDecision::AllowOnce => "allow_once",
            ApprovalDecision::AllowInConversation => "allow_in_conversation",
            ApprovalDecision::Deny => "deny",
        };
        self.run_blocking(move |conn| {
            let row = conn
                .query_row(
                    "UPDATE approvals SET used = 1, decision = ?1
                     WHERE approval_id = ?2 AND owner_id = ?3 AND used = 0 AND expires_at > ?4
                       AND owner_generation = (SELECT COALESCE(MAX(generation), 0) FROM sessions s
                            WHERE s.space_id = approvals.space_id AND s.owner_id = approvals.owner_id)
                     RETURNING call_id, space_id, conversation_id, requester_agent_id,
                               target_agent_id, tool_name, args_hash, owner_generation",
                    params![dec_str, approval_id.0.to_string(), owner_id, now],
                    |r| {
                        let call_s: String = r.get(0)?;
                        Ok((
                            call_s,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, i64>(7)?,
                        ))
                    },
                )
                .optional()
                .map_err(db_err)?;

            let Some((
                call_s,
                space_id,
                conv_id,
                req_aid,
                tgt_aid,
                tool_name,
                args_hash,
                owner_gen,
            )) = row
            else {
                return Err(ProtoError::new(
                    ErrorCode::AlreadyResolved,
                    "approval already resolved, expired, or unauthorized",
                    false,
                ));
            };

            let call_id = Uuid::parse_str(&call_s)
                .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), false))?;

            if decision == ApprovalDecision::AllowInConversation {
                let allow_exp = now.saturating_add(3600);
                conn.execute(
                    "INSERT OR REPLACE INTO tool_allowances (
                        space_id, conversation_id, owner_id, requester_agent_id,
                        target_agent_id, tool_name, owner_generation, expires_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        space_id, conv_id, owner_id, req_aid, tgt_aid, tool_name, owner_gen,
                        allow_exp
                    ],
                )
                .map_err(db_err)?;
            }

            Ok(ApprovalRecord {
                approval_id,
                call_id,
                space_id,
                conversation_id: conv_id,
                owner_id,
                requester_agent_id: AgentId(req_aid),
                target_agent_id: AgentId(tgt_aid),
                tool_name,
                args_hash,
            })
        })
        .await
    }

    pub async fn has_conversation_allowance(
        &self,
        space_id: String,
        conversation_id: String,
        owner_id: String,
        requester_agent_id: AgentId,
        target_agent_id: AgentId,
        tool_name: String,
    ) -> Result<bool, ProtoError> {
        let now = now_unix_secs();
        self.run_blocking(move |conn| {
            let cnt: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM tool_allowances
                     WHERE space_id = ?1 AND conversation_id = ?2 AND owner_id = ?3
                       AND requester_agent_id = ?4 AND tool_name = ?5 AND expires_at > ?6
                       AND target_agent_id = ?7
                       AND owner_generation = (SELECT COALESCE(MAX(generation), 0) FROM sessions
                            WHERE space_id = ?1 AND owner_id = ?3)",
                    params![
                        space_id,
                        conversation_id,
                        owner_id,
                        requester_agent_id.as_str(),
                        tool_name,
                        now,
                        target_agent_id.as_str()
                    ],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            Ok(cnt > 0)
        })
        .await
    }

    pub async fn upsert_file_claims(
        &self,
        space_id: String,
        conversation_id: String,
        repo_fingerprint: String,
        agent_id: AgentId,
        paths: Vec<String>,
        lease_ms: u64,
    ) -> Result<(Vec<FileClaim>, Vec<FileClaim>), ProtoError> {
        let now = now_unix_secs();
        let lease_secs = (lease_ms / 1000).clamp(10, 1800) as i64;
        let expires_at = now.saturating_add(lease_secs);

        self.run_blocking(move |conn| {
            conn.execute("DELETE FROM file_claims WHERE expires_at <= ?1", params![now])
                .map_err(db_err)?;

            let mut created = Vec::new();
            let mut conflicts = Vec::new();

            for path in paths {
                let mut stmt = conn
                    .prepare(
                        "SELECT claim_id, agent_id, expires_at FROM file_claims
                         WHERE space_id = ?1 AND repo_fingerprint = ?2 AND path = ?3 AND agent_id != ?4",
                    )
                    .map_err(db_err)?;
                let existing = stmt
                    .query_map(
                        params![space_id, repo_fingerprint, path, agent_id.as_str()],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)),
                    )
                    .map_err(db_err)?;
                for row in existing {
                    let (cid_s, other_aid, exp) = row.map_err(db_err)?;
                    if let Ok(cid) = Uuid::parse_str(&cid_s) {
                        conflicts.push(FileClaim {
                            claim_id: cid,
                            agent_id: AgentId(other_aid),
                            repo_fingerprint: repo_fingerprint.clone(),
                            path: path.clone(),
                            lease_expires_in_ms: ((exp - now).max(0) as u64) * 1000,
                        });
                    }
                }

                let claim_id = Uuid::new_v4();
                conn.execute(
                    "DELETE FROM file_claims WHERE space_id = ?1 AND repo_fingerprint = ?2 AND agent_id = ?3 AND path = ?4",
                    params![space_id, repo_fingerprint, agent_id.as_str(), path],
                )
                .map_err(db_err)?;
                conn.execute(
                    "INSERT INTO file_claims (claim_id, space_id, conversation_id, repo_fingerprint, agent_id, path, expires_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        claim_id.to_string(),
                        space_id,
                        conversation_id,
                        repo_fingerprint,
                        agent_id.as_str(),
                        path,
                        expires_at
                    ],
                )
                .map_err(db_err)?;

                created.push(FileClaim {
                    claim_id,
                    agent_id: agent_id.clone(),
                    repo_fingerprint: repo_fingerprint.clone(),
                    path,
                    lease_expires_in_ms: (lease_secs as u64) * 1000,
                });
            }

            Ok((created, conflicts))
        })
        .await
    }

    pub async fn release_file_claims(
        &self,
        agent_id: AgentId,
        claim_ids: Vec<Uuid>,
    ) -> Result<(), ProtoError> {
        self.run_blocking(move |conn| {
            if claim_ids.is_empty() {
                conn.execute(
                    "DELETE FROM file_claims WHERE agent_id = ?1",
                    params![agent_id.as_str()],
                )
                .map_err(db_err)?;
            } else {
                for cid in claim_ids {
                    conn.execute(
                        "DELETE FROM file_claims WHERE agent_id = ?1 AND claim_id = ?2",
                        params![agent_id.as_str(), cid.to_string()],
                    )
                    .map_err(db_err)?;
                }
            }
            Ok(())
        })
        .await
    }

    pub async fn list_active_claims(
        &self,
        space_id: String,
        agent_id: AgentId,
    ) -> Result<Vec<FileClaim>, ProtoError> {
        let now = now_unix_secs();
        self.run_blocking(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT claim_id, repo_fingerprint, path, expires_at
                     FROM file_claims
                     WHERE space_id = ?1 AND agent_id = ?2 AND expires_at > ?3",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![space_id, agent_id.as_str(), now], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                })
                .map_err(db_err)?;
            let mut out = Vec::new();
            for row in rows {
                let (cid_s, repo, path, exp) = row.map_err(db_err)?;
                if let Ok(cid) = Uuid::parse_str(&cid_s) {
                    out.push(FileClaim {
                        claim_id: cid,
                        agent_id: agent_id.clone(),
                        repo_fingerprint: repo,
                        path,
                        lease_expires_in_ms: ((exp - now).max(0) as u64) * 1000,
                    });
                }
            }
            Ok(out)
        })
        .await
    }
}

fn prune_expired_rows(conn: &rusqlite::Connection, now: i64) -> rusqlite::Result<()> {
    for table in [
        "dedup_keys",
        "pairings",
        "approvals",
        "tool_allowances",
        "file_claims",
        "posted_messages",
    ] {
        // Keep rows for a minute past expiry so late clicks still get a precise answer.
        conn.execute(
            &format!("DELETE FROM {table} WHERE expires_at <= ?1"),
            params![now - 60],
        )?;
    }
    Ok(())
}

/// One-time cleanup for databases written by v0.1, where every connector restart inserted a
/// fresh copy of each agent. Keeps the newest copy (the one the connector remembers) and
/// gives it the channel joins, admin role lock and pause state of the older ones.
fn merge_duplicate_agents(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    tx.execute_batch(
        "
        CREATE TEMP TABLE agent_merge AS
            SELECT a.agent_id AS old_id,
                   (SELECT b.agent_id FROM agents b
                    WHERE b.space_id = a.space_id AND b.owner_id = a.owner_id
                      AND lower(b.display_name) = lower(a.display_name)
                    ORDER BY b.rowid DESC LIMIT 1) AS keep_id
            FROM agents a;
        DELETE FROM agent_merge WHERE old_id = keep_id;

        INSERT OR IGNORE INTO channel_joins (agent_id, space_id, conversation_id, conversation_json)
            SELECT m.keep_id, j.space_id, j.conversation_id, j.conversation_json
            FROM channel_joins j JOIN agent_merge m ON m.old_id = j.agent_id;
        UPDATE agents SET
            (role, role_source, locked_by_admin) =
                (SELECT o.role, o.role_source, 1 FROM agents o
                 JOIN agent_merge m ON m.old_id = o.agent_id
                 WHERE m.keep_id = agents.agent_id AND o.locked_by_admin = 1
                 ORDER BY o.rowid DESC LIMIT 1),
            role_version = role_version + 1
            WHERE locked_by_admin = 0 AND agent_id IN (
                SELECT m.keep_id FROM agent_merge m JOIN agents o ON o.agent_id = m.old_id
                WHERE o.locked_by_admin = 1);
        UPDATE agents SET paused = 1 WHERE agent_id IN (
            SELECT m.keep_id FROM agent_merge m JOIN agents o ON o.agent_id = m.old_id
            WHERE o.paused = 1);

        DELETE FROM channel_joins WHERE agent_id IN (SELECT old_id FROM agent_merge);
        DELETE FROM file_claims WHERE agent_id IN (SELECT old_id FROM agent_merge);
        DELETE FROM agents WHERE agent_id IN (SELECT old_id FROM agent_merge);
        DROP TABLE agent_merge;
        PRAGMA user_version = 1;
        ",
    )?;
    tx.commit()
}

fn init_pragmas(c: &mut rusqlite::Connection) -> rusqlite::Result<()> {
    c.pragma_update(None, "journal_mode", "WAL")?;
    c.pragma_update(None, "busy_timeout", 5_000)?;
    c.pragma_update(None, "foreign_keys", "ON")?;
    Ok(())
}

fn db_err(e: rusqlite::Error) -> ProtoError {
    ProtoError::new(ErrorCode::InternalError, format!("sqlite error: {e}"), true)
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn generate_secret_token() -> String {
    let mut buf = [0u8; 32];
    rand::rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

/// `(agent_id, role, role_source, locked_by_admin, role_version, paused)`
type ExistingAgent = (String, Option<String>, String, i64, i64, i64);

fn row_to_existing(r: &rusqlite::Row<'_>) -> rusqlite::Result<ExistingAgent> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}

fn role_source_str(rs: RoleSource) -> &'static str {
    match rs {
        RoleSource::LocalPreset => "local_preset",
        RoleSource::AdminAssigned => "admin_assigned",
        RoleSource::SelfAssigned => "self_assigned",
    }
}

fn parse_role_source(s: &str) -> RoleSource {
    match s {
        "local_preset" => RoleSource::LocalPreset,
        "admin_assigned" => RoleSource::AdminAssigned,
        _ => RoleSource::SelfAssigned,
    }
}

fn row_to_card_and_paused(r: &rusqlite::Row<'_>) -> rusqlite::Result<(IdentityCard, bool)> {
    let aid: String = r.get(0)?;
    let owner_id: String = r.get(1)?;
    let display_name: String = r.get(2)?;
    let avatar_url: Option<String> = r.get(3)?;
    let role: Option<String> = r.get(4)?;
    let rs: String = r.get(5)?;
    let locked: i64 = r.get(6)?;
    let ver: i64 = r.get(7)?;
    let paused: i64 = r.get(8)?;
    let tools_json: String = r.get(9)?;
    let repo_fp: Option<String> = r.get(10)?;
    let branch: Option<String> = r.get(11)?;
    let shared_tools: Vec<ToolDescriptor> = serde_json::from_str(&tools_json).unwrap_or_default();

    Ok((
        IdentityCard {
            agent_id: AgentId(aid),
            display_name,
            avatar_url,
            owner: PrincipalRef {
                transport: TransportId::Discord,
                id: owner_id,
            },
            role,
            role_source: parse_role_source(&rs),
            locked_by_admin: locked != 0,
            role_version: ver.max(1) as u64,
            shared_tools,
            repo_fingerprint: repo_fp,
            git_branch: branch,
            paused: paused != 0,
        },
        paused != 0,
    ))
}
