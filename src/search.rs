//! Decoupled asynchronous hybrid search engine over `SlabFsCore`.
//!
//! Tails `SlateDB`'s WAL mutation changelog (`read_wal_since`) strictly off the
//! foreground write path:
//! - Filters out generated/dependency trees (`node_modules/`, `target/`, `.git/`).
//! - Indexes lexical terms in `Tantivy` (BM25 with code-aware tokenization).
//! - Chunks Rust and JS/TS source files by AST nodes (`tree-sitter`) and caches
//!   embeddings by `BLAKE3` chunk hash so unchanged functions across copies or
//!   branches are never re-embedded.
//! - Merges BM25 + cosine vector results via Reciprocal Rank Fusion (`RRF`).

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{Field, STORED, STRING, Schema, TEXT, TextFieldIndexing, TextOptions, Value};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, Term, doc};
use tracing::warn;

use crate::fs_core::SlabFsCore;
use crate::meta::{MetaError, MutationKind};
use crate::slab::ChunkHash;

const VECTOR_DIM: usize = 128;
const RRF_K: f32 = 60.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    pub ino: u64,
    pub path: String,
    pub rrf_score: f32,
    pub bm25_rank: Option<usize>,
    pub vec_rank: Option<usize>,
    pub matched_symbol: Option<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct IndexerStatsSnapshot {
    pub wal_cursor: u64,
    pub files_indexed: u64,
    pub files_skipped_excluded: u64,
    pub files_skipped_unchanged: u64,
    pub files_deleted: u64,
    pub ast_chunks_created: u64,
    pub embedding_dedup_hits: u64,
}

#[derive(Debug, Clone)]
struct CodeChunk {
    kind: String,
    text: String,
    hash: ChunkHash,
}

/// Returns true if a workspace path belongs to generated/dependency trees that
/// should be excluded from live search indexing.
pub fn is_excluded_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    for seg in lower.split('/') {
        if matches!(
            seg,
            "node_modules" | "target" | ".git" | "dist" | "build" | ".next" | "__pycache__"
        ) {
            return true;
        }
    }
    lower.ends_with(".lock")
        || lower.ends_with(".bin")
        || lower.ends_with(".o")
        || lower.ends_with(".a")
        || lower.ends_with(".wasm")
}

/// Extract AST-aware code chunks via `tree-sitter` for `.rs` and `.js`/`.ts`,
/// falling back to paragraph/line chunks for other text files.
fn chunk_source_ast(path: &str, text: &str) -> Vec<CodeChunk> {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    let mut chunks = Vec::new();
    if ext == "rs" {
        extract_ts_chunks(
            text,
            tree_sitter_rust::LANGUAGE.into(),
            &[
                "function_item",
                "struct_item",
                "enum_item",
                "trait_item",
                "impl_item",
            ],
            &mut chunks,
        );
    } else if matches!(ext.as_str(), "js" | "jsx" | "mjs" | "ts" | "tsx") {
        extract_ts_chunks(
            text,
            tree_sitter_javascript::LANGUAGE.into(),
            &[
                "function_declaration",
                "class_declaration",
                "method_definition",
                "lexical_declaration",
            ],
            &mut chunks,
        );
    }

    if chunks.is_empty() && !text.trim().is_empty() {
        // Fallback: split by blank lines into bounded blocks
        for block in text.split("\n\n") {
            let trimmed = block.trim();
            if trimmed.len() >= 12 {
                let hash = *blake3::hash(trimmed.as_bytes()).as_bytes();
                chunks.push(CodeChunk {
                    kind: "block".to_string(),
                    text: trimmed.to_string(),
                    hash,
                });
            }
        }
        if chunks.is_empty() {
            let hash = *blake3::hash(text.as_bytes()).as_bytes();
            chunks.push(CodeChunk {
                kind: "file".to_string(),
                text: text.to_string(),
                hash,
            });
        }
    }
    chunks
}

fn extract_ts_chunks(
    source: &str,
    lang: tree_sitter::Language,
    node_kinds: &[&str],
    out: &mut Vec<CodeChunk>,
) {
    let mut parser = tree_sitter::Parser::new();
    if let Err(e) = parser.set_language(&lang) {
        warn!(error = %e, "tree-sitter set_language failed; falling back to block chunking");
        return;
    }
    let Some(tree) = parser.parse(source, None) else {
        warn!("tree-sitter parse returned None; falling back to block chunking");
        return;
    };
    let bytes = source.as_bytes();
    let mut stack = vec![tree.root_node()];
    while let Some(node) = stack.pop() {
        let kind = node.kind();
        if node_kinds.contains(&kind) {
            if let Ok(slice) = node.utf8_text(bytes) {
                let trimmed = slice.trim();
                if !trimmed.is_empty() {
                    let hash = *blake3::hash(trimmed.as_bytes()).as_bytes();
                    out.push(CodeChunk {
                        kind: kind.to_string(),
                        text: trimmed.to_string(),
                        hash,
                    });
                }
            }
            continue;
        }
        let mut cursor = node.walk();
        for child in node.children(&mut cursor) {
            stack.push(child);
        }
    }
}

/// Deterministic, zero-API local embedding (signed feature hashing over
/// identifier tokens + character trigrams, L2-normalized to `VECTOR_DIM`).
fn embed_text_local(text: &str) -> [f32; VECTOR_DIM] {
    let mut vec = [0.0f32; VECTOR_DIM];
    let lower = text.to_ascii_lowercase();

    // 1. Code-aware identifier & word tokens (split camelCase / snake_case / non-alnum)
    for tok in lower.split(|c: char| !c.is_alphanumeric()) {
        if tok.len() < 2 {
            continue;
        }
        add_hashed_feature(&mut vec, tok.as_bytes(), 2.0);
        // Also add character trigrams for substring / partial-identifier recall
        let tb = tok.as_bytes();
        if tb.len() >= 3 {
            for win in tb.windows(3) {
                add_hashed_feature(&mut vec, win, 0.5);
            }
        }
    }

    let norm: f32 = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 1e-6 {
        for v in &mut vec {
            *v /= norm;
        }
    }
    vec
}

fn add_hashed_feature(vec: &mut [f32; VECTOR_DIM], feat: &[u8], weight: f32) {
    let h = blake3::hash(feat);
    let b = h.as_bytes();
    let idx = (u16::from_le_bytes([b[0], b[1]]) as usize) % VECTOR_DIM;
    let sign = if (b[2] & 1) == 0 { 1.0 } else { -1.0 };
    vec[idx] += sign * weight;
}

fn dot(a: &[f32; VECTOR_DIM], b: &[f32; VECTOR_DIM]) -> f32 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

struct VectorEntry {
    path: String,
    symbol_kind: String,
    chunk_hash: ChunkHash,
}

struct VectorState {
    /// Content-addressed embedding cache: identical AST chunks share one vector.
    embeddings: HashMap<ChunkHash, [f32; VECTOR_DIM]>,
    /// Active chunks per inode (removed cleanly on delete/update).
    by_ino: HashMap<u64, Vec<VectorEntry>>,
    /// Last indexed file-level BLAKE3 hash per inode.
    indexed_file_hashes: HashMap<u64, ChunkHash>,
}

pub struct HybridSearchEngine {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    f_ino: Field,
    f_path: Field,
    f_body: Field,
    vec_state: Mutex<VectorState>,
    wal_cursor: AtomicU64,
    files_indexed: AtomicU64,
    files_skipped_excluded: AtomicU64,
    files_skipped_unchanged: AtomicU64,
    files_deleted: AtomicU64,
    ast_chunks_created: AtomicU64,
    embedding_dedup_hits: AtomicU64,
}

impl HybridSearchEngine {
    pub fn open_in_dir(index_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(index_dir)?;
        let mut schema_builder = Schema::builder();
        let f_ino = schema_builder.add_text_field("ino", STRING | STORED);
        let f_path = schema_builder.add_text_field("path", TEXT | STORED);

        let code_indexing = TextFieldIndexing::default()
            .set_tokenizer("code_tok")
            .set_index_option(tantivy::schema::IndexRecordOption::WithFreqsAndPositions);
        let body_opts = TextOptions::default().set_indexing_options(code_indexing);
        let f_body = schema_builder.add_text_field("body", body_opts);

        let schema = schema_builder.build();
        let index = Index::open_or_create(
            tantivy::directory::MmapDirectory::open(index_dir)?,
            schema,
        )
        .context("open Tantivy index")?;

        let analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(LowerCaser)
            .build();
        index.tokenizers().register("code_tok", analyzer);

        let writer = index.writer(32 * 1024 * 1024)?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;

        Ok(Self {
            index,
            reader,
            writer: Mutex::new(writer),
            f_ino,
            f_path,
            f_body,
            vec_state: Mutex::new(VectorState {
                embeddings: HashMap::new(),
                by_ino: HashMap::new(),
                indexed_file_hashes: HashMap::new(),
            }),
            wal_cursor: AtomicU64::new(0),
            files_indexed: AtomicU64::new(0),
            files_skipped_excluded: AtomicU64::new(0),
            files_skipped_unchanged: AtomicU64::new(0),
            files_deleted: AtomicU64::new(0),
            ast_chunks_created: AtomicU64::new(0),
            embedding_dedup_hits: AtomicU64::new(0),
        })
    }

    pub fn stats(&self) -> IndexerStatsSnapshot {
        IndexerStatsSnapshot {
            wal_cursor: self.wal_cursor.load(Ordering::Relaxed),
            files_indexed: self.files_indexed.load(Ordering::Relaxed),
            files_skipped_excluded: self.files_skipped_excluded.load(Ordering::Relaxed),
            files_skipped_unchanged: self.files_skipped_unchanged.load(Ordering::Relaxed),
            files_deleted: self.files_deleted.load(Ordering::Relaxed),
            ast_chunks_created: self.ast_chunks_created.load(Ordering::Relaxed),
            embedding_dedup_hits: self.embedding_dedup_hits.load(Ordering::Relaxed),
        }
    }

    /// Consume up to `batch_limit` pending WAL mutations from `SlabFsCore` and
    /// update Tantivy + AST vector indexes asynchronously.
    pub async fn sync_wal_once(&self, fs: &SlabFsCore, batch_limit: usize) -> Result<usize> {
        let cursor = self.wal_cursor.load(Ordering::SeqCst);
        let events = fs.tail_wal(cursor, batch_limit).await?;
        if events.is_empty() {
            return Ok(0);
        }

        let mut max_seq = cursor;
        let mut dirty = false;

        for ev in &events {
            max_seq = max_seq.max(ev.seq);
            match ev.kind {
                MutationKind::DeleteFile => {
                    self.remove_inode(ev.ino);
                    self.files_deleted.fetch_add(1, Ordering::Relaxed);
                    dirty = true;
                }
                MutationKind::PutFile | MutationKind::Rename => {
                    if is_excluded_path(&ev.path) {
                        if ev.kind == MutationKind::Rename {
                            self.remove_inode(ev.ino);
                            dirty = true;
                        }
                        self.files_skipped_excluded.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    if let Some(ch) = ev.content_hash {
                        let unchanged = self
                            .vec_state
                            .lock()
                            .unwrap()
                            .indexed_file_hashes
                            .get(&ev.ino)
                            == Some(&ch);
                        if unchanged && ev.kind == MutationKind::PutFile {
                            self.files_skipped_unchanged.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                    }
                    let bytes = match fs.read_inode(ev.ino, 0, ev.size as usize).await {
                        Ok(b) => b,
                        Err(MetaError::NotFound | MetaError::IsADirectory) => continue,
                        Err(e) => {
                            warn!(ino = ev.ino, path = %ev.path, error = %e, "failed to read inode during WAL sync");
                            continue;
                        }
                    };
                    let Ok(text) = std::str::from_utf8(&bytes) else {
                        continue; // skip binary files
                    };
                    self.upsert_file(ev.ino, &ev.path, text, ev.content_hash)?;
                    self.files_indexed.fetch_add(1, Ordering::Relaxed);
                    dirty = true;
                }
                MutationKind::Mkdir | MutationKind::Rmdir => {}
            }
        }

        if dirty {
            self.writer.lock().unwrap().commit()?;
            self.reader.reload()?;
        }
        self.wal_cursor.store(max_seq, Ordering::SeqCst);
        Ok(events.len())
    }

    fn remove_inode(&self, ino: u64) {
        let ino_str = ino.to_string();
        let term = Term::from_field_text(self.f_ino, &ino_str);
        self.writer.lock().unwrap().delete_term(term);
        let mut vs = self.vec_state.lock().unwrap();
        vs.by_ino.remove(&ino);
        vs.indexed_file_hashes.remove(&ino);
    }

    fn upsert_file(
        &self,
        ino: u64,
        path: &str,
        text: &str,
        content_hash: Option<ChunkHash>,
    ) -> Result<()> {
        let ino_str = ino.to_string();
        {
            let w = self.writer.lock().unwrap();
            w.delete_term(Term::from_field_text(self.f_ino, &ino_str));
            w.add_document(doc!(
                self.f_ino => ino_str,
                self.f_path => path,
                self.f_body => text,
            ))?;
        }

        let chunks = chunk_source_ast(path, text);
        let mut vs = self.vec_state.lock().unwrap();
        let mut entries = Vec::with_capacity(chunks.len());
        for c in chunks {
            if let Entry::Vacant(e) = vs.embeddings.entry(c.hash) {
                e.insert(embed_text_local(&c.text));
            } else {
                self.embedding_dedup_hits.fetch_add(1, Ordering::Relaxed);
            }
            self.ast_chunks_created.fetch_add(1, Ordering::Relaxed);
            entries.push(VectorEntry {
                path: path.to_string(),
                symbol_kind: c.kind,
                chunk_hash: c.hash,
            });
        }
        vs.by_ino.insert(ino, entries);
        if let Some(ch) = content_hash {
            vs.indexed_file_hashes.insert(ino, ch);
        }
        Ok(())
    }

    /// Hybrid BM25 (Tantivy) + AST Vector search fused via Reciprocal Rank Fusion (`RRF`).
    pub fn search_hybrid(&self, query_str: &str, top_k: usize) -> Result<Vec<SearchHit>> {
        let searcher = self.reader.searcher();
        let parser = QueryParser::for_index(&self.index, vec![self.f_path, self.f_body]);
        let bm25_ranks: HashMap<u64, (usize, String)> = match parser.parse_query(query_str) {
            Ok(query) => {
                let top = searcher.search(&query, &TopDocs::with_limit(top_k * 3).order_by_score())?;
                let mut m = HashMap::new();
                for (rank, (_score, addr)) in top.into_iter().enumerate() {
                    let retrieved: tantivy::TantivyDocument = searcher.doc(addr)?;
                    let ino = retrieved
                        .get_first(self.f_ino)
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    let path = retrieved
                        .get_first(self.f_path)
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    m.entry(ino).or_insert((rank + 1, path));
                }
                m
            }
            Err(e) => {
                warn!(error = %e, "Tantivy query parse failed; using vector-only fallback");
                HashMap::new()
            }
        };

        let q_emb = embed_text_local(query_str);
        let vec_ranked: Vec<(u64, String, String, f32)> = {
            let vs = self.vec_state.lock().unwrap();
            let mut best_per_ino: HashMap<u64, (String, String, f32)> = HashMap::new();
            for (ino, entries) in &vs.by_ino {
                for e in entries {
                    if let Some(emb) = vs.embeddings.get(&e.chunk_hash) {
                        let sim = dot(&q_emb, emb);
                        if sim > 0.05 {
                            best_per_ino
                                .entry(*ino)
                                .and_modify(|cur| {
                                    if sim > cur.2 {
                                        *cur = (e.path.clone(), e.symbol_kind.clone(), sim);
                                    }
                                })
                                .or_insert((e.path.clone(), e.symbol_kind.clone(), sim));
                        }
                    }
                }
            }
            let mut v: Vec<_> = best_per_ino
                .into_iter()
                .map(|(ino, (p, k, s))| (ino, p, k, s))
                .collect();
            v.sort_by(|a, b| b.3.partial_cmp(&a.3).unwrap_or(std::cmp::Ordering::Equal));
            v.truncate(top_k * 3);
            v
        };

        let mut vec_ranks: HashMap<u64, (usize, String, String)> = HashMap::new();
        for (rank, (ino, path, kind, _)) in vec_ranked.into_iter().enumerate() {
            vec_ranks.insert(ino, (rank + 1, path, kind));
        }

        let all_inos: HashSet<u64> = bm25_ranks
            .keys()
            .chain(vec_ranks.keys())
            .copied()
            .collect();

        let mut hits: Vec<SearchHit> = all_inos
            .into_iter()
            .map(|ino| {
                let bm = bm25_ranks.get(&ino);
                let vc = vec_ranks.get(&ino);
                let mut rrf = 0.0f32;
                if let Some((r, _)) = bm {
                    rrf += 1.0 / (RRF_K + *r as f32);
                }
                if let Some((r, _, _)) = vc {
                    rrf += 1.0 / (RRF_K + *r as f32);
                }
                let path = bm
                    .map(|(_, p)| p.clone())
                    .or_else(|| vc.map(|(_, p, _)| p.clone()))
                    .unwrap_or_default();
                SearchHit {
                    ino,
                    path,
                    rrf_score: rrf,
                    bm25_rank: bm.map(|(r, _)| *r),
                    vec_rank: vc.map(|(r, _, _)| *r),
                    matched_symbol: vc.map(|(_, _, k)| k.clone()),
                }
            })
            .collect();

        hits.sort_by(|a, b| {
            b.rrf_score
                .partial_cmp(&a.rrf_score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        hits.truncate(top_k);
        Ok(hits)
    }
}
