//! POLY_BOOK_CHECK (`specs/polymarket/POLY_BOOK_CHECK_SPEC.md`, BC§4): the feed checks its own
//! books.
//!
//! Every `price_change` entry carries the venue's `best_bid` and `best_ask` **after the whole
//! batch** (every entry with one venue `timestamp`). At the end of a batch the feed compares our
//! top of book with them, and it also flags a crossed book. A disagreement that lasts
//! [`WRONG_AFTER_MS`] marks the token wrong, and the token's socket asks Polymarket for a fresh
//! `book` of that one token. A fresh book clears the mark.
//!
//! This module holds the pure rules ([`judge`], [`venue_top`], [`resync_frames`]), the per-token
//! state ([`BookCheck`]), one socket's resync budget ([`SocketBudget`]), the crate-wide counters
//! and the log lines. It holds no socket and no tokio lock. No method reads the clock: every one
//! takes `now_ms`.

use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

/// D-L: two prices are one price when they differ by less than half the finest tick.
pub const PRICE_EQ: f64 = 0.000_05;

/// P-3: a batch with no new entry for this long is complete; the capture's longest split was 65 ms.
pub const BATCH_QUIET_MS: u64 = 100;
/// P-3: how often each socket runs the check of its busy tokens.
pub const CHECK_TICK_MS: u64 = 100;
/// D-J: how long a batch-level mismatch, or a crossed book, must last before the slot goes stale.
pub const WRONG_AFTER_MS: u64 = 1_000;
/// D-N: at most one resync per this long per token.
pub const RESYNC_MIN_GAP_MS: u64 = 30_000;
/// P-8: how long a resync waits for its fresh book before the socket reconnects.
pub const RESYNC_TIMEOUT_MS: u64 = 5_000;
/// D-N: at most this many per-token resyncs in any 60 s per socket; past it, reconnect.
pub const SOCKET_RESYNCS_PER_MIN: usize = 10;
/// D-N: at most one reconnect for the check per this long per socket.
pub const SOCKET_RECONNECT_GAP_MS: u64 = 60_000;
/// D-N: a token that becomes wrong this many times in [`HOLD_WINDOW_MS`] is held.
pub const HOLD_AFTER: usize = 3;
/// D-N: the window [`HOLD_AFTER`] counts in.
pub const HOLD_WINDOW_MS: u64 = 600_000;
/// D-N: a held token's resyncs back off: 1, 5, 15, then every 60 min.
pub const HOLD_BACKOFF_MS: [u64; 4] = [60_000, 300_000, 900_000, 3_600_000];
/// D-E, from P0 (`handoff/poly_book_check/probe/result.md`): a per-token resubscribe gives a fresh
/// `book` (10 of 10 with unsubscribe first, 15–77 ms).
pub const PER_TOKEN_RESYNC: bool = true;
/// D-E, from P0: a `subscribe` alone on a token already subscribed gets `NO NEW ASSETS` and no
/// book, so the resync unsubscribes first.
pub const UNSUBSCRIBE_FIRST: bool = true;
/// D-E, from P0: `custom_feature_enabled` is per socket and every operation frame resets it, so
/// the resync's subscribe frame carries it when the socket's subscribe did.
pub const CUSTOM_IN_OPERATION: bool = true;

/// The log file of the check's lines: `logs/Poly_Book_Check_<date>.log` (BC§4.9). The tests keep
/// the lines in memory instead.
#[cfg_attr(test, allow(dead_code))]
pub(crate) const CHECK_LOG: &str = "Poly_Book_Check";

/// A top of book: (best bid, best ask). `None` = that side is empty.
pub type Top = (Option<f64>, Option<f64>);

/// D-L: a strict number from a JSON string or number. `None` for absent, empty, not a number, or
/// not finite. (Not `as_f64_lenient`, which reads all of those as 0.)
pub fn strict_f64(v: &Value) -> Option<f64> {
    let x = match v {
        Value::String(s) => s.parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    x.is_finite().then_some(x)
}

/// D-L: the venue's top from one entry's `best_bid` / `best_ask`. `None` ("no data") when either
/// field is not a strict number, or the bid is outside [0, 1), or the ask is outside (0, 1].
/// A bid of 0 is "no bid"; an ask of 1 is "no ask".
pub fn venue_top(best_bid: &Value, best_ask: &Value) -> Option<Top> {
    let bid = strict_f64(best_bid)?;
    let ask = strict_f64(best_ask)?;
    if !(0.0..1.0).contains(&bid) || !(ask > 0.0 && ask <= 1.0) {
        return None;
    }
    let bid = (bid != 0.0).then_some(bid);
    let ask = (ask != 1.0).then_some(ask);
    Some((bid, ask))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Agree,
    Ghost,
    Missing,
    Crossed,
}

impl Verdict {
    /// The word the log lines use.
    fn word(self) -> &'static str {
        match self {
            Verdict::Agree => "agree",
            Verdict::Ghost => "ghost",
            Verdict::Missing => "missing level",
            Verdict::Crossed => "crossed",
        }
    }
}

/// D-B, D-C, D-K: judge our top against the venue's. `theirs` is `None` when the batch had no data.
pub fn judge(ours: Top, theirs: Option<Top>) -> Verdict {
    if let (Some(b), Some(a)) = ours {
        if b >= a - PRICE_EQ {
            return Verdict::Crossed;
        }
    }
    let Some((their_bid, their_ask)) = theirs else {
        return Verdict::Agree;
    };
    let (bid_ghost, bid_missing) = match (ours.0, their_bid) {
        (Some(_), None) => (true, false),
        (Some(b), Some(t)) => (b > t + PRICE_EQ, b < t - PRICE_EQ),
        (None, Some(_)) => (false, true),
        (None, None) => (false, false),
    };
    let (ask_ghost, ask_missing) = match (ours.1, their_ask) {
        (Some(_), None) => (true, false),
        (Some(a), Some(t)) => (a < t - PRICE_EQ, a > t + PRICE_EQ),
        (None, Some(_)) => (false, true),
        (None, None) => (false, false),
    };
    if bid_ghost || ask_ghost {
        Verdict::Ghost
    } else if bid_missing || ask_missing {
        Verdict::Missing
    } else {
        Verdict::Agree
    }
}

/// What happened in one call, for the log lines (BC§4.9).
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// An open mismatch ended: a batch agreed.
    Healed { ms: u64, verdict: Verdict, ours: Top, theirs: Option<Top> },
    /// A mismatch lasted [`WRONG_AFTER_MS`]: the token is wrong.
    Wrong { ms: u64, why: String, ours: Top, theirs: Option<Top>, ts: u64, hash: Option<String> },
    /// A waiting report made the token wrong (P-4: not counted toward the hold).
    Reported { why: String },
    /// The token became wrong for the [`HOLD_AFTER`]th time in [`HOLD_WINDOW_MS`].
    Held { n: usize, next_in_ms: u64 },
    /// A fresh book cleared a wrong token, `ms` after it went stale.
    Fresh { ms: u64 },
    /// A fresh book came for a held token; it stays wrong (P-6).
    HeldFresh,
    /// A batch agreed on a held token: it is clear.
    HeldCleared,
    /// No fresh book `ms` after the resubscribe (P-8).
    TimedOut { ms: u64 },
}

/// What the socket must do for one token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Ask Polymarket for a fresh `book` of this token.
    Resync,
    /// The resync timed out: reconnect the socket (D-E's fallback).
    Reconnect,
}

/// The batch being collected: every entry with one venue timestamp.
#[derive(Debug, Clone)]
struct Batch {
    ts: u64,
    theirs: Option<Top>,
    hash: Option<String>,
    last_ms: u64,
}

/// A disagreement that has not yet healed.
#[derive(Debug, Clone)]
struct Mismatch {
    since_ms: u64,
    verdict: Verdict,
    ours: Top,
    theirs: Option<Top>,
    ts: u64,
    hash: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
enum Status {
    #[default]
    Ok,
    Wrong {
        since_ms: u64,
        why: String,
    },
    Resyncing {
        since_ms: u64,
        sent_ms: u64,
        why: String,
    },
    Held {
        since_ms: u64,
        level: usize,
        next_ms: u64,
    },
}

#[derive(Debug, Default)]
struct CheckInner {
    batch: Option<Batch>,
    mismatch: Option<Mismatch>,
    status: Status,
    /// When the last resync was sent. `None`: never.
    last_resync_ms: Option<u64>,
    /// The times this token became wrong from the check (not from a report), for D-N's hold.
    wrongs: VecDeque<u64>,
    /// A report's reason and time, kept until the tick starts its resync.
    report_why: Option<(String, u64)>,
    /// Batches judged on this token, for the tests and diagnostics.
    judged: u64,
}

/// One token's book check (POLY_BOOK_CHECK). Shared by every market on the token. A std mutex,
/// never held across an await; the two atomics are its fast reads.
#[derive(Debug, Default)]
pub struct BookCheck {
    /// True while the slot must not be priced: `Wrong`, `Resyncing` or `Held`.
    wrong: AtomicBool,
    /// True while the socket's tick must visit this token: an open batch, an open mismatch, a
    /// status other than `Ok`, or a report waiting.
    busy: AtomicBool,
    inner: Mutex<CheckInner>,
}

impl BookCheck {
    fn lock(&self) -> MutexGuard<'_, CheckInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Set the two atomics from the state, before the guard is dropped.
    fn sync(&self, inner: &CheckInner) {
        let wrong = inner.status != Status::Ok || inner.report_why.is_some();
        let busy = wrong || inner.batch.is_some() || inner.mismatch.is_some();
        self.wrong.store(wrong, Ordering::Release);
        self.busy.store(busy, Ordering::Release);
    }

    pub fn is_wrong(&self) -> bool {
        self.wrong.load(Ordering::Acquire)
    }

    pub fn is_busy(&self) -> bool {
        self.busy.load(Ordering::Acquire)
    }

    /// The venue timestamp of the open batch, if one is open.
    pub fn open_ts(&self) -> Option<u64> {
        self.lock().batch.as_ref().map(|b| b.ts)
    }

    /// How many batches this token has had judged.
    pub fn judged(&self) -> u64 {
        self.lock().judged
    }

    /// D-F: someone outside the feed says this book is wrong (the daemon, for an engine).
    /// `true` when this changed the status (it was `Ok`).
    pub fn report(&self, why: &str, now_ms: u64) -> bool {
        let mut inner = self.lock();
        if inner.status != Status::Ok || inner.report_why.is_some() {
            return false;
        }
        inner.report_why = Some((why.to_string(), now_ms));
        self.sync(&inner);
        true
    }

    /// One `price_change` entry of batch `ts`: opens the batch, or updates it (same `ts`). The
    /// last entry's `best_*` and `hash` are the batch's, because the last word is the latest.
    pub fn note_entry(&self, ts: u64, theirs: Option<Top>, hash: Option<String>, now_ms: u64) {
        let mut inner = self.lock();
        match inner.batch.as_mut() {
            Some(b) if b.ts == ts => {
                b.theirs = theirs;
                b.hash = hash;
                b.last_ms = now_ms;
            }
            _ => inner.batch = Some(Batch { ts, theirs, hash, last_ms: now_ms }),
        }
        self.sync(&inner);
    }

    /// The open batch is complete: judge it against `ours` (our top now) and drop it.
    pub fn close_batch(&self, ours: Top, now_ms: u64) -> Vec<Event> {
        let mut inner = self.lock();
        let events = inner.close(ours, now_ms);
        self.sync(&inner);
        events
    }

    /// Once per socket tick for a busy token (BC§4.4's seven steps).
    pub fn tick(&self, ours: Top, now_ms: u64) -> (Vec<Event>, Option<Action>) {
        let mut inner = self.lock();
        let mut events = Vec::new();

        // 1. A quiet batch is complete.
        if inner.batch.as_ref().is_some_and(|b| now_ms.saturating_sub(b.last_ms) >= BATCH_QUIET_MS)
        {
            events.extend(inner.close(ours, now_ms));
        }

        // 2. Promote a mismatch that has lasted WRONG_AFTER_MS.
        if inner.status == Status::Ok {
            if let Some(m) = inner.mismatch.clone() {
                if now_ms.saturating_sub(m.since_ms) >= WRONG_AFTER_MS {
                    let why = why_text(m.verdict, m.ours);
                    events.push(Event::Wrong {
                        ms: now_ms - m.since_ms,
                        why: why.clone(),
                        ours: m.ours,
                        theirs: m.theirs,
                        ts: m.ts,
                        hash: m.hash,
                    });
                    count(&WRONG);
                    // The resync this starts serves a waiting report too.
                    inner.report_why = None;
                    inner.wrongs.push_back(now_ms);
                    while inner
                        .wrongs
                        .front()
                        .is_some_and(|&t| now_ms.saturating_sub(t) >= HOLD_WINDOW_MS)
                    {
                        inner.wrongs.pop_front();
                    }
                    if inner.wrongs.len() >= HOLD_AFTER {
                        let next_in_ms = HOLD_BACKOFF_MS[0];
                        inner.status = Status::Held {
                            since_ms: now_ms,
                            level: 0,
                            next_ms: now_ms + next_in_ms,
                        };
                        events.push(Event::Held { n: inner.wrongs.len(), next_in_ms });
                        count(&HELD);
                    } else {
                        inner.status = Status::Wrong { since_ms: now_ms, why };
                    }
                }
            }
        }

        // 3. A waiting report (P-4: not pushed into `wrongs`).
        if inner.status == Status::Ok {
            if let Some((why, at_ms)) = inner.report_why.take() {
                events.push(Event::Reported { why: why.clone() });
                count(&WRONG);
                inner.status = Status::Wrong { since_ms: at_ms, why };
            }
        }

        // 4–6.
        let action = match inner.status.clone() {
            Status::Ok => None,
            Status::Wrong { .. } => inner
                .last_resync_ms
                .is_none_or(|t| now_ms.saturating_sub(t) >= RESYNC_MIN_GAP_MS)
                .then_some(Action::Resync),
            Status::Resyncing { since_ms, sent_ms, why } => {
                let ms = now_ms.saturating_sub(sent_ms);
                if ms >= RESYNC_TIMEOUT_MS {
                    events.push(Event::TimedOut { ms });
                    // Back to `Wrong`: the socket reconnects now if its budget allows (and
                    // `reconnecting` makes it `Resyncing` again), or the next resync comes after
                    // RESYNC_MIN_GAP_MS. Either way, one time-out gives one line.
                    inner.status = Status::Wrong { since_ms, why };
                    Some(Action::Reconnect)
                } else {
                    None
                }
            }
            Status::Held { next_ms, .. } => (now_ms >= next_ms).then_some(Action::Resync),
        };

        // 7. `busy` clears with nothing open.
        self.sync(&inner);
        (events, action)
    }

    /// The socket sent this token's resync frames.
    pub fn resync_sent(&self, now_ms: u64) {
        let mut inner = self.lock();
        match inner.status.clone() {
            Status::Wrong { since_ms, why } => {
                inner.status = Status::Resyncing { since_ms, sent_ms: now_ms, why };
                inner.last_resync_ms = Some(now_ms);
                count(&RESYNCS);
            }
            Status::Held { since_ms, level, .. } => {
                let level = (level + 1).min(HOLD_BACKOFF_MS.len() - 1);
                inner.status =
                    Status::Held { since_ms, level, next_ms: now_ms + HOLD_BACKOFF_MS[level] };
                inner.last_resync_ms = Some(now_ms);
                count(&RESYNCS);
            }
            Status::Ok | Status::Resyncing { .. } => {}
        }
        self.sync(&inner);
    }

    /// This token's socket is about to reconnect: its `book`s will be the fresh ones.
    pub fn reconnecting(&self, now_ms: u64) {
        let mut inner = self.lock();
        match inner.status.clone() {
            Status::Wrong { since_ms, why } | Status::Resyncing { since_ms, why, .. } => {
                inner.status = Status::Resyncing { since_ms, sent_ms: now_ms, why };
            }
            Status::Ok | Status::Held { .. } => {}
        }
        self.sync(&inner);
    }

    /// A `book` for this token arrived.
    pub fn on_snapshot(&self, now_ms: u64) -> Vec<Event> {
        let mut inner = self.lock();
        inner.batch = None;
        inner.mismatch = None;
        let events = match inner.status.clone() {
            Status::Wrong { since_ms, .. } | Status::Resyncing { since_ms, .. } => {
                inner.status = Status::Ok;
                let ms = now_ms.saturating_sub(since_ms);
                count(&FRESH);
                FRESH_MS.fetch_add(ms, Ordering::Relaxed);
                vec![Event::Fresh { ms }]
            }
            Status::Held { .. } => vec![Event::HeldFresh],
            Status::Ok => Vec::new(),
        };
        self.sync(&inner);
        events
    }
}

impl CheckInner {
    /// Judge and drop the open batch (BC§4.4 `close_batch`).
    fn close(&mut self, ours: Top, now_ms: u64) -> Vec<Event> {
        let Some(batch) = self.batch.take() else {
            return Vec::new();
        };
        // A resync is in flight: the fresh book decides. The batch is dropped unjudged.
        if matches!(self.status, Status::Resyncing { .. }) {
            return Vec::new();
        }
        let verdict = judge(ours, batch.theirs);
        self.judged += 1;
        count(&BATCHES);
        if batch.theirs.is_none() {
            count(&NO_DATA);
            // D-L: not compared. Only the crossed check ran, so an "agree" here says nothing:
            // it neither heals a mismatch nor clears a held token.
            if verdict == Verdict::Agree {
                return Vec::new();
            }
        }
        if verdict == Verdict::Agree {
            let mut events = Vec::new();
            if let Some(m) = self.mismatch.take() {
                events.push(Event::Healed {
                    ms: now_ms.saturating_sub(m.since_ms),
                    verdict: m.verdict,
                    ours: m.ours,
                    theirs: m.theirs,
                });
            }
            if matches!(self.status, Status::Held { .. }) {
                self.status = Status::Ok;
                events.push(Event::HeldCleared);
            }
            return events;
        }
        match self.mismatch.as_mut() {
            Some(m) => {
                m.verdict = verdict;
                m.ours = ours;
                m.theirs = batch.theirs;
                m.ts = batch.ts;
                m.hash = batch.hash;
            }
            None => {
                count(match verdict {
                    Verdict::Ghost => &MISMATCH_GHOST,
                    Verdict::Missing => &MISMATCH_MISSING,
                    _ => &MISMATCH_CROSSED,
                });
                self.mismatch = Some(Mismatch {
                    since_ms: now_ms,
                    verdict,
                    ours,
                    theirs: batch.theirs,
                    ts: batch.ts,
                    hash: batch.hash,
                });
            }
        }
        Vec::new()
    }
}

/// `{why}` of the `Wrong` line: `ghost`, `missing level`, or `crossed (our bid {b} ≥ our ask {a})`.
fn why_text(verdict: Verdict, ours: Top) -> String {
    match (verdict, ours) {
        (Verdict::Crossed, (Some(b), Some(a))) => format!("crossed (our bid {b} ≥ our ask {a})"),
        (v, _) => v.word().to_string(),
    }
}

fn side_text(p: Option<f64>) -> String {
    p.map_or_else(|| "none".to_string(), |p| format!("{p}"))
}

/// `bid {b} ask {a}`, with `none` for an empty side.
pub(crate) fn top_text(top: Top) -> String {
    format!("bid {} ask {}", side_text(top.0), side_text(top.1))
}

fn theirs_text(theirs: Option<Top>) -> String {
    theirs.map_or_else(|| "no data".to_string(), top_text)
}

/// One event's log line (BC§4.9), without the `[{ts}] : ` prefix. `None` for `Reported`, whose
/// line `report_book_wrong` writes when the report comes in.
pub(crate) fn event_line(conn: &str, label: &str, event: &Event) -> Option<String> {
    Some(match event {
        Event::Healed { ms, verdict, ours, theirs } => format!(
            "[poly-ws] book check : {label} — {} healed after {ms} ms: ours {}, venue {}",
            verdict.word(),
            top_text(*ours),
            theirs_text(*theirs)
        ),
        Event::Wrong { ms, why, ours, theirs, ts, hash } => format!(
            "[poly-ws] book check : {label} — {why} for {ms} ms: ours {}, venue {} (batch {ts}, hash {}) → stale; resubscribing",
            top_text(*ours),
            theirs_text(*theirs),
            hash.as_deref().unwrap_or("none")
        ),
        Event::Reported { .. } => return None,
        Event::Held { n, next_in_ms } => format!(
            "[poly-ws] book check : {label} — wrong {n} times in 10 min → held stale until a batch agrees; next resubscribe in {} min",
            next_in_ms / 60_000
        ),
        Event::Fresh { ms } => format!(
            "[poly-ws] book check : {label} — fresh book {ms} ms after it went stale; stale cleared"
        ),
        Event::HeldFresh => format!(
            "[poly-ws] book check : {label} — fresh book while held; still stale until a batch agrees"
        ),
        Event::HeldCleared => {
            format!("[poly-ws] book check : {label} — a batch agrees; held stale cleared")
        }
        Event::TimedOut { ms } => format!(
            "[poly-ws#{conn}] book check : {label} — no fresh book {ms} ms after the resubscribe"
        ),
    })
}

/// D-E, from P0: the frames that ask Polymarket for a fresh `book` of one token on a live socket.
/// [unsubscribe, subscribe] when UNSUBSCRIBE_FIRST, else [subscribe].
pub fn resync_frames(asset_id: &str, custom: bool) -> Vec<String> {
    let mut subscribe = json!({ "assets_ids": [asset_id], "operation": "subscribe" });
    if custom && CUSTOM_IN_OPERATION {
        subscribe["custom_feature_enabled"] = json!(true);
    }
    let mut frames = Vec::new();
    if UNSUBSCRIBE_FIRST {
        frames.push(json!({ "assets_ids": [asset_id], "operation": "unsubscribe" }).to_string());
    }
    frames.push(subscribe.to_string());
    frames
}

/// D-N: one socket's resync budget. Pure, `now_ms` in.
#[derive(Debug, Default)]
pub(crate) struct SocketBudget {
    sent: VecDeque<u64>,
    /// The last reconnect for the check. `None`: never.
    last_reconnect_ms: Option<u64>,
}

impl SocketBudget {
    /// Fewer than SOCKET_RESYNCS_PER_MIN per-token resyncs in the last 60 s.
    pub(crate) fn allow_token(&mut self, now_ms: u64) -> bool {
        while self.sent.front().is_some_and(|&t| now_ms.saturating_sub(t) >= 60_000) {
            self.sent.pop_front();
        }
        self.sent.len() < SOCKET_RESYNCS_PER_MIN
    }

    pub(crate) fn note_token(&mut self, now_ms: u64) {
        self.sent.push_back(now_ms);
    }

    /// No reconnect for the check in the last SOCKET_RECONNECT_GAP_MS. A socket that has never
    /// reconnected for the check may.
    pub(crate) fn allow_reconnect(&self, now_ms: u64) -> bool {
        self.last_reconnect_ms.is_none_or(|t| now_ms.saturating_sub(t) >= SOCKET_RECONNECT_GAP_MS)
    }

    pub(crate) fn note_reconnect(&mut self, now_ms: u64) {
        self.last_reconnect_ms = Some(now_ms);
    }
}

// -- D-G: the counters ------------------------------------------------------------------------

static NON_JSON: AtomicU64 = AtomicU64::new(0);
static NON_UTF8: AtomicU64 = AtomicU64::new(0);
static BAD_ENTRY: AtomicU64 = AtomicU64::new(0);
static NO_TS: AtomicU64 = AtomicU64::new(0);
static OUT_OF_ORDER: AtomicU64 = AtomicU64::new(0);
static NO_DATA: AtomicU64 = AtomicU64::new(0);
static BATCHES: AtomicU64 = AtomicU64::new(0);
static MISMATCH_GHOST: AtomicU64 = AtomicU64::new(0);
static MISMATCH_MISSING: AtomicU64 = AtomicU64::new(0);
static MISMATCH_CROSSED: AtomicU64 = AtomicU64::new(0);
static WRONG: AtomicU64 = AtomicU64::new(0);
static HELD: AtomicU64 = AtomicU64::new(0);
static RESYNCS: AtomicU64 = AtomicU64::new(0);
static RECONNECTS: AtomicU64 = AtomicU64::new(0);
static FRESH: AtomicU64 = AtomicU64::new(0);
static FRESH_MS: AtomicU64 = AtomicU64::new(0);

fn count(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

/// A text frame that is not JSON and is not exactly `PONG`.
pub fn count_non_json() {
    count(&NON_JSON);
}
/// A binary frame that is not UTF-8.
pub fn count_non_utf8() {
    count(&NON_UTF8);
}
/// A `price_change` entry skipped by P-1's strict parse.
pub fn count_bad_entry() {
    count(&BAD_ENTRY);
}
/// A `price_change` entry whose event carried no venue timestamp.
pub fn count_no_ts() {
    count(&NO_TS);
}
/// P-9: an entry older than the open batch.
pub fn count_out_of_order() {
    count(&OUT_OF_ORDER);
}
/// A socket reconnect started by the check.
pub fn count_reconnect() {
    count(&RECONNECTS);
}

/// The counters, as read (or taken) at one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub non_json: u64,
    pub non_utf8: u64,
    pub bad_entry: u64,
    pub no_ts: u64,
    pub out_of_order: u64,
    pub no_data: u64,
    pub batches: u64,
    pub mismatch_ghost: u64,
    pub mismatch_missing: u64,
    pub mismatch_crossed: u64,
    pub wrong: u64,
    pub held: u64,
    pub resyncs: u64,
    pub reconnects: u64,
    pub fresh: u64,
    pub fresh_ms: u64,
}

fn read_counts(op: impl Fn(&AtomicU64) -> u64) -> Counts {
    Counts {
        non_json: op(&NON_JSON),
        non_utf8: op(&NON_UTF8),
        bad_entry: op(&BAD_ENTRY),
        no_ts: op(&NO_TS),
        out_of_order: op(&OUT_OF_ORDER),
        no_data: op(&NO_DATA),
        batches: op(&BATCHES),
        mismatch_ghost: op(&MISMATCH_GHOST),
        mismatch_missing: op(&MISMATCH_MISSING),
        mismatch_crossed: op(&MISMATCH_CROSSED),
        wrong: op(&WRONG),
        held: op(&HELD),
        resyncs: op(&RESYNCS),
        reconnects: op(&RECONNECTS),
        fresh: op(&FRESH),
        fresh_ms: op(&FRESH_MS),
    }
}

/// The counters now, unchanged.
pub fn counts() -> Counts {
    read_counts(|c| c.load(Ordering::Relaxed))
}

/// The counters now, each swapped to 0 (the hourly line).
pub fn take_counts() -> Counts {
    read_counts(|c| c.swap(0, Ordering::Relaxed))
}

impl Counts {
    /// The hourly line (BC§4.9), without the `[{ts}] : ` prefix.
    pub fn summary_line(&self) -> String {
        let avg = self.fresh_ms.checked_div(self.fresh).unwrap_or(0);
        format!(
            "[poly-ws] book check : last hour — {} batches judged; {} mismatch(es) ({} ghost, {} missing, {} crossed); {} stale, {} held, {} resubscribe(s), {} reconnect(s), {} fresh (avg {} ms); parse: {} not JSON, {} not UTF-8, {} bad entr(y/ies), {} without timestamp, {} out of order, {} batch(es) without best_*",
            self.batches,
            self.mismatch_ghost + self.mismatch_missing + self.mismatch_crossed,
            self.mismatch_ghost,
            self.mismatch_missing,
            self.mismatch_crossed,
            self.wrong,
            self.held,
            self.resyncs,
            self.reconnects,
            self.fresh,
            avg,
            self.non_json,
            self.non_utf8,
            self.bad_entry,
            self.no_ts,
            self.out_of_order,
            self.no_data,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn top(b: f64, a: f64) -> Top {
        (Some(b), Some(a))
    }

    #[test]
    fn bct1_judge_every_row_of_the_table() {
        let rows: [(Top, Option<Top>, Verdict, &str); 9] = [
            (top(0.44, 0.39), Some(top(0.44, 0.65)), Verdict::Crossed, "Hüller at 01:43"),
            (top(0.30, 0.39), Some(top(0.30, 0.65)), Verdict::Ghost, "Hüller before the cross"),
            (top(0.002, 0.07), Some(top(0.002, 0.021)), Verdict::Missing, "Makai Lemon"),
            (top(0.64, 0.78), Some(top(0.65, 0.78)), Verdict::Missing, "AfD"),
            (top(0.42, 0.65), Some(top(0.42, 0.65)), Verdict::Agree, "agree"),
            (top(0.42, 0.65), Some(top(0.42000001, 0.65)), Verdict::Agree, "float dust"),
            ((Some(0.42), None), Some((Some(0.42), None)), Verdict::Agree, "no asks"),
            (top(0.42, 0.65), None, Verdict::Agree, "no data"),
            (top(0.45, 0.45), None, Verdict::Crossed, "locked, no data"),
        ];
        for (ours, theirs, want, case) in rows {
            assert_eq!(judge(ours, theirs), want, "{case}");
        }
    }

    #[test]
    fn bct2_venue_top_and_strict_f64() {
        let v = |b: Value, a: Value| venue_top(&b, &a);
        assert_eq!(v(json!("0.08"), json!("0.09")), Some(top(0.08, 0.09)));
        assert_eq!(v(json!("0"), json!("0.09")), Some((None, Some(0.09))), "bid 0 = no bid");
        assert_eq!(v(json!("0.08"), json!("1")), Some((Some(0.08), None)), "ask 1 = no ask");
        assert_eq!(v(Value::Null, json!("0.09")), None, "absent");
        assert_eq!(v(json!("0.08"), Value::Null), None, "absent");
        assert_eq!(v(json!(""), json!("0.09")), None, "empty");
        assert_eq!(v(json!("abc"), json!("0.09")), None, "not a number");
        assert_eq!(v(json!("NaN"), json!("0.09")), None, "NaN");
        assert_eq!(v(json!(0.08), json!(0.09)), Some(top(0.08, 0.09)), "JSON numbers");
        assert_eq!(v(json!("1"), json!("0.09")), None, "a bid of 1 is outside [0, 1)");
        assert_eq!(v(json!("0.08"), json!("0")), None, "an ask of 0 is outside (0, 1]");

        assert_eq!(strict_f64(&json!("0.5")), Some(0.5));
        assert_eq!(strict_f64(&json!(0.5)), Some(0.5));
        assert_eq!(strict_f64(&json!("")), None);
        assert_eq!(strict_f64(&json!("abc")), None);
        assert_eq!(strict_f64(&json!("NaN")), None);
        assert_eq!(strict_f64(&json!("inf")), None);
        assert_eq!(strict_f64(&Value::Null), None);
    }

    const OURS: Top = (Some(0.30), Some(0.39));
    const GHOSTED: Option<Top> = Some((Some(0.30), Some(0.65)));
    const AGREES: Option<Top> = Some((Some(0.30), Some(0.39)));

    /// A ghost batch closed at `t`: the mismatch opens (or stays open).
    fn ghost_at(c: &BookCheck, ts: u64, t: u64) -> Vec<Event> {
        c.note_entry(ts, GHOSTED, Some("h".into()), t);
        c.close_batch(OURS, t)
    }

    #[test]
    fn bct3_the_state_by_numbers() {
        // (a) AfD: opened at 0, healed at 5.
        let c = BookCheck::default();
        assert!(ghost_at(&c, 1, 0).is_empty());
        c.note_entry(2, AGREES, None, 5);
        let healed = c.close_batch(OURS, 5);
        assert_eq!(
            healed,
            vec![Event::Healed { ms: 5, verdict: Verdict::Ghost, ours: OURS, theirs: GHOSTED }]
        );
        let (events, action) = c.tick(OURS, 2_000);
        assert!(events.is_empty() && action.is_none(), "no Wrong");
        assert!(!c.is_wrong() && !c.is_busy());

        // (b) Still open: nothing at 999, Wrong and Resync at 1,000, fresh 400 ms later.
        let c = BookCheck::default();
        ghost_at(&c, 1, 0);
        assert_eq!(c.tick(OURS, 999), (vec![], None));
        assert!(!c.is_wrong());
        let (events, action) = c.tick(OURS, 1_000);
        assert!(matches!(events.as_slice(), [Event::Wrong { ms: 1_000, .. }]), "{events:?}");
        assert_eq!(action, Some(Action::Resync));
        assert!(c.is_wrong());
        c.resync_sent(1_010);
        assert!(c.is_wrong(), "still stale while the resync is in flight");
        assert_eq!(c.on_snapshot(1_400), vec![Event::Fresh { ms: 400 }]);
        assert!(!c.is_wrong());

        // (c) As (b), but no snapshot: the time-out at 6,010.
        let c = BookCheck::default();
        ghost_at(&c, 1, 0);
        c.tick(OURS, 1_000);
        c.resync_sent(1_010);
        assert_eq!(c.tick(OURS, 6_009), (vec![], None));
        assert_eq!(
            c.tick(OURS, 6_010),
            (vec![Event::TimedOut { ms: 5_000 }], Some(Action::Reconnect))
        );
        assert!(c.is_wrong());
    }

    #[test]
    fn bct4_a_split_batch_is_judged_once() {
        // Texas: two frames with one ts at 0 and 65. After the first, the batch's best_* disagree
        // with our book; after the second, they agree.
        let c = BookCheck::default();
        c.note_entry(7, GHOSTED, None, 0);
        assert_eq!(c.tick(OURS, 65 - 1), (vec![], None), "a tick before the second frame");
        c.note_entry(7, AGREES, None, 65);
        assert_eq!(c.tick(OURS, 100), (vec![], None), "35 ms quiet: not complete");
        assert_eq!(c.open_ts(), Some(7));
        assert_eq!(c.tick(OURS, 165), (vec![], None));
        assert_eq!(c.open_ts(), None, "judged at 165");
        assert_eq!(c.judged(), 1, "once");
        assert!(!c.is_busy(), "and it agreed: no mismatch opened");

        // The same split 120 ms apart: the first part closes at 100 (a mismatch opens); the second
        // opens a new batch with the same ts, which closes at 220 and agrees.
        let c = BookCheck::default();
        c.note_entry(7, GHOSTED, None, 0);
        assert_eq!(c.tick(OURS, 100), (vec![], None));
        assert!(c.is_busy(), "a mismatch is open");
        c.note_entry(7, AGREES, None, 120);
        assert_eq!(c.tick(OURS, 200), (vec![], None));
        let (events, action) = c.tick(OURS, 220);
        assert_eq!(
            events,
            vec![Event::Healed { ms: 120, verdict: Verdict::Ghost, ours: OURS, theirs: GHOSTED }]
        );
        assert_eq!(action, None);
        assert_eq!(c.judged(), 2);
        assert!(!c.is_wrong() && !c.is_busy());
    }

    /// The check makes the token wrong at `t + 1,000` (mismatch opened at `t`).
    fn wrong_at(c: &BookCheck, t: u64) -> (Vec<Event>, Option<Action>) {
        ghost_at(c, t, t);
        c.tick(OURS, t + WRONG_AFTER_MS)
    }

    #[test]
    fn bct5_the_hold() {
        let c = BookCheck::default();
        for t in [0, 60_000] {
            let (events, action) = wrong_at(&c, t);
            assert!(matches!(events.as_slice(), [Event::Wrong { .. }]), "{events:?}");
            assert_eq!(action, Some(Action::Resync));
            c.resync_sent(t + 1_000);
            assert!(matches!(c.on_snapshot(t + 1_100).as_slice(), [Event::Fresh { .. }]));
            assert!(!c.is_wrong());
        }
        // The third in 10 min: held.
        let (events, action) = wrong_at(&c, 120_000);
        assert!(
            matches!(
                events.as_slice(),
                [Event::Wrong { .. }, Event::Held { n: 3, next_in_ms: 60_000 }]
            ),
            "{events:?}"
        );
        assert_eq!(action, None, "the first held resync is 1 min out");
        assert!(c.is_wrong());
        assert_eq!(c.on_snapshot(121_100), vec![Event::HeldFresh]);
        assert!(c.is_wrong(), "P-6: a fresh book leaves a held token wrong");

        // Resyncs at +1, +5, +15, +60 min, then every 60 min.
        let mut at = 121_000;
        for gap_min in [1, 5, 15, 60, 60, 60] {
            let due = at + gap_min * 60_000;
            assert_eq!(c.tick(OURS, due - 1), (vec![], None), "not before {gap_min} min");
            assert_eq!(c.tick(OURS, due), (vec![], Some(Action::Resync)), "{gap_min} min");
            c.resync_sent(due);
            assert!(c.is_wrong());
            at = due;
        }
        // An agreeing batch clears it.
        c.note_entry(99, AGREES, None, at + 10);
        assert_eq!(c.close_batch(OURS, at + 10), vec![Event::HeldCleared]);
        assert!(!c.is_wrong());

        // P-4: three reports and their fresh books never hold.
        let c = BookCheck::default();
        for t in [0, 60_000, 120_000] {
            assert!(c.report("refused", t));
            let (events, action) = c.tick(OURS, t + 100);
            assert_eq!(events, vec![Event::Reported { why: "refused".into() }]);
            assert_eq!(action, Some(Action::Resync));
            c.resync_sent(t + 100);
            assert_eq!(c.on_snapshot(t + 200), vec![Event::Fresh { ms: 200 }]);
            assert!(!c.is_wrong());
        }
    }

    #[test]
    fn bct6_the_gap_between_resyncs() {
        let c = BookCheck::default();
        wrong_at(&c, 0);
        c.resync_sent(1_000);
        c.on_snapshot(1_100);
        // A second Wrong 10 s after the resync.
        let (events, action) = wrong_at(&c, 10_000);
        assert!(matches!(events.as_slice(), [Event::Wrong { .. }]), "{events:?}");
        assert_eq!(action, None, "30 s have not passed");
        assert_eq!(c.tick(OURS, 30_999), (vec![], None));
        assert_eq!(c.tick(OURS, 31_000), (vec![], Some(Action::Resync)));
    }

    #[test]
    fn bct7_the_report() {
        let c = BookCheck::default();
        assert!(c.report("a Buy at 0.39 found no match", 0));
        assert!(c.is_wrong(), "at once, before the tick");
        assert!(c.is_busy());
        let (events, action) = c.tick(OURS, 50);
        assert_eq!(events, vec![Event::Reported { why: "a Buy at 0.39 found no match".into() }]);
        assert_eq!(action, Some(Action::Resync));
        c.resync_sent(60);
        assert!(!c.report("again", 70), "already resyncing");
        assert!(c.is_wrong());
        assert_eq!(c.tick(OURS, 80), (vec![], None), "nothing changed");
        assert_eq!(c.on_snapshot(300), vec![Event::Fresh { ms: 300 }]);
    }

    #[test]
    fn bct8_the_socket_budget() {
        let mut b = SocketBudget::default();
        for i in 0..10 {
            let now = 1_000 + i * 1_000;
            assert!(b.allow_token(now), "token {i}");
            b.note_token(now);
        }
        assert!(!b.allow_token(30_000), "the 11th in 60 s");
        assert!(!b.allow_token(60_999));
        assert!(b.allow_token(61_000), "60 s after the first");

        assert!(b.allow_reconnect(0), "never reconnected");
        b.note_reconnect(5_000);
        assert!(!b.allow_reconnect(64_999));
        assert!(b.allow_reconnect(65_000));
    }

    #[test]
    fn bct9_resync_frames_are_p0s_frames() {
        let id = "123";
        let parse = |s: &String| serde_json::from_str::<Value>(s).unwrap();
        let unsub = json!({ "assets_ids": ["123"], "operation": "unsubscribe" });

        let plain = resync_frames(id, false);
        assert_eq!(plain.len(), 2);
        assert_eq!(plain[0], r#"{"assets_ids":["123"],"operation":"unsubscribe"}"#);
        assert_eq!(parse(&plain[0]), unsub);
        assert_eq!(plain[1], r#"{"assets_ids":["123"],"operation":"subscribe"}"#);

        let custom = resync_frames(id, true);
        assert_eq!(custom.len(), 2);
        assert_eq!(parse(&custom[0]), unsub, "no flag on the unsubscribe");
        assert_eq!(
            parse(&custom[1]),
            json!({ "assets_ids": ["123"], "operation": "subscribe", "custom_feature_enabled": true })
        );
    }

    #[test]
    fn the_lines_read_as_the_spec_writes_them() {
        let wrong = Event::Wrong {
            ms: 1_000,
            why: why_text(Verdict::Crossed, top(0.45, 0.39)),
            ours: top(0.45, 0.39),
            theirs: None,
            ts: 17,
            hash: None,
        };
        assert_eq!(
            event_line("3", "M / YES", &wrong).unwrap(),
            "[poly-ws] book check : M / YES — crossed (our bid 0.45 ≥ our ask 0.39) for 1000 ms: ours bid 0.45 ask 0.39, venue no data (batch 17, hash none) → stale; resubscribing"
        );
        assert_eq!(
            event_line("3", "M / YES", &Event::TimedOut { ms: 5_000 }).unwrap(),
            "[poly-ws#3] book check : M / YES — no fresh book 5000 ms after the resubscribe"
        );
        assert_eq!(top_text((None, Some(0.5))), "bid none ask 0.5");
        assert!(event_line("3", "M", &Event::Reported { why: "x".into() }).is_none());
    }
}
