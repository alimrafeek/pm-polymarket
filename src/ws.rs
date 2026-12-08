use anyhow::{anyhow, Result};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::task::JoinSet;
use tokio::time::{self, Duration};
use tokio_tungstenite::connect_async;
use tungstenite::{client::IntoClientRequest, Message};
use url::Url;

use crate::book_check::{
    self, event_line, resync_frames, strict_f64, venue_top, Action, Event, SocketBudget, Top,
    CHECK_TICK_MS, PER_TOKEN_RESYNC,
};
use crate::types::PolyTokenBook;
use venue_core::book::{
    as_f64_lenient, now_ms, now_us, parse_levels, sort_levels, upsert_level, ws_debug, FeedStamp,
};
use venue_core::log::{get_timestamp_ist, log_event};
use venue_core::universe::{
    net_change, next_batch, ChunkMap, NetChange, Registry, UnitDelta, DEBOUNCE_MAX, DEBOUNCE_QUIET,
};

/// This venue's routing map: `asset_id` → book, plus the set of assets actually subscribed.
/// Polymarket's subscription unit and its routing key are the same thing, so every entry is its
/// own subscription key.
pub type PolyBooks = Registry<PolyTokenBook>;

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// Max asset IDs subscribed on a single WebSocket connection. Polymarket can silently accept a
/// very large subscription and then stream little or no book data, so we cap each connection's
/// subscription set and spread the tokens across several connections.
const CHUNK_SIZE: usize = 100;

/// After (re)connecting, every subscribed asset must deliver its initial `book` snapshot within
/// this window — Polymarket sends one snapshot per asset on connect. If any are still missing at
/// the deadline the connection is treated as frozen and force-reconnected.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(12);

/// If a live connection delivers no data frame at all for this long, force a reconnect. The
/// keepalive keeps working during an app-level freeze, so its answers (WS pongs and the text
/// `PONG`) are deliberately excluded from this clock (see `read_loop`). Generous to avoid needless
/// reconnects in genuinely quiet markets; a false positive only costs a re-snapshot, which is
/// harmless.
const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// How often a market socket sends Polymarket's keepalive, the text frame `PING` (POLY_WS_PING D1).
/// Polymarket's docs: "Send the text frame PING every 10 seconds; the server replies with PONG."
/// The WebSocket protocol ping this replaced was accepted most of the time, but on 8 Dec 2026 ten
/// sockets in a day were closed with `1008 "no ping received"`.
const KEEPALIVE_EVERY: Duration = Duration::from_secs(10);

/// WS_HEALTH D8: a socket that delivers no frame of any kind for this long — `PONG` included — is
/// dead, and is ended. Three keepalives with no answer. The 90 s data clock stays for a socket
/// that answers `PING` but sends no books.
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);

/// Consecutive snapshot deadlines a token may miss before it is dropped from its connection's
/// subscription set. A token with no order book is never sent a `book` frame at all — Polymarket
/// accepts the subscription and silently ignores it — so without this the token sits in `pending`
/// forever and tears down its whole 100-token shard on every reconnect, permanently.
///
/// Five is deliberately generous: each strike costs one full connect + snapshot deadline, so a
/// token gets five independent chances across roughly three and a half minutes before it is
/// written off. Strikes are **consecutive** — one delivered snapshot clears the count — so a
/// merely flaky token never accumulates its way to a prune.
const MAX_SNAPSHOT_STRIKES: u32 = 5;

/// How long a pruned token sits out before the rehab connection re-subscribes it.
const REHAB_DELAY: Duration = Duration::from_secs(3600);

/// WS_HEALTH D10: how long a token pruned from a chunk sits out before rehab first tries it. A token
/// that then fails in rehab waits [`REHAB_DELAY`].
const REHAB_FIRST_DELAY: Duration = Duration::from_secs(60);

/// How often the rehab connection checks the pool while it has nothing subscribed.
const REHAB_POLL: Duration = Duration::from_secs(60);

/// Connection tag for the rehab connection, used in its log prefix (`[poly-ws#rehab]`).
const REHAB_TAG: &str = "rehab";

/// Dedicated log file for the prune/rehab lifecycle: `logs/Poly_Pruned_Tokens_<YYYY-MM-DD>.log`.
/// Not a registered log group, so it lands at the root of `logs/` alongside `General` and
/// `Balances`. Separate from the console feed on purpose — these events are rare, and a token
/// silently leaving the quoted universe is the kind of thing that needs its own greppable history
/// rather than a line buried in a shard's reconnect chatter.
const PRUNE_LOG: &str = "Poly_Pruned_Tokens";

/// Run the Polymarket market-data feed forever.
///
/// The subscribed tokens are spread over connections of at most [`CHUNK_SIZE`] assets, each with
/// its own reconnect loop. Every connection routes updates by `asset_id` into the shared `books`
/// registry, so it does not matter which connection delivers a given token's update. Chunking
/// bounds each subscription (avoiding Polymarket's silent-freeze-at-scale) and isolates faults: one
/// connection dropping only stops its own tokens updating while the others keep streaming. Note
/// that a drop does **not** clear any book — only [`prune`] and an explicit unsubscribe blank
/// levels, so a token whose connection is down keeps its last levels until the connection returns.
///
/// One extra connection is spawned beyond the chunks: the **rehab** connection, which owns no
/// tokens of its own and instead re-subscribes tokens the chunks pruned, once each has sat out
/// [`REHAB_DELAY`]. Giving rehab its own connection is the point of the design — a token that is
/// still dark after its sit-out fails there, where the only thing it can disturb is other pruned
/// tokens, instead of taking a hundred healthy ones down with it.
///
/// **Stage 4 — the universe is no longer a startup snapshot.** `deltas` carries the daemon's
/// refcount transitions (§4.1); this task debounces a burst of them into one [`NetChange`]
/// ([`next_batch`]) and applies it to a **persistent** [`ChunkMap`], so a token added mid-run joins
/// the first chunk with room and every other connection on the venue is left alone. Replacing the
/// old `keys().sorted().chunks(N)` is the whole of §4.2: that sharding is a function of the set, so
/// one early-sorting token re-cut every chunk and would have re-snapshotted the entire venue.
///
/// A change to a chunk's membership **reconnects that chunk**. Polymarket is not assumed to accept
/// an incremental subscribe on a live socket, and a reconnect costs one re-snapshot of at most 100
/// tokens against the existing 12 s deadline — the same work a watchdog trip already does.
pub async fn run_poly_ws(books: Arc<PolyBooks>, mut deltas: mpsc::UnboundedReceiver<UnitDelta>) {
    let pool = Arc::new(RehabPool::new());
    let mut map = ChunkMap::new(CHUNK_SIZE);
    // One sender per chunk index. The index is the connection's identity for the life of the
    // process — see [`ChunkMap`] — so this only ever grows.
    let mut chunks: Vec<watch::Sender<Arc<Vec<String>>>> = Vec::new();
    let mut set = JoinSet::new();

    // The rehab connection starts empty, owns no chunk, and fills from the pool as sit-outs expire.
    {
        let books = Arc::clone(&books);
        let pool = Arc::clone(&pool);
        set.spawn(async move { run_one_connection(REHAB_TAG.to_string(), None, books, pool, true).await });
    }

    // Whatever is already subscribed when this starts. The daemon activates nothing until a tenant
    // asks (§4.1), so this is empty there and the venue opens no connection at all; the
    // single-process binary activates its whole static universe up front, so this is the old
    // behaviour exactly.
    let seed = books.active_subs();
    if !seed.is_empty() {
        let net = NetChange { added: seed, removed: Vec::new() };
        apply_universe(&mut map, &mut chunks, &mut set, &books, &pool, &net).await;
    }
    println!(
        "[{}] : [poly-ws] {} token(s) across {} connection(s) (chunk size {}) + 1 rehab connection",
        get_timestamp_ist(),
        map.len(),
        map.chunk_count(),
        CHUNK_SIZE
    );

    // POLY_BOOK_CHECK BC§4.8: the hourly summary, from its own task. Not a branch of the `select!`
    // below: `next_batch` is not cancel-safe during its debounce, and an hourly branch winning
    // there would drop the deltas it had already taken.
    set.spawn(async {
        let mut hour = time::interval(Duration::from_secs(3600));
        hour.tick().await; // the first tick is instant; skip it
        loop {
            hour.tick().await;
            check_log(&book_check::take_counts().summary_line());
        }
    });

    loop {
        tokio::select! {
            batch = next_batch(&mut deltas, DEBOUNCE_QUIET, DEBOUNCE_MAX) => {
                let Some(batch) = batch else {
                    // Every sender is gone: the universe is fixed for the life of the process (the
                    // single-process binary). The connections run on; this task has nothing left to
                    // do but stay out of their way.
                    std::future::pending::<()>().await;
                    unreachable!()
                };
                let net = net_change(batch);
                if net.is_empty() {
                    continue;
                }
                apply_universe(&mut map, &mut chunks, &mut set, &books, &pool, &net).await;
            }
            // Each connection loops forever; this only wakes if a connection task panics.
            Some(res) = set.join_next() => {
                if let Err(e) = res {
                    eprintln!("[{}] : [poly-ws] connection task ended unexpectedly: {e}", get_timestamp_ist());
                }
            }
        }
    }
}

/// Apply one debounced universe change: re-point the registry, blank what left, move the chunk
/// assignment, and hand every **touched** chunk its new set.
///
/// The order is load-bearing. Routing is stopped first, so not one further frame is applied to a
/// token the fleet has dropped — the reconnect that actually withdraws the subscription is seconds
/// away, and until it lands the venue is still streaming it. The books are blanked next for the
/// same reason the prune blanks: nothing else in this adapter ever expires a book, so levels the
/// feed has stopped maintaining would otherwise stay quotable forever (`Architecture.md` §4.2.1).
///
/// Only the chunks [`ChunkMap::apply`] names are sent a new set. That is what makes "adding a 101st
/// token opens a second chunk and does not reconnect the first" true.
async fn apply_universe(
    map: &mut ChunkMap,
    chunks: &mut Vec<watch::Sender<Arc<Vec<String>>>>,
    set: &mut JoinSet<()>,
    books: &Arc<PolyBooks>,
    pool: &Arc<RehabPool>,
    net: &NetChange,
) {
    books.activate(&net.added);
    books.deactivate(&net.removed);
    blank_books(&net.removed, books).await;
    // A dropped token must not come back out of rehab an hour later onto a chunk nobody asked it
    // to be on.
    pool.forget(&net.removed).await;

    let touched = map.apply(net);
    for idx in &touched {
        // A never-seen chunk index needs its connection task. Indices are dense and only grow, so
        // this spawns at most one task per new chunk.
        while chunks.len() <= *idx {
            let conn = chunks.len().to_string();
            let (tx, rx) = watch::channel(Arc::new(Vec::new()));
            let books = Arc::clone(books);
            let pool = Arc::clone(pool);
            set.spawn(async move { run_one_connection(conn, Some(rx), books, pool, false).await });
            chunks.push(tx);
        }
        let _ = chunks[*idx].send(Arc::new(map.chunk(*idx)));
    }

    if !touched.is_empty() {
        println!(
            "[{}] : [poly-ws] universe change (+{} -{}): {} token(s) across {} connection(s); \
             reconnecting chunk(s) {:?}",
            get_timestamp_ist(),
            net.added.len(),
            net.removed.len(),
            map.len(),
            map.chunk_count(),
            touched,
        );
    }
}

/// Tokens pruned from a chunk for repeatedly failing to snapshot, each stamped with the instant it
/// was pruned. Shared by every connection: the chunks put tokens in, the rehab connection takes
/// them out once [`REHAB_DELAY`] has elapsed.
///
/// A token that is still dark in rehab is pruned again with a fresh stamp, so a permanently dead
/// market costs one short connection attempt per hour and never touches a healthy chunk again.
///
/// WS_HEALTH D10: a token pruned from a **chunk** goes to `quick` and sits out only
/// [`REHAB_FIRST_DELAY`]; a token pruned from **rehab** goes to `parked` and sits out the delay
/// `take_due` is given ([`REHAB_DELAY`]). A token is in at most one of the two maps. Both locks are
/// always taken in the same order, `parked` then `quick`.
struct RehabPool {
    /// `asset_id` → epoch-ms it was pruned at.
    parked: Mutex<HashMap<String, u64>>,
    /// WS_HEALTH D10: `asset_id` → epoch-ms it was pruned from a chunk at.
    quick: Mutex<HashMap<String, u64>>,
}

impl RehabPool {
    fn new() -> Self {
        Self { parked: Mutex::new(HashMap::new()), quick: Mutex::new(HashMap::new()) }
    }

    /// Park `asset_ids` as of `at_ms`. Re-parking a token already in the pool restamps it, which
    /// is what restarts the sit-out for one that failed its rehab attempt. WS_HEALTH D10: a token
    /// in `quick` moves here, to the long sit-out.
    async fn park_at(&self, asset_ids: &[String], at_ms: u64) {
        let mut guard = self.parked.lock().await;
        let mut quick = self.quick.lock().await;
        for id in asset_ids {
            quick.remove(id);
            guard.insert(id.clone(), at_ms);
        }
    }

    async fn park(&self, asset_ids: &[String]) {
        self.park_at(asset_ids, now_ms()).await;
    }

    /// WS_HEALTH D10: park `asset_ids`, just pruned from a chunk, as of `at_ms`, for the short
    /// sit-out ([`REHAB_FIRST_DELAY`]). A token in `parked` moves here.
    async fn park_first_at(&self, asset_ids: &[String], at_ms: u64) {
        let mut parked = self.parked.lock().await;
        let mut quick = self.quick.lock().await;
        for id in asset_ids {
            parked.remove(id);
            quick.insert(id.clone(), at_ms);
        }
    }

    async fn park_first(&self, asset_ids: &[String]) {
        self.park_first_at(asset_ids, now_ms()).await;
    }

    /// Remove and return up to `max` tokens whose sit-out has elapsed, longest-parked first.
    /// WS_HEALTH D10: `parked` by `delay`, `quick` by [`REHAB_FIRST_DELAY`], merged.
    ///
    /// The cap keeps the rehab connection inside `CHUNK_SIZE` even if a large slice of the
    /// universe dies at once — the whole reason chunking exists is that a very large subscription
    /// gets silently ignored, and rehab must not be the one place that re-creates it. Whatever
    /// does not fit stays parked with its original stamp, so it is still overdue and comes out on
    /// the next tick rather than waiting another hour.
    async fn take_due(&self, delay: Duration, max: usize) -> Vec<String> {
        let now = now_ms();
        let cutoff = now.saturating_sub(delay.as_millis() as u64);
        let quick_cutoff = now.saturating_sub(REHAB_FIRST_DELAY.as_millis() as u64);
        let mut guard = self.parked.lock().await;
        let mut quick = self.quick.lock().await;

        // (parked_at, asset_id, from `quick`)
        let mut due: Vec<(u64, String, bool)> = guard
            .iter()
            .filter(|(_, &at)| at <= cutoff)
            .map(|(id, &at)| (at, id.clone(), false))
            .chain(
                quick
                    .iter()
                    .filter(|(_, &at)| at <= quick_cutoff)
                    .map(|(id, &at)| (at, id.clone(), true)),
            )
            .collect();
        due.sort(); // (parked_at, asset_id) — oldest first, ties broken deterministically
        due.truncate(max);

        let mut ids = Vec::with_capacity(due.len());
        for (_, id, from_quick) in due {
            if from_quick {
                quick.remove(&id);
            } else {
                guard.remove(&id);
            }
            ids.push(id);
        }
        ids
    }

    /// Forget parked tokens outright — the fleet no longer wants them (§4.1). Distinct from
    /// [`Self::take_due`]: nothing is handed to rehab, the sit-out simply stops existing, so a
    /// token unsubscribed while parked cannot resurface an hour later on a connection nobody asked
    /// for it to be on. WS_HEALTH D10: from both maps.
    async fn forget(&self, asset_ids: &[String]) {
        if asset_ids.is_empty() {
            return;
        }
        let mut guard = self.parked.lock().await;
        let mut quick = self.quick.lock().await;
        for id in asset_ids {
            guard.remove(id);
            quick.remove(id);
        }
    }

    /// WS_HEALTH D10: the tokens in both maps.
    async fn len(&self) -> usize {
        let parked = self.parked.lock().await;
        let quick = self.quick.lock().await;
        parked.len() + quick.len()
    }
}

/// WS_HEALTH D9: after an error, how long to wait and the next wait. A healthy connection — every
/// token sent its `book` — starts again from 1 s; otherwise the wait doubles to 30 s, as before.
fn wait_after_error(backoff: Duration, healthy: bool) -> (Duration, Duration) {
    let wait = if healthy { Duration::from_secs(1) } else { backoff };
    (wait, (wait * 2).min(Duration::from_secs(30)))
}

/// One connection's forever reconnect loop with capped backoff, plus the strike accounting that
/// decides when a token stops being worth subscribing to.
///
/// `assigned` is this connection's chunk membership as the supervisor maintains it — `None` for the
/// rehab connection, which owns no chunk. The *live* subscription set is derived from it and is not
/// the same thing: tokens leave it when they hit [`MAX_SNAPSHOT_STRIKES`], and — on the rehab
/// connection (`intake`) — join it as sit-outs expire.
///
/// A change on `assigned` **reconnects** this connection with the new set (§4.3). Polymarket is not
/// assumed to accept an incremental subscribe on a live socket, and the reconnect re-snapshots at
/// most [`CHUNK_SIZE`] tokens against the existing 12 s deadline.
///
/// A recovered token is deliberately **not** handed back to its original chunk. Books are routed
/// by `asset_id`, so which connection delivers an update does not matter, and moving a live token
/// between connections would cost a tear-down on both.
async fn run_one_connection(
    conn: String,
    mut assigned: Option<watch::Receiver<Arc<Vec<String>>>>,
    books: Arc<PolyBooks>,
    pool: Arc<RehabPool>,
    intake: bool,
) {
    let mut live: Vec<String> = Vec::new();
    // Consecutive missed snapshots per token. An id is absent when its count is zero, so a healthy
    // connection keeps this map empty.
    let mut strikes: HashMap<String, u32> = HashMap::new();
    // Rehab only: tokens already reported as recovered, so one recovery logs one line.
    let mut recovered: HashSet<String> = HashSet::new();
    // Tokens this connection has pruned. They belong to the rehab pool now, and re-reading the
    // chunk assignment must not quietly hand them back — an assignment that has not changed for
    // them is not new information, and a dead token would otherwise rejoin a healthy shard on the
    // next unrelated market add.
    let mut pruned_here: HashSet<String> = HashSet::new();
    let mut backoff = Duration::from_secs(1);
    // POLY_BOOK_CHECK D-N: this socket's resync budget. Owned here so it lives across reconnects.
    let mut budget = SocketBudget::default();

    loop {
        if let Some(rx) = assigned.as_mut() {
            let want = rx.borrow_and_update().clone();
            live = apply_assignment(&live, &want, &mut pruned_here, &mut strikes);
        }
        if intake {
            // Rehab has no chunk assignment to be re-pointed by, so this is the only thing that
            // ever takes a token *off* it. A token that recovered here stays here (§4.2.1), so
            // without this an unsubscribed one would keep its subscription for the life of the
            // process — the one place a universe change could not reach.
            live.retain(|id| books.is_active(id));
            let mut due = pool.take_due(REHAB_DELAY, CHUNK_SIZE.saturating_sub(live.len())).await;
            // A token the fleet dropped while it was parked is simply let go here rather than
            // re-subscribed; `forget` covers the ones already gone when the change landed.
            due.retain(|id| books.is_active(id));
            if !due.is_empty() {
                announce(
                    &conn,
                    &format!(
                        "re-subscribing {} token(s) after their sit-out: {}",
                        due.len(),
                        describe_assets(&due, &books, usize::MAX)
                    ),
                );
                live.extend(due);
                live.sort();
                live.dedup();
            }
        }

        // Normally only the rehab connection, which is idle until something is pruned — but a
        // chunk lands here too, either before its first assignment arrives or after every one of
        // its tokens has been unsubscribed or rehabilitated away. Either way there is nothing to
        // subscribe to, and a chunk waits on its assignment rather than on a clock.
        if live.is_empty() {
            match assigned.as_mut() {
                Some(rx) => {
                    if rx.changed().await.is_err() {
                        return; // the supervisor is gone; so is this connection's reason to exist
                    }
                }
                None => time::sleep(REHAB_POLL).await,
            }
            continue;
        }

        // Filled in by `snapshot_watch` when the deadline fires, and only then: a socket that died
        // before the deadline tells us nothing about any token, and must not cost anyone a strike.
        let verdict: Mutex<Option<HashSet<String>>> = Mutex::new(None);
        let outcome =
            connect_and_run(&conn, &live, &books, &verdict, assigned.as_mut(), &mut budget).await;
        // WS_HEALTH D1: whatever ended it, this socket no longer keeps these books. Before the
        // strikes and before the wait.
        darken(&live, &books);

        let verdict = verdict.into_inner();
        // WS_HEALTH D9: healthy = the 12 s deadline passed with every token's `book` in.
        let healthy = verdict.as_ref().is_some_and(HashSet::is_empty);
        if let Some(missing) = verdict {
            // Stop quoting anything the venue declined to confirm, now rather than at the fifth
            // strike. Blanking an already-empty book is a no-op, so this costs nothing on a token
            // that never had levels; it exists for the one that was healthy for hours and then
            // went dark, which is the case that can put a real but stale price in front of the
            // arb engine.
            blank_books(&books_to_blank(&missing, live.len()), &books).await;

            if intake {
                report_recoveries(&conn, &live, &missing, &mut recovered, &books);
            }
            let limit = strike_limit(missing.len(), live.len());
            let pruned = apply_strikes(&mut strikes, &live, &missing, limit);
            if !pruned.is_empty() {
                let dropped: HashSet<&String> = pruned.iter().collect();
                live.retain(|id| !dropped.contains(id));
                recovered.retain(|id| !dropped.contains(id));
                // Blank before parking: an unsubscribed token receives no further updates, so
                // whatever levels it holds would otherwise stay quotable forever.
                blank_books(&pruned, &books).await;
                pruned_here.extend(pruned.iter().cloned());
                // WS_HEALTH D10: from a chunk, rehab first tries it after REHAB_FIRST_DELAY; a
                // token that fails in rehab sits out the full REHAB_DELAY again.
                let sit_out = if intake {
                    pool.park(&pruned).await;
                    REHAB_DELAY
                } else {
                    pool.park_first(&pruned).await;
                    REHAB_FIRST_DELAY
                };
                announce(
                    &conn,
                    &format!(
                        "pruned {} token(s) after {limit} consecutive missed snapshot(s); \
                         books blanked, {} still subscribed here, rehab pool now holds {}, \
                         next try in {:?}: {}",
                        pruned.len(),
                        live.len(),
                        pool.len().await,
                        sit_out,
                        describe_assets(&pruned, &books, usize::MAX)
                    ),
                );
            }
        }

        match outcome {
            Ok(()) => {
                println!("[{}] : [poly-ws#{conn}] connection closed; reconnecting...", get_timestamp_ist());
                backoff = Duration::from_secs(1);
            }
            Err(e) => {
                let (wait, next) = wait_after_error(backoff, healthy);
                eprintln!("[{}] : [poly-ws#{conn}] {e}; reconnecting in {wait:?}", get_timestamp_ist());
                time::sleep(wait).await;
                backoff = next;
                continue;
            }
        }
        time::sleep(Duration::from_secs(1)).await;
    }
}

/// Bring a connection's live subscription set in line with the chunk assignment it has just been
/// handed, returning the new set (sorted, as the subscribe frame and every log line want it).
///
/// Three rules, and the third is the one that is easy to get wrong:
///
/// * a token no longer assigned here **leaves**, and takes its strike count with it — it is not
///   this connection's problem any more, and a stale count would follow it back on a re-subscribe;
/// * a token newly assigned here **joins**;
/// * a token this connection has **pruned** does not rejoin, however often the assignment is
///   re-read. It is parked in the rehab pool and only rehab may bring it back. Without this, any
///   unrelated market add would re-cut the chunk's set and silently undo every prune on it.
///
/// A token dropped from the assignment is also released from `pruned_here`: the fleet has let it
/// go, so if it is ever subscribed again it deserves a clean slate.
fn apply_assignment(
    live: &[String],
    assigned: &[String],
    pruned_here: &mut HashSet<String>,
    strikes: &mut HashMap<String, u32>,
) -> Vec<String> {
    let want: HashSet<&String> = assigned.iter().collect();
    strikes.retain(|id, _| want.contains(id));
    pruned_here.retain(|id| want.contains(id));

    let mut next: Vec<String> = live.iter().filter(|id| want.contains(*id)).cloned().collect();
    for id in assigned {
        if !next.contains(id) && !pruned_here.contains(id) {
            next.push(id.clone());
        }
    }
    next.sort();
    next.dedup();
    next
}

/// Which books to clear when a snapshot deadline finds `missing` of `total` subscribed assets
/// silent. Sorted, and empty when there is nothing to do.
///
/// A **partial** miss is a statement about tokens: the connection demonstrably works — other
/// assets on it snapshotted — so the ones that stayed silent are markets the venue has stopped
/// confirming, and their levels must stop being quotable immediately.
///
/// A miss of **everything** is a statement about the socket, not about any token: the subscription
/// was silently ignored, which is the failure the chunking and the watchdog exist for. It says
/// nothing about any individual market, and the reconnect a second later re-snapshots the lot — so
/// blanking here would take a whole shard's markets dark on every transient subscribe hiccup, for
/// no information gained. Those books are left alone, and the prune blanks them later if the
/// silence turns out to be real.
fn books_to_blank(missing: &HashSet<String>, total: usize) -> Vec<String> {
    if missing.is_empty() || missing.len() >= total {
        return Vec::new();
    }
    let mut silent: Vec<String> = missing.iter().cloned().collect();
    silent.sort();
    silent
}

/// Apply one snapshot verdict to the running strike counts, returning the tokens that just reached
/// `limit` — sorted, and cleared from `strikes` so a token returning from rehab starts fresh.
///
/// Every id in `live` is accounted for: present in `missing` costs a strike, absent clears the
/// count outright. That reset is what makes the count **consecutive** rather than cumulative — a
/// token that misses four deadlines and then delivers one is back to zero, not one strike from
/// being pruned.
fn apply_strikes(
    strikes: &mut HashMap<String, u32>,
    live: &[String],
    missing: &HashSet<String>,
    limit: u32,
) -> Vec<String> {
    let mut pruned = Vec::new();
    for id in live {
        if !missing.contains(id) {
            strikes.remove(id);
            continue;
        }
        let count = strikes.entry(id.clone()).or_insert(0);
        *count += 1;
        if *count >= limit {
            pruned.push(id.clone());
        }
    }
    for id in &pruned {
        strikes.remove(id);
    }
    pruned.sort();
    pruned
}

/// WS_HEALTH D10: the strikes a silent token may take on this socket. A partial miss proves the
/// socket works, so the silent ones go at once; a miss of everything is the socket's fault.
fn strike_limit(missing: usize, live: usize) -> u32 {
    if missing > 0 && missing < live {
        1
    } else {
        MAX_SNAPSHOT_STRIKES
    }
}

/// Blank the books of tokens leaving the subscription set, so nothing quotes levels the feed has
/// stopped maintaining. Empty levels make `best_ask`/`best_bid` return `None`, which is how the
/// arb engine already expresses "no market here".
///
/// `tick_size` is left alone — it is market metadata rather than a quote, and re-reading it would
/// cost a REST call for no gain. Notifying on a removal is deliberate: a consumer parked on
/// `change` should learn the quotes went away rather than hold a view the feed has abandoned.
async fn blank_books(asset_ids: &[String], books: &PolyBooks) {
    for id in asset_ids {
        // `unit`, not `routed`: this is called both for a token that is still subscribed (a prune)
        // and for one whose subscription has just been withdrawn, and the second is exactly the
        // case whose levels must stop being quotable.
        let Some(token) = books.unit(id) else { continue };
        token.bids.lock().await.clear();
        token.asks.lock().await.clear();
        token.notify();
    }
}

/// WS_HEALTH D1: the socket carrying `asset_ids` has ended, so none of their books is kept up to
/// date until the next connect's snapshot. Turn each token dark and wake its markets, only where a
/// flag turned. Returns how many tokens turned. The levels stay exactly as they are (D2, WH-T1).
fn darken(asset_ids: &[String], books: &PolyBooks) -> usize {
    let mut turned = 0;
    for id in asset_ids {
        let Some(token) = books.unit(id) else { continue };
        if token.set_dark(true) {
            token.notify();
            turned += 1;
        }
    }
    turned
}

/// Log the rehab tokens that snapshotted this cycle, once each. This is the line that answers
/// whether a pruned token ever comes back on its own; if it never appears, prunes are permanent in
/// practice and the sit-out is only costing a connection attempt an hour.
fn report_recoveries(
    conn: &str,
    live: &[String],
    missing: &HashSet<String>,
    recovered: &mut HashSet<String>,
    books: &PolyBooks,
) {
    let fresh: Vec<String> = live
        .iter()
        .filter(|id| !missing.contains(*id) && !recovered.contains(*id))
        .cloned()
        .collect();
    if fresh.is_empty() {
        return;
    }
    recovered.extend(fresh.iter().cloned());
    announce(
        conn,
        &format!(
            "{} token(s) recovered and are streaming again: {}",
            fresh.len(),
            describe_assets(&fresh, books, usize::MAX)
        ),
    );
}

/// Write one prune-lifecycle event to both the console and [`PRUNE_LOG`]. The console copy keeps
/// the operator's live view honest about the universe shrinking; the file copy is the history,
/// and is the only one that carries every name rather than a truncated sample.
fn announce(conn: &str, event: &str) {
    eprintln!("[{}] : [poly-ws#{conn}] {event}", get_timestamp_ist());
    log_event(PRUNE_LOG, &format!("[poly-ws#{conn}] {event}"));
}

/// VENUE_HALT: a `market_resolved` event: the market's tokens, and the winner when given.
#[derive(Debug, Clone, PartialEq)]
pub struct PolyResolved {
    /// `assets_ids`: every token id of the market.
    pub assets: Vec<String>,
    /// `winning_asset_id`, when present and not empty. Logged only.
    pub winning_asset: Option<String>,
}

/// VENUE_HALT: where `market_resolved` events go. Set once, by the daemon, before its first
/// connection. While it is unset (the single-process binary, every test) the subscribe frame and
/// the event handling are exactly as before.
static RESOLVED_SINK: std::sync::OnceLock<mpsc::UnboundedSender<PolyResolved>> =
    std::sync::OnceLock::new();

/// Whether the first `market_resolved` of this process has been logged.
static FIRST_RESOLVED_LOGGED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Set the sink. `false` when it was already set (the first one stays).
pub fn enable_resolved_events(tx: mpsc::UnboundedSender<PolyResolved>) -> bool {
    RESOLVED_SINK.set(tx).is_ok()
}

/// The market-channel subscribe frame. `custom` adds `"custom_feature_enabled": true`, which turns
/// on `market_resolved` (and `best_bid_ask` and `new_market`, which this crate ignores). Without it
/// the string is byte for byte what `connect_and_run` sent before VENUE_HALT. Pure.
fn subscribe_frame(asset_ids: &[String], custom: bool) -> String {
    let mut frame = json!({
        "assets_ids": asset_ids,
        "type": "market",
    });
    if custom {
        frame["custom_feature_enabled"] = json!(true);
    }
    frame.to_string()
}

/// VENUE_HALT: `Some` for a `market_resolved` event with at least one token id. `assets_ids` is an
/// array of strings, or a string holding such an array (Gamma writes token lists that way); empty
/// strings are dropped. Pure.
pub fn parse_market_resolved(event: &Value) -> Option<PolyResolved> {
    if event["event_type"].as_str() != Some("market_resolved") {
        return None;
    }
    let listed: Vec<String> = match &event["assets_ids"] {
        Value::Array(items) => items.iter().filter_map(Value::as_str).map(str::to_string).collect(),
        Value::String(s) => serde_json::from_str::<Vec<String>>(s).ok()?,
        _ => return None,
    };
    let assets: Vec<String> = listed.into_iter().filter(|id| !id.is_empty()).collect();
    if assets.is_empty() {
        return None;
    }
    let winning_asset =
        event["winning_asset_id"].as_str().filter(|id| !id.is_empty()).map(str::to_string);
    Some(PolyResolved { assets, winning_asset })
}

async fn connect_and_run(
    conn: &str,
    asset_ids: &[String],
    books: &PolyBooks,
    verdict: &Mutex<Option<HashSet<String>>>,
    assigned: Option<&mut watch::Receiver<Arc<Vec<String>>>>,
    budget: &mut SocketBudget,
) -> Result<()> {
    let ws_url = Url::parse(WS_URL)?;

    // Let tungstenite generate the handshake headers (Sec-WebSocket-Key etc.);
    // we only add the extra headers Polymarket expects.
    let mut req = ws_url.as_str().into_client_request()?;
    req.headers_mut().insert(
        "Origin",
        http::HeaderValue::from_static("https://polymarket.com"),
    );
    req.headers_mut().insert(
        "User-Agent",
        http::HeaderValue::from_static(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:147.0) Gecko/20100101 Firefox/147.0",
        ),
    );

    let (ws_stream, _resp) = connect_async(req).await?;
    println!("[{}] : [poly-ws#{conn}] connected; subscribing to {} tokens", get_timestamp_ist(), asset_ids.len());

    let (write, read) = ws_stream.split();
    // WS_HEALTH D8: the frame clock, stamped by every frame of any kind.
    let last_frame_at = Arc::new(AtomicU64::new(now_ms()));
    let mut read = frame_clocked(read, Arc::clone(&last_frame_at));
    let write = Arc::new(Mutex::new(write));

    let subscribe_msg = subscribe_frame(asset_ids, RESOLVED_SINK.get().is_some());
    write.lock().await.send(Message::Text(subscribe_msg)).await?;

    // Watchdog state, updated by the read loop as frames arrive:
    //   `pending`      — assets still awaiting their initial `book` snapshot.
    //   `last_data_at` — epoch-ms of the most recent *data* frame (Text/Binary; pongs excluded).
    let pending: Arc<Mutex<HashSet<String>>> =
        Arc::new(Mutex::new(asset_ids.iter().cloned().collect()));
    let last_data_at = Arc::new(AtomicU64::new(now_ms()));

    // POLY_WS_PING D1: Polymarket's keepalive is the text frame PING every 10 s, not a WS ping.
    // Aborted when this connection ends; if a send fails it ends the connection (D3).
    let mut keepalive = tokio::spawn(keepalive_loop(Arc::clone(&write), KEEPALIVE_EVERY));

    // Run the read loop against two watchdogs. If either watchdog wins, the connection is
    // considered frozen and we return an error so `run_one_connection` reconnects + re-subscribes
    // (Polymarket re-snapshots every asset on connect, so the books self-heal).
    let result = tokio::select! {
        r = read_loop(&mut read, books, &pending, &last_data_at, conn) => r,
        missing = snapshot_watch(&pending, SNAPSHOT_TIMEOUT, verdict) => Err(anyhow!(
            "watchdog: {}/{} asset(s) never sent an initial book snapshot within {:?}{}: {}",
            missing.len(),
            asset_ids.len(),
            SNAPSHOT_TIMEOUT,
            // `run_one_connection` blanks these on the way out — but only on a partial miss; an
            // all-miss is a socket failure and leaves the books for the reconnect. See
            // [`books_to_blank`].
            if missing.len() < asset_ids.len() { ", books blanked" } else { "" },
            describe_assets(&missing, books, MAX_NAMED_ASSETS)
        )),
        () = idle_watch(&last_data_at, IDLE_TIMEOUT) => Err(anyhow!(
            "watchdog: no market data for {:?}",
            IDLE_TIMEOUT
        )),
        () = idle_watch(&last_frame_at, FRAME_TIMEOUT) => Err(anyhow!(
            "watchdog: no frame of any kind for {:?} (PONG included)",
            FRAME_TIMEOUT
        )),
        // POLY_WS_PING D3: a PING that cannot be sent means the socket is gone. Reconnect now
        // rather than read on with no keepalive.
        sent = &mut keepalive => Err(anyhow!(
            "keepalive: PING send failed: {}",
            sent.unwrap_or_else(|e| format!("the keepalive task ended: {e}"))
        )),
        // §4.3: the chunk's membership moved. Reconnect with the new set rather than trying to
        // amend a live subscription — `Ok` so the caller treats it as a clean close and does not
        // back off, since nothing failed.
        () = wait_for_reassignment(assigned) => {
            println!(
                "[{}] : [poly-ws#{conn}] subscription set changed; reconnecting with the new one",
                get_timestamp_ist()
            );
            Ok(())
        }
        // POLY_BOOK_CHECK BC§4.6: the check asked for a reconnect (it logged why). `Ok`, as the
        // reassignment arm, so the caller reconnects after 1 s with no backoff.
        _reason = check_watch(conn, asset_ids, books, &*write, budget) => Ok(()),
    };

    keepalive.abort();
    result
}

/// POLY_BOOK_CHECK P-3: every CHECK_TICK_MS, run each busy token's check; send its resync frames, or
/// ask for a reconnect. Resolves only when the socket must reconnect, with the reason.
async fn check_watch<W>(
    conn: &str,
    asset_ids: &[String],
    books: &PolyBooks,
    write: &Mutex<W>,
    budget: &mut SocketBudget,
) -> String
where
    W: Sink<Message> + Unpin,
    W::Error: std::fmt::Display,
{
    let custom = RESOLVED_SINK.get().is_some();
    check_on_connect(asset_ids, books, now_ms());
    let mut tick = time::interval(Duration::from_millis(CHECK_TICK_MS));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    tick.tick().await; // the first tick is instant; skip it, so the first check is after the books
    loop {
        tick.tick().await;
        if let Some(reason) =
            check_tick(conn, asset_ids, books, write, budget, custom, now_ms()).await
        {
            return reason;
        }
    }
}

/// The socket has just connected and subscribed: every busy token on it gets its initial `book`
/// now, which is the fresh one. So a `Wrong` or `Resyncing` token's time-out counts from this
/// connect (`reconnecting`), and that book clears it (BC§4.6).
fn check_on_connect(asset_ids: &[String], books: &PolyBooks, now: u64) {
    for id in asset_ids {
        let Some(token) = books.routed(id) else { continue };
        if token.check.is_busy() {
            token.check.reconnecting(now);
        }
    }
}

/// One tick of [`check_watch`] at `now`. `Some(reason)` when the socket must reconnect.
///
/// `write` is any sink of frames: the socket's write half, or a `Vec` in the tests. Each frame
/// takes the write lock on its own, as the ping task does. No lock is held across a `BookCheck`
/// call: our top is copied out first (BC-T5).
async fn check_tick<W>(
    conn: &str,
    asset_ids: &[String],
    books: &PolyBooks,
    write: &Mutex<W>,
    budget: &mut SocketBudget,
    custom: bool,
    now: u64,
) -> Option<String>
where
    W: Sink<Message> + Unpin,
    W::Error: std::fmt::Display,
{
    for id in asset_ids {
        // BC-T10: only the busy tokens are visited.
        let Some(token) = books.routed(id) else { continue };
        if !token.check.is_busy() {
            continue;
        }
        let ours = our_top(&token).await;
        let was_wrong = token.check.is_wrong();
        let (events, action) = token.check.tick(ours, now);
        log_check_events(conn, &token.label, &events);
        if token.check.is_wrong() != was_wrong {
            token.notify();
        }
        match action {
            None => {}
            Some(Action::Resync) => {
                if PER_TOKEN_RESYNC && budget.allow_token(now) {
                    let frames = resync_frames(id, custom);
                    for frame in &frames {
                        if let Err(e) = write.lock().await.send(Message::Text(frame.clone())).await
                        {
                            let reason = format!("a resync frame could not be sent: {e}");
                            check_log(&format!("[poly-ws#{conn}] book check : {reason}"));
                            return Some(reason);
                        }
                    }
                    budget.note_token(now);
                    token.check.resync_sent(now);
                    check_log(&format!(
                        "[poly-ws#{conn}] book check : {} — resubscribe sent ({} frame(s))",
                        token.label,
                        frames.len()
                    ));
                } else if budget.allow_reconnect(now) {
                    let reason = if PER_TOKEN_RESYNC {
                        "socket limit"
                    } else {
                        "per-token resubscribe is off"
                    };
                    return Some(reconnect_for_check(conn, asset_ids, books, budget, now, reason));
                }
                // Otherwise wait: the token stays wrong, and the next tick asks again.
            }
            Some(Action::Reconnect) if budget.allow_reconnect(now) => {
                let reason = "no fresh book after the resubscribe";
                return Some(reconnect_for_check(conn, asset_ids, books, budget, now, reason));
            }
            // A time-out with no reconnect left in the budget: wait, as above.
            Some(Action::Reconnect) => {}
        }
    }
    None
}

/// BC§4.6: the socket reconnects for the check. Every busy token learns its next `book` is the
/// fresh one; the budget notes the reconnect. Never `deactivate`, `blank_books` or `pending`
/// (BC-T3): the new socket's `book`s must be routed.
fn reconnect_for_check(
    conn: &str,
    asset_ids: &[String],
    books: &PolyBooks,
    budget: &mut SocketBudget,
    now: u64,
    reason: &str,
) -> String {
    let mut wrong = Vec::new();
    for id in asset_ids {
        let Some(token) = books.routed(id) else { continue };
        if !token.check.is_busy() {
            continue;
        }
        token.check.reconnecting(now);
        if token.check.is_wrong() {
            wrong.push(id.clone());
        }
    }
    budget.note_reconnect(now);
    book_check::count_reconnect();
    check_log(&format!(
        "[poly-ws#{conn}] book check : reconnecting the socket for {} token(s) ({reason}): {}",
        wrong.len(),
        describe_assets(&wrong, books, MAX_NAMED_ASSETS)
    ));
    reason.to_string()
}

/// POLY_BOOK_CHECK D-F: the daemon passes on an engine's "this token's book is wrong". Marks the
/// token wrong at once and wakes every market on it; the token's socket starts the resync on its
/// next tick. `false` when the token is unknown, or already wrong (nothing changed).
pub fn report_book_wrong(books: &PolyBooks, asset_id: &str, why: &str) -> bool {
    // `unit`, not `routed`: a report for a token that has just left is harmless, and its tick
    // never runs.
    let Some(token) = books.unit(asset_id) else {
        return false;
    };
    if !token.check.report(why, now_ms()) {
        return false;
    }
    token.notify();
    check_log(&format!(
        "[poly-ws] book check : {} — reported wrong ({why}) → stale; resubscribing",
        token.label
    ));
    true
}

/// Resolve when this connection's chunk assignment changes. A connection with no chunk — rehab —
/// parks forever, so the branch never wins there.
async fn wait_for_reassignment(rx: Option<&mut watch::Receiver<Arc<Vec<String>>>>) {
    match rx {
        Some(rx) => {
            // An `Err` is the supervisor going away, which cannot happen while the process lives;
            // park rather than spin if it ever does.
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

/// Resolve once the snapshot deadline passes, returning the assets that still have not delivered
/// their initial `book`. If none are missing (subscription healthy) it parks forever, so this
/// branch of the `select!` never wins.
///
/// Either way it records the outcome in `verdict` first. The healthy case has to be recorded too,
/// even though it resolves nothing here: it is what clears the strike counts of every token that
/// did deliver, and without it a count would accumulate across unrelated failures instead of
/// consecutive ones.
async fn snapshot_watch(
    pending: &Mutex<HashSet<String>>,
    deadline: Duration,
    verdict: &Mutex<Option<HashSet<String>>>,
) -> Vec<String> {
    time::sleep(deadline).await;
    let missing: HashSet<String> = pending.lock().await.clone();
    *verdict.lock().await = Some(missing.clone());

    if missing.is_empty() {
        std::future::pending::<()>().await;
    }
    let mut missing: Vec<String> = missing.into_iter().collect();
    missing.sort();
    missing
}

/// How many silent assets to name in a watchdog message before summarizing the rest. A whole
/// chunk can go quiet at once (100 tokens), and the full list would bury the log.
const MAX_NAMED_ASSETS: usize = 12;

/// Render silent asset ids as market names for the log — a bare token id says nothing about which
/// market stopped snapshotting, which is usually a market that just closed or resolved. Sorted by
/// name so repeated watchdog trips over the same markets read identically.
///
/// `limit` caps how many are named before the rest are summarised as a count: the reconnect
/// chatter passes [`MAX_NAMED_ASSETS`], while the prune log passes `usize::MAX` — a permanent
/// change to the quoted universe is worth every name, however long the list.
fn describe_assets(asset_ids: &[String], books: &PolyBooks, limit: usize) -> String {
    let mut names: Vec<String> = asset_ids
        .iter()
        .map(|id| match books.unit(id) {
            Some(book) => book.label.clone(),
            // Not in the routing map: can't happen (we subscribe to its keys), so show the raw id.
            None => format!("<unknown token {id}>"),
        })
        .collect();
    names.sort();

    let extra = names.len().saturating_sub(limit);
    names.truncate(limit);
    let mut out = names.join("; ");
    if extra > 0 {
        out.push_str(&format!("; +{extra} more"));
    }
    out
}

/// Polymarket's keepalive (POLY_WS_PING D1): the text frame `PING`, first at once and then every
/// `every`, on the connection's shared write half. Returns only when a send fails, with the error's
/// text, so that `connect_and_run` ends the connection (D3). Never logged (D5).
async fn keepalive_loop<K>(write: Arc<Mutex<K>>, every: Duration) -> String
where
    K: Sink<Message> + Unpin,
    K::Error: std::fmt::Display,
{
    let mut tick = time::interval(every);
    // A send held up behind the write lock must not be followed by a burst of PINGs.
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await; // the first tick is immediate: the first PING follows the subscribe
        if let Err(e) = write.lock().await.send(Message::Text("PING".to_string())).await {
            return e.to_string();
        }
    }
}

/// WS_HEALTH D8: `read`, with every item — any frame, `PONG` included, or an error — stamping
/// `clock` before `read_loop` sees it.
fn frame_clocked<S>(read: S, clock: Arc<AtomicU64>) -> impl Stream<Item = S::Item> + Unpin
where
    S: Stream + Unpin,
{
    read.inspect(move |_| clock.store(now_ms(), Ordering::Relaxed))
}

/// Resolve once no data frame has arrived for `timeout`, polling the `last_data_at` clock that
/// the read loop stamps on every data frame. WS pongs and the text `PONG` are excluded from that
/// clock, so an app-level freeze that still answers pings is still detected.
async fn idle_watch(last_data_at: &AtomicU64, timeout: Duration) {
    let timeout_ms = timeout.as_millis() as u64;
    let mut tick = time::interval(Duration::from_secs(5));
    tick.tick().await; // interval's first tick fires immediately; skip it
    loop {
        tick.tick().await;
        if now_ms().saturating_sub(last_data_at.load(Ordering::Relaxed)) >= timeout_ms {
            return;
        }
    }
}

async fn read_loop<S>(
    read: &mut S,
    books: &PolyBooks,
    pending: &Mutex<HashSet<String>>,
    last_data_at: &AtomicU64,
    conn: &str,
) -> Result<()>
where
    S: StreamExt<Item = std::result::Result<Message, tungstenite::Error>> + Unpin,
{
    while let Some(msg) = read.next().await {
        let msg = msg?;
        match msg {
            Message::Text(t) => {
                // POLY_WS_PING D2: the answer to our PING is not market data. Stamping it would
                // keep the idle watchdog from ever firing on a socket that answers PING but sends
                // no books.
                if t == "PONG" {
                    continue;
                }
                let recv_us = now_us();
                last_data_at.store(now_ms(), Ordering::Relaxed);
                if ws_debug() {
                    println!("[{}] : [poly-ws#{conn}] RECV: {t}", get_timestamp_ist());
                }
                if let Err(e) = handle_message(&t, books, pending, recv_us).await {
                    eprintln!("[{}] : [poly-ws#{conn}] handle error: {e}", get_timestamp_ist());
                }
            }
            Message::Binary(b) => {
                let recv_us = now_us();
                last_data_at.store(now_ms(), Ordering::Relaxed);
                if let Ok(s) = String::from_utf8(b) {
                    if ws_debug() {
                        println!("[{}] : [poly-ws#{conn}] RECV BINARY: {s}", get_timestamp_ist());
                    }
                    if let Err(e) = handle_message(&s, books, pending, recv_us).await {
                        eprintln!("[{}] : [poly-ws#{conn}] handle error: {e}", get_timestamp_ist());
                    }
                } else {
                    // POLY_BOOK_CHECK D-G: no longer dropped in silence.
                    book_check::count_non_utf8();
                }
            }
            Message::Close(frame) => {
                println!("[{}] : [poly-ws#{conn}] server closed: {frame:?}", get_timestamp_ist());
                return Ok(());
            }
            Message::Ping(_) | Message::Pong(_) => {}
            _ => {}
        }
    }
    Ok(())
}

/// Parse a frame and dispatch each contained event. Frames may be a single object or an array
/// of events; non-JSON frames (e.g. a bare "PONG") are ignored.
async fn handle_message(
    text: &str,
    books: &PolyBooks,
    pending: &Mutex<HashSet<String>>,
    recv_us: u64,
) -> Result<()> {
    let value: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => {
            // POLY_BOOK_CHECK D-G: counted and logged, not dropped in silence.
            if text != "PONG" {
                book_check::count_non_json();
                if once_a_minute(&NON_JSON_LOGGED, recv_us / 1_000) {
                    let head: String = text.chars().take(120).collect();
                    check_log(&format!(
                        "[poly-ws] book check : a frame that is not JSON ({} bytes): {head}",
                        text.len()
                    ));
                }
            }
            return Ok(());
        }
    };

    match value {
        Value::Array(items) => {
            for item in &items {
                handle_event(item, books, pending, recv_us).await?;
            }
        }
        obj => handle_event(&obj, books, pending, recv_us).await?,
    }
    Ok(())
}

async fn handle_event(
    event: &Value,
    books: &PolyBooks,
    pending: &Mutex<HashSet<String>>,
    recv_us: u64,
) -> Result<()> {
    match event["event_type"].as_str() {
        Some("book") => {
            let result = apply_book_snapshot(event, books, recv_us).await;
            // This asset has delivered its initial snapshot, so the watchdog no longer waits on
            // it. Removing an already-removed id (later re-snapshots) is a harmless no-op.
            if let Some(asset_id) = event["asset_id"].as_str() {
                pending.lock().await.remove(asset_id);
            }
            result
        }
        Some("price_change") => apply_price_change(event, books, recv_us).await,
        Some("tick_size_change") => apply_tick_size_change(event, books).await,
        // VENUE_HALT: handed on to the daemon when it set a sink; nothing else changes. No book, no
        // tick and no pending entry is touched here.
        Some("market_resolved") => {
            if let Some(tx) = RESOLVED_SINK.get() {
                if !FIRST_RESOLVED_LOGGED.swap(true, Ordering::Relaxed) {
                    println!(
                        "[{}] : [poly-ws] first market_resolved: {event}",
                        get_timestamp_ist()
                    );
                }
                if let Some(resolved) = parse_market_resolved(event) {
                    let _ = tx.send(resolved);
                }
            }
            Ok(())
        }
        // last_trade_price / best_bid_ask / new_market / etc. are not needed for book maintenance.
        _ => Ok(()),
    }
}

/// The tick sizes Polymarket uses. A `new_tick_size` outside this set is not written.
const KNOWN_TICKS: [f64; 4] = [0.1, 0.01, 0.001, 0.0001];

/// A market's tick changed (it does so when the price crosses 0.96 or 0.04). Write the new value
/// and wake the market so the daemon's publish round sends `TickSize`.
///
/// Metadata, not a quote: the stamp, the bids and the asks are left alone. `old_tick_size` is not
/// read. YES and NO share one tick `Arc` in the daemon, so a write through this token reaches both.
async fn apply_tick_size_change(event: &Value, books: &PolyBooks) -> Result<()> {
    let Some(asset_id) = event["asset_id"].as_str() else {
        return Ok(());
    };
    let Some(token) = books.routed(asset_id) else {
        return Ok(());
    };

    let raw = &event["new_tick_size"];
    let new = as_f64_lenient(raw);
    if !KNOWN_TICKS.iter().any(|t| (t - new).abs() < 1e-12) {
        eprintln!("[poly-ws] tick_size_change for {}: unusable new_tick_size {raw}", token.label);
        return Ok(());
    }

    let old = {
        let mut guard = token.tick_size.lock().await;
        let old = *guard;
        if (old - new).abs() < 1e-12 {
            return Ok(());
        }
        *guard = new;
        old
    };
    println!(
        "[{}] : [poly-ws] tick_size_change {}: {old} -> {new}",
        get_timestamp_ist(),
        token.label
    );
    token.notify();
    Ok(())
}

/// The venue's own timestamp on a market-channel event: `timestamp`, epoch milliseconds, sent as
/// a string (a number is accepted too). 0 when absent or unparseable.
fn event_ms(event: &Value) -> u64 {
    match &event["timestamp"] {
        Value::String(s) => s.parse::<u64>().unwrap_or(0),
        Value::Number(n) => n.as_u64().unwrap_or(0),
        _ => 0,
    }
}

/// Full book snapshot for one asset: replace both sides.
async fn apply_book_snapshot(book: &Value, books: &PolyBooks, recv_us: u64) -> Result<()> {
    let asset_id = book["asset_id"].as_str().unwrap_or("");
    // `routed`, so a frame still in flight for a token the fleet has just unsubscribed is dropped
    // rather than re-populating a book that was deliberately blanked (§4.3).
    let Some(token) = books.routed(asset_id) else {
        return Ok(());
    };

    *token.bids.lock().await = parse_levels(&book["bids"])?;
    *token.asks.lock().await = parse_levels(&book["asks"])?;

    if let Some(tick) = book["tick_size"].as_str().and_then(|t| t.parse::<f64>().ok()) {
        let old = std::mem::replace(&mut *token.tick_size.lock().await, tick);
        // A snapshot (each subscribe or reconnect) can carry a new tick with no `tick_size_change`
        // frame. Log it, so a tick change is never silent. Not behind `ws_debug()`: it is rare.
        if (old - tick).abs() >= 1e-12 {
            println!(
                "[{}] : [poly-ws] book snapshot tick {}: {old} -> {tick}",
                get_timestamp_ist(),
                token.label
            );
        }
    }

    sort_levels(&token.bids, &token.asks).await;
    token.stamp.set(FeedStamp { venue_ms: event_ms(book), recv_us });
    // POLY_BOOK_CHECK BC§4.5: a fresh book clears a wrong token (not a held one, P-6).
    let events = token.check.on_snapshot(recv_us / 1_000);
    log_check_events("", &token.label, &events);
    // WS_HEALTH D1/D3: a `book` is the whole book again, written above, so the token is lit. After
    // the write, never before it (WH-T2). A `price_change` never clears.
    token.set_dark(false);
    token.notify();
    Ok(())
}

/// Incremental price/size updates. Handles both observed Polymarket shapes:
///   { "price_changes": [ { asset_id, price, size, side }, ... ] }
///   { "asset_id": "..", "changes": [ { price, size, side }, ... ] }
async fn apply_price_change(event: &Value, books: &PolyBooks, recv_us: u64) -> Result<()> {
    let venue_ms = event_ms(event);
    let top_asset = event["asset_id"].as_str();

    let changes: Vec<(String, &Value)> = if let Some(arr) = event["price_changes"].as_array() {
        arr.iter()
            .filter_map(|c| {
                c["asset_id"]
                    .as_str()
                    .or(top_asset)
                    .map(|a| (a.to_string(), c))
            })
            .collect()
    } else if let Some(arr) = event["changes"].as_array() {
        arr.iter()
            .filter_map(|c| top_asset.map(|a| (a.to_string(), c)))
            .collect()
    } else {
        return Ok(());
    };

    // POLY_BOOK_CHECK: the check's clock is when this process read the frame.
    let now = recv_us / 1_000;
    for (asset_id, change) in changes {
        let Some(token) = books.routed(&asset_id) else {
            continue;
        };
        // P-1: an entry that does not parse strictly is skipped and counted, never applied.
        let (price, size, side) = match strict_entry(change) {
            Ok(entry) => entry,
            Err(what) => {
                book_check::count_bad_entry();
                if once_a_minute(&BAD_ENTRY_LOGGED, now) {
                    let entry: String = change.to_string().chars().take(200).collect();
                    check_log(&format!(
                        "[poly-ws] book check : skipped a price_change entry ({what}) for {}: {entry}",
                        token.label
                    ));
                }
                continue;
            }
        };

        // BC§4.3: the batch, before the upsert. A later timestamp closes the open batch on the
        // book as the previous batch left it; an earlier one (P-9) is applied but not judged.
        let mut note = venue_ms != 0;
        if venue_ms == 0 {
            book_check::count_no_ts();
        } else if let Some(open) = token.check.open_ts() {
            if venue_ms > open {
                let ours = our_top(&token).await;
                let events = token.check.close_batch(ours, now);
                log_check_events("", &token.label, &events);
            } else if venue_ms < open {
                book_check::count_out_of_order();
                note = false;
            }
        }

        let levels = if side.eq_ignore_ascii_case("BUY") {
            &token.bids
        } else {
            &token.asks
        };
        {
            let mut guard = levels.lock().await;
            upsert_level(&mut guard, price, size);
        }

        sort_levels(&token.bids, &token.asks).await;
        token.stamp.set(FeedStamp { venue_ms, recv_us });
        token.notify();

        if note {
            let theirs = venue_top(&change["best_bid"], &change["best_ask"]);
            let hash = change["hash"].as_str().map(str::to_string);
            token.check.note_entry(venue_ms, theirs, hash, now);
        }
    }

    Ok(())
}

/// P-1: a `price_change` entry's price in (0, 1), size finite and ≥ 0, and side `BUY` or `SELL`
/// (any case). `Err` names what failed, for the log line.
fn strict_entry(change: &Value) -> std::result::Result<(f64, f64, &str), &'static str> {
    let price = strict_f64(&change["price"])
        .filter(|p| *p > 0.0 && *p < 1.0)
        .ok_or("price not a number in (0, 1)")?;
    let size = strict_f64(&change["size"]).filter(|s| *s >= 0.0).ok_or("size not a number ≥ 0")?;
    let side = change["side"]
        .as_str()
        .filter(|s| s.eq_ignore_ascii_case("BUY") || s.eq_ignore_ascii_case("SELL"))
        .ok_or("side not BUY or SELL")?;
    Ok((price, size, side))
}

/// BC§4.3: our top of book, the first level of each side, read under each lock in turn. No lock
/// is held when this returns, so the caller can hand the prices to `BookCheck` (BC-T5).
async fn our_top(token: &PolyTokenBook) -> Top {
    let bid = token.bids.lock().await.first().map(|l| l.price);
    let ask = token.asks.lock().await.first().map(|l| l.price);
    (bid, ask)
}

/// When the bad-entry line was last written, epoch ms (at most one a minute).
static BAD_ENTRY_LOGGED: AtomicU64 = AtomicU64::new(0);
/// When the not-JSON line was last written, epoch ms (at most one a minute).
static NON_JSON_LOGGED: AtomicU64 = AtomicU64::new(0);

/// `true` at most once a minute per `last`, and the first time.
fn once_a_minute(last: &AtomicU64, now: u64) -> bool {
    let prev = last.load(Ordering::Relaxed);
    if prev != 0 && now.saturating_sub(prev) < 60_000 {
        return false;
    }
    last.compare_exchange(prev, now.max(1), Ordering::Relaxed, Ordering::Relaxed).is_ok()
}

/// Write one book-check line (BC§4.9) to stderr and to [`book_check::CHECK_LOG`]. Tests keep the
/// lines in memory instead of writing a log file into the crate.
fn check_log(line: &str) {
    eprintln!("[{}] : {line}", get_timestamp_ist());
    #[cfg(not(test))]
    log_event(book_check::CHECK_LOG, line);
    #[cfg(test)]
    tests::LOGGED.with(|l| l.borrow_mut().push(line.to_string()));
}

/// Log each event of one `BookCheck` call.
fn log_check_events(conn: &str, label: &str, events: &[Event]) {
    for event in events {
        if let Some(line) = event_line(conn, label, event) {
            check_log(&line);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Notify;
    use venue_core::book::OrderBookLevel;

    fn ids(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn missing_set(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    /// The routing map as a live connection holds it: everything known **and** subscribed, which
    /// is the state every one of these tests is asserting behaviour inside.
    fn live_books<const N: usize>(entries: [(&str, &str); N]) -> PolyBooks {
        Registry::from_map_active(
            entries
                .into_iter()
                .map(|(id, label)| (id.to_string(), book_with_levels(label)))
                .collect(),
        )
    }

    fn book_with_levels(label: &str) -> PolyTokenBook {
        PolyTokenBook {
            label: label.to_string(),
            bids: Arc::new(Mutex::new(vec![OrderBookLevel { price: 0.40, size: 100.0 }])),
            asks: Arc::new(Mutex::new(vec![OrderBookLevel { price: 0.60, size: 100.0 }])),
            tick_size: Arc::new(Mutex::new(0.01)),
            change: vec![Arc::new(Notify::new())],
            stamp: Arc::default(),
            check: Default::default(),
            dark: Vec::new(),
        }
    }

    #[test]
    fn event_ms_reads_the_string_and_the_number() {
        assert_eq!(event_ms(&json!({ "timestamp": "1757908892351" })), 1757908892351);
        assert_eq!(event_ms(&json!({ "timestamp": 1234 })), 1234);
        assert_eq!(event_ms(&json!({})), 0);
        assert_eq!(event_ms(&json!({ "timestamp": "x" })), 0);
    }

    #[tokio::test]
    async fn a_price_change_stamps_the_book_it_moved() {
        let books = live_books([("a", "Market / YES"), ("b", "Market / NO")]);

        apply_price_change(
            &json!({
                "event_type": "price_change",
                "timestamp": "1700000000000",
                "price_changes": [{ "asset_id": "a", "price": "0.41", "size": "50", "side": "BUY" }],
            }),
            &books,
            42,
        )
        .await
        .unwrap();

        assert_eq!(
            books.unit("a").unwrap().stamp.get(),
            FeedStamp { venue_ms: 1700000000000, recv_us: 42 }
        );
        assert_eq!(books.unit("b").unwrap().stamp.get(), FeedStamp::default());
    }

    /// A routing map whose token "a" is read by two markets (TEAM_LINKS_SPEC TL§6): one notifier
    /// each, handed back so a test can wait on them.
    fn books_shared_by_two_markets() -> (PolyBooks, Arc<Notify>, Arc<Notify>) {
        let (first, second) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut book = book_with_levels("Market / YES");
        book.change = vec![first.clone(), second.clone()];
        let books = Registry::from_map_active(HashMap::from([("a".to_string(), book)]));
        (books, first, second)
    }

    #[tokio::test]
    async fn a_price_change_wakes_every_market_on_the_token() {
        let (books, first, second) = books_shared_by_two_markets();

        apply_price_change(
            &json!({
                "event_type": "price_change",
                "timestamp": "1700000000000",
                "price_changes": [{ "asset_id": "a", "price": "0.41", "size": "50", "side": "BUY" }],
            }),
            &books,
            42,
        )
        .await
        .unwrap();

        let within = Duration::from_millis(100);
        assert!(tokio::time::timeout(within, first.notified()).await.is_ok(), "first market woke");
        assert!(
            tokio::time::timeout(within, second.notified()).await.is_ok(),
            "second market woke"
        );
    }

    #[tokio::test]
    async fn blanking_wakes_every_market_on_the_token() {
        let (books, first, second) = books_shared_by_two_markets();

        blank_books(&ids(&["a"]), &books).await;

        let within = Duration::from_millis(100);
        assert!(tokio::time::timeout(within, first.notified()).await.is_ok(), "first market woke");
        assert!(
            tokio::time::timeout(within, second.notified()).await.is_ok(),
            "second market woke"
        );
    }

    #[test]
    fn a_missed_deadline_strikes_only_the_missing_tokens() {
        let mut strikes = HashMap::new();
        let pruned = apply_strikes(&mut strikes, &ids(&["a", "b", "c"]), &missing_set(&["b"]), 5);

        assert!(pruned.is_empty(), "one strike is nowhere near the limit");
        assert_eq!(strikes.get("b"), Some(&1));
        assert!(strikes.get("a").is_none(), "a delivered, so it carries no count");
        assert!(strikes.get("c").is_none());
    }

    /// The invariant the whole policy rests on: strikes are consecutive, not cumulative. Four
    /// misses followed by one delivered snapshot puts the token back to zero, so the next miss is
    /// strike one — a token that is merely flaky can never accumulate its way to a prune.
    #[test]
    fn one_delivered_snapshot_clears_the_count() {
        let mut strikes = HashMap::new();
        let live = ids(&["a"]);
        for _ in 0..4 {
            assert!(apply_strikes(&mut strikes, &live, &missing_set(&["a"]), 5).is_empty());
        }
        assert_eq!(strikes.get("a"), Some(&4), "one strike short of the limit");

        // The snapshot lands.
        assert!(apply_strikes(&mut strikes, &live, &missing_set(&[]), 5).is_empty());
        assert!(strikes.get("a").is_none(), "the count is cleared, not decremented");

        // ...and the very next miss starts over rather than tipping it over the limit.
        assert!(apply_strikes(&mut strikes, &live, &missing_set(&["a"]), 5).is_empty());
        assert_eq!(strikes.get("a"), Some(&1));
    }

    #[test]
    fn the_fifth_consecutive_miss_prunes_and_resets() {
        let mut strikes = HashMap::new();
        let live = ids(&["a", "b"]);
        for _ in 0..4 {
            assert!(apply_strikes(&mut strikes, &live, &missing_set(&["b", "a"]), 5).is_empty());
        }

        let pruned = apply_strikes(&mut strikes, &live, &missing_set(&["b", "a"]), 5);
        assert_eq!(pruned, ids(&["a", "b"]), "returned sorted");
        assert!(strikes.is_empty(), "a pruned token starts fresh if rehab returns it");
    }

    #[test]
    fn a_healthy_deadline_prunes_nothing_and_leaves_no_state() {
        let mut strikes = HashMap::new();
        let pruned = apply_strikes(&mut strikes, &ids(&["a", "b"]), &missing_set(&[]), 5);
        assert!(pruned.is_empty());
        assert!(strikes.is_empty(), "a healthy connection keeps the map empty");
    }

    /// Tokens that left `live` (pruned, or moved to rehab) must not keep striking from the
    /// sidelines — only ids in `live` are accounted for.
    #[test]
    fn tokens_outside_the_live_set_are_untouched() {
        let mut strikes = HashMap::new();
        strikes.insert("gone".to_string(), 3);
        apply_strikes(&mut strikes, &ids(&["a"]), &missing_set(&["a", "gone"]), 5);
        assert_eq!(strikes.get("gone"), Some(&3), "unchanged: it is not in `live`");
    }

    /// The connection works and named the tokens that did not answer, so those stop being
    /// quotable at once — four strikes before the prune would otherwise get around to it.
    #[test]
    fn a_partial_miss_blanks_exactly_the_silent_tokens() {
        assert_eq!(books_to_blank(&missing_set(&["c", "a"]), 3), ids(&["a", "c"]));
    }

    /// Zero snapshots is a broken socket, not a statement about any market. Blanking here would
    /// take a whole shard dark on every transient subscribe hiccup, so it is deliberately left to
    /// the reconnect — and to the prune, if the silence turns out to be real.
    #[test]
    fn an_all_silent_verdict_blanks_nothing() {
        assert!(books_to_blank(&missing_set(&["a", "b", "c"]), 3).is_empty());
    }

    #[test]
    fn a_healthy_verdict_blanks_nothing() {
        assert!(books_to_blank(&missing_set(&[]), 3).is_empty());
    }

    #[tokio::test]
    async fn a_parked_token_is_withheld_until_its_sit_out_expires() {
        let pool = RehabPool::new();
        pool.park(&ids(&["fresh"])).await;

        assert!(
            pool.take_due(REHAB_DELAY, CHUNK_SIZE).await.is_empty(),
            "just parked — nowhere near an hour old"
        );
        assert_eq!(pool.len().await, 1, "and it stays in the pool");

        // Backdate it past the sit-out.
        pool.park_at(&ids(&["fresh"]), now_ms() - REHAB_DELAY.as_millis() as u64 - 1).await;
        assert_eq!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await, ids(&["fresh"]));
        assert_eq!(pool.len().await, 0, "taking it removes it — it cannot be issued twice");
    }

    #[tokio::test]
    async fn take_due_honours_the_cap_and_leaves_the_rest_overdue() {
        let pool = RehabPool::new();
        let old = now_ms() - REHAB_DELAY.as_millis() as u64 - 10_000;
        // Distinct stamps, parked out of order, so "longest parked first" is a real assertion.
        pool.park_at(&ids(&["c"]), old + 20).await;
        pool.park_at(&ids(&["a"]), old).await;
        pool.park_at(&ids(&["b"]), old + 10).await;

        assert_eq!(pool.take_due(REHAB_DELAY, 2).await, ids(&["a", "b"]));
        assert_eq!(pool.len().await, 1, "the capped-out token stays parked");
        // It is still overdue, so it comes out on the very next tick rather than waiting an hour.
        assert_eq!(pool.take_due(REHAB_DELAY, 2).await, ids(&["c"]));
    }

    /// A token that fails its rehab attempt is re-parked, and the restamp is what buys the next
    /// full sit-out instead of it coming due again immediately.
    #[tokio::test]
    async fn re_parking_restarts_the_sit_out() {
        let pool = RehabPool::new();
        pool.park_at(&ids(&["x"]), now_ms() - REHAB_DELAY.as_millis() as u64 - 1).await;
        pool.park(&ids(&["x"])).await;

        assert!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await.is_empty());
        assert_eq!(pool.len().await, 1, "restamped, not duplicated");
    }

    #[tokio::test]
    async fn blanking_clears_quotes_but_not_metadata_or_neighbours() {
        let books = live_books([("dead", "Dead / YES"), ("live", "Live / YES")]);

        blank_books(&ids(&["dead", "not-in-the-map"]), &books).await;

        let dead = books.unit("dead").unwrap();
        assert!(dead.bids.lock().await.is_empty(), "no bid survives — nothing quotes it");
        assert!(dead.asks.lock().await.is_empty());
        assert_eq!(*dead.tick_size.lock().await, 0.01, "metadata is not a quote");

        let live = books.unit("live").unwrap();
        assert_eq!(live.bids.lock().await.len(), 1, "an unrelated token is untouched");
        assert_eq!(live.asks.lock().await.len(), 1);
    }

    /// A `book` frame with empty sides is the venue **confirming** the market is empty, and must
    /// clear whatever the book was holding — the snapshot assignment is wholesale, never a merge.
    ///
    /// Pinned here because it rests on a detail of another crate: `parse_levels` returns
    /// `Ok(vec![])` for a missing or non-array field rather than an error. Harden that into an
    /// `Err` and `apply_book_snapshot`'s `?` would return early, leaving stale levels quotable —
    /// and an error on `asks` alone would leave the book half applied, with new bids against old
    /// asks. That is a crossed book the arb engine would happily price.
    #[tokio::test]
    async fn an_empty_snapshot_clears_a_populated_book() {
        let books = live_books([("t", "Market / YES")]);

        apply_book_snapshot(
            &json!({ "event_type": "book", "asset_id": "t", "bids": [], "asks": [] }),
            &books,
            0,
        )
        .await
        .unwrap();

        let t = books.unit("t").unwrap();
        assert!(t.bids.lock().await.is_empty(), "the venue said empty");
        assert!(t.asks.lock().await.is_empty());
        assert_eq!(*t.tick_size.lock().await, 0.01, "metadata is not a quote");
    }

    /// Same rule when the venue omits the sides entirely instead of sending empty arrays.
    #[tokio::test]
    async fn a_snapshot_omitting_both_sides_clears_the_book() {
        let books = live_books([("t", "Market / YES")]);

        apply_book_snapshot(&json!({ "event_type": "book", "asset_id": "t" }), &books, 0)
            .await
            .unwrap();

        let t = books.unit("t").unwrap();
        assert!(t.bids.lock().await.is_empty());
        assert!(t.asks.lock().await.is_empty());
    }

    /// **§4.3's half of the unsubscribe.** The reconnect that actually withdraws the subscription
    /// is seconds away, so the venue is still streaming a token the fleet has just dropped. Those
    /// frames must not land: the book was blanked on the way out, and re-populating it would put
    /// levels nobody is maintaining back in front of the arb engine.
    #[tokio::test]
    async fn a_frame_for_an_unsubscribed_token_is_dropped() {
        let books = live_books([("t", "Market / YES")]);
        books.deactivate(&ids(&["t"]));
        blank_books(&ids(&["t"]), &books).await;

        apply_book_snapshot(
            &json!({
                "event_type": "book",
                "asset_id": "t",
                "bids": [{ "price": "0.40", "size": "100" }],
                "asks": [{ "price": "0.60", "size": "100" }],
            }),
            &books,
            0,
        )
        .await
        .unwrap();

        let t = books.unit("t").unwrap();
        assert!(t.bids.lock().await.is_empty(), "routing stopped at the deactivate");
        assert!(t.asks.lock().await.is_empty());

        // …and it comes straight back the moment the unit is subscribed again.
        books.activate(&ids(&["t"]));
        apply_book_snapshot(
            &json!({
                "event_type": "book",
                "asset_id": "t",
                "bids": [{ "price": "0.40", "size": "100" }],
                "asks": [],
            }),
            &books,
            0,
        )
        .await
        .unwrap();
        assert_eq!(t.bids.lock().await.len(), 1);
    }

    /// A blank snapshot still counts as delivered: the subscription demonstrably works, so the
    /// token is healthy, keeps its place, and never strikes toward a prune. Silence and a
    /// confirmed-empty book are different signals and must not collapse into one.
    #[tokio::test]
    async fn a_blank_snapshot_still_clears_the_watchdog() {
        let books = live_books([("t", "Market / YES")]);
        let pending: Mutex<HashSet<String>> = Mutex::new(missing_set(&["t"]));

        handle_event(
            &json!({ "event_type": "book", "asset_id": "t", "bids": [], "asks": [] }),
            &books,
            &pending,
            0,
        )
        .await
        .unwrap();

        assert!(pending.lock().await.is_empty(), "it answered, so it is not silent");
    }

    // -- §4.2 / §4.3: the assignment a chunk connection works from ---------------------------

    fn assign(live: &[&str], assigned: &[&str]) -> (Vec<String>, HashSet<String>, HashMap<String, u32>) {
        let mut pruned = HashSet::new();
        let mut strikes = HashMap::new();
        let next = apply_assignment(&ids(live), &ids(assigned), &mut pruned, &mut strikes);
        (next, pruned, strikes)
    }

    #[test]
    fn a_new_assignment_adds_and_drops_and_keeps_the_rest() {
        let (next, _, _) = assign(&["a", "b"], &["b", "c"]);
        assert_eq!(next, ids(&["b", "c"]), "a left, c joined, b stayed put");
    }

    /// A token leaving this connection takes its strike count with it. A count that outlived the
    /// assignment would follow the token back on a later re-subscribe and prune it early.
    #[test]
    fn a_departing_token_takes_its_strikes_with_it() {
        let mut pruned = HashSet::new();
        let mut strikes: HashMap<String, u32> = [("a".to_string(), 3), ("b".to_string(), 1)]
            .into_iter()
            .collect();
        let next = apply_assignment(&ids(&["a", "b"]), &ids(&["b"]), &mut pruned, &mut strikes);

        assert_eq!(next, ids(&["b"]));
        assert!(strikes.get("a").is_none(), "gone with the token");
        assert_eq!(strikes.get("b"), Some(&1), "and the one that stayed keeps its count");
    }

    /// **The prune must survive a universe change.** A market added anywhere on this chunk re-sends
    /// the whole assignment, which still names the pruned token — re-reading it naively would undo
    /// every prune on the connection and hand a dead token back to a healthy shard.
    #[test]
    fn a_pruned_token_is_not_handed_back_by_a_re_read() {
        let mut pruned: HashSet<String> = ["dead".to_string()].into_iter().collect();
        let mut strikes = HashMap::new();
        let next = apply_assignment(
            &ids(&["alive"]),
            &ids(&["alive", "dead", "new"]),
            &mut pruned,
            &mut strikes,
        );
        assert_eq!(next, ids(&["alive", "new"]), "the newcomer joins; the pruned one does not");
        assert!(pruned.contains("dead"), "it is still rehab's to return, not this chunk's");
    }

    /// …but once the fleet stops wanting it, the prune record goes too: a token subscribed afresh
    /// later deserves a clean slate rather than an instant re-prune.
    #[test]
    fn unsubscribing_a_pruned_token_clears_its_record() {
        let mut pruned: HashSet<String> = ["dead".to_string()].into_iter().collect();
        let mut strikes = HashMap::new();
        apply_assignment(&ids(&["alive"]), &ids(&["alive"]), &mut pruned, &mut strikes);
        assert!(pruned.is_empty());
    }

    /// A token the fleet drops while it is parked must not come back out of rehab an hour later.
    #[tokio::test]
    async fn forgetting_a_parked_token_cancels_its_rehab() {
        let pool = RehabPool::new();
        let old = now_ms() - REHAB_DELAY.as_millis() as u64 - 1;
        pool.park_at(&ids(&["gone", "kept"]), old).await;

        pool.forget(&ids(&["gone"])).await;
        assert_eq!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await, ids(&["kept"]));
        assert_eq!(pool.len().await, 0);
    }

    /// The prune log gets every name; the reconnect chatter gets a capped sample plus a count.
    #[test]
    fn describe_assets_caps_only_when_asked_to() {
        let books = live_books([("a", "Market a"), ("b", "Market b"), ("c", "Market c")]);
        let all = ids(&["a", "b", "c"]);

        assert_eq!(
            describe_assets(&all, &books, usize::MAX),
            "Market a; Market b; Market c",
            "sorted by label, nothing elided"
        );
        assert_eq!(describe_assets(&all, &books, 2), "Market a; Market b; +1 more");
    }

    /// Token "a" (tick 0.01, a stamp already set) and the notifier of the one market reading it.
    fn books_with_a_stamped_token() -> (PolyBooks, Arc<Notify>) {
        let notify = Arc::new(Notify::new());
        let mut book = book_with_levels("Market / YES");
        book.change = vec![notify.clone()];
        book.stamp.set(FeedStamp { venue_ms: 7, recv_us: 9 });
        (Registry::from_map_active(HashMap::from([("a".to_string(), book)])), notify)
    }

    fn tick_size_change_frame(new_tick_size: Value) -> Value {
        json!({
            "event_type": "tick_size_change",
            "asset_id": "a",
            "market": "0xcondition",
            "old_tick_size": "0.01",
            "new_tick_size": new_tick_size,
            "timestamp": "1795372000000",
        })
    }

    async fn woke(notify: &Notify) -> bool {
        tokio::time::timeout(Duration::from_millis(100), notify.notified()).await.is_ok()
    }

    /// Everything a tick change must leave alone: the quote and the stamp.
    async fn assert_quote_untouched(books: &PolyBooks) {
        let token = books.unit("a").unwrap();
        let bids = token.bids.lock().await.clone();
        let asks = token.asks.lock().await.clone();
        assert_eq!((bids.len(), bids[0].price, bids[0].size), (1, 0.40, 100.0));
        assert_eq!((asks.len(), asks[0].price, asks[0].size), (1, 0.60, 100.0));
        assert_eq!(token.stamp.get(), FeedStamp { venue_ms: 7, recv_us: 9 });
    }

    #[tokio::test]
    async fn tick_size_change_writes_the_new_tick_and_wakes_the_market() {
        let (books, notify) = books_with_a_stamped_token();
        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.01);

        handle_event(
            &tick_size_change_frame(json!("0.001")),
            &books,
            &Mutex::new(HashSet::new()),
            42,
        )
        .await
        .unwrap();

        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.001);
        assert!(woke(&notify).await, "the market was woken");
        assert_quote_untouched(&books).await;
    }

    #[tokio::test]
    async fn tick_size_change_accepts_a_numeric_value() {
        let (books, notify) = books_with_a_stamped_token();

        apply_tick_size_change(&tick_size_change_frame(json!(0.001)), &books).await.unwrap();

        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.001);
        assert!(woke(&notify).await, "the market was woken");
        assert_quote_untouched(&books).await;
    }

    #[tokio::test]
    async fn tick_size_change_in_an_array_frame_is_applied() {
        let (books, notify) = books_with_a_stamped_token();
        let frame = json!([tick_size_change_frame(json!("0.001"))]).to_string();

        handle_message(&frame, &books, &Mutex::new(HashSet::new()), 42).await.unwrap();

        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.001);
        assert!(woke(&notify).await, "the market was woken");
        assert_quote_untouched(&books).await;
    }

    #[tokio::test]
    async fn tick_size_change_for_an_unrouted_token_is_ignored() {
        let (books, notify) = books_with_a_stamped_token();
        let mut frame = tick_size_change_frame(json!("0.001"));
        frame["asset_id"] = json!("not-routed");

        apply_tick_size_change(&frame, &books).await.unwrap();

        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.01);
        assert!(!woke(&notify).await, "nothing was woken");
        assert_quote_untouched(&books).await;
    }

    #[tokio::test]
    async fn tick_size_change_with_an_unusable_value_is_ignored() {
        for bad in [Some(json!("0.005")), Some(json!("abc")), None] {
            let (books, notify) = books_with_a_stamped_token();
            let mut frame = tick_size_change_frame(json!(null));
            match bad {
                Some(v) => frame["new_tick_size"] = v,
                None => {
                    frame.as_object_mut().unwrap().remove("new_tick_size");
                }
            }

            apply_tick_size_change(&frame, &books).await.unwrap();

            assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.01, "{frame}");
            assert!(!woke(&notify).await, "nothing was woken for {frame}");
            assert_quote_untouched(&books).await;
        }
    }

    #[tokio::test]
    async fn tick_size_change_to_the_same_value_does_not_wake() {
        let (books, notify) = books_with_a_stamped_token();

        apply_tick_size_change(&tick_size_change_frame(json!("0.01")), &books).await.unwrap();

        assert_eq!(*books.unit("a").unwrap().tick_size.lock().await, 0.01);
        assert!(!woke(&notify).await, "nothing was woken");
        assert_quote_untouched(&books).await;
    }

    #[test]
    fn vht3_the_subscribe_frame_is_todays_string_unless_the_custom_flag_is_asked_for() {
        let ids = ids(&["a", "b"]);

        // Byte for byte what `connect_and_run` sent at HEAD.
        assert_eq!(
            subscribe_frame(&ids, false),
            json!({ "assets_ids": ids, "type": "market" }).to_string()
        );
        assert!(!subscribe_frame(&ids, false).contains("custom_feature_enabled"));

        let custom: Value = serde_json::from_str(&subscribe_frame(&ids, true)).unwrap();
        assert_eq!(
            custom,
            json!({ "assets_ids": ids, "type": "market", "custom_feature_enabled": true })
        );
    }

    /// The doc's `market_resolved` payload.
    fn market_resolved_frame() -> Value {
        json!({
            "event_type": "market_resolved",
            "id": "1031769",
            "market": "0xcondition",
            "assets_ids": ["tok-yes", "tok-no"],
            "winning_asset_id": "tok-yes",
            "winning_outcome": "Yes",
            "timestamp": "1795372000000",
        })
    }

    #[test]
    fn vht4_parse_market_resolved_reads_the_tokens_and_the_winner() {
        let both = Some(PolyResolved {
            assets: ids(&["tok-yes", "tok-no"]),
            winning_asset: Some("tok-yes".to_string()),
        });
        assert_eq!(parse_market_resolved(&market_resolved_frame()), both);

        // Gamma writes a token list as a string holding a JSON array.
        let mut as_string = market_resolved_frame();
        as_string["assets_ids"] = json!(r#"["tok-yes","tok-no"]"#);
        assert_eq!(parse_market_resolved(&as_string), both);

        let mut no_winner = market_resolved_frame();
        no_winner.as_object_mut().unwrap().remove("winning_asset_id");
        assert_eq!(
            parse_market_resolved(&no_winner),
            Some(PolyResolved { assets: ids(&["tok-yes", "tok-no"]), winning_asset: None })
        );

        let with_type = |event_type: &str| {
            let mut frame = market_resolved_frame();
            frame["event_type"] = json!(event_type);
            frame
        };
        let with_assets = |assets: Value| {
            let mut frame = market_resolved_frame();
            frame["assets_ids"] = assets;
            frame
        };
        let mut no_assets = market_resolved_frame();
        no_assets.as_object_mut().unwrap().remove("assets_ids");

        for (name, frame) in [
            ("best_bid_ask", with_type("best_bid_ask")),
            ("new_market", with_type("new_market")),
            ("book", with_type("book")),
            ("no assets_ids", no_assets),
            ("empty array", with_assets(json!([]))),
            ("one empty string", with_assets(json!([""]))),
        ] {
            assert_eq!(parse_market_resolved(&frame), None, "{name}");
        }
    }

    /// Every book, tick and stamp of the two tokens, plus the pending set, as plain values.
    async fn book_state(
        books: &PolyBooks,
        pending: &Mutex<HashSet<String>>,
    ) -> (Vec<(String, Vec<(f64, f64)>, Vec<(f64, f64)>, f64, FeedStamp)>, Vec<String>) {
        let mut tokens = Vec::new();
        for id in ["a", "b"] {
            let token = books.unit(id).unwrap();
            let levels = |v: &Vec<OrderBookLevel>| v.iter().map(|l| (l.price, l.size)).collect();
            let bids = levels(&*token.bids.lock().await);
            let asks = levels(&*token.asks.lock().await);
            let tick = *token.tick_size.lock().await;
            tokens.push((id.to_string(), bids, asks, tick, token.stamp.get()));
        }
        let mut pending: Vec<String> = pending.lock().await.iter().cloned().collect();
        pending.sort();
        (tokens, pending)
    }

    #[tokio::test]
    async fn vht5_best_bid_ask_new_market_and_market_resolved_change_nothing() {
        let books = live_books([("a", "Market / YES"), ("b", "Market / NO")]);
        books.unit("a").unwrap().stamp.set(FeedStamp { venue_ms: 7, recv_us: 9 });
        let pending = Mutex::new(HashSet::from(["a".to_string(), "b".to_string()]));
        let before = book_state(&books, &pending).await;

        let new_market = json!({
            "event_type": "new_market", "id": "1031769", "market": "0xcondition",
            "assets_ids": ["a", "b"], "outcomes": ["Yes", "No"], "timestamp": "1795372000000",
        });
        let mut resolved_ours = market_resolved_frame();
        resolved_ours["assets_ids"] = json!(["a", "b"]);
        resolved_ours["winning_asset_id"] = json!("a");

        for frame in [best_bid_ask_frame(), new_market, resolved_ours, market_resolved_frame()] {
            // Alone, then in an array.
            for text in [frame.to_string(), json!([frame]).to_string()] {
                handle_message(&text, &books, &pending, 42).await.unwrap();
                assert_eq!(book_state(&books, &pending).await, before, "{text}");
            }
        }
        // All three kinds together in one array frame.
        let mixed = json!([best_bid_ask_frame(), market_resolved_frame()]).to_string();
        handle_message(&mixed, &books, &pending, 42).await.unwrap();
        assert_eq!(book_state(&books, &pending).await, before, "{mixed}");
    }

    fn best_bid_ask_frame() -> Value {
        json!({
            "event_type": "best_bid_ask", "market": "0xcondition", "asset_id": "a",
            "best_bid": "0.73", "best_ask": "0.77", "spread": "0.04", "timestamp": "1795372000000",
        })
    }

    // -- POLY_BOOK_CHECK BC§4.10: BCT-10 to BCT-18 ---------------------------------------------

    use crate::book_check::{counts, judge, Verdict};
    use std::cell::RefCell;

    thread_local! {
        /// The book-check lines `check_log` wrote on this thread (a `#[tokio::test]` runs on one).
        pub(super) static LOGGED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    fn take_logged() -> Vec<String> {
        LOGGED.with(|l| std::mem::take(&mut *l.borrow_mut()))
    }

    /// The venue timestamp of a batch received at `t`: never 0, so no batch is "without timestamp".
    const VENUE_T0: u64 = 1_796_000_000_000;

    fn book_frame(id: &str, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> Value {
        let side = |levels: &[(&str, &str)]| -> Vec<Value> {
            levels.iter().map(|(p, s)| json!({ "price": p, "size": s })).collect()
        };
        json!({
            "event_type": "book", "asset_id": id, "timestamp": VENUE_T0.to_string(),
            "bids": side(bids), "asks": side(asks),
        })
    }

    /// One batch of one entry, received at `t` ms, with the venue's `best_bid` / `best_ask`.
    fn one_entry_batch(id: &str, t: u64, entry: (&str, &str, &str), best: (&str, &str)) -> Value {
        let (price, size, side) = entry;
        json!({
            "event_type": "price_change",
            "timestamp": (VENUE_T0 + t).to_string(),
            "price_changes": [{
                "asset_id": id, "price": price, "size": size, "side": side,
                "hash": format!("hash{t}"), "best_bid": best.0, "best_ask": best.1,
            }],
        })
    }

    async fn top_of(books: &PolyBooks, id: &str) -> Top {
        our_top(&books.unit(id).unwrap()).await
    }

    /// BCT-17's write side that is not a socket: a sink that keeps every frame it is sent.
    #[derive(Default)]
    struct VecSink(Vec<Message>);

    impl Sink<Message> for VecSink {
        type Error = std::convert::Infallible;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn start_send(
            mut self: std::pin::Pin<&mut Self>,
            item: Message,
        ) -> std::result::Result<(), Self::Error> {
            self.0.push(item);
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// The tick's inner function, with a [`VecSink`] as the write side.
    async fn tick_at(
        books: &PolyBooks,
        ids: &[String],
        sink: &Mutex<VecSink>,
        budget: &mut SocketBudget,
        now: u64,
    ) -> Option<String> {
        check_tick("7", ids, books, sink, budget, false, now).await
    }

    /// BCT-10/11/12: a snapshot, then a batch of one entry at t = 0, 300, 600 and 900 (each its
    /// own ts), ticks every 100 ms. Asserts the slot stays fresh to t = 1,000, goes wrong at
    /// t = 1,100 and wakes the market, and sends the resync. Then a fresh snapshot at 1,300 clears
    /// it and wakes the market. Returns the lines logged from the first batch on.
    async fn run_batches(
        snapshot: Value,
        entries: [(&str, &str, &str); 4],
        best: [(&str, &str); 4],
        want_first: Verdict,
    ) -> Vec<String> {
        let books = live_books([("y", "Hüller / YES")]);
        let ids = ids(&["y"]);
        let token = books.unit("y").unwrap();
        let notify = token.change[0].clone();
        apply_book_snapshot(&snapshot, &books, 0).await.unwrap();
        take_logged();
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();

        for t in (0..=1_000).step_by(100) {
            if t % 300 == 0 {
                let i = (t / 300) as usize;
                apply_price_change(
                    &one_entry_batch("y", t, entries[i], best[i]),
                    &books,
                    t * 1_000,
                )
                .await
                .unwrap();
            }
            assert_eq!(tick_at(&books, &ids, &sink, &mut budget, t).await, None);
            if t == 100 {
                assert_eq!(
                    token.check.judged(),
                    1,
                    "the first judgement is the quiet close at 100"
                );
                assert_eq!(judge(top_of(&books, "y").await, Some(best_top(best[0]))), want_first);
                assert!(token.check.is_busy(), "a mismatch is open");
            }
            assert!(!token.check.is_wrong(), "fresh at t = {t}");
        }
        let _ = woke(&notify).await; // drop the permit the batches left
        assert_eq!(tick_at(&books, &ids, &sink, &mut budget, 1_100).await, None);
        assert!(token.check.is_wrong(), "wrong at t = 1,100");
        assert!(woke(&notify).await, "the market woke at the flip to wrong");
        let sent: Vec<Message> = std::mem::take(&mut sink.lock().await.0);
        let want: Vec<Message> = resync_frames("y", false).into_iter().map(Message::Text).collect();
        assert_eq!(sent, want, "the resync went out at once");
        let lines = take_logged();

        let _ = woke(&notify).await;
        let fresh = book_frame("y", &[("0.63", "100")], &[("0.65", "100")]);
        handle_message(&fresh.to_string(), &books, &Mutex::new(HashSet::new()), 1_300_000)
            .await
            .unwrap();
        assert!(!token.check.is_wrong(), "the fresh book cleared it");
        assert!(woke(&notify).await, "the market woke at the flip back");
        assert_eq!(top_of(&books, "y").await, (Some(0.63), Some(0.65)));
        let fresh_lines = take_logged();
        assert_eq!(
            fresh_lines,
            vec![
                "[poly-ws] book check : Hüller / YES — fresh book 200 ms after it went stale; stale cleared"
                    .to_string()
            ]
        );
        [lines, fresh_lines].concat()
    }

    fn best_top(best: (&str, &str)) -> Top {
        venue_top(&json!(best.0), &json!(best.1)).unwrap()
    }

    fn huller_snapshot(bid: &str) -> Value {
        book_frame("y", &[(bid, "100")], &[("0.39", "25"), ("0.40", "6.86"), ("0.44", "13")])
    }

    #[tokio::test]
    async fn bct10_huller_crossed() {
        let bids = ["0.42", "0.43", "0.44", "0.45"];
        let lines = run_batches(
            huller_snapshot("0.30"),
            bids.map(|b| (b, "79.16", "BUY")),
            bids.map(|b| (b, "0.65")),
            Verdict::Crossed,
        )
        .await;
        for line in &lines {
            println!("{line}");
        }
        assert_eq!(
            lines[0],
            format!(
                "[poly-ws] book check : Hüller / YES — crossed (our bid 0.45 ≥ our ask 0.39) for 1000 ms: \
                 ours bid 0.45 ask 0.39, venue bid 0.45 ask 0.65 (batch {}, hash hash900) → stale; resubscribing",
                VENUE_T0 + 900
            )
        );
        assert_eq!(
            lines[1],
            "[poly-ws#7] book check : Hüller / YES — resubscribe sent (2 frame(s))"
        );
        assert_eq!(lines.len(), 3, "{lines:?}");
    }

    #[tokio::test]
    async fn bct11_a_ghost_that_does_not_cross() {
        let lines = run_batches(
            huller_snapshot("0.30"),
            [
                ("0.30", "100", "BUY"),
                ("0.30", "117.16", "BUY"),
                ("0.30", "84.86", "BUY"),
                ("0.30", "100", "BUY"),
            ],
            [("0.30", "0.65"); 4],
            Verdict::Ghost,
        )
        .await;
        for line in &lines {
            println!("{line}");
        }
        assert_eq!(
            lines[0],
            format!(
                "[poly-ws] book check : Hüller / YES — ghost for 1000 ms: ours bid 0.3 ask 0.39, \
                 venue bid 0.3 ask 0.65 (batch {}, hash hash900) → stale; resubscribing",
                VENUE_T0 + 900
            )
        );
    }

    #[tokio::test]
    async fn bct12_makai_lemon_missing() {
        let lines = run_batches(
            book_frame("y", &[("0.002", "500")], &[("0.07", "100"), ("0.08", "50")]),
            [
                ("0.001", "10", "BUY"),
                ("0.001", "20", "BUY"),
                ("0.001", "30", "BUY"),
                ("0.001", "40", "BUY"),
            ],
            [("0.002", "0.021"); 4],
            Verdict::Missing,
        )
        .await;
        for line in &lines {
            println!("{line}");
        }
        assert!(
            lines[0].starts_with(
                "[poly-ws] book check : Hüller / YES — missing level for 1000 ms: ours bid 0.002 ask 0.07, venue bid 0.002 ask 0.021"
            ),
            "{}",
            lines[0]
        );
    }

    #[tokio::test]
    async fn bct13_afd_the_venues_lag_heals() {
        let books = live_books([("y", "AfD / YES")]);
        let ids = ids(&["y"]);
        let token = books.unit("y").unwrap();
        apply_book_snapshot(
            &book_frame("y", &[("0.65", "10"), ("0.64", "50")], &[("0.78", "20")]),
            &books,
            0,
        )
        .await
        .unwrap();
        take_logged();
        // The batch deletes our 0.65 bid, and its own best_bid still names it.
        apply_price_change(
            &one_entry_batch("y", 0, ("0.65", "0", "BUY"), ("0.65", "0.78")),
            &books,
            0,
        )
        .await
        .unwrap();
        // 1 ms later, a batch that agrees. Its arrival closes the first: a mismatch opens.
        apply_price_change(
            &one_entry_batch("y", 1, ("0.80", "5", "SELL"), ("0.64", "0.78")),
            &books,
            1_000,
        )
        .await
        .unwrap();
        assert_eq!(token.check.judged(), 1);
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        for t in (100..=2_000).step_by(100) {
            assert_eq!(tick_at(&books, &ids, &sink, &mut budget, t).await, None);
            assert!(!token.check.is_wrong(), "t = {t}");
        }
        let lines = take_logged();
        for line in &lines {
            println!("{line}");
        }
        assert_eq!(
            lines,
            vec![
                // Opened at t = 1 (the second batch's arrival); healed at t = 200, the first tick
                // 100 ms after the second batch.
                "[poly-ws] book check : AfD / YES — missing level healed after 199 ms: ours bid 0.64 ask 0.78, venue bid 0.65 ask 0.78"
                    .to_string()
            ]
        );
        assert!(sink.lock().await.0.is_empty(), "no resync");
        assert!(!token.check.is_busy());
    }

    /// The fixture's three tokens (`handoff/poly_book_check/probe/result.md`, "Fixture trim").
    const MINUTE_TOKENS: [(&str, &str); 3] = [
        (
            "13128239929424373127675288581468904583670113395670868667593114892429062659323",
            "Possible Love / YES",
        ),
        (
            "14360254832569189444913113124516468193692755101691053533467570559741104185792",
            "Possible Love / NO",
        ),
        (
            "35620085221980666597937203091181120415912377687516199173175361920233376093694",
            "Tom Cruise / YES",
        ),
    ];

    fn minute_frames() -> Vec<(u64, String)> {
        include_str!("fixtures/book_check_minute.jsonl")
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                let v: Value = serde_json::from_str(l).unwrap();
                (v["recv_ms"].as_u64().unwrap(), v["text"].as_str().unwrap().to_string())
            })
            .collect()
    }

    #[tokio::test]
    async fn bct14_a_busy_minute_stays_quiet() {
        let frames = minute_frames();
        let books = live_books(MINUTE_TOKENS);
        let ids: Vec<String> = MINUTE_TOKENS.iter().map(|(id, _)| id.to_string()).collect();
        let pending = Mutex::new(HashSet::new());
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        let batches_before = counts().batches;
        take_logged();

        let assert_quiet = |when: u64| {
            for id in &ids {
                assert!(!books.unit(id).unwrap().check.is_wrong(), "{id} wrong at {when}");
            }
        };
        let mut next_tick = frames[0].0;
        for (recv_ms, text) in &frames {
            while next_tick <= *recv_ms {
                assert_eq!(tick_at(&books, &ids, &sink, &mut budget, next_tick).await, None);
                assert_quiet(next_tick);
                next_tick += CHECK_TICK_MS;
            }
            handle_message(text, &books, &pending, recv_ms * 1_000).await.unwrap();
            assert_quiet(*recv_ms);
        }
        for _ in 0..3 {
            assert_eq!(tick_at(&books, &ids, &sink, &mut budget, next_tick).await, None);
            assert_quiet(next_tick);
            next_tick += CHECK_TICK_MS;
        }
        let judged: u64 = ids.iter().map(|id| books.unit(id).unwrap().check.judged()).sum();
        assert!(judged > 0, "batches were judged");
        assert!(counts().batches >= batches_before + judged);
        assert!(sink.lock().await.0.is_empty(), "no resync");
        let lines = take_logged();

        // Reported, not asserted: per-entry compares (each entry against our book right after
        // it), the compare BC§1 says must not be made.
        let books2 = live_books(MINUTE_TOKENS);
        let (mut entries, mut disagree) = (0, 0);
        for (recv_ms, text) in &frames {
            let v: Value = serde_json::from_str(text).unwrap();
            let events = match v {
                Value::Array(items) => items,
                one => vec![one],
            };
            for event in events {
                match event["event_type"].as_str() {
                    Some("book") => {
                        apply_book_snapshot(&event, &books2, recv_ms * 1_000).await.unwrap();
                    }
                    Some("price_change") => {
                        for entry in event["price_changes"].as_array().unwrap() {
                            let Some(id) = entry["asset_id"].as_str() else { continue };
                            if books2.unit(id).is_none() {
                                continue;
                            }
                            let one = json!({
                                "event_type": "price_change",
                                "timestamp": event["timestamp"],
                                "price_changes": [entry],
                            });
                            apply_price_change(&one, &books2, recv_ms * 1_000).await.unwrap();
                            entries += 1;
                            let theirs = venue_top(&entry["best_bid"], &entry["best_ask"]);
                            if judge(top_of(&books2, id).await, theirs) != Verdict::Agree {
                                disagree += 1;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        println!(
            "BCT-14: {} frames, {judged} batches judged, 0 wrong; {} line(s) logged: {lines:?}; \
             per-entry compares: {disagree} of {entries} entries would have disagreed",
            frames.len(),
            lines.len()
        );
    }

    #[tokio::test]
    async fn bct15_a_bad_entry_is_skipped_and_counted() {
        let books = live_books([("a", "Market / YES")]);
        take_logged();
        let before = counts().bad_entry;
        for (price, size, side) in
            [("0.40", "abc", "BUY"), ("0.40", "5", "HOLD"), ("1.5", "5", "BUY")]
        {
            apply_price_change(
                &json!({
                    "event_type": "price_change",
                    "timestamp": "1796000000000",
                    "price_changes": [{
                        "asset_id": "a", "price": price, "size": size, "side": side,
                        "best_bid": "0.40", "best_ask": "0.60",
                    }],
                }),
                &books,
                0,
            )
            .await
            .unwrap();
        }
        let a = books.unit("a").unwrap();
        let levels =
            |v: &Vec<OrderBookLevel>| v.iter().map(|l| (l.price, l.size)).collect::<Vec<_>>();
        assert_eq!(levels(&*a.bids.lock().await), vec![(0.40, 100.0)], "the level stays");
        assert_eq!(levels(&*a.asks.lock().await), vec![(0.60, 100.0)], "HOLD wrote no ask");
        assert_eq!(a.stamp.get(), FeedStamp::default(), "nothing stamped");
        assert_eq!(a.check.open_ts(), None, "nothing noted");
        let after = counts().bad_entry;
        println!("BCT-15: bad_entry {before} -> {after}");
        assert!(after >= before + 3);
        let lines = take_logged();
        println!("BCT-15 lines: {lines:?}");
        assert_eq!(lines.len(), 1, "one line a minute: {lines:?}");
        assert!(lines[0].starts_with(
            "[poly-ws] book check : skipped a price_change entry (size not a number ≥ 0) for Market / YES: {"
        ));

        let pending = Mutex::new(HashSet::new());
        let before = counts().non_json;
        handle_message("not json", &books, &pending, 0).await.unwrap();
        let after = counts().non_json;
        println!("BCT-15: non_json {before} -> {after}");
        assert!(after > before);
        handle_message("PONG", &books, &pending, 0).await.unwrap();
        assert_eq!(counts().non_json, after, "PONG is not counted");
    }

    #[tokio::test]
    async fn bct16_an_older_entry_is_applied_and_not_judged() {
        let books = live_books([("a", "Market / YES")]);
        let a = books.unit("a").unwrap();
        apply_price_change(
            &one_entry_batch("a", 2_000, ("0.41", "5", "BUY"), ("0.41", "0.60")),
            &books,
            0,
        )
        .await
        .unwrap();
        assert_eq!(a.check.open_ts(), Some(VENUE_T0 + 2_000));
        let before = counts().out_of_order;
        apply_price_change(
            &one_entry_batch("a", 1_000, ("0.39", "7", "BUY"), ("0.41", "0.60")),
            &books,
            0,
        )
        .await
        .unwrap();
        assert!(a.bids.lock().await.iter().any(|l| l.price == 0.39 && l.size == 7.0), "applied");
        assert_eq!(a.check.open_ts(), Some(VENUE_T0 + 2_000), "the open batch is not closed");
        assert_eq!(a.check.judged(), 0);
        assert!(counts().out_of_order > before);
    }

    /// BC-T1 at the handler: a snapshot, then `frames` (each received at its `t` ms), then ticks
    /// every 100 ms to t = 500. Returns the lines logged and the batches judged.
    async fn judge_frames(frames: Vec<(u64, Value)>) -> (Vec<String>, u64) {
        let books = live_books([("a", "Market / YES")]);
        let ids = ids(&["a"]);
        let pending = Mutex::new(HashSet::new());
        let snapshot = book_frame("a", &[("0.40", "10")], &[("0.60", "10")]);
        handle_message(&snapshot.to_string(), &books, &pending, 0).await.unwrap();
        take_logged();
        for (t, frame) in frames {
            handle_message(&frame.to_string(), &books, &pending, t * 1_000).await.unwrap();
        }
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        for t in (100..=500).step_by(100) {
            assert_eq!(tick_at(&books, &ids, &sink, &mut budget, t).await, None);
        }
        assert!(sink.lock().await.0.is_empty(), "no resync");
        (take_logged(), books.unit("a").unwrap().check.judged())
    }

    #[tokio::test]
    async fn bct_t1_a_new_batch_closes_the_old_one_before_it_is_applied() {
        // Batch A at t = 0 moves our bid to 0.41, and says so. Batch B at t = 1 moves it to 0.42.
        // A must be judged on the book as A left it, (0.41, 0.60), before B's entry is applied.
        let (lines, judged) = judge_frames(vec![
            (0, one_entry_batch("a", 0, ("0.41", "5", "BUY"), ("0.41", "0.60"))),
            (1, one_entry_batch("a", 1, ("0.42", "5", "BUY"), ("0.42", "0.60"))),
        ])
        .await;
        assert_eq!(lines, Vec::<String>::new(), "both batches agree");
        assert_eq!(judged, 2);
    }

    #[tokio::test]
    async fn bct_t1_a_batch_is_never_judged_in_the_middle() {
        // One frame, one ts, two entries: the 0.40 bid goes, a 0.39 bid comes. After the first
        // entry alone our book has no bid; only the whole batch matches its best_* (0.39, 0.60).
        let entry = |price: &str, size: &str| {
            json!({
                "asset_id": "a", "price": price, "size": size, "side": "BUY",
                "hash": "h", "best_bid": "0.39", "best_ask": "0.60",
            })
        };
        let frame = json!({
            "event_type": "price_change",
            "timestamp": VENUE_T0.to_string(),
            "price_changes": [entry("0.40", "0"), entry("0.39", "5")],
        });
        let (lines, judged) = judge_frames(vec![(0, frame)]).await;
        assert_eq!(lines, Vec::<String>::new(), "the whole batch agrees");
        assert_eq!(judged, 1, "judged once");
    }

    #[tokio::test]
    async fn a_new_socket_restarts_the_time_out_of_a_resyncing_token() {
        let books = live_books([("y", "Hüller / YES")]);
        let ids = ids(&["y"]);
        let token = books.unit("y").unwrap();
        // A resync sent at t = 0 on the old socket; this socket connects 10 s later.
        assert!(token.check.report("test", 0));
        assert_eq!(token.check.tick((Some(0.40), Some(0.60)), 0).1, Some(Action::Resync));
        token.check.resync_sent(0);
        check_on_connect(&ids, &books, 10_000);

        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        assert_eq!(tick_at(&books, &ids, &sink, &mut budget, 10_100).await, None, "no time-out");
        assert!(sink.lock().await.0.is_empty(), "no frame");
        assert!(token.check.is_wrong(), "still stale until its book comes");
        // The new socket's initial book clears it.
        let fresh = book_frame("y", &[("0.63", "100")], &[("0.65", "100")]);
        handle_message(&fresh.to_string(), &books, &Mutex::new(HashSet::new()), 10_050_000)
            .await
            .unwrap();
        assert!(!token.check.is_wrong());
    }

    #[tokio::test]
    async fn bct17_a_resync_keeps_the_routing() {
        let books = live_books([("y", "Hüller / YES")]);
        let ids = ids(&["y"]);
        let token = books.unit("y").unwrap();
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        assert!(report_book_wrong(&books, "y", "test"));
        let now = now_ms();
        assert_eq!(tick_at(&books, &ids, &sink, &mut budget, now).await, None);
        let want: Vec<Message> = resync_frames("y", false).into_iter().map(Message::Text).collect();
        assert_eq!(sink.lock().await.0, want, "the resync went out");
        assert!(books.routed("y").is_some(), "BC-T3: still routed");
        assert!(books.is_active("y"));
        assert!(token.check.is_wrong());

        let fresh = book_frame("y", &[("0.63", "100")], &[("0.65", "100")]);
        handle_message(&fresh.to_string(), &books, &Mutex::new(HashSet::new()), now_us())
            .await
            .unwrap();
        assert_eq!(top_of(&books, "y").await, (Some(0.63), Some(0.65)), "applied");
        assert!(!token.check.is_wrong(), "and it cleared the mark");

        // Past the socket's limit: the 11th wrong token reconnects the socket, and still nothing
        // leaves the routing.
        let names: Vec<(String, String)> =
            (0..11).map(|i| (format!("t{i:02}"), format!("T{i:02} / YES"))).collect();
        let books = Registry::from_map_active(
            names.iter().map(|(id, label)| (id.clone(), book_with_levels(label))).collect(),
        );
        let ids: Vec<String> = names.iter().map(|(id, _)| id.clone()).collect();
        for id in &ids {
            assert!(report_book_wrong(&books, id, "test"));
        }
        take_logged();
        let sink = Mutex::new(VecSink::default());
        let mut budget = SocketBudget::default();
        let reason = tick_at(&books, &ids, &sink, &mut budget, now).await;
        assert_eq!(reason.as_deref(), Some("socket limit"));
        assert_eq!(sink.lock().await.0.len(), 20, "10 resyncs of 2 frames");
        for id in &ids {
            assert!(books.routed(id).is_some(), "BC-T3: {id} still routed");
            assert!(books.unit(id).unwrap().check.is_wrong());
        }
        let lines = take_logged();
        let last = lines.last().unwrap();
        println!("{last}");
        assert!(
            last.starts_with(
                "[poly-ws#7] book check : reconnecting the socket for 11 token(s) (socket limit): T00 / YES; "
            ),
            "{last}"
        );
        assert!(!budget.allow_reconnect(now + 1), "noted");
    }

    #[tokio::test]
    async fn bct18_report_book_wrong() {
        let books = live_books([("a", "Market / YES")]);
        let token = books.unit("a").unwrap();
        let notify = token.change[0].clone();
        take_logged();
        assert!(report_book_wrong(&books, "a", "tenant 'x': a Buy at 0.39 found no match"));
        assert!(token.check.is_wrong());
        assert!(woke(&notify).await, "the market woke");
        assert_eq!(
            take_logged(),
            vec![
                "[poly-ws] book check : Market / YES — reported wrong (tenant 'x': a Buy at 0.39 found no match) → stale; resubscribing"
                    .to_string()
            ]
        );
        assert!(!report_book_wrong(&books, "a", "again"), "already wrong");
        assert!(!woke(&notify).await, "nothing changed, nothing woken");
        assert!(!report_book_wrong(&books, "zzz", "unknown"));
    }

    /// POLY_WS_PING PPT-4: a sink whose every send fails, as a socket that is gone.
    struct ClosedSink;

    impl Sink<Message> for ClosedSink {
        type Error = String;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), String>> {
            std::task::Poll::Ready(Err("closed".to_string()))
        }

        fn start_send(
            self: std::pin::Pin<&mut Self>,
            _item: Message,
        ) -> std::result::Result<(), String> {
            Err("closed".to_string())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), String>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), String>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn ppt1_a_pong_does_not_stamp_last_data_at() {
        let books = live_books([]);
        let pending = Mutex::new(HashSet::new());
        let last_data_at = AtomicU64::new(0);
        let mut read = futures_util::stream::iter(vec![Ok::<_, tungstenite::Error>(
            Message::Text("PONG".to_string()),
        )]);
        let r = read_loop(&mut read, &books, &pending, &last_data_at, "t").await;
        assert!(r.is_ok(), "{r:?}");
        let stamp = last_data_at.load(Ordering::Relaxed);
        println!("PPT-1: last_data_at after a PONG = {stamp}");
        assert_eq!(stamp, 0, "a PONG is not market data");
    }

    #[tokio::test]
    async fn ppt2_any_other_text_stamps_last_data_at_and_a_later_pong_does_not_move_it() {
        let books = live_books([]);
        let pending = Mutex::new(HashSet::new());
        // A fake read half holding one text frame.
        let one = |s: &str| {
            futures_util::stream::iter(vec![Ok::<_, tungstenite::Error>(Message::Text(
                s.to_string(),
            ))])
        };

        let last_data_at = AtomicU64::new(0);
        let mut read = one("[]");
        read_loop(&mut read, &books, &pending, &last_data_at, "t").await.unwrap();
        let stamp = last_data_at.load(Ordering::Relaxed);
        println!("PPT-2: last_data_at after [] = {stamp}");
        assert!(stamp > 0, "a data frame stamps the clock");

        // `[]` then `PONG`, with the stamp read between the two.
        let last_data_at = AtomicU64::new(0);
        let mut read = one("[]");
        read_loop(&mut read, &books, &pending, &last_data_at, "t").await.unwrap();
        let after_data = last_data_at.load(Ordering::Relaxed);
        assert!(after_data > 0, "a data frame stamps the clock");
        time::sleep(Duration::from_millis(5)).await; // a stamp now would differ by the ms
        let mut read = one("PONG");
        read_loop(&mut read, &books, &pending, &last_data_at, "t").await.unwrap();
        let after_pong = last_data_at.load(Ordering::Relaxed);
        println!("PPT-2: after [] = {after_data}, after PONG = {after_pong}");
        assert_eq!(after_pong, after_data, "the PONG did not move the stamp");
    }

    #[tokio::test]
    async fn ppt3_the_keepalive_sends_the_text_ping_at_once_and_then_every_period() {
        let ping = Message::Text("PING".to_string());

        // The fake write half is BCT-17's `VecSink`: in this crate a bare `Vec<Message>` is not a
        // `Sink` (futures-sink's `alloc` impl is not enabled), and no feature is added for it.
        let sent = Arc::new(Mutex::new(VecSink::default()));
        let r = time::timeout(
            Duration::from_millis(5),
            keepalive_loop(Arc::clone(&sent), Duration::from_millis(20)),
        )
        .await;
        assert!(r.is_err(), "the timeout fires: the loop never ends on its own");
        let frames = sent.lock().await.0.clone();
        println!("PPT-3: after 5 ms: {frames:?}");
        assert_eq!(frames, vec![ping.clone()], "one PING, at once");

        let sent = Arc::new(Mutex::new(VecSink::default()));
        let r = time::timeout(
            Duration::from_millis(75),
            keepalive_loop(Arc::clone(&sent), Duration::from_millis(20)),
        )
        .await;
        assert!(r.is_err(), "the timeout fires: the loop never ends on its own");
        let frames = sent.lock().await.0.clone();
        println!("PPT-3: after 75 ms: {} frame(s)", frames.len());
        assert!((3..=5).contains(&frames.len()), "3 to 5 frames: {frames:?}");
        assert!(frames.iter().all(|f| *f == ping), "every frame is the text PING: {frames:?}");
        assert!(
            !frames.iter().any(|f| matches!(f, Message::Ping(_))),
            "no protocol ping: {frames:?}"
        );
    }

    #[tokio::test]
    async fn ppt4_a_failed_ping_send_ends_the_keepalive_with_the_error() {
        let r = time::timeout(
            Duration::from_secs(1),
            keepalive_loop(Arc::new(Mutex::new(ClosedSink)), Duration::from_millis(20)),
        )
        .await;
        println!("PPT-4: {r:?}");
        assert_eq!(r.expect("it returns before the timeout"), "closed");
    }

    #[test]
    fn ppt5_the_keepalive_runs_every_10_s_well_inside_the_idle_timeout() {
        assert_eq!(KEEPALIVE_EVERY, Duration::from_secs(10));
        assert_eq!(IDLE_TIMEOUT, Duration::from_secs(90));
        assert!(IDLE_TIMEOUT > 5 * KEEPALIVE_EVERY);
    }

    /// WS_HEALTH: a token with two feed-dark flags, both lit, as a team market and its twin give
    /// it (one slot each).
    fn book_with_two_flags(label: &str) -> PolyTokenBook {
        let mut book = book_with_levels(label);
        book.dark = vec![
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ];
        book
    }

    /// WS_HEALTH: each of the token's feed-dark flags, in order.
    fn flags(token: &PolyTokenBook) -> Vec<bool> {
        token.dark.iter().map(|f| f.load(Ordering::Acquire)).collect()
    }

    /// WS_HEALTH: a token's levels as `(price, size)` pairs: `(bids, asks)`.
    async fn quote(token: &PolyTokenBook) -> (Vec<(f64, f64)>, Vec<(f64, f64)>) {
        let pairs = |side: &[OrderBookLevel]| side.iter().map(|l| (l.price, l.size)).collect();
        (pairs(&token.bids.lock().await), pairs(&token.asks.lock().await))
    }

    #[test]
    fn wht1_set_dark_turns_every_flag_and_says_whether_any_changed() {
        let token = book_with_two_flags("Market / YES");
        assert!(token.set_dark(true), "both turned dark");
        assert_eq!(flags(&token), [true, true]);
        assert!(!token.set_dark(true), "already dark: nothing changed");
        assert_eq!(flags(&token), [true, true]);
        assert!(token.set_dark(false), "both turned lit");
        assert_eq!(flags(&token), [false, false]);

        let bare = book_with_levels("Market / NO");
        assert!(!bare.set_dark(true), "no flags: nothing to turn");
        assert!(!bare.set_dark(false));
        assert!(!bare.set_dark(true));
    }

    /// WS_HEALTH: tokens "a" and "b", each with two lit flags, both subscribed.
    fn two_flagged_tokens() -> PolyBooks {
        Registry::from_map_active(HashMap::from([
            ("a".to_string(), book_with_two_flags("Market A / YES")),
            ("b".to_string(), book_with_two_flags("Market B / NO")),
        ]))
    }

    /// WS_HEALTH: a `book` frame for "a" whose levels differ from `book_with_levels`'.
    fn book_frame_for_a() -> String {
        json!({
            "event_type": "book",
            "asset_id": "a",
            "timestamp": "1700000000000",
            "bids": [{ "price": "0.45", "size": "10" }],
            "asks": [{ "price": "0.55", "size": "20" }],
        })
        .to_string()
    }

    #[tokio::test]
    async fn wht2_darken_turns_each_known_token_once_and_leaves_its_levels() {
        let books = two_flagged_tokens();

        assert_eq!(darken(&ids(&["a", "b", "zz"]), &books), 2, "a and b turned; zz is unknown");
        for id in ["a", "b"] {
            let token = books.unit(id).unwrap();
            assert_eq!(flags(&token), [true, true], "{id} is dark");
            assert_eq!(
                quote(&token).await,
                (vec![(0.40, 100.0)], vec![(0.60, 100.0)]),
                "{id}'s levels are untouched (WH-T1)"
            );
        }

        assert_eq!(darken(&ids(&["a", "b", "zz"]), &books), 0, "already dark: none turned");
    }

    #[tokio::test]
    async fn wht3_a_book_snapshot_lights_a_dark_routed_token() {
        let books = two_flagged_tokens();
        let a = books.unit("a").unwrap();
        a.set_dark(true);

        handle_message(&book_frame_for_a(), &books, &Mutex::new(HashSet::new()), 42).await.unwrap();

        assert_eq!(flags(&a), [false, false], "lit by the snapshot");
        assert_eq!(quote(&a).await, (vec![(0.45, 10.0)], vec![(0.55, 20.0)]), "its levels");
    }

    #[tokio::test]
    async fn wht4_a_price_change_leaves_a_dark_routed_token_dark() {
        let books = two_flagged_tokens();
        let a = books.unit("a").unwrap();
        a.set_dark(true);
        let frame = json!({
            "event_type": "price_change",
            "timestamp": "1700000000000",
            "price_changes": [{ "asset_id": "a", "price": "0.41", "size": "50", "side": "BUY" }],
        })
        .to_string();

        handle_message(&frame, &books, &Mutex::new(HashSet::new()), 42).await.unwrap();

        assert!(
            a.bids.lock().await.iter().any(|l| l.price == 0.41 && l.size == 50.0),
            "the change was applied"
        );
        assert_eq!(flags(&a), [true, true], "a price_change never lights (D3)");
    }

    #[tokio::test]
    async fn wht5_a_book_snapshot_leaves_a_dark_token_that_is_not_routed_dark() {
        let books = two_flagged_tokens();
        books.deactivate(&ids(&["a"]));
        let a = books.unit("a").unwrap();
        a.set_dark(true);

        handle_message(&book_frame_for_a(), &books, &Mutex::new(HashSet::new()), 42).await.unwrap();

        assert_eq!(flags(&a), [true, true], "not routed: the frame is dropped, still dark");
        assert_eq!(quote(&a).await, (vec![(0.40, 100.0)], vec![(0.60, 100.0)]), "levels untouched");
    }

    #[test]
    fn wht31_a_healthy_connection_waits_1_s_and_an_unhealthy_one_doubles_to_30_s() {
        let s = Duration::from_secs;
        assert_eq!(wait_after_error(s(1), false), (s(1), s(2)));
        assert_eq!(wait_after_error(s(8), false), (s(8), s(16)));
        assert_eq!(wait_after_error(s(30), false), (s(30), s(30)));
        assert_eq!(wait_after_error(s(16), true), (s(1), s(2)));
    }

    #[test]
    fn wht32_a_partial_miss_strikes_out_at_once_and_a_whole_miss_keeps_five() {
        assert_eq!(strike_limit(1, 95), 1);
        assert_eq!(strike_limit(94, 95), 1);
        assert_eq!(strike_limit(95, 95), 5);
        assert_eq!(strike_limit(0, 95), 5);
    }

    #[tokio::test]
    async fn wht33_a_chunk_prune_sits_out_60_s_and_a_rehab_prune_1_h_in_one_pool() {
        let first_ms = REHAB_FIRST_DELAY.as_millis() as u64;
        let rehab_ms = REHAB_DELAY.as_millis() as u64;

        // A chunk prune is not due before 60 s, and is due after, under rehab's own call.
        let pool = RehabPool::new();
        pool.park_first_at(&ids(&["q"]), now_ms() - first_ms + 5_000).await;
        assert!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await.is_empty(), "55 s: not yet");
        assert_eq!(pool.len().await, 1);
        pool.park_first_at(&ids(&["q"]), now_ms() - first_ms - 1).await;
        assert_eq!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await, ids(&["q"]), "past 60 s: due");
        assert_eq!(pool.len().await, 0, "taken out of the quick map");

        // `park` after `park_first` moves the token to the 1 h map.
        let pool = RehabPool::new();
        pool.park_first_at(&ids(&["x"]), now_ms() - first_ms - 1).await;
        pool.park_at(&ids(&["x"]), now_ms() - first_ms - 1).await;
        assert_eq!(pool.len().await, 1, "moved, not copied");
        assert!(
            pool.take_due(REHAB_DELAY, CHUNK_SIZE).await.is_empty(),
            "61 s old in the 1 h map: not due"
        );
        pool.park_at(&ids(&["x"]), now_ms() - rehab_ms - 1).await;
        assert_eq!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await, ids(&["x"]));
        // And back: `park_first` after `park` moves it to the quick map.
        pool.park_at(&ids(&["y"]), now_ms()).await;
        pool.park_first_at(&ids(&["y"]), now_ms() - first_ms - 1).await;
        assert_eq!(pool.len().await, 1);
        assert_eq!(pool.take_due(REHAB_DELAY, CHUNK_SIZE).await, ids(&["y"]));

        // `forget` and `len` cover both maps.
        let pool = RehabPool::new();
        pool.park_first(&ids(&["q1", "q2"])).await;
        pool.park(&ids(&["p1", "p2"])).await;
        assert_eq!(pool.len().await, 4);
        pool.forget(&ids(&["q1", "p1"])).await;
        assert_eq!(pool.len().await, 2);
        pool.forget(&ids(&["q2", "p2"])).await;
        assert_eq!(pool.len().await, 0);

        // Oldest stamp first across both maps, ties by id, and the cap holds across them.
        let pool = RehabPool::new();
        let old = now_ms() - rehab_ms - 10_000;
        pool.park_at(&ids(&["p-late"]), old + 30).await;
        pool.park_first_at(&ids(&["q-early"]), old).await;
        pool.park_at(&ids(&["p-mid"]), old + 10).await;
        pool.park_first_at(&ids(&["q-tie"]), old + 10).await;
        pool.park_first_at(&ids(&["q-late"]), old + 40).await;
        assert_eq!(pool.take_due(REHAB_DELAY, 3).await, ids(&["q-early", "p-mid", "q-tie"]));
        assert_eq!(pool.len().await, 2, "the capped-out tokens stay parked");
        assert_eq!(pool.take_due(REHAB_DELAY, 3).await, ids(&["p-late", "q-late"]));
        assert_eq!(pool.len().await, 0);
    }

    #[tokio::test]
    async fn wht30_a_pong_stamps_the_frame_clock_and_never_last_data_at() {
        let books = live_books([]);
        let pending = Mutex::new(HashSet::new());
        let last_data_at = AtomicU64::new(0);
        let clock = Arc::new(AtomicU64::new(0));
        let mut read = frame_clocked(
            futures_util::stream::iter(vec![Ok::<_, tungstenite::Error>(Message::Text(
                "PONG".to_string(),
            ))]),
            Arc::clone(&clock),
        );
        let r = read_loop(&mut read, &books, &pending, &last_data_at, "t").await;
        assert!(r.is_ok(), "{r:?}");
        let frame = clock.load(Ordering::Relaxed);
        let data = last_data_at.load(Ordering::Relaxed);
        println!("WHT-30: frame clock = {frame}, last_data_at = {data}");
        assert!(frame > 0, "a PONG is a frame: it stamps the frame clock");
        assert_eq!(data, 0, "a PONG is not market data");
    }

    #[test]
    fn wht34_the_frame_clock_is_30_s_three_keepalives_and_inside_the_data_clock() {
        assert_eq!(FRAME_TIMEOUT, Duration::from_secs(30));
        assert!(FRAME_TIMEOUT >= 3 * KEEPALIVE_EVERY);
        assert!(FRAME_TIMEOUT < IDLE_TIMEOUT);
    }
}
