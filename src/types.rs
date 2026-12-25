use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};
use venue_core::book::BookStamp;
use venue_core::book::OrderBookLevel;
use venue_core::transport::PolyProtocol;

use crate::book_check::BookCheck;

/// Taker fee schedule from the Gamma market-level `feeSchedule`. Fee rates vary per market
/// category (e.g. sports 3%, economics 5%), so this must be read per market, never hardcoded.
/// Taker fee in USDC: `rate * price * (1 - price) * shares` (per docs.polymarket.com/trading/fees,
/// verified against an on-chain fill; applied by the exchange at match time, not signed in orders).
#[derive(Debug, Clone, Copy)]
pub struct PolymarketFeeSchedule {
    pub rate: f64,
    pub exponent: f64,
    /// When true (the only observed value so far), makers pay nothing.
    #[allow(dead_code)]
    pub taker_only: bool,
    /// Share of collected taker fees paid back into the maker rebate pool, not a fee.
    #[allow(dead_code)]
    pub rebate_rate: f64,
}

impl PolymarketFeeSchedule {
    /// Taker fee in USDC for trading `shares` at per-share price `price`, per
    /// docs.polymarket.com/trading/fees: `rate * (p*(1-p))^exponent * shares`. The exponent is
    /// 1.0 in every schedule observed so far, which reduces to the on-chain-verified
    /// `rate * p * (1 - price) * shares`. Every leg we place is a marketable taker, so this
    /// always applies (makers, who pay nothing, are irrelevant here).
    pub fn taker_fee(&self, price: f64, shares: f64) -> f64 {
        self.rate * (price * (1.0 - price)).powf(self.exponent) * shares
    }
}

#[derive(Debug, Clone)]
pub struct PolymarketMarketDetails {
    // Mirrors OpinionMarketDetails.market_id; kept for order execution / debugging (not read yet).
    #[allow(dead_code)]
    pub market_id: u64,
    pub market_slug: String,
    /// The market's own address slug, Gamma's market-level `slug`
    /// (`will-andy-beshear-win-the-2028-democratic-presidential-nomination-832`): its page is
    /// `polymarket.com/event/<event slug>/<url_slug>`. `None` on a one-market event, whose event page
    /// is the market's, and when Gamma leaves it out. Not `market_slug`, which is the outcome's name
    /// on a multi-market event. Only the alert notifier reads it, for its links.
    pub url_slug: Option<String>,
    /// Scheduled market resolution time as Unix epoch seconds, parsed from the market-level
    /// `endDate` (UTC). Uses the per-market value, not the event-level `endDate`, which can be years
    /// off. Directly comparable with `OpinionMarketDetails::resolution_time`. 0 if unavailable.
    pub resolution_time: i64,
    /// Gamma's market-level `secondsDelay`: on a sports market Polymarket holds each marketable
    /// order this many seconds before it matches, and acks it `"status":"delayed"` with empty
    /// amounts. 1 on almost every sports league, 3 on some esports and cricket, 0 on NBA (sampled
    /// 2026-11-19); the value is the same before, during and after the game. 0 when Gamma omits it.
    pub seconds_delay: u32,
    /// Gamma's market-level `gameStartTime` (`"2026-11-13 08:30:00+00"`, UTC) as Unix epoch
    /// seconds: the scheduled start of the game. Not `resolution_time`, which equals the start on
    /// most leagues but is days later on others (NBL moneyline, tennis, UFC). 0 when absent.
    pub game_start_time: i64,
    /// Whether this market settles through the neg-risk exchange contract, which changes the
    /// EIP-712 domain orders must be signed against. From the market-level `negRisk` flag.
    pub neg_risk: bool,
    /// Gamma's market-level `version`: which contracts the market settles through. `None` when it
    /// is absent or unknown, or a v2 market's `positionIds` differ from its `clobTokenIds`, and
    /// wherever these details were not built by the parser.
    pub protocol: Option<PolyProtocol>,
    pub yes_token_id: String,
    pub no_token_id: String,
    /// Gamma's two outcome names in token order, `[YES token's, NO token's]` (TEAM_LINKS_SPEC TL§3):
    /// `["Yes", "No"]` on an ordinary market, `["Bengals", "Falcons"]` on a game. `None` where the
    /// parser did not read exactly two outcomes and two tokens, and wherever these details were not
    /// built by the parser (the engine's, off the wire). Display and checks only: never a key, and
    /// nothing is skipped or refused for it here.
    pub outcome_labels: Option<[String; 2]>,
    pub yes_bids: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub yes_asks: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub no_bids: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub no_asks: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub tick_size: Arc<Mutex<f64>>,
    /// Smallest share count the CLOB accepts in one order on this market, from Gamma's
    /// `orderMinSize`. `5` on every live market sampled 2026-08-16; an order under it is rejected
    /// with `Size (X) lower than the minimum: 5`. Falls back to [`DEFAULT_MIN_ORDER_SIZE`] when
    /// Gamma omits the field. Unlike `tick_size` this is not carried on the WS book (no
    /// `min_order_size_change` message exists), so it stays a plain value.
    pub min_order_size: f64,
    /// `None` when the market charges no fees (`feesEnabled` false or schedule absent).
    pub fee_schedule: Option<PolymarketFeeSchedule>,
}

/// Assumed `minimum_order_size` when Gamma doesn't report one. 5 shares — the value every live
/// market sampled 2026-08-16 carries (the 15 / 14.96 / 0 values still visible in `GET /markets`
/// all belong to closed or legacy markets). Erring high is the safe direction: an undersized
/// order is rejected at the venue *after* its hedge on the other venue has already filled.
pub const DEFAULT_MIN_ORDER_SIZE: f64 = 5.0;

/// A single Polymarket token's order book, keyed by `token_id` in the venue routing map.
/// The handles are clones of the `Arc`s living inside `PolymarketMarketDetails`, so writes
/// here are visible to whoever holds the corresponding `TradingState`.
#[derive(Clone)]
pub struct PolyTokenBook {
    /// Human-readable name of this token (`"<title> / <subtitle> YES|NO"`), for diagnostics only —
    /// the WS watchdog names the tokens that never delivered a snapshot, since a bare token id
    /// says nothing about which market went quiet.
    pub label: String,
    pub bids: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub asks: Arc<Mutex<Vec<OrderBookLevel>>>,
    pub tick_size: Arc<Mutex<f64>>,
    /// Every market reading this token, one notifier each (TEAM_LINKS_SPEC TL§6): a team market and its twin share both tokens. The WS handler wakes them all after applying an update.
    pub change: Vec<Arc<Notify>>,
    /// Where this token's current book came from (LATENCY_TRACE_SPEC). Written by the WS handler
    /// with every update it applies; read by whoever publishes the book.
    pub stamp: Arc<BookStamp>,
    /// This token's book check (POLY_BOOK_CHECK P-2). Written by the WS handler with every batch
    /// and snapshot it applies, and by its socket's tick; read by whoever publishes the book.
    pub check: Arc<BookCheck>,
    /// WS_HEALTH D1: this token's feed-dark flags, one per market slot it fills (two for a team
    /// market's twin), the same `Arc`s as each market's `SlotClocks::dark`. Set when the socket
    /// carrying the token ends; cleared by the token's next `book` snapshot.
    pub dark: Vec<Arc<AtomicBool>>,
}

impl PolyTokenBook {
    /// Wake every market reading this token (TEAM_LINKS_SPEC TL§6).
    pub fn notify(&self) {
        for n in &self.change {
            n.notify_one();
        }
    }

    /// WS_HEALTH D1: turn every slot this token fills dark (`true`) or lit (`false`). Returns
    /// whether any flag changed. A clear is a Release that follows the book's write (WH-T2).
    pub fn set_dark(&self, dark: bool) -> bool {
        let mut changed = false;
        for flag in &self.dark {
            changed |= flag.swap(dark, Ordering::AcqRel) != dark;
        }
        changed
    }
}
