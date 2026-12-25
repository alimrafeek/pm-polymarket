//! Live order execution on Polymarket's CLOB V2 (Polygon, pUSD with 6 decimals) via the
//! **deposit wallet flow**.
//!
//! Venue rules encoded here: prices must sit on the market's tick grid, sizes are shares with at
//! most 2 decimals, and markets settle through one of *three* exchange contracts (changing the
//! EIP-712 domain, hence the signature): a Gamma `v1` market through the standard or the neg-risk
//! exchange with domain version "2", a `v2` market through one V2 exchange with domain version
//! "3", whatever its negRisk ([`exchange_domain`]). The "V2" in the older constants' names is the
//! CLOB's order format; [`PolyProtocol::V2`] is Gamma's market version. The CLOB's V2 order struct
//! is slimmer than its V1 — taker/expiration/nonce/feeRateBps are gone, replaced by a millisecond
//! `timestamp` plus zeroed `metadata`/`builder` bytes32 fields — and all three contracts take it.
//! `expiration` is still sent in the POST /order body but is no longer part of the signature.
//!
//! Since Polymarket's 2026 account migration the CLOB only accepts makers that are **deposit
//! wallets** (per-user ERC-1967 proxies holding pUSD; the address shown under the profile icon).
//! Legacy signature types 0/1/2 are refused with "maker address not allowed, please use the
//! deposit wallet flow". A deposit-wallet order sets `signatureType 3` (POLY_1271) with *both*
//! `maker` and `signer` set to the deposit wallet, and its signature is not a plain EIP-712 order
//! signature: the order hash is nested in an ERC-7739 `TypedDataSign` struct (inner domain
//! `DepositWallet/1`, verifyingContract = the deposit wallet) hashed under the exchange's domain
//! separator, signed by the owner EOA behind `POLY_PRIVATE_KEY`, and shipped with the ERC-7739
//! suffix (app separator ‖ contents hash ‖ contents type ‖ uint16 length) so the wallet contract
//! can validate it through ERC-1271.
//!
//! L2 HMAC auth headers must carry API credentials bound to the *deposit wallet*, not the EOA —
//! the CLOB enforces `order.signer == api_key.address`. `derive_api_key`/`create_api_key` mint
//! such credentials by signing the ClobAuth L1 message for the deposit wallet with the owner EOA.

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{address, keccak256, Address, B256, U256};
use alloy::sol;
use alloy::sol_types::SolStruct as _;
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::URL_SAFE;
use base64::Engine as _;
use hmac::{Hmac, Mac as _};
use k256::ecdsa::SigningKey;
use reqwest::header::{HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde::ser::{SerializeStruct as _, Serializer};
use serde::Serialize;
use serde_with::{serde_as, DefaultOnError, DisplayFromStr};
use sha2::Sha256;
use std::fmt;
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use venue_core::log::{get_timestamp_ist, log_event};
use venue_core::trade::{
    generate_salt, parse_private_key, probe_round_trips, required_env, retry_on_connect,
    sign_digest_hex, venue_http_builder, NotSent, ProbeRun, Side, VenueRejected,
};
use venue_core::transport::{
    Direct, Intent, OrderIntent, PolyProtocol, RequestAuth, VenueKind, VenueRequest, VenueResponse,
    VenueTransport,
};

pub(crate) const HOST: &str = "https://clob.polymarket.com";

/// Polymarket's second host. It serves exactly one thing this bot wants — `/positions`, the
/// mark-to-market rows the drawdown breaker values the account from — and it is **unauthenticated**,
/// keyed on `?user=<wallet>` rather than on a credential.
///
/// **Data API v2.** v1 (the bare host) was retired 2026-11-02 and answers every call with HTTP 410,
/// so the marker now maps to `/v2`: `/data-api/positions?…` reaches `/v2/positions?…&user=<funder>`.
/// v2 pages by `cursor` only and answers `offset` with HTTP 400 (`rest.rs` builds the query).
pub(crate) const DATA_HOST: &str = "https://data-api.polymarket.com/v2";

/// Routing marker for [`DATA_HOST`]. Not a path segment the venue ever sees: [`PolyL2Auth::url`]
/// strips it, swaps the host and appends the wallet.
///
/// A prefix rather than a second `VenueKind` or a field on `VenueRequest` because the whole point is
/// that nothing above the credential holder has to know this host exists — `rest.rs` asks for
/// `/data-api/positions`, the gateway allowlists that string, and the wallet is filled in at the one
/// place that is entitled to know it.
pub(crate) const DATA_API_PREFIX: &str = "/data-api";
const CHAIN_ID: u64 = 137; // Polygon
const ORDER_NAME: &str = "Polymarket CTF Exchange";
const ORDER_VERSION: &str = "2";

// Normal and neg-risk markets verify against different exchange contracts; signing against the
// wrong one gets the order rejected. The per-market negRisk flag picks the contract on a v1 market.
const EXCHANGE_CONTRACT_NORMAL_V2: Address = address!("0xE111180000d2663C0091e4f400237545B87B996B");
const EXCHANGE_CONTRACT_NEG_RISK_V2: Address =
    address!("0xe2222d279d744050d28e00520010520000310F59");

// A Protocol V2 market (Gamma `version` v2) verifies against one contract, neg-risk or not, under
// its own domain version.
const EXCHANGE_CONTRACT_PROTOCOL_V2: Address =
    address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
const ORDER_VERSION_PROTOCOL_V2: &str = "3";

/// pUSD, like USDC before it, is a 6-decimals token.
const COLLATERAL_DECIMALS: u32 = 6;
/// Sizes (shares) allow at most 2 decimal places.
const LOT_SIZE_SCALE: u32 = 2;
/// ERC-1271 contract signature — maker *and* signer are the deposit wallet; the owner EOA
/// produces the ERC-7739-wrapped signature the wallet contract validates.
const SIGNATURE_TYPE_POLY_1271: u8 = 3;

/// The deposit wallet proxy's own EIP-712 domain (its salt is zero).
const DEPOSIT_WALLET_DOMAIN_NAME: &str = "DepositWallet";
const DEPOSIT_WALLET_DOMAIN_VERSION: &str = "1";

// L1 auth (create/derive API keys): a ClobAuth EIP-712 attestation. The `address` field is the
// account the credentials get bound to — the deposit wallet — while the ECDSA signature comes
// from its owner EOA.
const CLOB_AUTH_DOMAIN_TYPE: &str = "EIP712Domain(string name,string version,uint256 chainId)";
const CLOB_AUTH_DOMAIN_NAME: &str = "ClobAuthDomain";
const CLOB_AUTH_DOMAIN_VERSION: &str = "1";
const CLOB_AUTH_TYPE: &str =
    "ClobAuth(address address,string timestamp,uint256 nonce,string message)";
const CLOB_AUTH_MESSAGE: &str = "This message attests that I control the given wallet";

// Auth header names (L1 and L2 share address/signature/timestamp).
const POLY_ADDRESS: &str = "POLY_ADDRESS";
const POLY_API_KEY: &str = "POLY_API_KEY";
const POLY_PASSPHRASE: &str = "POLY_PASSPHRASE";
const POLY_SIGNATURE: &str = "POLY_SIGNATURE";
const POLY_TIMESTAMP: &str = "POLY_TIMESTAMP";
const POLY_NONCE: &str = "POLY_NONCE";

// The two L2 paths the trade module itself uses. Named because the L2 HMAC signs the path, so the
// string the signature covers and the string on the wire have to be one constant, not two literals.
const ORDER_PATH: &str = "/order";
const BALANCE_PATH: &str = "/balance-allowance";

sol! {
    /// CLOB V2 EIP-712 order — field order matters for hashing, and so does the *name*: the
    /// canonical type string is `Order(...)`, and under ERC-7739 that string is embedded verbatim
    /// in both the TypedDataSign type hash and the signature suffix, so the sol! ident must stay
    /// `Order`. Unlike the V1 struct shared with OpinionLabs, V2 drops
    /// taker/expiration/nonce/feeRateBps and adds timestamp (millis) plus optional
    /// metadata/builder bytes32 fields (zero when unused).
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8   side;
        uint8   signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
    }
}

/// The matching engine treats a GTD order as expired one minute *before* the expiration on the
/// wire, so the timestamp sent carries this buffer on top of the lifetime the caller asked for.
const GTD_SECURITY_BUFFER_SECS: u64 = 60;
/// The CLOB refuses a GTD expiration less than three minutes out; with the buffer above, that
/// makes two minutes the shortest book lifetime a GTD order can actually be given.
const GTD_MIN_LIFETIME_SECS: u64 = 120;

/// Which of the CLOB's four `orderType` behaviours an order is sent with, carrying the extra
/// inputs each one needs. Chosen per order by the caller — the venue module has no default.
///
/// The two immediate types never rest: whatever doesn't cross straight away is killed by the
/// venue, and an order that crosses *nothing at all* is rejected outright (HTTP 400 "no orders
/// found to match…") rather than acked empty. The two resting types do the opposite — they ack
/// success with `status: "live"` and zero fill amounts when nothing crosses, so their caller must
/// read the ack's amounts rather than assume the size it sent traded, and must cancel what rests
/// (`cancel_poly_order`) if it no longer wants it.
///
/// `post_only` is a field of the resting variants only, because it is meaningless on the others:
/// it tells the venue to reject the order outright rather than let any part of it take, which is
/// the exact opposite of what FAK/FOK ask for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolyOrderType {
    /// Fill-and-kill: takes whatever is available at the limit price or better and the venue
    /// cancels the remainder. A partial fill still acks success.
    Fak,
    /// Fill-or-kill: the whole size fills immediately or none of it does — no partial fills.
    Fok,
    /// Good-til-cancelled: fills whatever crosses and rests the remainder on the book until it is
    /// cancelled or the market resolves.
    Gtc { post_only: bool },
    /// Good-til-date: a [`PolyOrderType::Gtc`] the venue cancels once it has been on the book for
    /// `lifetime_secs`. The wire `expiration` is `now + 60 + lifetime_secs` — see
    /// [`GTD_SECURITY_BUFFER_SECS`] — and lifetimes under [`GTD_MIN_LIFETIME_SECS`] are refused
    /// here rather than sent to be refused by the venue.
    Gtd { lifetime_secs: u64, post_only: bool },
}

impl PolyOrderType {
    /// The string the CLOB's `orderType` field takes.
    pub fn wire(self) -> &'static str {
        match self {
            Self::Fak => "FAK",
            Self::Fok => "FOK",
            Self::Gtc { .. } => "GTC",
            Self::Gtd { .. } => "GTD",
        }
    }

    /// Rebuild a type from the three things that travel on a `transport::OrderIntent`: the wire
    /// string, the post-only flag and the GTD lifetime.
    ///
    /// Needed because the gateway signs an order an engine described, and the description has to
    /// carry everything the signature and the body depend on. A `GTD` with no lifetime is an error
    /// rather than a default: substituting one would produce a resting order with an expiry nobody
    /// asked for, which the venue accepts and no log would show.
    pub fn from_wire(wire: &str, post_only: bool, gtd_lifetime_secs: Option<u64>) -> Result<Self> {
        match wire {
            "FAK" => Ok(Self::Fak),
            "FOK" => Ok(Self::Fok),
            "GTC" => Ok(Self::Gtc { post_only }),
            "GTD" => Ok(Self::Gtd {
                lifetime_secs: gtd_lifetime_secs
                    .ok_or_else(|| anyhow!("a GTD order carries no lifetime"))?,
                post_only,
            }),
            other => Err(anyhow!("unknown Polymarket order type {other:?}")),
        }
    }

    /// Maker-only: the venue rejects the order instead of letting any part of it take.
    pub fn post_only(self) -> bool {
        match self {
            Self::Fak | Self::Fok => false,
            Self::Gtc { post_only } | Self::Gtd { post_only, .. } => post_only,
        }
    }

    /// A `GTD`'s book lifetime in seconds; `None` for every other type. The inverse of the
    /// `gtd_lifetime_secs` argument [`Self::from_wire`] takes.
    pub fn gtd_lifetime_secs(self) -> Option<u64> {
        match self {
            Self::Gtd { lifetime_secs, .. } => Some(lifetime_secs),
            _ => None,
        }
    }

    /// Whether an unfilled remainder stays on the book — i.e. whether the caller is responsible
    /// for cancelling it.
    pub fn rests(self) -> bool {
        matches!(self, Self::Gtc { .. } | Self::Gtd { .. })
    }

    /// The `expiration` the order body carries: zero for everything but GTD, whose wire value is
    /// the requested lifetime plus the venue's one-minute security threshold.
    fn expiration(self, now_secs: i64) -> Result<U256> {
        let Self::Gtd { lifetime_secs, .. } = self else {
            return Ok(U256::ZERO);
        };
        if lifetime_secs < GTD_MIN_LIFETIME_SECS {
            return Err(anyhow!(
                "GTD lifetime {lifetime_secs}s is below the CLOB's minimum of \
                 {GTD_MIN_LIFETIME_SECS}s (its expiration must be at least \
                 {}s out, of which {GTD_SECURITY_BUFFER_SECS}s is the security threshold)",
                GTD_MIN_LIFETIME_SECS + GTD_SECURITY_BUFFER_SECS
            ));
        }
        let now = u64::try_from(now_secs).map_err(|_| anyhow!("system clock is before the epoch"))?;
        Ok(U256::from(
            now.saturating_add(GTD_SECURITY_BUFFER_SECS)
                .saturating_add(lifetime_secs),
        ))
    }
}

/// Subset of the CLOB's POST /order response used for logging and success checks.
#[serde_as]
#[derive(Debug, serde::Deserialize)]
pub struct PolyOrderAck {
    #[serde(default)]
    pub success: bool,
    #[serde(default, rename = "orderID")]
    pub order_id: String,
    #[serde(default)]
    pub status: String,
    /// How much of the order's maker side actually traded: pUSD spent on a BUY, shares sold on a
    /// SELL. The venue sends a plain decimal string in human units (e.g. "1.61" — the docs claim
    /// 6-decimal fixed-math integers, but live responses return plain decimals; see
    /// sample_response_poly.jsonc), parsed to f64 here for position math. `None` when absent or
    /// unparseable rather than an ack error — a mis-shaped amount on an otherwise accepted order
    /// must not surface as a rejection, or the fill it reports would go untracked. With FAK/FOK
    /// orders the killed remainder never fills later, so comparing the share-side amount against
    /// what was sent is the partial-fill check; with the resting types (GTC/GTD) these amounts are
    /// only what crossed *on entry* and the rest may still fill afterwards.
    #[serde(default, rename = "makingAmount")]
    #[serde_as(as = "DefaultOnError<Option<DisplayFromStr>>")]
    pub making_amount: Option<f64>,
    /// The taker-side mirror of `making_amount`: shares received on a BUY, pUSD received on a
    /// SELL. Same encoding and `None` semantics.
    #[serde(default, rename = "takingAmount")]
    #[serde_as(as = "DefaultOnError<Option<DisplayFromStr>>")]
    pub taking_amount: Option<f64>,
}

impl PolyOrderAck {
    /// Shares that actually traded: the share side of the making/taking amounts — `taking_amount`
    /// on a BUY (shares received), `making_amount` on a SELL (shares given). `None` when the ack
    /// didn't carry a usable amount.
    pub fn filled_shares(&self, side: Side) -> Option<f64> {
        match side {
            Side::Buy => self.taking_amount,
            Side::Sell => self.making_amount,
        }
    }
}

/// The L2 HMAC credential: the triple, plus the EOA the `POLY_ADDRESS` header carries.
///
/// **Polymarket's seam is `l2_headers` *plus* the send, not one function**
/// (`MULTITENANT_SPLIT_SPEC.md` §2.1): auth is built per call site — `POST /order`,
/// `/balance-allowance`, `/data/orders`, `/data/trades`, `DELETE /order` — so the way to move all
/// of them at once is to move the header construction *into the transport*. This struct is that
/// move, and it is now the only place the L2 secret lives.
///
/// It is **not** the order-signing key. That is [`PolySigner`], and the split is what lets a
/// gateway-mode client hold neither.
pub struct PolyL2Auth {
    eoa: Address,
    api_key: Uuid,
    api_secret_b64url: String,
    passphrase: String,
    /// The deposit wallet, for the one read that is keyed on it rather than signed —
    /// [`Self::url`]. Not a secret (it is public on-chain) and not a credential, but it lives here
    /// for the same reason `maker` lives on the signer: **the holder decides whose account a
    /// request is about**, so that a caller without one cannot name a wallet at all.
    funder: Address,
}

// Opaque on purpose: this struct *is* the credential.
impl fmt::Debug for PolyL2Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PolyL2Auth")
    }
}

impl RequestAuth for PolyL2Auth {
    /// The CLOB for everything, **except** the one Polymarket read that lives on a different host.
    ///
    /// `DATA_API_PREFIX` is a routing marker, not a real path segment: it is stripped here and the
    /// request goes to [`DATA_HOST`] instead of [`HOST`]. Two things make the indirection worth it.
    ///
    /// The first is *who knows the wallet*. `data-api.polymarket.com/positions` is keyed on
    /// `?user=<address>`, and the address is the deposit wallet — so a caller that could name it
    /// could ask about somebody else's account. It is appended **here**, from this credential's own
    /// `funder`, exactly the way `maker` and `signer` are filled in on an order the engine has no
    /// way to express (§2.3). A credential-free engine therefore asks for "my positions" and cannot
    /// ask for anyone else's; there is nowhere in the request to put a wallet.
    ///
    /// The second is that it keeps the call on the transport at all, which is what puts it inside
    /// the gateway's fleet rate budget. Before this it was a bare `reqwest` GET straight from the
    /// engine, outside every limiter — harmless at one tenant and not at twenty.
    fn url(&self, path: &str) -> String {
        match path.strip_prefix(DATA_API_PREFIX) {
            Some(rest) => {
                let sep = if rest.contains('?') { '&' } else { '?' };
                format!("{DATA_HOST}{rest}{sep}user={}", self.funder)
            }
            None => format!("{HOST}{path}"),
        }
    }

    /// Polymarket L2 auth: HMAC-SHA256 over `{timestamp}{method}{path}{body}` with the base64url
    /// API secret, sent alongside the address/key/passphrase/timestamp headers. `POLY_ADDRESS`
    /// is the account the credentials are bound to. The CLOB's L1 endpoints reject contract
    /// addresses outright (strict ecrecover — verified empirically), so credentials can only be
    /// EOA-bound and this header carries the EOA even in the deposit-wallet flow.
    ///
    /// **The signed `path` excludes the query string**, matching the official clients and every
    /// existing call site: `/balance-allowance?asset_type=…` signs `/balance-allowance`.
    ///
    /// **[`DATA_API_PREFIX`] requests carry no headers at all, and that is deliberate.** The data
    /// API is unauthenticated — it answers on the wallet in the query string and looks at nothing
    /// else — so signing would buy nothing, and the headers are not inert: they carry the L2 api
    /// key, the passphrase and a valid HMAC. Sending those to a host that never asked for them
    /// hands a working credential to a second origin for no reason. An empty vec is the whole
    /// mitigation.
    fn headers(&self, method: &str, path: &str, body: &str) -> Result<Vec<(String, String)>> {
        if path.starts_with(DATA_API_PREFIX) {
            return Ok(Vec::new());
        }
        let signed_path = path.split('?').next().unwrap_or(path);
        let timestamp = now_ts();
        let decoded = URL_SAFE
            .decode(&self.api_secret_b64url)
            .context("failed to base64url-decode POLY_API_SECRET")?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&decoded)
            .map_err(|e| anyhow!("failed to init HMAC: {e}"))?;
        mac.update(format!("{timestamp}{method}{signed_path}{body}").as_bytes());
        let sig = URL_SAFE.encode(mac.finalize().into_bytes());

        Ok(vec![
            (POLY_ADDRESS.to_string(), self.eoa.to_string()),
            (POLY_API_KEY.to_string(), self.api_key.to_string()),
            (POLY_PASSPHRASE.to_string(), self.passphrase.clone()),
            (POLY_SIGNATURE.to_string(), sig),
            (POLY_TIMESTAMP.to_string(), timestamp.to_string()),
        ])
    }
}

/// The order-signing half: the owner EOA key, the deposit wallet it controls, and the L2 api key
/// uuid the order body carries as `owner`.
///
/// Held only by a Direct-mode [`PolyTrader`] — and by the gateway's own, on the far side of the
/// wire. **The EOA behind `signing_key` owns the deposit wallet and can move its funds**, which is
/// why the gateway will only ever sign something shaped like an `Order` (§2.3).
struct PolySigner {
    signing_key: SigningKey,
    eoa: Address,
    /// The L2 api key uuid, sent as the order body's `owner` field.
    api_key: Uuid,
    funder: Address,
    /// The same L2 credential the transport holds, kept for the L1 key-minting endpoints
    /// ([`PolyTrader::api_key_request`]) which do not go through the L2 path at all.
    http: reqwest::Client,
}

impl fmt::Debug for PolySigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PolySigner")
    }
}

pub struct PolyTrader {
    /// Where a request goes. `Direct` for the CLI and the daemon, the gateway for an engine.
    transport: Arc<dyn VenueTransport>,
    /// The order-signing key and the wallet it controls. `None` in gateway mode, which is what
    /// makes an engine unable to sign anything at all — it asks for an order and the gateway
    /// decides.
    signer: Option<PolySigner>,
}

// Opaque on purpose: keeps `{:?}` on anything holding a trader from ever printing key material.
impl fmt::Debug for PolyTrader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PolyTrader({})", self.transport.label())
    }
}

impl PolyTrader {
    /// Env vars: `POLY_PRIVATE_KEY` (the owner EOA key that signs orders), `POLY_API_KEY` /
    /// `POLY_API_SECRET` / `POLY_API_PASSPHRASE` (the L2 credential triple — must be bound to
    /// the deposit wallet; mint with the `poly-derive-key` manual command), and `POLY_FUNDER`
    /// (the deposit wallet holding pUSD and positions — the address under the profile icon on
    /// polymarket.com, *not* the deposit-window bridge address and not the EOA).
    pub fn from_env() -> Result<Self> {
        Self::from_parts(
            &required_env("POLY_PRIVATE_KEY")?,
            &required_env("POLY_API_KEY")?,
            required_env("POLY_API_SECRET")?,
            required_env("POLY_API_PASSPHRASE")?,
            &required_env("POLY_FUNDER")?,
        )
    }

    /// [`Self::from_env`] with the five values already in hand. What the gateway builds its own
    /// trader from, so no `POLY_*` credential has to exist in any environment (§2.5).
    pub fn from_parts(
        private_key: &str,
        api_key: &str,
        api_secret_b64url: String,
        passphrase: String,
        funder: &str,
    ) -> Result<Self> {
        let (signing_key, eoa) =
            parse_private_key(private_key).context("POLY_PRIVATE_KEY invalid")?;
        let api_key = Uuid::parse_str(api_key).context("POLY_API_KEY must be a UUID")?;
        // Fail on a malformed secret at startup, not on the first live order.
        URL_SAFE
            .decode(&api_secret_b64url)
            .context("POLY_API_SECRET is not base64url")?;
        let funder = Address::from_str(funder).context("POLY_FUNDER must be an EVM address")?;

        let mut default_headers = HeaderMap::new();
        default_headers.insert("User-Agent", HeaderValue::from_static("pm-arbitrage"));
        default_headers.insert("Accept", HeaderValue::from_static("*/*"));
        default_headers.insert("Connection", HeaderValue::from_static("keep-alive"));
        default_headers.insert("Content-Type", HeaderValue::from_static("application/json"));
        let http = venue_http_builder().default_headers(default_headers).build()?;

        let auth =
            Arc::new(PolyL2Auth { eoa, api_key, api_secret_b64url, passphrase, funder });
        Ok(Self {
            transport: Arc::new(Direct::new(http.clone(), auth)),
            signer: Some(PolySigner { signing_key, eoa, api_key, funder, http }),
        })
    }

    /// A trader that holds **no credential at all**: neither the L2 triple nor the EOA key. Every
    /// authenticated read and cancel is delivered by `transport`, and an order is *asked for* as a
    /// `VenueOp::Order` rather than signed here.
    pub fn via_transport(transport: Arc<dyn VenueTransport>) -> Self {
        Self { transport, signer: None }
    }

    /// The signing key and wallet, or an error naming why there is none.
    fn signer(&self) -> Result<&PolySigner> {
        self.signer.as_ref().context(
            "this PolyTrader holds no signing key (it routes through the gateway), so it cannot \
             sign locally",
        )
    }

    /// What [`crate::approvals`] needs for a relayer batch: the owner EOA, the deposit wallet, and
    /// a signer of one 32-byte digest (plain 65 bytes). The key itself stays in this module.
    /// `None` in gateway mode.
    pub(crate) fn batch_owner(
        &self,
    ) -> Option<(Address, Address, impl Fn(&B256) -> Result<String> + '_)> {
        let signer = self.signer.as_ref()?;
        let sign = move |digest: &B256| sign_digest_hex(&signer.signing_key, digest);
        Some((signer.eoa, signer.funder, sign))
    }

    /// The owner EOA. **`Address::ZERO` in gateway mode**, where this process genuinely does not
    /// know it: only the CLI reads this (a startup line and the `poly-*` manual commands), and the
    /// CLI is always Direct.
    pub fn eoa(&self) -> Address {
        self.signer.as_ref().map_or(Address::ZERO, |s| s.eoa)
    }

    /// The deposit wallet. `Address::ZERO` in gateway mode — see [`Self::eoa`].
    pub fn funder(&self) -> Address {
        self.signer.as_ref().map_or(Address::ZERO, |s| s.funder)
    }

    /// One authenticated read, through whichever transport this trader has. The shared entry point
    /// for `rest.rs`'s L2 GETs, which used to build headers and a request each.
    pub(crate) async fn authed_get(&self, path_and_query: &str) -> Result<VenueResponse> {
        self.transport
            .send(VenueRequest::http(
                VenueKind::Poly,
                Intent::Read,
                "GET",
                path_and_query,
                None,
            ))
            .await
    }

    /// One **unauthenticated** read on Polymarket's data API, through whichever transport this
    /// trader has — [`DATA_API_PREFIX`], stripped and re-hosted by [`PolyL2Auth::url`].
    ///
    /// `path_and_query` must **not** carry a `user=` parameter, and cannot meaningfully: the wallet
    /// is appended by the credential holder, so a gateway-mode caller is asking about its own
    /// account by construction and has no way to ask about another. [`Intent::Read`] — it spends the
    /// ordinary half of the fleet budget, like every other read.
    pub(crate) async fn data_get(&self, path_and_query: &str) -> Result<VenueResponse> {
        self.transport
            .send(VenueRequest::http(
                VenueKind::Poly,
                Intent::Read,
                "GET",
                format!("{DATA_API_PREFIX}{path_and_query}").as_str(),
                None,
            ))
            .await
    }

    /// One authenticated `DELETE` with a body — the cancel path. [`Intent::Cancel`] rather than
    /// [`Intent::Read`]: a cancel only ever reduces exposure, so it rides the urgent half of the
    /// fleet budget and is never refused on a cap.
    pub(crate) async fn authed_delete(
        &self,
        path: &str,
        body: String,
    ) -> Result<VenueResponse> {
        self.transport
            .send(VenueRequest::http(
                VenueKind::Poly,
                Intent::Cancel,
                "DELETE",
                path,
                Some(body),
            ))
            .await
    }

    /// **The gateway's side of the wire.** One L2-authed request, sent verbatim, with the venue's
    /// own status and body handed back untouched.
    ///
    /// A proxy, not a caller: the CLOB's answer is not parsed, not classified and not logged here,
    /// because all three are the engine's — the `PolyGate` tripwire reads the 503/425 out of the
    /// rejection (`Architecture.md` §4.11.1) and would never see it if the gateway had already
    /// turned it into something else.
    pub async fn proxy(
        &self,
        method: &str,
        path: &str,
        body: Option<String>,
    ) -> Result<VenueResponse> {
        let intent = match method {
            "POST" => Intent::Order,
            "DELETE" => Intent::Cancel,
            _ => Intent::Read,
        };
        self.transport
            .send(VenueRequest::http(VenueKind::Poly, intent, method, path, body))
            .await
            .with_context(|| format!("proxying {method} {path} to Polymarket"))
    }

    /// **The gateway signs an order.** Build, sign and send the order an engine asked for, and hand
    /// back the CLOB's raw answer.
    ///
    /// Every field here came off the wire from a process holding no key, so the *policy has already
    /// checked each one* (`gateway::TenantPolicy::check_order`) before this is reached — token in
    /// the tenant's universe, notional inside the cap. What this method adds is the two fields the
    /// engine never gets to name: `maker` and `signer`, which are this trader's own deposit wallet.
    /// An engine cannot express an order against a different wallet, because there is nowhere in an
    /// `OrderIntent` to put one.
    ///
    /// Routed through [`Self::place_order`] rather than reimplementing the build: one order-signing
    /// implementation per venue, the one the CLI has been running against all along. The ack it
    /// parses is discarded — the engine parses its own from the body below — but the venue's answer
    /// is what travels back, so an ack the gateway could not parse is still reported as the bytes
    /// the venue sent.
    pub async fn place_order_from_intent(&self, intent: &OrderIntent) -> Result<VenueResponse> {
        let price: Decimal = intent
            .price
            .parse()
            .with_context(|| format!("order price {:?} is not a decimal", intent.price))?;
        let size: Decimal = intent
            .size
            .parse()
            .with_context(|| format!("order size {:?} is not a decimal", intent.size))?;
        let tick_size: Decimal = intent
            .tick_size
            .as_deref()
            .context("a Polymarket order intent must carry a tick size")?
            .parse()
            .with_context(|| format!("tick size {:?} is not a decimal", intent.tick_size))?;
        let order_type = PolyOrderType::from_wire(
            intent.order_type.as_deref().context("a Polymarket order intent must carry a type")?,
            intent.post_only,
            intent.gtd_lifetime_secs,
        )?;

        // `send_order` rather than `place_order`: the engine parses its own ack and its `PolyGate`
        // keys on the HTTP status of a refusal, so the venue's answer travels back untouched.
        self.send_order(
            &intent.market,
            &intent.token_id,
            intent.side,
            price,
            size,
            tick_size,
            intent.neg_risk,
            intent.protocol,
            order_type,
        )
        .await
    }

    /// Place an order for `size` shares at limit `price`, with `order_type` deciding what the
    /// venue does with whatever doesn't cross immediately — see [`PolyOrderType`], which the
    /// caller picks per order. `price` is snapped to the market's tick grid and `size` truncated
    /// to the 2-decimal lot size before signing. Ok only when the CLOB acks with success —
    /// anything else (HTTP error, success=false, off-grid price, an immediate order that crossed
    /// nothing, a post-only order that would have taken) is an Err carrying the venue's response
    /// text.
    ///
    /// Ok is *not* proof of a fill: with [`PolyOrderType::Fak`] a partial fill acks success, and
    /// with the resting types an order that crossed nothing acks success too (`status: "live"`).
    /// Read the ack's [`PolyOrderAck::filled_shares`] for what actually traded, and remember that
    /// anything a resting order leaves on the book is this caller's to cancel.
    ///
    /// The send is replayed **only** when it died during TCP/TLS connect, via
    /// [`retry_on_connect`] — see [`Self::post_order_once`] for why that is safe here.
    pub async fn place_order(
        &self,
        market_subtitle: &str,
        token_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        tick_size: Decimal,
        neg_risk: bool,
        protocol: Option<PolyProtocol>,
        order_type: PolyOrderType,
    ) -> Result<PolyOrderAck> {
        let resp = self
            .send_order(
                market_subtitle,
                token_id,
                side,
                price,
                size,
                tick_size,
                neg_risk,
                protocol,
                order_type,
            )
            .await?;
        let status = resp.status;
        let text = resp.body;
        if !(200..300).contains(&status) {
            // Typed cause alongside the message: a 4xx here is proof the CLOB matched nothing,
            // which is what lets a flatten retry safely (see `is_definitive_no_fill`).
            return Err(anyhow::Error::new(VenueRejected { status })
                .context(format!("Polymarket order rejected: HTTP {status}: {text}")));
        }
        let ack: PolyOrderAck = serde_json::from_str(&text)
            .with_context(|| format!("unparseable Polymarket ack: {text}"))?;
        if !ack.success {
            log_event(
                market_subtitle,
                &format!("polymarket order not accepted. PolyOrderAck {:#?}", ack),
            );
            return Err(anyhow!("Polymarket order not accepted: {text}"));
        }
        Ok(ack)
    }

    /// [`Self::place_order`] without the interpretation: build, sign, send, and hand back the
    /// CLOB's own status and body.
    ///
    /// Split out for the gateway (§2.2). A proxy must pass the venue's answer through untouched —
    /// the `PolyGate` tripwire keys on the HTTP status of a rejection (`Architecture.md` §4.11.1)
    /// and the engine parses its own ack — so the classification that [`Self::place_order`] does
    /// has to happen on the *engine's* side of the wire, not here. One build-and-sign
    /// implementation serves both.
    ///
    /// `Err` means the request never got an answer (a connect failure, an unusable field). A venue
    /// refusal is `Ok` with the refusing status.
    #[allow(clippy::too_many_arguments)]
    async fn send_order(
        &self,
        market_subtitle: &str,
        token_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        tick_size: Decimal,
        neg_risk: bool,
        protocol: Option<PolyProtocol>,
        order_type: PolyOrderType,
    ) -> Result<VenueResponse> {
        log_event(
            market_subtitle,
            &format!(
                "polymarket place_order : {side:?} {size} @ {price} (tick {tick_size}, {} post_only={})",
                order_type.wire(),
                order_type.post_only()
            ),
        );
        // Snapped **before** the mode split, deliberately: in gateway mode these are the numbers
        // that travel in the `OrderIntent`, so the policy's notional cap and the gateway's own
        // re-snap see the same values rather than ones a tick apart. In Direct mode nothing moves —
        // the snap is idempotent, and the gateway re-runs it on the far side either way.
        let tick_size = tick_size.normalize();
        // Never rounded to a different price (POLY_TICK_SPEC D3): a price finer than our tick means
        // the tick is stale, and either direction of rounding would send a price nobody judged.
        let price = snap_to_tick(price, tick_size)?;
        let size = size.trunc_with_scale(LOT_SIZE_SCALE).normalize();
        if side == Side::Buy
            && matches!(order_type, PolyOrderType::Fak | PolyOrderType::Fok)
            && !market_buy_amount_ok(size, price)
        {
            return Err(NotSent::wrap(anyhow!(
                "polymarket market BUY {size} @ {price}: amount {} has more than 2 decimals \
                 — Polymarket refuses it; not sent",
                (size * price).normalize()
            )));
        }
        // Before the mode split, so neither mode signs or asks for an order on a market of unknown
        // version. Never read as v1.
        let Some(protocol) = protocol else {
            return Err(NotSent::wrap(anyhow!(
                "polymarket order {side:?} {size} @ {price}: unknown protocol version; not sent"
            )));
        };
        let what = format!("polymarket order {} {side:?} {size} @ {price}", order_type.wire());
        let resp = match self.signer.as_ref() {
            // Direct: this process holds the key, so it builds, signs and sends exactly as before.
            Some(signer) => {
                let token_id = U256::from_str(token_id)
                    .map_err(|e| anyhow!("invalid Polymarket token id: {e:?}"))?;
                // Before signing: a lifetime the CLOB would refuse is worth catching here, not
                // after the signature work.
                let expiration = order_type.expiration(now_ts())?;

                let order =
                    build_limit_order(token_id, price, size, side, tick_size, signer.funder)?;

                let domain = exchange_domain(protocol, neg_risk);
                let signature_hex = sign_order_erc7739(&signer.signing_key, &order, &domain)?;

                let payload = SignedOrderPayload {
                    order,
                    // Sent on the wire (only GTD uses it) but not part of the V2 signature, which
                    // is why it can be stamped onto an order that was already signed without it.
                    expiration,
                    signature_hex,
                    order_type,
                    owner: signer.api_key,
                    post_only: order_type.post_only(),
                    defer_exec: false,
                };
                let body = serde_json::to_string(&payload)?;
                // `body` is reused byte-identically across attempts — same salt, same signature —
                // so a replay is recognisable to the CLOB as the same order rather than a second
                // one. Only the L2 headers are rebuilt per attempt, inside the transport.
                retry_on_connect(market_subtitle, &what, || {
                    self.transport.send(VenueRequest::http(
                        VenueKind::Poly,
                        Intent::Order,
                        "POST",
                        ORDER_PATH,
                        Some(body.clone()),
                    ))
                })
                .await?
            }
            // Gateway: this process holds no key, so it *asks* for an order. Every field the signed
            // struct commits to travels in plain sight and the gateway checks each one before it
            // signs (§2.3); `maker`/`signer` are not fields at all, because they are the tenant's
            // registered wallet and never the caller's to choose. No `retry_on_connect` here — the
            // gateway's own Direct-mode trader does that, on the side of the wire where a connect
            // failure means the bytes never left the host.
            None => {
                let intent = OrderIntent {
                    market: market_subtitle.to_string(),
                    token_id: token_id.to_string(),
                    side,
                    price: price.to_string(),
                    size: size.to_string(),
                    tick_size: Some(tick_size.to_string()),
                    neg_risk,
                    order_type: Some(order_type.wire().to_string()),
                    post_only: order_type.post_only(),
                    gtd_lifetime_secs: order_type.gtd_lifetime_secs(),
                    topic_id: None,
                    buy_fee_pad: None,
                    protocol: Some(protocol),
                };
                self.transport
                    .send(VenueRequest::order(VenueKind::Poly, intent))
                    .await
                    .with_context(|| what.clone())?
            }
        };

        // Raw venue response, printed unconditionally: the parsed ack keeps only a subset of the
        // fields, and rejection bodies otherwise surface only through the returned Err.
        println!(
            "[{}] : [poly] POST /order response: HTTP {}: {}",
            get_timestamp_ist(),
            resp.status,
            resp.body,
        );
        log_event(
            market_subtitle,
            &format!(
                "polymarket POST /order response: HTTP {}: {}",
                resp.status, resp.body
            ),
        );
        Ok(resp)
    }

    /// One cheap round trip whose only job is to keep this client's pooled connection alive, so an
    /// order never has to open a cold one (see [`crate::trade_common::venue_http_builder`] for why
    /// that matters). `/balance-allowance` is the same host, the same pooled connection and the
    /// same L2 signing path `/order` uses, so a passing beat is evidence of exactly that much: the
    /// route is open, the TLS session is warm, and the L2 credentials still sign. The balance it
    /// returns is discarded — the balance tracker owns that.
    ///
    /// **It is not evidence that an order can be sent.** `/balance-allowance` is a **read**, and a
    /// CLOB pause kills only *writes*. On 2026-09-02 every `POST /order` answered
    /// `HTTP 503 {"error":"trading is disabled"}` for 3 h 27 m while this ping returned 200 on
    /// every beat — the bot logged `polymarket: 0/61 heartbeats failed (0.0%)` for each hour of the
    /// outage, and that silence is what let 244 orders be re-sent into a venue that was refusing
    /// all of them. Write availability has its own gate on the engine side (`PolyGate`, and the
    /// in-band tripwire that reads the 503 out of the rejection this method never sees); a green
    /// heartbeat says nothing about it and must never be read as if it did.
    pub async fn ping(&self) -> Result<()> {
        let resp = self
            .authed_get(&format!("{BALANCE_PATH}?asset_type=COLLATERAL&signature_type=3"))
            .await
            .context("GET /balance-allowance to Polymarket failed")?;
        if !resp.is_success() {
            return Err(anyhow!(
                "Polymarket heartbeat rejected: HTTP {}: {}",
                resp.status,
                resp.body
            ));
        }
        Ok(())
    }

    /// Time `samples` round trips to the CLOB, for comparing network routes (a VPN A/B).
    ///
    /// Probes [`Self::ping`] — same host, same pooled connection, same L2 signing path `/order`
    /// uses — so the latency transfers to an order while nothing is placed. Sample 0 is the cold
    /// connect; see [`probe_round_trips`] for why the two are reported apart.
    ///
    /// Worth measuring even though Polymarket is the fast leg today: an arb needs *both* legs to
    /// land together, so a route that improves Kalshi while degrading this one is a net loss. Only
    /// probing the slow venue would hide that.
    pub async fn probe_latency(&self, samples: usize) -> ProbeRun {
        probe_round_trips(samples, || self.ping()).await
    }

    /// Polymarket L1 auth: a ClobAuth EIP-712 attestation whose `address` field is the account
    /// the credentials get bound to. For the deposit wallet that account is a contract, so the
    /// attestation is signed with the same ERC-7739 wrapping the wallet's ERC-1271 check needs
    /// (`wrapped: true`); a plain EOA signature is kept for probing/legacy (`wrapped: false`).
    ///
    /// **Direct mode only** — the L1 endpoints are the CLI's `poly-derive-key` path, they mint the
    /// very credential the gateway is holding, and they sign with the EOA key. A gateway-mode
    /// trader has neither the key nor any reason to mint one.
    fn l1_headers(&self, timestamp: i64, account: Address, wrapped: bool) -> Result<HeaderMap> {
        let signer = self.signer()?;
        let nonce = 0u64;
        let ts = timestamp.to_string();
        let sig = if wrapped {
            erc7739_sign(
                &signer.signing_key,
                account,
                clob_auth_domain_separator(),
                clob_auth_struct_hash(account, &ts, nonce),
                CLOB_AUTH_TYPE,
            )?
        } else {
            sign_digest_hex(&signer.signing_key, &clob_auth_digest(account, &ts, nonce))?
        };

        let mut h = HeaderMap::new();
        h.insert(POLY_ADDRESS, account.to_string().parse()?);
        h.insert(POLY_SIGNATURE, sig.parse()?);
        h.insert(POLY_TIMESTAMP, ts.parse()?);
        h.insert(POLY_NONCE, nonce.to_string().parse()?);
        Ok(h)
    }

    #[allow(dead_code)]
    /// Mint a fresh L2 credential triple bound to the deposit wallet (POST /auth/api-key).
    pub async fn create_api_key(&self) -> Result<PolyApiCreds> {
        self.api_key_request(reqwest::Method::POST, "/auth/api-key", self.funder(), true)
            .await
    }

    #[allow(dead_code)]
    /// Recover the existing deposit-wallet credential triple (GET /auth/derive-api-key).
    pub async fn derive_api_key(&self) -> Result<PolyApiCreds> {
        self.api_key_request(reqwest::Method::GET, "/auth/derive-api-key", self.funder(), true)
            .await
    }

    /// The create twin of [`Self::derive_api_key_variant`]: mint a credential triple for `account`
    /// with the chosen L1 binding (POST /auth/api-key). KEYS' check uses the EOA, plain signature.
    pub async fn create_api_key_variant(&self, account: Address, wrapped: bool) -> Result<PolyApiCreds> {
        self.api_key_request(reqwest::Method::POST, "/auth/api-key", account, wrapped).await
    }

    /// Probe variant used by the manual `poly-derive-key` command to pin down which L1 binding
    /// the CLOB accepts: any `account` (deposit wallet or EOA), wrapped or plain signature.
    pub async fn derive_api_key_variant(
        &self,
        account: Address,
        wrapped: bool,
    ) -> Result<PolyApiCreds> {
        self.api_key_request(reqwest::Method::GET, "/auth/derive-api-key", account, wrapped)
            .await
    }

    #[allow(dead_code)]
    /// Create-then-derive: create fails once a key already exists for the wallet, in which case
    /// deriving returns the standing one.
    pub async fn create_or_derive_api_key(&self) -> Result<PolyApiCreds> {
        match self.create_api_key().await {
            Ok(creds) => Ok(creds),
            Err(create_err) => self
                .derive_api_key()
                .await
                .with_context(|| format!("create failed ({create_err:#}); derive also failed")),
        }
    }

    async fn api_key_request(
        &self,
        method: reqwest::Method,
        path: &str,
        account: Address,
        wrapped: bool,
    ) -> Result<PolyApiCreds> {
        let headers = self.l1_headers(now_ts(), account, wrapped)?;
        let resp = self
            .signer()?
            .http
            .request(method.clone(), format!("{HOST}{path}"))
            .headers(headers)
            .send()
            .await
            .with_context(|| format!("{method} {path} to Polymarket failed"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!("{method} {path} rejected: HTTP {status}: {text}"));
        }
        serde_json::from_str(&text)
            .with_context(|| format!("unparseable API-key response: {text}"))
    }
}

/// L2 credential triple as returned by the auth endpoints; bound to whatever address was in the
/// L1 headers that minted it.
#[derive(Debug, serde::Deserialize)]
pub struct PolyApiCreds {
    #[serde(rename = "apiKey")]
    pub api_key: String,
    pub secret: String,
    pub passphrase: String,
}

pub(crate) fn now_ts() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time went backwards")
        .as_secs() as i64
}

/// V2 orders carry their creation time in *milliseconds* inside the signed struct.
fn now_ts_millis() -> U256 {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time went backwards")
        .as_millis();
    U256::from(ms)
}

// SDK-like: normalize, trunc to 6dp, take mantissa => integer fixed-6
fn to_fixed_u128(d: Decimal) -> u128 {
    d.normalize()
        .trunc_with_scale(COLLATERAL_DECIMALS)
        .mantissa()
        .unsigned_abs()
        .try_into()
        .expect("value doesn't fit u128")
}

/// `price` on the `tick` grid, or `NotSent` when it is not.
///
/// `round_dp` here only strips float dust: an engine `f64` such as 0.89 can arrive as
/// 0.8900000000000001, and a difference within 1e-9 is dust. A real off-grid price is at least half
/// a tick away (0.0005 on the finest tick), so it is refused, never moved. A price finer than our
/// tick proves our tick is stale (POLY_TICK_SPEC D3).
fn snap_to_tick(price: Decimal, tick: Decimal) -> Result<Decimal> {
    let tick = tick.normalize();
    let snapped = price.round_dp(tick.scale()).normalize();
    if (snapped - price).abs() > Decimal::new(1, 9) {
        return Err(NotSent::wrap(anyhow!(
            "polymarket price {price} is off the {tick} tick grid \
             (our tick is likely stale) — not sent"
        )));
    }
    Ok(snapped)
}

/// Whether a FAK/FOK BUY of `size` shares at `price` has an amount (size × price) of at most 2
/// decimals, which is all Polymarket accepts for a market buy's maker amount (POLY_TICK_SPEC D5).
fn market_buy_amount_ok(size: Decimal, price: Decimal) -> bool {
    (size * price).normalize().scale() <= 2
}

/// PV§2.2's table. The only place an exchange contract is chosen.
fn exchange_domain(protocol: PolyProtocol, neg_risk: bool) -> Eip712Domain {
    let (contract, version) = match (protocol, neg_risk) {
        (PolyProtocol::V1, false) => (EXCHANGE_CONTRACT_NORMAL_V2, ORDER_VERSION),
        (PolyProtocol::V1, true) => (EXCHANGE_CONTRACT_NEG_RISK_V2, ORDER_VERSION),
        (PolyProtocol::V2, _) => (EXCHANGE_CONTRACT_PROTOCOL_V2, ORDER_VERSION_PROTOCOL_V2),
    };
    Eip712Domain {
        name: Some(ORDER_NAME.into()),
        version: Some(version.into()),
        chain_id: Some(U256::from(CHAIN_ID)),
        verifying_contract: Some(contract),
        ..Eip712Domain::default()
    }
}

fn build_limit_order(
    token_id: U256,
    price: Decimal,
    size: Decimal,
    side: Side,
    tick_size: Decimal,
    deposit_wallet: Address,
) -> Result<Order> {
    if size <= Decimal::ZERO {
        return Err(anyhow!("size must be > 0"));
    }
    let tick_decimals = tick_size.scale();
    if price.scale() > tick_decimals {
        return Err(anyhow!("price {price} is finer than tick size {tick_size}"));
    }
    if price < tick_size || price > Decimal::ONE - tick_size {
        return Err(anyhow!("price {price} out of bounds for tick size {tick_size}"));
    }

    // SDK truncation: notional truncated to (tick_decimals + LOT_SIZE_SCALE).
    let (taker_amount, maker_amount) = match side {
        Side::Buy => (
            size,
            (size * price).trunc_with_scale(tick_decimals + LOT_SIZE_SCALE),
        ),
        Side::Sell => (
            (size * price).trunc_with_scale(tick_decimals + LOT_SIZE_SCALE),
            size,
        ),
    };

    Ok(Order {
        salt: U256::from(generate_salt()),
        // Deposit wallet flow: the wallet contract is both maker and signer; the owner EOA
        // appears only in the ECDSA signature the wallet validates via ERC-1271.
        maker: deposit_wallet,
        signer: deposit_wallet,
        tokenId: token_id,
        makerAmount: U256::from(to_fixed_u128(maker_amount)),
        takerAmount: U256::from(to_fixed_u128(taker_amount)),
        side: side.as_u8(),
        signatureType: SIGNATURE_TYPE_POLY_1271,
        timestamp: now_ts_millis(),
        // Builder attribution and custom metadata are unused; V2 accepts zero bytes32 for both.
        metadata: B256::ZERO,
        builder: B256::ZERO,
    })
}

/// ERC-7739 "wrapped typed data" signature for a deposit-wallet order.
///
/// Instead of signing the order digest directly, the EOA signs
/// `keccak256(0x1901 ‖ appDomainSeparator ‖ hashStruct(TypedDataSign))`, where the TypedDataSign
/// struct nests the order hash as `contents` alongside the *deposit wallet's* domain fields
/// (name "DepositWallet", version "1", chainId, verifyingContract = wallet, zero salt). The wire
/// signature then appends `appDomainSeparator ‖ contentsHash ‖ contentsType ‖ uint16(len)` so the
/// wallet contract can rebuild and verify the same digest through ERC-1271.
fn sign_order_erc7739(
    key: &SigningKey,
    order: &Order,
    exchange_domain: &Eip712Domain,
) -> Result<String> {
    erc7739_sign(
        key,
        order.signer,
        exchange_domain.separator(),
        order.eip712_hash_struct(),
        &Order::eip712_root_type(),
    )
}

/// Generic ERC-7739 wrap-and-sign for any EIP-712 struct destined for the deposit wallet's
/// ERC-1271 validation. `contents_type` is the struct's full type string, e.g. `Order(...)`;
/// its name (text before the parenthesis) is spliced into the TypedDataSign type.
fn erc7739_sign(
    key: &SigningKey,
    deposit_wallet: Address,
    app_separator: B256,
    contents_hash: B256,
    contents_type: &str,
) -> Result<String> {
    let contents_name = contents_type
        .split('(')
        .next()
        .filter(|n| !n.is_empty())
        .ok_or_else(|| anyhow!("malformed contents type string: {contents_type}"))?;
    // "TypedDataSign(<Name> contents,...)<Name>(...)" — referenced struct types are appended.
    let typed_data_sign_type = format!(
        "TypedDataSign({contents_name} contents,string name,string version,uint256 chainId,\
         address verifyingContract,bytes32 salt){contents_type}"
    );

    // abi.encode(bytes32,bytes32,bytes32,bytes32,uint256,address,bytes32): 7 static words.
    let mut words = Vec::with_capacity(7 * 32);
    words.extend_from_slice(keccak256(typed_data_sign_type.as_bytes()).as_slice());
    words.extend_from_slice(contents_hash.as_slice());
    words.extend_from_slice(keccak256(DEPOSIT_WALLET_DOMAIN_NAME.as_bytes()).as_slice());
    words.extend_from_slice(keccak256(DEPOSIT_WALLET_DOMAIN_VERSION.as_bytes()).as_slice());
    words.extend_from_slice(B256::from(U256::from(CHAIN_ID)).as_slice());
    words.extend_from_slice(B256::left_padding_from(deposit_wallet.as_slice()).as_slice());
    words.extend_from_slice(B256::ZERO.as_slice());
    let typed_data_sign_hash = keccak256(&words);

    let mut preimage = Vec::with_capacity(2 + 64);
    preimage.extend_from_slice(b"\x19\x01");
    preimage.extend_from_slice(app_separator.as_slice());
    preimage.extend_from_slice(typed_data_sign_hash.as_slice());
    let digest = keccak256(&preimage);

    let inner_sig = sign_digest_hex(key, &digest)?;
    let contents_type_len = u16::try_from(contents_type.len())
        .map_err(|_| anyhow!("contents type string too long"))?;
    Ok(format!(
        "{inner_sig}{}{}{}{contents_type_len:04x}",
        hex::encode(app_separator),
        hex::encode(contents_hash),
        hex::encode(contents_type.as_bytes()),
    ))
}

/// ClobAuth domain separator — the domain has no verifyingContract, so its type string (and
/// hence separator) is name/version/chainId only.
fn clob_auth_domain_separator() -> B256 {
    let mut dom = Vec::with_capacity(4 * 32);
    dom.extend_from_slice(keccak256(CLOB_AUTH_DOMAIN_TYPE.as_bytes()).as_slice());
    dom.extend_from_slice(keccak256(CLOB_AUTH_DOMAIN_NAME.as_bytes()).as_slice());
    dom.extend_from_slice(keccak256(CLOB_AUTH_DOMAIN_VERSION.as_bytes()).as_slice());
    dom.extend_from_slice(B256::from(U256::from(CHAIN_ID)).as_slice());
    keccak256(&dom)
}

/// hashStruct of the ClobAuth L1 attestation binding API credentials to `account`.
fn clob_auth_struct_hash(account: Address, timestamp: &str, nonce: u64) -> B256 {
    let mut st = Vec::with_capacity(5 * 32);
    st.extend_from_slice(keccak256(CLOB_AUTH_TYPE.as_bytes()).as_slice());
    st.extend_from_slice(B256::left_padding_from(account.as_slice()).as_slice());
    st.extend_from_slice(keccak256(timestamp.as_bytes()).as_slice());
    st.extend_from_slice(B256::from(U256::from(nonce)).as_slice());
    st.extend_from_slice(keccak256(CLOB_AUTH_MESSAGE.as_bytes()).as_slice());
    keccak256(&st)
}

/// Plain EIP-712 digest of the ClobAuth attestation (EOA signature path).
fn clob_auth_digest(account: Address, timestamp: &str, nonce: u64) -> B256 {
    let mut preimage = Vec::with_capacity(2 + 64);
    preimage.extend_from_slice(b"\x19\x01");
    preimage.extend_from_slice(clob_auth_domain_separator().as_slice());
    preimage.extend_from_slice(clob_auth_struct_hash(account, timestamp, nonce).as_slice());
    keccak256(&preimage)
}

// The CLOB parses the salt as a JSON *number* (all other uint256s go as strings).
fn ser_salt<S: Serializer>(value: &U256, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    let v: u64 = (*value)
        .try_into()
        .map_err(|e| serde::ser::Error::custom(format!("salt does not fit u64: {e}")))?;
    serializer.serialize_u64(v)
}

fn ser_b256_hex<S: Serializer>(value: &B256, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&format!("0x{}", hex::encode(value.as_slice())))
}

/// Final request body: `{ order: {..., expiration, signature}, owner, orderType, postOnly,
/// deferExec }`.
struct SignedOrderPayload {
    order: Order,
    expiration: U256,
    signature_hex: String,
    order_type: PolyOrderType,
    owner: Uuid,
    post_only: bool,
    defer_exec: bool,
}

#[serde_as]
#[derive(Serialize)]
struct OrderWithSignature<'a> {
    #[serde(serialize_with = "ser_salt")]
    salt: &'a U256,
    maker: &'a Address,
    signer: &'a Address,
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "tokenId")]
    token_id: &'a U256,
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "makerAmount")]
    maker_amount: &'a U256,
    #[serde_as(as = "DisplayFromStr")]
    #[serde(rename = "takerAmount")]
    taker_amount: &'a U256,
    side: Side,
    #[serde(rename = "signatureType")]
    signature_type: u8,
    #[serde_as(as = "DisplayFromStr")]
    timestamp: &'a U256,
    #[serde(serialize_with = "ser_b256_hex")]
    metadata: &'a B256,
    #[serde(serialize_with = "ser_b256_hex")]
    builder: &'a B256,
    #[serde_as(as = "DisplayFromStr")]
    expiration: &'a U256,
    signature: &'a str,
}

impl Serialize for SignedOrderPayload {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut st = serializer.serialize_struct("SignedOrder", 5)?;

        let side = match self.order.side {
            0 => Side::Buy,
            1 => Side::Sell,
            other => {
                return Err(serde::ser::Error::custom(format!(
                    "invalid side in order: {other}"
                )))
            }
        };

        let order_with_sig = OrderWithSignature {
            salt: &self.order.salt,
            maker: &self.order.maker,
            signer: &self.order.signer,
            token_id: &self.order.tokenId,
            maker_amount: &self.order.makerAmount,
            taker_amount: &self.order.takerAmount,
            side,
            signature_type: self.order.signatureType,
            timestamp: &self.order.timestamp,
            metadata: &self.order.metadata,
            builder: &self.order.builder,
            expiration: &self.expiration,
            signature: &self.signature_hex,
        };

        st.serialize_field("order", &order_with_sig)?;
        st.serialize_field("owner", &self.owner)?;
        st.serialize_field("orderType", self.order_type.wire())?;
        st.serialize_field("postOnly", &self.post_only)?;
        st.serialize_field("deferExec", &self.defer_exec)?;
        st.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A transport that answers nothing. Enough to build a gateway-mode client without a
    /// credential, a socket or a gateway — which is the point of the two tests below.
    #[derive(Debug)]
    struct NullTransport;

    impl VenueTransport for NullTransport {
        fn send<'a>(
            &'a self,
            _req: VenueRequest,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<VenueResponse>> + Send + 'a>,
        > {
            Box::pin(async { anyhow::bail!("no transport in this test") })
        }
        fn is_direct(&self) -> bool {
            false
        }
        fn label(&self) -> &'static str {
            "gateway"
        }
    }

    /// A gateway-mode trader holds neither the L2 credential nor the EOA key, so it cannot sign
    /// locally and reports no wallet — which only the CLI ever reads, and the CLI is always Direct.
    #[test]
    fn a_gateway_mode_trader_holds_no_key() {
        let trader = PolyTrader::via_transport(Arc::new(NullTransport));
        // Opaque `Debug`: the transport, never key material.
        assert_eq!(format!("{trader:?}"), "PolyTrader(gateway)");
        assert_eq!(trader.eoa(), Address::ZERO);
        assert_eq!(trader.funder(), Address::ZERO);
        let err = trader.signer().expect_err("no key");
        assert!(format!("{err:#}").contains("holds no signing key"), "{err:#}");
    }
    use rust_decimal_macros::dec;
    use venue_core::trade::{dec_from_f64, is_definitive_no_fill};

    // Anvil/Hardhat dev key #0 — public knowledge, safe to embed. Used to exercise the ERC-7739
    // signing path end to end.
    const ANVIL_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const DEPOSIT: Address = address!("0xc13a440ca2Cf647d91093b7743A546620Da51F10");

    /// SELL 5 shares at 0.76 with tick 0.01: maker gives 5.000000 shares (5_000_000 fixed-6),
    /// taker pays 3.80 pUSD (3_800_000). Deposit-wallet flow: maker == signer == wallet, type 3.
    #[test]
    fn sell_amounts_and_deposit_wallet_fields() {
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.76),
            dec!(5),
            Side::Sell,
            dec!(0.01),
            DEPOSIT,
        )
        .unwrap();
        assert_eq!(order.makerAmount, U256::from(5_000_000u64));
        assert_eq!(order.takerAmount, U256::from(3_800_000u64));
        assert_eq!(order.side, 1);
        assert_eq!(order.signatureType, SIGNATURE_TYPE_POLY_1271);
        assert_eq!(order.maker, DEPOSIT);
        assert_eq!(order.signer, DEPOSIT);
        // V2 extras: creation timestamp in millis, zeroed metadata/builder.
        assert!(order.timestamp > U256::ZERO);
        assert_eq!(order.metadata, B256::ZERO);
        assert_eq!(order.builder, B256::ZERO);
    }

    #[test]
    fn buy_amounts_mirror_sell() {
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.76),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT,
        )
        .unwrap();
        assert_eq!(order.makerAmount, U256::from(3_800_000u64)); // pUSD paid
        assert_eq!(order.takerAmount, U256::from(5_000_000u64)); // shares received
        assert_eq!(order.side, 0);
    }

    #[test]
    fn price_must_sit_on_tick_grid() {
        // 0.765 is finer than a 0.01 tick.
        assert!(build_limit_order(
            U256::from(1u8),
            dec!(0.765),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT
        )
        .is_err());
        // Out of the [tick, 1 - tick] band.
        assert!(build_limit_order(
            U256::from(1u8),
            dec!(1.0),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT
        )
        .is_err());
    }

    /// Fractional sizes: 12.34 shares at 0.31 on a 0.001 tick — notional 3.8254 truncates at
    /// tick_decimals + 2 = 5 places (no truncation needed here) → 3_825_400 fixed-6.
    #[test]
    fn fractional_size_truncation() {
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.31),
            dec!(12.34),
            Side::Buy,
            dec!(0.001),
            DEPOSIT,
        )
        .unwrap();
        assert_eq!(order.takerAmount, U256::from(12_340_000u64));
        assert_eq!(order.makerAmount, U256::from(3_825_400u64));
    }

    #[test]
    fn snap_keeps_an_on_grid_price() {
        assert_eq!(snap_to_tick(dec!(0.89), dec!(0.01)).unwrap(), dec!(0.89));
        assert_eq!(snap_to_tick(dec!(0.888), dec!(0.001)).unwrap(), dec!(0.888));
    }

    #[test]
    fn snap_strips_float_dust() {
        let dusty = dec_from_f64(0.1 + 0.2).unwrap();
        assert_eq!(snap_to_tick(dusty, dec!(0.01)).unwrap(), dec!(0.3));
    }

    #[test]
    fn snap_refuses_an_off_grid_price_as_not_sent() {
        for price in [dec!(0.888), dec!(0.904)] {
            let err = snap_to_tick(price, dec!(0.01)).expect_err("off the 0.01 grid");
            assert!(is_definitive_no_fill(&err), "{price}: {err:#}");
            assert!(err.is::<NotSent>(), "{price}: {err:#}");
        }
    }

    #[test]
    fn market_buy_amount_has_at_most_two_decimals() {
        // (size, price, ok): the amount is size x price.
        for (size, price, ok) in [
            (dec!(7.5), dec!(0.888), true),   // 6.66
            (dec!(7.5), dec!(0.89), false),   // 6.675
            (dec!(16.25), dec!(0.13), false), // 2.1125
            (dec!(20), dec!(0.96), true),     // 19.2
            (dec!(17.5), dec!(0.62), true),   // 10.85
        ] {
            assert_eq!(market_buy_amount_ok(size, price), ok, "{size} @ {price}");
        }
    }

    /// The ERC-7739 wrapper embeds this exact string in the type hash and signature suffix, and
    /// the CLOB/wallet recompute it independently — a struct rename or field drift breaks live
    /// signature validation, not just tests.
    #[test]
    fn order_type_string_is_canonical() {
        assert_eq!(
            Order::eip712_root_type(),
            "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)"
        );
    }

    /// Wire signature must decompose into inner sig(65) ‖ app separator(32) ‖ contents hash(32)
    /// ‖ contents type ‖ uint16 len, and the inner signature must recover to the owner EOA over
    /// the ERC-7739 rehashed digest — which differs from the plain order signing hash.
    #[test]
    fn erc7739_signature_layout_and_recovery() {
        use k256::ecdsa::VerifyingKey;

        let (key, eoa) = parse_private_key(ANVIL_KEY).unwrap();
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.76),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT,
        )
        .unwrap();
        let domain = Eip712Domain {
            name: Some(ORDER_NAME.into()),
            version: Some(ORDER_VERSION.into()),
            chain_id: Some(U256::from(CHAIN_ID)),
            verifying_contract: Some(EXCHANGE_CONTRACT_NORMAL_V2),
            ..Eip712Domain::default()
        };

        let sig_hex = sign_order_erc7739(&key, &order, &domain).unwrap();
        let bytes = hex::decode(sig_hex.trim_start_matches("0x")).unwrap();

        let contents_type = Order::eip712_root_type();
        let ct = contents_type.as_bytes();
        assert_eq!(bytes.len(), 65 + 32 + 32 + ct.len() + 2);
        assert_eq!(&bytes[65..97], domain.separator().as_slice());
        assert_eq!(&bytes[97..129], order.eip712_hash_struct().as_slice());
        assert_eq!(&bytes[129..129 + ct.len()], ct);
        let suffix_len = u16::from_be_bytes([bytes[bytes.len() - 2], bytes[bytes.len() - 1]]);
        assert_eq!(usize::from(suffix_len), ct.len());

        // Independently rebuild the TypedDataSign digest the wallet contract will verify.
        let typed_data_sign_type = format!(
            "TypedDataSign(Order contents,string name,string version,uint256 chainId,\
             address verifyingContract,bytes32 salt){contents_type}"
        );
        let mut words = Vec::new();
        words.extend_from_slice(keccak256(typed_data_sign_type.as_bytes()).as_slice());
        words.extend_from_slice(order.eip712_hash_struct().as_slice());
        words.extend_from_slice(keccak256(b"DepositWallet").as_slice());
        words.extend_from_slice(keccak256(b"1").as_slice());
        words.extend_from_slice(B256::from(U256::from(CHAIN_ID)).as_slice());
        words.extend_from_slice(B256::left_padding_from(DEPOSIT.as_slice()).as_slice());
        words.extend_from_slice(B256::ZERO.as_slice());
        let mut preimage = vec![0x19u8, 0x01];
        preimage.extend_from_slice(domain.separator().as_slice());
        preimage.extend_from_slice(keccak256(&words).as_slice());
        let digest = keccak256(&preimage);
        assert_ne!(digest, order.eip712_signing_hash(&domain));

        let sig = k256::ecdsa::Signature::from_slice(&bytes[..64]).unwrap();
        let recid = k256::ecdsa::RecoveryId::from_byte(bytes[64] - 27).unwrap();
        let recovered =
            VerifyingKey::recover_from_prehash(digest.as_slice(), &sig, recid).unwrap();
        let pub_bytes = recovered.to_encoded_point(false);
        let rec_addr = Address::from_slice(&keccak256(&pub_bytes.as_bytes()[1..])[12..]);
        assert_eq!(rec_addr, eoa);
    }

    /// The ClobAuth digest must move with every field it claims to bind.
    #[test]
    fn clob_auth_digest_binds_account_and_time() {
        let d1 = clob_auth_digest(DEPOSIT, "1751800000", 0);
        assert_ne!(d1, clob_auth_digest(DEPOSIT, "1751800001", 0));
        assert_ne!(d1, clob_auth_digest(Address::ZERO, "1751800000", 0));
        assert_ne!(d1, clob_auth_digest(DEPOSIT, "1751800000", 1));
    }

    /// The wire body must match the V2 API shape: salt as a number, metadata/builder as 0x hex,
    /// unsigned expiration inside the order, and deferExec at the top level.
    #[test]
    fn payload_serializes_to_v2_shape() {
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.76),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT,
        )
        .unwrap();
        let payload = SignedOrderPayload {
            order,
            expiration: U256::ZERO,
            signature_hex: "0xabc".to_string(),
            order_type: PolyOrderType::Fak,
            owner: Uuid::nil(),
            post_only: false,
            defer_exec: false,
        };
        let v: serde_json::Value = serde_json::from_str(&serde_json::to_string(&payload).unwrap())
            .unwrap();
        assert!(v["order"]["salt"].is_u64());
        assert_eq!(v["order"]["side"], "BUY");
        assert_eq!(
            v["order"]["metadata"],
            format!("0x{}", "0".repeat(64))
        );
        assert_eq!(v["order"]["builder"], format!("0x{}", "0".repeat(64)));
        assert_eq!(v["order"]["expiration"], "0");
        assert!(v["order"]["timestamp"].is_string());
        assert_eq!(v["orderType"], "FAK");
        assert_eq!(v["postOnly"], false);
        assert_eq!(v["deferExec"], false);
        // V1-only fields must be gone from the wire format.
        assert!(v["order"].get("taker").is_none());
        assert!(v["order"].get("nonce").is_none());
        assert!(v["order"].get("feeRateBps").is_none());
    }

    /// The four `orderType` strings are recomputed by nothing — they are what the CLOB matches
    /// on, so a typo silently changes an order's behaviour rather than failing.
    #[test]
    fn order_type_wire_values_and_flags() {
        assert_eq!(PolyOrderType::Fak.wire(), "FAK");
        assert_eq!(PolyOrderType::Fok.wire(), "FOK");
        assert_eq!(PolyOrderType::Gtc { post_only: false }.wire(), "GTC");
        assert_eq!(
            PolyOrderType::Gtd { lifetime_secs: 300, post_only: false }.wire(),
            "GTD"
        );

        // Only the resting types can rest, and only they can be post-only.
        assert!(!PolyOrderType::Fak.rests() && !PolyOrderType::Fok.rests());
        assert!(PolyOrderType::Gtc { post_only: false }.rests());
        assert!(PolyOrderType::Gtd { lifetime_secs: 300, post_only: true }.rests());
        assert!(!PolyOrderType::Fak.post_only());
        assert!(PolyOrderType::Gtc { post_only: true }.post_only());
        assert!(PolyOrderType::Gtd { lifetime_secs: 300, post_only: true }.post_only());
    }

    /// GTD is the only type with an expiration, and the venue kills the order a minute before the
    /// timestamp it is given — so the wire value must carry that minute on top of the lifetime the
    /// caller asked for, or every GTD order would live 60 s less than requested.
    #[test]
    fn gtd_expiration_carries_the_security_buffer() {
        let now = 1_800_000_000i64;
        assert_eq!(PolyOrderType::Fak.expiration(now).unwrap(), U256::ZERO);
        assert_eq!(PolyOrderType::Fok.expiration(now).unwrap(), U256::ZERO);
        assert_eq!(
            PolyOrderType::Gtc { post_only: true }.expiration(now).unwrap(),
            U256::ZERO
        );
        assert_eq!(
            PolyOrderType::Gtd { lifetime_secs: 300, post_only: false }
                .expiration(now)
                .unwrap(),
            U256::from(1_800_000_000u64 + 60 + 300)
        );
        // Below the floor the CLOB accepts: refused here rather than sent to be refused there.
        assert!(PolyOrderType::Gtd { lifetime_secs: 119, post_only: false }
            .expiration(now)
            .is_err());
        assert!(PolyOrderType::Gtd { lifetime_secs: 120, post_only: false }
            .expiration(now)
            .is_ok());
    }

    /// A GTD post-only order's wire body: the type string, a non-zero expiration *inside* the
    /// order object, and postOnly at the top level beside it.
    #[test]
    fn gtd_post_only_payload_shape() {
        let order = build_limit_order(
            U256::from(1u8),
            dec!(0.76),
            dec!(5),
            Side::Buy,
            dec!(0.01),
            DEPOSIT,
        )
        .unwrap();
        let order_type = PolyOrderType::Gtd { lifetime_secs: 600, post_only: true };
        let payload = SignedOrderPayload {
            order,
            expiration: order_type.expiration(1_800_000_000).unwrap(),
            signature_hex: "0xabc".to_string(),
            order_type,
            owner: Uuid::nil(),
            post_only: order_type.post_only(),
            defer_exec: false,
        };
        let v: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&payload).unwrap()).unwrap();
        assert_eq!(v["orderType"], "GTD");
        assert_eq!(v["postOnly"], true);
        assert_eq!(v["order"]["expiration"], (1_800_000_000u64 + 60 + 600).to_string());
    }

    /// An auth with a known wallet, for the routing tests below. The secret material is nonsense on
    /// purpose — none of it is exercised on the data-API path, which is the point.
    fn data_auth() -> PolyL2Auth {
        PolyL2Auth {
            eoa: Address::from_str("0x000000000000000000000000000000000000dEaD").expect("eoa"),
            api_key: Uuid::nil(),
            api_secret_b64url: URL_SAFE.encode(b"not-a-real-secret"),
            passphrase: "pass".to_string(),
            funder: Address::from_str("0x00000000000000000000000000000000cafeBabe")
                .expect("funder"),
        }
    }

    /// **The wallet is appended by the credential holder and by nobody else.**
    ///
    /// This is what lets a credential-free engine ask for "my positions": it sends
    /// `/data-api/positions?…` with no wallet in it, and the holder decides whose account that
    /// means. An engine cannot name a different one because there is nowhere in the request to put
    /// it — the same property `maker`/`signer` have on an order.
    #[test]
    fn the_data_api_path_is_rehosted_and_carries_the_funder() {
        let auth = data_auth();
        let url = auth.url("/data-api/positions?filter_type=TOKENS&limit=1000");
        assert!(url.starts_with(DATA_HOST), "must leave the CLOB: {url}");
        // Data API v2: v1 (the bare host) answers every call with HTTP 410 since 2026-11-02.
        assert!(
            url.starts_with("https://data-api.polymarket.com/v2/positions?"),
            "must reach v2: {url}",
        );
        assert!(!url.contains(HOST), "must not be sent to the CLOB: {url}");
        assert!(
            url.contains("/positions?filter_type=TOKENS&limit=1000"),
            "{url}"
        );
        // Case-insensitively, because `Address`'s `Display` lowercases while the operator's old
        // `.env` string was usually EIP-55 checksummed. **That difference is safe and was measured,
        // not assumed** (2026-09-18, live): the same wallet queried checksummed, all-lower and
        // all-upper returned the identical 13 rows, so the data API folds case. Worth having
        // checked — a string-matching API would have returned zero rows, which reads as "no
        // positions" and would quietly under-value the account the drawdown breaker measures.
        assert!(
            url.to_lowercase().ends_with("&user=0x00000000000000000000000000000000cafebabe"),
            "{url}",
        );

        // A path with no query of its own still gets a well-formed one.
        let bare = auth.url("/data-api/positions").to_lowercase();
        assert!(bare.ends_with("/positions?user=0x00000000000000000000000000000000cafebabe"), "{bare}");
    }

    /// Every other path is untouched, so adding the second host cannot have moved an existing call.
    #[test]
    fn every_other_path_still_goes_to_the_clob() {
        let auth = data_auth();
        for path in ["/order", "/balance-allowance?asset_type=COLLATERAL", "/data/orders", "/data/trades"] {
            let url = auth.url(path);
            assert_eq!(url, format!("{HOST}{path}"), "{path} must stay on the CLOB");
            assert!(!url.contains("user="), "{path} must not be given a wallet");
        }
    }

    /// **No credential is sent to the data API.** It is unauthenticated, so the L2 headers would buy
    /// nothing — and they are not inert: they carry the api key, the passphrase and a live HMAC.
    /// Handing those to a second origin for no reason is the thing this prevents.
    #[test]
    fn the_data_api_request_carries_no_credential() {
        let auth = data_auth();
        let headers = auth.headers("GET", "/data-api/positions?limit=500", "").expect("headers");
        assert!(headers.is_empty(), "the data API must be sent no headers at all: {headers:?}");

        // …while a CLOB read still signs, so the suppression is scoped and not a hole.
        let signed = auth.headers("GET", "/balance-allowance", "").expect("headers");
        let names: Vec<&str> = signed.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&POLY_API_KEY), "{names:?}");
        assert!(names.contains(&POLY_SIGNATURE), "{names:?}");
    }

    /// Ack amounts arrive as plain-decimal strings (a live BUY capture; see
    /// sample_response_poly.jsonc) and must parse to f64 — but never fail the whole ack: an
    /// accepted order with a mis-shaped amount reported as Err would leave its fill untracked.
    #[test]
    fn order_ack_amounts_parse_forgivingly() {
        let live = r#"{
            "errorMsg": "",
            "orderID": "0xd0b4",
            "takingAmount": "5",
            "makingAmount": "1.61",
            "status": "matched",
            "transactionsHashes": ["0x0d0a"],
            "success": true
        }"#;
        let ack: PolyOrderAck = serde_json::from_str(live).unwrap();
        assert!(ack.success);
        assert_eq!(ack.making_amount, Some(1.61));
        assert_eq!(ack.taking_amount, Some(5.0));
        // Shares are the taking side of a BUY, the making side of a SELL.
        assert_eq!(ack.filled_shares(Side::Buy), Some(5.0));
        assert_eq!(ack.filled_shares(Side::Sell), Some(1.61));

        // Absent or unparseable amounts degrade to None; success/status still come through.
        let odd = r#"{"success": true, "status": "matched", "makingAmount": ""}"#;
        let ack: PolyOrderAck = serde_json::from_str(odd).unwrap();
        assert!(ack.success);
        assert_eq!(ack.making_amount, None);
        assert_eq!(ack.taking_amount, None);
    }

    /// The token of the PVT-14 vector: a Protocol V2 market's.
    const V2_TOKEN: &str =
        "943254109946581147427404826393529380050216195803146762423938572389086920960";

    /// One fixed order: BUY 10 at 0.40 from [`DEPOSIT`], with the salt and time of the PVT-14
    /// vector.
    fn fixed_order() -> Order {
        Order {
            salt: U256::from(875_900_000_000u64),
            maker: DEPOSIT,
            signer: DEPOSIT,
            tokenId: U256::from_str(V2_TOKEN).unwrap(),
            makerAmount: U256::from(4_000_000u64),
            takerAmount: U256::from(10_000_000u64),
            side: 0,
            signatureType: SIGNATURE_TYPE_POLY_1271,
            timestamp: U256::from(1_751_800_000_000u64),
            metadata: B256::ZERO,
            builder: B256::ZERO,
        }
    }

    /// **PVT-12.** PV§2.2's table, all four cells, with the addresses written out.
    #[test]
    fn pvt12_exchange_domain_follows_the_table() {
        use PolyProtocol::{V1, V2};
        let v2 = address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
        for (protocol, neg_risk, contract, version) in [
            (V1, false, address!("0xE111180000d2663C0091e4f400237545B87B996B"), "2"),
            (V1, true, address!("0xe2222d279d744050d28e00520010520000310F59"), "2"),
            (V2, false, v2, "3"),
            (V2, true, v2, "3"),
        ] {
            let domain = exchange_domain(protocol, neg_risk);
            let what = format!("{protocol:?} neg_risk={neg_risk}");
            assert_eq!(domain.verifying_contract, Some(contract), "{what}");
            assert_eq!(domain.version.as_deref(), Some(version), "{what}");
            assert_eq!(domain.name.as_deref(), Some("Polymarket CTF Exchange"), "{what}");
            assert_eq!(domain.chain_id, Some(U256::from(137u64)), "{what}");
            assert_eq!(domain.salt, None, "{what}");
        }
    }

    /// **PVT-13.** A V2 signature's wrap carries the V2 domain's separator at bytes 65 to 97, and
    /// after it is the same as the v1 one. The inner signature recovers to the owner EOA over the
    /// digest under that separator.
    #[test]
    fn pvt13_a_v2_signature_is_wrapped_under_the_v2_separator() {
        use k256::ecdsa::VerifyingKey;

        let (key, eoa) = parse_private_key(ANVIL_KEY).unwrap();
        let order = fixed_order();
        let v2_domain = Eip712Domain {
            name: Some("Polymarket CTF Exchange".into()),
            version: Some("3".into()),
            chain_id: Some(U256::from(137u64)),
            verifying_contract: Some(address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa")),
            ..Eip712Domain::default()
        };
        let sign = |protocol| {
            let domain = exchange_domain(protocol, false);
            let sig = sign_order_erc7739(&key, &order, &domain).unwrap();
            hex::decode(sig.trim_start_matches("0x")).unwrap()
        };
        let v1 = sign(PolyProtocol::V1);
        let v2 = sign(PolyProtocol::V2);

        assert_eq!(&v2[65..97], v2_domain.separator().as_slice());
        assert_eq!(v2.len(), v1.len());
        assert_eq!(&v2[97..], &v1[97..], "contents hash, contents type and length");
        assert_ne!(&v2[..65], &v1[..65]);

        let typed_data_sign_type = format!(
            "TypedDataSign(Order contents,string name,string version,uint256 chainId,\
             address verifyingContract,bytes32 salt){}",
            Order::eip712_root_type()
        );
        let mut words = Vec::new();
        words.extend_from_slice(keccak256(typed_data_sign_type.as_bytes()).as_slice());
        words.extend_from_slice(order.eip712_hash_struct().as_slice());
        words.extend_from_slice(keccak256(b"DepositWallet").as_slice());
        words.extend_from_slice(keccak256(b"1").as_slice());
        words.extend_from_slice(B256::from(U256::from(137u64)).as_slice());
        words.extend_from_slice(B256::left_padding_from(DEPOSIT.as_slice()).as_slice());
        words.extend_from_slice(B256::ZERO.as_slice());
        let mut preimage = vec![0x19u8, 0x01];
        preimage.extend_from_slice(v2_domain.separator().as_slice());
        preimage.extend_from_slice(keccak256(&words).as_slice());
        let digest = keccak256(&preimage);

        let sig = k256::ecdsa::Signature::from_slice(&v2[..64]).unwrap();
        let recid = k256::ecdsa::RecoveryId::from_byte(v2[64] - 27).unwrap();
        let recovered = VerifyingKey::recover_from_prehash(digest.as_slice(), &sig, recid).unwrap();
        let pub_bytes = recovered.to_encoded_point(false);
        let rec_addr = Address::from_slice(&keccak256(&pub_bytes.as_bytes()[1..])[12..]);
        assert_eq!(rec_addr, eoa);
    }

    /// **PVT-14.** Known answer from Polymarket's own client, `@polymarket/clob-client-v2` 1.3.2,
    /// `OrderBuilder.buildOrder` on the `positionID` path (made offline on 26 Dec 2026).
    ///
    /// Inputs: the public Anvil key [`ANVIL_KEY`]; deposit wallet [`DEPOSIT`] as maker and signer;
    /// positionID [`V2_TOKEN`]; BUY, price 0.4, size 10, tick 0.01, negRisk true; signature type 3;
    /// salt 875900000000 and timestamp 1751800000000 (the client's random and clock were fixed);
    /// metadata and builder zero. The client signed for chain 137 under domain version "3" and
    /// contract `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`.
    #[test]
    fn pvt14_a_v2_signature_equals_polymarkets_own_client() {
        let (key, _) = parse_private_key(ANVIL_KEY).unwrap();
        let domain = exchange_domain(PolyProtocol::V2, true);
        let ours = sign_order_erc7739(&key, &fixed_order(), &domain).unwrap();
        let theirs = concat!(
            "0x2ed2980e648d675f8a7232b4ccfa7031dff6aff0768147342f79320d238cc7d444b5a08542a3953c70416cc702b76b",
            "1b69d6671dfb1c67543195e9892c53a89f1c466c63910185bbd55e8679264200c4e0abdcbb0c6264eb3d41d13326022e",
            "095b75dcd77646281b97f940cf667d5e76006a89531ff80c616b6ef40be24ca201024f726465722875696e7432353620",
            "73616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49",
            "642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820",
            "736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c6279746573",
            "3332206d657461646174612c62797465733332206275696c6465722900ba",
        );
        assert_eq!(ours, theirs);
    }

    /// A transport that counts what reaches it and answers nothing. `Clone` shares the count.
    #[derive(Debug, Clone, Default)]
    struct CountingTransport(Arc<std::sync::atomic::AtomicUsize>);

    impl VenueTransport for CountingTransport {
        fn send<'a>(
            &'a self,
            _req: VenueRequest,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<VenueResponse>> + Send + 'a>>
        {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { anyhow::bail!("counted, not sent") })
        }
        fn is_direct(&self) -> bool {
            false
        }
        fn label(&self) -> &'static str {
            "counting"
        }
    }

    /// **PVT-15.** An order of unknown version is `NotSent` in both modes, and nothing reaches the
    /// transport. The same order as v1 does reach it, so the zero count means something.
    #[tokio::test]
    async fn pvt15_an_unknown_version_is_not_sent_in_either_mode() {
        for direct in [true, false] {
            let fake = CountingTransport::default();
            // Built by hand in both modes: `from_parts` gives a trader on the real CLOB.
            let signer = direct.then(|| {
                let (signing_key, eoa) = parse_private_key(ANVIL_KEY).unwrap();
                PolySigner {
                    signing_key,
                    eoa,
                    api_key: Uuid::nil(),
                    funder: DEPOSIT,
                    http: reqwest::Client::new(),
                }
            });
            let trader = PolyTrader { transport: Arc::new(fake.clone()), signer };
            let count = || fake.0.load(std::sync::atomic::Ordering::SeqCst);
            let place = |protocol| {
                trader.place_order(
                    "pvt15",
                    V2_TOKEN,
                    Side::Buy,
                    dec!(0.4),
                    dec!(10),
                    dec!(0.01),
                    false,
                    protocol,
                    PolyOrderType::Fak,
                )
            };

            let err = place(None).await.expect_err("an unknown version must not trade");
            assert_eq!(count(), 0, "direct={direct}: an order reached the transport: {err:#}");
            assert!(is_definitive_no_fill(&err), "direct={direct}: {err:#}");
            assert!(err.chain().any(|c| c.is::<NotSent>()), "direct={direct}: {err:#}");

            place(Some(PolyProtocol::V1)).await.expect_err("the fake answers nothing");
            assert_eq!(count(), 1, "direct={direct}");
        }
    }

    /// A transport that keeps the bodies of the requests it gets and answers none.
    #[derive(Debug, Clone, Default)]
    struct BodyTransport(Arc<std::sync::Mutex<Vec<String>>>);

    impl VenueTransport for BodyTransport {
        fn send<'a>(
            &'a self,
            req: VenueRequest,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<VenueResponse>> + Send + 'a>>
        {
            if let venue_core::transport::VenueOp::Http { body: Some(body), .. } = req.op {
                self.0.lock().unwrap().push(body);
            }
            Box::pin(async { anyhow::bail!("kept, not sent") })
        }
        fn is_direct(&self) -> bool {
            true
        }
        fn label(&self) -> &'static str {
            "body"
        }
    }

    /// The gateway's half of the path (review finding F1): the `protocol` of an intent chooses the
    /// domain that the Direct-mode trader signs under.
    #[tokio::test]
    async fn f1_an_intents_protocol_reaches_the_signature() {
        use PolyProtocol::{V1, V2};
        let v2 = address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
        for (protocol, neg_risk, contract, version) in [
            (V1, false, address!("0xE111180000d2663C0091e4f400237545B87B996B"), "2"),
            (V1, true, address!("0xe2222d279d744050d28e00520010520000310F59"), "2"),
            (V2, false, v2, "3"),
            (V2, true, v2, "3"),
        ] {
            let what = format!("{protocol:?} neg_risk={neg_risk}");
            let fake = BodyTransport::default();
            let (signing_key, eoa) = parse_private_key(ANVIL_KEY).unwrap();
            let signer = PolySigner {
                signing_key,
                eoa,
                api_key: Uuid::nil(),
                funder: DEPOSIT,
                http: reqwest::Client::new(),
            };
            let trader = PolyTrader { transport: Arc::new(fake.clone()), signer: Some(signer) };
            let intent = OrderIntent {
                market: "f1".into(),
                token_id: V2_TOKEN.into(),
                side: Side::Buy,
                price: "0.4".into(),
                size: "10".into(),
                tick_size: Some("0.01".into()),
                neg_risk,
                order_type: Some("FAK".into()),
                post_only: false,
                gtd_lifetime_secs: None,
                topic_id: None,
                buy_fee_pad: None,
                protocol: Some(protocol),
            };

            trader.place_order_from_intent(&intent).await.expect_err("the fake answers nothing");

            let bodies = fake.0.lock().unwrap();
            assert_eq!(bodies.len(), 1, "{what}");
            let body: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
            let sig = body["order"]["signature"].as_str().expect("a signature");
            let sig = hex::decode(sig.trim_start_matches("0x")).unwrap();
            let domain = Eip712Domain {
                name: Some("Polymarket CTF Exchange".into()),
                version: Some(version.into()),
                chain_id: Some(U256::from(137u64)),
                verifying_contract: Some(contract),
                ..Eip712Domain::default()
            };
            assert_eq!(&sig[65..97], domain.separator().as_slice(), "{what}");
        }
    }
}
