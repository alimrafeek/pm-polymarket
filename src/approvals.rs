//! The 8 wallet approvals (POLY_PROTOCOL_V2_SPEC PV§2.3, PV§2.4): read them from Polygon, and send
//! missing ones through Polymarket's relayer.
//!
//! [`APPROVALS`] is the only source of a call's target (D-12). Nothing here lowers or removes an
//! approval, and no public function takes an address to approve, a token, an amount or a relayer
//! URL. Nothing here logs: the callers do. No error holds a URL, a key, a wallet or a response
//! body, except [`GrantError::Failed`].

use std::fmt;
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{address, Address, Bytes, B256, U256};
use alloy::sol;
use alloy::sol_types::{SolCall as _, SolStruct as _};
use base64::engine::general_purpose::URL_SAFE;
use base64::Engine as _;
use hmac::{Hmac, Mac as _};
use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder, Method};
use serde_json::{json, Value};
use sha2::Sha256;
use venue_core::trade::venue_http_builder;

use crate::trade::{now_ts, PolyTrader};

const PUSD: Address = address!("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB");
const CONDITIONAL_TOKENS: Address = address!("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045");
const POSITION_MANAGER: Address = address!("0x006F54F7f9A22e0000CC2AB60031000000ae9fEF");
const STANDARD_EXCHANGE: Address = address!("0xE111180000d2663C0091e4f400237545B87B996B");
const NEG_RISK_EXCHANGE: Address = address!("0xe2222d279d744050d28e00520010520000310F59");
const NEG_RISK_ADAPTER: Address = address!("0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296");
const V2_EXCHANGE: Address = address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
const WALLET_FACTORY: Address = address!("0x00000000000Fb5C9ADea0298D729A0CB3823Cc07");

const CHAIN_ID: u64 = 137;
/// `eth_chainId`'s answer for [`CHAIN_ID`].
const CHAIN_ID_HEX: &str = "0x89";

const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// The most read from either server's body.
const MAX_ANSWER: usize = 64 * 1024;

const RELAYER_URL: &str = "https://relayer-v2.polymarket.com";
const PARAMS_PATH: &str = "/v1/account/transactions/params";
const SUBMIT_PATH: &str = "/submit";
const TRANSACTION_PATH: &str = "/v1/account/transactions";
const RELAYER_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_EVERY: Duration = Duration::from_secs(3);
const CONFIRM_TIMEOUT: Duration = Duration::from_secs(120);
/// **[check, P3]** the highest deadline the relayer allows.
const DEADLINE_SECS: u64 = 600;
const METADATA: &str = "pmarb approvals";
const MAX_ERROR_MSG: usize = 200;

/// The market type an approval is needed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalClass {
    Standard,
    NegRisk,
    V2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalKind {
    /// Used for a buy: the token's `allowance`, set by `approve`.
    Allowance,
    /// Used for a sell: the token's `isApprovedForAll`, set by `setApprovalForAll`.
    Operator,
}

/// One row of PV§2.3. `id` is 1 to 8.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Approval {
    pub id: u8,
    pub class: ApprovalClass,
    pub token: Address,
    pub spender: Address,
    pub kind: ApprovalKind,
}

const fn row(
    id: u8,
    class: ApprovalClass,
    token: Address,
    spender: Address,
    kind: ApprovalKind,
) -> Approval {
    Approval { id, class, token, spender, kind }
}

/// PV§2.3. Row `n` is at index `n - 1`.
pub const APPROVALS: [Approval; 8] = {
    use ApprovalClass::{NegRisk, Standard, V2};
    use ApprovalKind::{Allowance, Operator};
    [
        row(1, Standard, PUSD, STANDARD_EXCHANGE, Allowance),
        row(2, Standard, CONDITIONAL_TOKENS, STANDARD_EXCHANGE, Operator),
        row(3, NegRisk, PUSD, NEG_RISK_EXCHANGE, Allowance),
        row(4, NegRisk, CONDITIONAL_TOKENS, NEG_RISK_EXCHANGE, Operator),
        row(5, NegRisk, PUSD, NEG_RISK_ADAPTER, Allowance),
        row(6, NegRisk, CONDITIONAL_TOKENS, NEG_RISK_ADAPTER, Operator),
        row(7, V2, PUSD, V2_EXCHANGE, Allowance),
        row(8, V2, POSITION_MANAGER, V2_EXCHANGE, Operator),
    ]
};

sol! {
    function approve(address spender, uint256 amount) external returns (bool);
    function setApprovalForAll(address operator, bool approved) external;
    function allowance(address owner, address spender) external view returns (uint256);
    function isApprovedForAll(address account, address operator) external view returns (bool);

    /// The deposit wallet's EIP-712 batch. The names and the field order are hashed.
    struct Call {
        address target;
        uint256 value;
        bytes data;
    }
    struct Batch {
        address wallet;
        uint256 nonce;
        uint256 deadline;
        Call[] calls;
    }
}

/// The calldata that reads one row for `wallet`.
fn read_data(approval: &Approval, wallet: Address) -> Vec<u8> {
    let spender = approval.spender;
    match approval.kind {
        ApprovalKind::Allowance => allowanceCall { owner: wallet, spender }.abi_encode(),
        ApprovalKind::Operator => {
            isApprovedForAllCall { account: wallet, operator: spender }.abi_encode()
        }
    }
}

/// The calldata that grants one row.
fn grant_data(approval: &Approval) -> Vec<u8> {
    let spender = approval.spender;
    match approval.kind {
        ApprovalKind::Allowance => approveCall { spender, amount: U256::MAX }.abi_encode(),
        ApprovalKind::Operator => {
            setApprovalForAllCall { operator: spender, approved: true }.abi_encode()
        }
    }
}

/// Why the 8 approvals could not be read. No text: a `reqwest::Error` holds the RPC URL (PV-T3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    /// No answer, or an HTTP status that is not 2xx.
    Unreachable,
    /// An answer that does not give all 9 results.
    BadAnswer,
}

/// The client for [`read_approvals`] and [`PolyTrader::grant_approvals`]: it follows no redirect and
/// sends no `Referer`. reqwest's default would give the credential headers to the host that a
/// redirect names, and the RPC URL, which holds a key, in the `Referer`.
pub fn approvals_client() -> reqwest::Result<Client> {
    client_builder().build()
}

fn client_builder() -> ClientBuilder {
    venue_http_builder().redirect(Policy::none()).referer(false)
}

/// All 8 of [`APPROVALS`] for `wallet`, or an error. Never a partial answer: "could not read" is
/// never "missing" (D-9). `http` must come from [`approvals_client`].
pub async fn read_approvals(
    http: &Client,
    rpc_url: &str,
    wallet: Address,
) -> Result<[bool; 8], ReadError> {
    read_within(http, rpc_url, wallet, READ_TIMEOUT).await
}

async fn read_within(
    http: &Client,
    rpc_url: &str,
    wallet: Address,
    timeout: Duration,
) -> Result<[bool; 8], ReadError> {
    let mut batch = vec![json!({
        "jsonrpc": "2.0", "id": 0, "method": "eth_chainId", "params": []
    })];
    batch.extend(APPROVALS.iter().map(|a| {
        let data = Bytes::from(read_data(a, wallet));
        json!({
            "jsonrpc": "2.0", "id": a.id, "method": "eth_call",
            "params": [ { "to": a.token, "data": data }, "latest" ]
        })
    }));

    let mut response = http
        .post(rpc_url)
        .timeout(timeout)
        .json(&batch)
        .send()
        .await
        .map_err(|_| ReadError::Unreachable)?;
    if !response.status().is_success() {
        return Err(ReadError::Unreachable);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ReadError::Unreachable)? {
        if chunk.len() > MAX_ANSWER - body.len() {
            return Err(ReadError::BadAnswer);
        }
        body.extend_from_slice(&chunk);
    }
    parse_answers(&body)
}

/// The batch's 9 answers, matched by `id`: 0 is the chain id, 1 to 8 are the rows.
fn parse_answers(body: &[u8]) -> Result<[bool; 8], ReadError> {
    let answers: Vec<Value> = serde_json::from_slice(body).map_err(|_| ReadError::BadAnswer)?;
    if answers.len() != 1 + APPROVALS.len() {
        return Err(ReadError::BadAnswer);
    }
    // 9 answers, and each of the 9 ids is found: so no id is there twice.
    let result = |id: u8| -> Result<&str, ReadError> {
        let answer = answers
            .iter()
            .find(|a| a.get("id").and_then(Value::as_u64) == Some(u64::from(id)))
            .ok_or(ReadError::BadAnswer)?;
        if answer.get("error").is_some() {
            return Err(ReadError::BadAnswer);
        }
        answer.get("result").and_then(Value::as_str).ok_or(ReadError::BadAnswer)
    };

    if result(0)? != CHAIN_ID_HEX {
        return Err(ReadError::BadAnswer);
    }
    let mut approved = [false; 8];
    for (slot, approval) in approved.iter_mut().zip(&APPROVALS) {
        let hex_word = result(approval.id)?.strip_prefix("0x").ok_or(ReadError::BadAnswer)?;
        let mut word = [0u8; 32];
        hex::decode_to_slice(hex_word, &mut word).map_err(|_| ReadError::BadAnswer)?;
        let value = U256::from_be_bytes(word);
        *slot = match approval.kind {
            // "Maximum", with a margin for a token that counts the allowance down: 2^255 or more.
            ApprovalKind::Allowance => value.bit(255),
            // A `bool` is the word 0 or 1. Anything else is not an answer.
            ApprovalKind::Operator if value <= U256::from(1u8) => !value.is_zero(),
            ApprovalKind::Operator => return Err(ReadError::BadAnswer),
        };
    }
    Ok(approved)
}

/// The relayer's credential (PV§2.4).
pub enum RelayerAuth {
    Builder { key: String, secret: String, passphrase: String },
    Relayer { key: String },
}

// Opaque on purpose: every field is a credential.
impl fmt::Debug for RelayerAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Builder { .. } => "Builder",
            Self::Relayer { .. } => "Relayer",
        })
    }
}

/// What the Builder HMAC signs as the path of a request. The one place to change.
/// **[check, P3]** whether a `GET`'s query is part of it: it is, here.
fn signed_path(path_and_query: &str) -> &str {
    path_and_query
}

impl RelayerAuth {
    /// The headers for one request. `eoa` is the Relayer key's `RELAYER_API_KEY_ADDRESS`.
    fn headers(
        &self,
        eoa: Address,
        method: &str,
        path_and_query: &str,
        body: &str,
        timestamp: i64,
    ) -> Result<Vec<(&'static str, String)>, GrantError> {
        match self {
            Self::Relayer { key } => Ok(vec![
                ("RELAYER_API_KEY", key.clone()),
                ("RELAYER_API_KEY_ADDRESS", eoa.to_string()),
            ]),
            Self::Builder { key, secret, passphrase } => {
                // Either base64 alphabet, as Polymarket's own clients take it.
                let secret = URL_SAFE
                    .decode(secret.replace('+', "-").replace('/', "_"))
                    .map_err(|_| GrantError::Credential(0))?;
                let mut mac = Hmac::<Sha256>::new_from_slice(&secret)
                    .map_err(|_| GrantError::Credential(0))?;
                let path = signed_path(path_and_query);
                mac.update(format!("{timestamp}{method}{path}{body}").as_bytes());
                Ok(vec![
                    ("POLY_BUILDER_API_KEY", key.clone()),
                    ("POLY_BUILDER_TIMESTAMP", timestamp.to_string()),
                    ("POLY_BUILDER_PASSPHRASE", passphrase.clone()),
                    ("POLY_BUILDER_SIGNATURE", URL_SAFE.encode(mac.finalize().into_bytes())),
                ])
            }
        }
    }
}

/// Why a batch did not end in `STATE_CONFIRMED`. After any of these, only Polygon says what the
/// wallet holds (PV-T6).
#[derive(Debug, PartialEq, Eq)]
pub enum GrantError {
    /// The relayer answered 401 or 403. 0: the Builder secret is not base64, so nothing was sent.
    Credential(u16),
    /// 429.
    Quota,
    /// Any other 4xx.
    Refused(u16),
    /// No answer, a 5xx or other status, or an answer that could not be used.
    Unreachable,
    /// `STATE_FAILED` or `STATE_INVALID`: the relayer's `error_msg`, at most 200 characters.
    Failed(String),
    /// No final state in `CONFIRM_TIMEOUT`.
    NotConfirmed,
    /// `ids` is empty, or holds an id twice or one outside 1 to 8. Nothing was sent.
    BadIds,
    /// A gateway-mode trader holds no key. Nothing was sent.
    NoKey,
}

/// The rows that `ids` name, in the order given.
fn rows(ids: &[u8]) -> Result<Vec<&'static Approval>, GrantError> {
    let mut rows: Vec<&'static Approval> = Vec::new();
    for &id in ids {
        let row = APPROVALS.iter().find(|a| a.id == id).ok_or(GrantError::BadIds)?;
        if rows.iter().any(|r| r.id == id) {
            return Err(GrantError::BadIds);
        }
        rows.push(row);
    }
    if rows.is_empty() {
        return Err(GrantError::BadIds);
    }
    Ok(rows)
}

/// The batch that grants `rows`: one call each, on the row's token.
fn build_batch(wallet: Address, nonce: U256, deadline: u64, rows: &[&Approval]) -> Batch {
    Batch {
        wallet,
        nonce,
        deadline: U256::from(deadline),
        calls: rows
            .iter()
            .map(|a| Call { target: a.token, value: U256::ZERO, data: grant_data(a).into() })
            .collect(),
    }
}

/// The EIP-712 digest under the deposit wallet's own domain. The owner signs it as it is: the plain
/// 65 bytes, with no ERC-7739 wrap (**[check, P3]**).
fn batch_digest(batch: &Batch) -> B256 {
    let domain = Eip712Domain {
        name: Some("DepositWallet".into()),
        version: Some("1".into()),
        chain_id: Some(U256::from(CHAIN_ID)),
        verifying_contract: Some(batch.wallet),
        ..Eip712Domain::default()
    };
    batch.eip712_signing_hash(&domain)
}

/// Where the relayer is and how long to wait. A value so that the tests can use a local fake.
#[derive(Clone, Copy)]
struct Relayer<'a> {
    base: &'a str,
    timeout: Duration,
    poll_every: Duration,
    confirm_timeout: Duration,
}

const RELAYER: Relayer<'static> = Relayer {
    base: RELAYER_URL,
    timeout: RELAYER_TIMEOUT,
    poll_every: POLL_EVERY,
    confirm_timeout: CONFIRM_TIMEOUT,
};

/// One relayer request. An empty `body` is sent as no body.
async fn relayer_call(
    http: &Client,
    relayer: Relayer<'_>,
    auth: &RelayerAuth,
    eoa: Address,
    method: Method,
    path_and_query: &str,
    body: String,
) -> Result<Value, GrantError> {
    let headers = auth.headers(eoa, method.as_str(), path_and_query, &body, now_ts())?;
    let mut request =
        http.request(method, format!("{}{path_and_query}", relayer.base)).timeout(relayer.timeout);
    for (name, value) in headers {
        request = request.header(name, value);
    }
    if !body.is_empty() {
        request = request.header("Content-Type", "application/json").body(body);
    }
    let mut response = request.send().await.map_err(|_| GrantError::Unreachable)?;
    match response.status().as_u16() {
        200..=299 => {}
        status @ (401 | 403) => return Err(GrantError::Credential(status)),
        429 => return Err(GrantError::Quota),
        status @ 400..=499 => return Err(GrantError::Refused(status)),
        _ => return Err(GrantError::Unreachable),
    }
    let mut answer = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| GrantError::Unreachable)? {
        if chunk.len() > MAX_ANSWER - answer.len() {
            return Err(GrantError::Unreachable);
        }
        answer.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&answer).map_err(|_| GrantError::Unreachable)
}

/// `hash` when it is `0x` and 64 hex digits, or an empty string. The callers log it, so no other
/// server text may pass.
fn checked_hash(hash: &str) -> String {
    let digits = hash.strip_prefix("0x").unwrap_or_default();
    if digits.len() == 64 && digits.bytes().all(|b| b.is_ascii_hexdigit()) {
        hash.to_string()
    } else {
        String::new()
    }
}

impl PolyTrader {
    /// Send one batch that grants exactly the rows of [`APPROVALS`] that `ids` name, and wait for
    /// its final state. Returns the transaction hash (empty if the relayer gave no valid one).
    /// Direct mode only: it needs the key. `http` must come from [`approvals_client`]. A success is
    /// not proof: read Polygon (PV-T6).
    pub async fn grant_approvals(
        &self,
        http: &Client,
        auth: &RelayerAuth,
        ids: &[u8],
    ) -> Result<String, GrantError> {
        self.grant_through(http, auth, ids, RELAYER).await
    }

    async fn grant_through(
        &self,
        http: &Client,
        auth: &RelayerAuth,
        ids: &[u8],
        relayer: Relayer<'_>,
    ) -> Result<String, GrantError> {
        let rows = rows(ids)?;
        let (eoa, wallet, sign) = self.batch_owner().ok_or(GrantError::NoKey)?;

        let path = format!("{PARAMS_PATH}?address={eoa}&type=WALLET");
        let params =
            relayer_call(http, relayer, auth, eoa, Method::GET, &path, String::new()).await?;
        let nonce: U256 = params
            .get("nonce")
            .and_then(Value::as_str)
            // `U256`'s own parser also takes "", "0x7" and "1_0".
            .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|n| n.parse().ok())
            .ok_or(GrantError::Unreachable)?;

        let deadline = now_ts() as u64 + DEADLINE_SECS;
        let batch = build_batch(wallet, nonce, deadline, &rows);
        // Cannot fail with a key that parsed. Nothing was sent if it does.
        let signature = sign(&batch_digest(&batch)).map_err(|_| GrantError::NoKey)?;
        let calls: Vec<Value> = batch
            .calls
            .iter()
            .map(|c| json!({ "target": c.target, "value": c.value.to_string(), "data": c.data }))
            .collect();
        let body = json!({
            "type": "WALLET",
            "from": eoa,
            "to": WALLET_FACTORY,
            "nonce": nonce.to_string(),
            "signature": signature,
            "metadata": METADATA,
            "depositWalletParams": {
                "depositWallet": wallet,
                "deadline": deadline.to_string(),
                "calls": calls,
            },
        })
        .to_string();
        let submitted =
            relayer_call(http, relayer, auth, eoa, Method::POST, SUBMIT_PATH, body).await?;
        // The id goes into the next path, so only an id's characters are taken.
        let id = submitted
            .get("transactionID")
            .and_then(Value::as_str)
            .filter(|id| {
                !id.is_empty()
                    && id.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            })
            .ok_or(GrantError::Unreachable)?;

        let path = format!("{TRANSACTION_PATH}/{id}");
        let poll = async {
            loop {
                tokio::time::sleep(relayer.poll_every).await;
                let tx = relayer_call(http, relayer, auth, eoa, Method::GET, &path, String::new())
                    .await?;
                let text = |name: &str| tx.get(name).and_then(Value::as_str).unwrap_or_default();
                match text("state") {
                    "STATE_CONFIRMED" => return Ok(checked_hash(text("transaction_hash"))),
                    "STATE_FAILED" | "STATE_INVALID" => {
                        let message = text("error_msg").chars().take(MAX_ERROR_MSG).collect();
                        return Err(GrantError::Failed(message));
                    }
                    _ => {}
                }
            }
        };
        tokio::time::timeout(relayer.confirm_timeout, poll)
            .await
            .unwrap_or(Err(GrantError::NotConfirmed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::keccak256;
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    const ANVIL_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const ANVIL_EOA: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
    const WALLET: Address = address!("0xc13a440ca2Cf647d91093b7743A546620Da51F10");
    const API_KEY: &str = "made-up-api-key";
    const PASSPHRASE: &str = "made-up-passphrase";
    /// base64url of `made-up builder secret for PVT-24 \xfb\xff`.
    const SECRET: &str = "bWFkZS11cCBidWlsZGVyIHNlY3JldCBmb3IgUFZULTI0IPv_";

    fn trader() -> PolyTrader {
        PolyTrader::from_parts(
            ANVIL_KEY,
            "00000000-0000-0000-0000-000000000000",
            String::new(),
            String::new(),
            &WALLET.to_string(),
        )
        .unwrap()
    }

    /// [`approvals_client`], but never through a proxy of this machine.
    fn client() -> Client {
        client_builder().no_proxy().build().unwrap()
    }

    fn builder() -> RelayerAuth {
        RelayerAuth::Builder {
            key: API_KEY.into(),
            secret: SECRET.into(),
            passphrase: PASSPHRASE.into(),
        }
    }

    struct Request {
        method: String,
        path: String,
        /// Lower-case names, and the values as they came.
        headers: Vec<(String, String)>,
        body: String,
    }

    impl Request {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
        }
    }

    struct Fake {
        url: String,
        seen: Arc<Mutex<Vec<Request>>>,
    }

    impl Fake {
        fn count(&self) -> usize {
            self.seen.lock().unwrap().len()
        }
    }

    /// An HTTP server on 127.0.0.1: one request on each connection, answered by `answer` after
    /// `delay`.
    async fn fake(
        delay: Duration,
        answer: impl Fn(&Request) -> (u16, String) + Send + Sync + 'static,
    ) -> Fake {
        fake_at(delay, None, answer).await
    }

    /// [`fake`], with a `Location` on each answer.
    async fn fake_at(
        delay: Duration,
        location: Option<String>,
        answer: impl Fn(&Request) -> (u16, String) + Send + Sync + 'static,
    ) -> Fake {
        let location = location.map_or(String::new(), |l| format!("location: {l}\r\n"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen: Arc<Mutex<Vec<Request>>> = Arc::default();
        let log = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut raw = Vec::new();
                let request = loop {
                    let mut part = [0u8; 4096];
                    let n = socket.read(&mut part).await.unwrap();
                    assert!(n > 0, "the request ended early");
                    raw.extend_from_slice(&part[..n]);
                    let text = String::from_utf8_lossy(&raw).into_owned();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                    let (first, headers) = head.split_once("\r\n").unwrap();
                    let mut first = first.split(' ');
                    let request = Request {
                        method: first.next().unwrap().into(),
                        path: first.next().unwrap().into(),
                        headers: headers
                            .lines()
                            .map(|l| l.split_once(": ").unwrap())
                            .map(|(name, value)| (name.to_ascii_lowercase(), value.to_string()))
                            .collect(),
                        body: body.into(),
                    };
                    let length = request.header("content-length").map_or(0, |v| v.parse().unwrap());
                    if request.body.len() >= length {
                        break request;
                    }
                };
                let (status, body) = answer(&request);
                log.lock().unwrap().push(request);
                tokio::time::sleep(delay).await;
                let response = format!(
                    "HTTP/1.1 {status} X\r\n{location}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                // The client may have gone: that is what some tests are about.
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        Fake { url, seen }
    }

    fn word(value: U256) -> String {
        format!("0x{}", hex::encode(value.to_be_bytes::<32>()))
    }

    /// The 9 good answers. Rows 1, 2, 5 and 8 are approved.
    fn answers() -> Vec<Value> {
        let max = word(U256::MAX);
        let none = word(U256::ZERO);
        let yes = word(U256::from(1u8));
        let results = ["0x89", &max, &yes, &none, &none, &max, &none, &none, &yes];
        results
            .iter()
            .enumerate()
            .map(|(id, r)| json!({ "jsonrpc": "2.0", "id": id, "result": r }))
            .collect()
    }

    const EXPECTED: [bool; 8] = [true, true, false, false, true, false, false, true];

    async fn read_from(answers: Vec<Value>) -> Result<[bool; 8], ReadError> {
        let body = Value::Array(answers).to_string();
        let server = fake(Duration::ZERO, move |_| (200, body.clone())).await;
        read_within(&client(), &server.url, WALLET, Duration::from_secs(5)).await
    }

    #[test]
    fn pvt19_the_table_is_pv_2_3() {
        use ApprovalClass::{NegRisk, Standard, V2};
        use ApprovalKind::{Allowance, Operator};
        let pusd = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB";
        let ctf = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
        let manager = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF";
        let standard = "0xE111180000d2663C0091e4f400237545B87B996B";
        let neg_risk = "0xe2222d279d744050d28e00520010520000310F59";
        let adapter = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296";
        let v2 = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";
        let want = [
            (1, Standard, pusd, standard, Allowance),
            (2, Standard, ctf, standard, Operator),
            (3, NegRisk, pusd, neg_risk, Allowance),
            (4, NegRisk, ctf, neg_risk, Operator),
            (5, NegRisk, pusd, adapter, Allowance),
            (6, NegRisk, ctf, adapter, Operator),
            (7, V2, pusd, v2, Allowance),
            (8, V2, manager, v2, Operator),
        ];
        let got: Vec<_> = APPROVALS
            .iter()
            .map(|a| (a.id, a.class, a.token.to_string(), a.spender.to_string(), a.kind))
            .collect();
        let want: Vec<_> =
            want.iter().map(|w| (w.0, w.1, w.2.to_string(), w.3.to_string(), w.4)).collect();
        assert_eq!(got, want);
        assert_eq!(WALLET_FACTORY.to_string(), "0x00000000000Fb5C9ADea0298D729A0CB3823Cc07");
    }

    #[test]
    fn pvt20_calldata_of_rows_1_and_8() {
        let wallet = "000000000000000000000000c13a440ca2cf647d91093b7743a546620da51f10";
        let standard = "000000000000000000000000e111180000d2663c0091e4f400237545b87b996b";
        let v2 = "000000000000000000000000e3333700ca9d93003f00f0f71f8515005f6c00aa";
        let max = "f".repeat(64);
        let yes = format!("{}1", "0".repeat(63));
        let (one, eight) = (&APPROVALS[0], &APPROVALS[7]);
        assert_eq!(hex::encode(grant_data(one)), format!("095ea7b3{standard}{max}"));
        assert_eq!(hex::encode(grant_data(eight)), format!("a22cb465{v2}{yes}"));
        assert_eq!(hex::encode(read_data(one, WALLET)), format!("dd62ed3e{wallet}{standard}"));
        assert_eq!(hex::encode(read_data(eight, WALLET)), format!("e985e9c5{wallet}{v2}"));
    }

    #[test]
    fn pvt21_only_2_to_the_255_and_above_is_an_approved_allowance() {
        let half = U256::from(1u8) << 255;
        for (value, approved) in [
            (U256::ZERO, false),
            (U256::from(1_000_000_000u64), false), // 1,000 pUSD
            (half - U256::from(1u8), false),
            (half, true),
            (U256::MAX, true),
        ] {
            let mut all = answers();
            all[1]["result"] = json!(word(value));
            let body = Value::Array(all).to_string();
            assert_eq!(parse_answers(body.as_bytes()).unwrap()[0], approved, "{value}");
        }
    }

    #[tokio::test]
    async fn pvt22_answers_out_of_order_are_matched_by_id() {
        let body = Value::Array(answers().into_iter().rev().collect()).to_string();
        let server = fake(Duration::ZERO, move |_| (200, body.clone())).await;
        let got = read_within(&client(), &server.url, WALLET, Duration::from_secs(5)).await;
        assert_eq!(got, Ok(EXPECTED));

        // What was asked: the chain id, then each row on its token at `latest`.
        let seen = server.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let asked: Vec<Value> = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(asked.len(), 9);
        assert_eq!(asked[0]["method"], "eth_chainId");
        for (call, approval) in asked[1..].iter().zip(&APPROVALS) {
            assert_eq!(call["id"], approval.id);
            assert_eq!(call["method"], "eth_call");
            assert_eq!(call["params"][0]["to"], json!(approval.token));
            let data = Bytes::from(read_data(approval, WALLET));
            assert_eq!(call["params"][0]["data"], json!(data));
            assert_eq!(call["params"][1], "latest");
        }
    }

    #[tokio::test]
    async fn pvt22_one_missing_answer_fails_the_whole_read() {
        let mut short = answers();
        short.pop();
        assert_eq!(read_from(short).await, Err(ReadError::BadAnswer));
        // 9 answers, one id twice and one not there.
        let mut twice = answers();
        twice[8] = twice[7].clone();
        assert_eq!(read_from(twice).await, Err(ReadError::BadAnswer));
    }

    #[tokio::test]
    async fn pvt22_one_bad_answer_fails_the_whole_read() {
        let mut error = answers();
        error[3] = json!({ "jsonrpc": "2.0", "id": 3, "error": { "code": -32000 } });
        assert_eq!(read_from(error).await, Err(ReadError::BadAnswer));
        // An `error` beside a good `result`.
        let mut both = answers();
        both[3]["error"] = json!({ "code": -32000 });
        assert_eq!(read_from(both).await, Err(ReadError::BadAnswer));
        for (at, result) in [
            (1, "0x".to_string()),
            (1, format!("0x{}", "f".repeat(62))),
            (1, format!("0x{}", "f".repeat(66))),
            (2, word(U256::from(2u8))),
        ] {
            let mut all = answers();
            all[at]["result"] = json!(result);
            assert_eq!(read_from(all).await, Err(ReadError::BadAnswer), "{result}");
        }
    }

    #[tokio::test]
    async fn pvt22_the_wrong_chain_fails_the_read() {
        let mut all = answers();
        all[0]["result"] = json!("0x1");
        assert_eq!(read_from(all).await, Err(ReadError::BadAnswer));
    }

    #[tokio::test]
    async fn pvt22_a_slow_server_is_unreachable() {
        let body = Value::Array(answers()).to_string();
        let server = fake(Duration::from_secs(5), move |_| (200, body.clone())).await;
        let got = read_within(&client(), &server.url, WALLET, Duration::from_millis(100)).await;
        assert_eq!(got, Err(ReadError::Unreachable));
    }

    #[tokio::test]
    async fn pvt22_a_bad_status_or_a_body_over_the_cap_fails_the_read() {
        let body = Value::Array(answers()).to_string();
        let good = body.clone();
        let server = fake(Duration::ZERO, move |_| (503, good.clone())).await;
        let got = read_within(&client(), &server.url, WALLET, Duration::from_secs(5)).await;
        assert_eq!(got, Err(ReadError::Unreachable));

        // Still good JSON, one byte over the cap.
        let long = format!("{body}{}", " ".repeat(MAX_ANSWER + 1 - body.len()));
        let server = fake(Duration::ZERO, move |_| (200, long.clone())).await;
        let got = read_within(&client(), &server.url, WALLET, Duration::from_secs(5)).await;
        assert_eq!(got, Err(ReadError::BadAnswer));
    }

    /// Made by another tool, with a made-up secret:
    ///
    /// ```text
    /// python3 -c '
    /// import base64,hmac,hashlib
    /// s=base64.urlsafe_b64encode(b"made-up builder secret for PVT-24 \xfb\xff").decode()
    /// print(s)
    /// for m,p,b in [("POST","/submit","{\"type\":\"WALLET\"}"),("GET","/v1/account/transactions/params?address=0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266&type=WALLET","")]:
    ///   print(base64.urlsafe_b64encode(hmac.new(base64.urlsafe_b64decode(s),("1750000000"+m+p+b).encode(),hashlib.sha256).digest()).decode())
    /// '
    /// ```
    #[test]
    fn pvt24_builder_hmac_matches_a_fixed_vector() {
        let eoa: Address = ANVIL_EOA.parse().unwrap();
        let query = format!("{PARAMS_PATH}?address={ANVIL_EOA}&type=WALLET");
        for (method, path, body, signature) in [
            (
                "POST",
                SUBMIT_PATH,
                r#"{"type":"WALLET"}"#,
                "HonzCg1591FSkrCGeJ-p3PCqSKPw-Svsl7EyoQZpOIY=",
            ),
            ("GET", query.as_str(), "", "xLp2tVKvT4rWV8Hd9CDlJiU6cyAoReOHktYUL9-_68w="),
        ] {
            let got = builder().headers(eoa, method, path, body, 1_750_000_000).unwrap();
            let want = vec![
                ("POLY_BUILDER_API_KEY", API_KEY.to_string()),
                ("POLY_BUILDER_TIMESTAMP", "1750000000".to_string()),
                ("POLY_BUILDER_PASSPHRASE", PASSPHRASE.to_string()),
                ("POLY_BUILDER_SIGNATURE", signature.to_string()),
            ];
            assert_eq!(got, want, "{method} {path}");
        }
        // The same secret in the other base64 alphabet.
        let standard = RelayerAuth::Builder {
            key: API_KEY.into(),
            secret: SECRET.replace('-', "+").replace('_', "/"),
            passphrase: PASSPHRASE.into(),
        };
        assert_eq!(
            standard.headers(eoa, "POST", "/submit", "", 1).unwrap(),
            builder().headers(eoa, "POST", "/submit", "", 1).unwrap()
        );
        let relayer = RelayerAuth::Relayer { key: API_KEY.into() };
        assert_eq!(
            relayer.headers(eoa, "POST", "/submit", "", 1).unwrap(),
            vec![
                ("RELAYER_API_KEY", API_KEY.to_string()),
                ("RELAYER_API_KEY_ADDRESS", ANVIL_EOA.to_string()),
            ]
        );
    }

    /// EIP-712 by hand, as the wallet contract hashes it.
    fn hand_digest(
        wallet: Address,
        nonce: u64,
        deadline: u64,
        calls: &[(Address, Vec<u8>)],
    ) -> B256 {
        fn address(a: Address) -> B256 {
            B256::left_padding_from(a.as_slice())
        }
        fn number(n: u64) -> B256 {
            B256::from(U256::from(n))
        }
        fn hash(words: &[B256]) -> B256 {
            keccak256(words.concat())
        }
        let call_type = "Call(address target,uint256 value,bytes data)";
        let batch_type =
            format!("Batch(address wallet,uint256 nonce,uint256 deadline,Call[] calls){call_type}");
        let domain_type =
            "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
        let calls: Vec<B256> = calls
            .iter()
            .map(|(target, data)| {
                hash(&[keccak256(call_type), address(*target), number(0), keccak256(data)])
            })
            .collect();
        let batch = hash(&[
            keccak256(batch_type),
            address(wallet),
            number(nonce),
            number(deadline),
            hash(&calls),
        ]);
        let domain = hash(&[
            keccak256(domain_type),
            keccak256("DepositWallet"),
            keccak256("1"),
            number(137),
            address(wallet),
        ]);
        let mut preimage = vec![0x19, 0x01];
        preimage.extend_from_slice(domain.as_slice());
        preimage.extend_from_slice(batch.as_slice());
        keccak256(preimage)
    }

    fn recover(digest: B256, signature: &str) -> Address {
        let bytes = hex::decode(signature.strip_prefix("0x").unwrap()).unwrap();
        assert_eq!(bytes.len(), 65);
        let sig = Signature::from_slice(&bytes[..64]).unwrap();
        let id = RecoveryId::from_byte(bytes[64] - 27).unwrap();
        let key = VerifyingKey::recover_from_prehash(digest.as_slice(), &sig, id).unwrap();
        let point = key.to_encoded_point(false);
        Address::from_slice(&keccak256(&point.as_bytes()[1..])[12..])
    }

    #[test]
    fn pvt23_batch_digest_matches_a_hand_made_one_and_the_owner_signs_it() {
        let rows = rows(&[1, 8]).unwrap();
        let batch = build_batch(WALLET, U256::from(7u8), 1_750_000_600, &rows);
        let calls: Vec<_> = rows.iter().map(|a| (a.token, grant_data(a))).collect();
        let digest = batch_digest(&batch);
        assert_eq!(digest, hand_digest(WALLET, 7, 1_750_000_600, &calls));

        let trader = trader();
        let (eoa, wallet, sign) = trader.batch_owner().unwrap();
        assert_eq!((eoa.to_string().as_str(), wallet), (ANVIL_EOA, WALLET));
        assert_eq!(recover(digest, &sign(&digest).unwrap()), eoa);
    }

    /// The fake relayer: `nonce`, then `submit`, then each poll gives `transaction`.
    async fn relayer_fake(transaction: Value) -> Fake {
        fake(Duration::ZERO, move |r| {
            let body = if r.path.starts_with(PARAMS_PATH) {
                json!({ "address": WALLET, "nonce": "7" })
            } else if r.path == SUBMIT_PATH {
                json!({ "transactionID": "tx-1", "state": "STATE_NEW" })
            } else {
                transaction.clone()
            };
            (200, body.to_string())
        })
        .await
    }

    fn local(base: &str) -> Relayer<'_> {
        Relayer {
            base,
            timeout: Duration::from_secs(5),
            poll_every: Duration::from_millis(10),
            confirm_timeout: Duration::from_millis(500),
        }
    }

    async fn grant(server: &Fake, ids: &[u8]) -> Result<String, GrantError> {
        trader().grant_through(&client(), &builder(), ids, local(&server.url)).await
    }

    #[tokio::test]
    async fn pvt25_a_confirmed_batch_holds_one_call_for_each_id() {
        let hash = format!("0x{}", "aB".repeat(32));
        let confirmed = json!({ "state": "STATE_CONFIRMED", "transaction_hash": hash });
        let server = relayer_fake(confirmed).await;
        let before = now_ts() as u64;
        assert_eq!(grant(&server, &[8, 1, 5]).await, Ok(hash));

        let seen = server.seen.lock().unwrap();
        let lines: Vec<_> = seen.iter().map(|r| format!("{} {}", r.method, r.path)).collect();
        assert_eq!(
            lines,
            [
                format!("GET {PARAMS_PATH}?address={ANVIL_EOA}&type=WALLET"),
                "POST /submit".to_string(),
                "GET /v1/account/transactions/tx-1".to_string(),
            ]
        );
        // Each request's headers are signed over that request, now.
        let eoa: Address = ANVIL_EOA.parse().unwrap();
        for request in seen.iter() {
            let Request { method, path, body, .. } = request;
            let timestamp: i64 = request.header("poly_builder_timestamp").unwrap().parse().unwrap();
            assert!((before as i64..=now_ts()).contains(&timestamp), "{path}: {timestamp}");
            for (name, value) in builder().headers(eoa, method, path, body, timestamp).unwrap() {
                let got = request.header(&name.to_ascii_lowercase());
                assert_eq!(got, Some(value.as_str()), "{path}: {name}");
            }
        }
        let body: Value = serde_json::from_str(&seen[1].body).unwrap();
        assert_eq!(body["type"], "WALLET");
        assert_eq!(body["from"], ANVIL_EOA.to_ascii_lowercase());
        assert_eq!(body["to"], json!(WALLET_FACTORY));
        assert_eq!(body["nonce"], "7");
        assert_eq!(body["metadata"], "pmarb approvals");
        let params = &body["depositWalletParams"];
        assert_eq!(params["depositWallet"], json!(WALLET));
        let deadline: u64 = params["deadline"].as_str().unwrap().parse().unwrap();
        assert!((before + 600..=now_ts() as u64 + 600).contains(&deadline));
        let calls = params["calls"].as_array().unwrap();
        assert_eq!(calls.len(), 3);
        for (call, row) in calls.iter().zip([&APPROVALS[7], &APPROVALS[0], &APPROVALS[4]]) {
            assert_eq!(call["target"], json!(row.token));
            assert_eq!(call["value"], "0");
            assert_eq!(call["data"], json!(Bytes::from(grant_data(row))));
        }
        // The signature is over exactly these calls.
        let calls: Vec<_> =
            [8, 1, 5].map(|id| &APPROVALS[id - 1]).map(|a| (a.token, grant_data(a))).into();
        let digest = hand_digest(WALLET, 7, deadline, &calls);
        let signature = body["signature"].as_str().unwrap();
        assert_eq!(recover(digest, signature).to_string(), ANVIL_EOA);
    }

    #[tokio::test]
    async fn pvt25_each_http_status_at_each_step() {
        for (status, want) in [
            (401, GrantError::Credential(401)),
            (403, GrantError::Credential(403)),
            (429, GrantError::Quota),
            (400, GrantError::Refused(400)),
            (404, GrantError::Refused(404)),
            (500, GrantError::Unreachable),
            (503, GrantError::Unreachable),
            (302, GrantError::Unreachable),
        ] {
            // `failing` is the request that gets the status: the nonce, the submit, the poll.
            for failing in 1..=3 {
                let calls = Mutex::new(0);
                let server = fake(Duration::ZERO, move |_| {
                    let mut n = calls.lock().unwrap();
                    *n += 1;
                    let code = if *n == failing { status } else { 200 };
                    let body = json!({ "nonce": "0", "transactionID": "t", "state": "STATE_NEW" });
                    (code, body.to_string())
                })
                .await;
                assert_eq!(grant(&server, &[1]).await, Err(clone(&want)), "{status} {failing}");
                assert_eq!(server.count(), failing, "{status}");
            }
        }
    }

    fn clone(e: &GrantError) -> GrantError {
        match e {
            GrantError::Credential(s) => GrantError::Credential(*s),
            GrantError::Refused(s) => GrantError::Refused(*s),
            GrantError::Quota => GrantError::Quota,
            _ => GrantError::Unreachable,
        }
    }

    #[tokio::test]
    async fn pvt25_each_state() {
        // 'é' is 2 bytes: the cut is at 200 characters, not bytes.
        let long = "é".repeat(300);
        for state in ["STATE_FAILED", "STATE_INVALID"] {
            let server = relayer_fake(json!({ "state": state, "error_msg": long })).await;
            assert_eq!(grant(&server, &[1]).await, Err(GrantError::Failed("é".repeat(200))));
        }
        let server = relayer_fake(json!({ "state": "STATE_FAILED", "error_msg": null })).await;
        assert_eq!(grant(&server, &[1]).await, Err(GrantError::Failed(String::new())));

        for state in ["STATE_NEW", "STATE_EXECUTED", "STATE_MINED", "STATE_SOMETHING"] {
            let server = relayer_fake(json!({ "state": state })).await;
            assert_eq!(grant(&server, &[1]).await, Err(GrantError::NotConfirmed), "{state}");
            assert!(server.count() > 3, "{state}: polled once only");
        }
    }

    #[tokio::test]
    async fn pvt25_an_unusable_answer_is_unreachable() {
        for (nonce, id, count) in [
            ("x", "t", 1),
            ("", "t", 1),
            ("0x7", "t", 1),
            ("0b11", "t", 1),
            ("1_0", "t", 1),
            ("1", "", 2),
            ("1", "../submit?a=1", 2),
        ] {
            let server = fake(Duration::ZERO, move |_| {
                (200, json!({ "nonce": nonce, "transactionID": id }).to_string())
            })
            .await;
            assert_eq!(grant(&server, &[1]).await, Err(GrantError::Unreachable), "{nonce} {id}");
            assert_eq!(server.count(), count, "{nonce} {id}");
        }
    }

    #[tokio::test]
    async fn pvt25_a_body_over_the_cap_is_unreachable() {
        // Still a good nonce answer, one byte over the cap.
        let body = json!({ "nonce": "7" }).to_string();
        let long = format!("{body}{}", " ".repeat(MAX_ANSWER + 1 - body.len()));
        let server = fake(Duration::ZERO, move |_| (200, long.clone())).await;
        assert_eq!(grant(&server, &[1]).await, Err(GrantError::Unreachable));
        assert_eq!(server.count(), 1);
    }

    #[tokio::test]
    async fn pvt25_a_slow_relayer_is_unreachable() {
        let body = json!({ "nonce": "7", "transactionID": "t", "state": "STATE_NEW" }).to_string();
        let server = fake(Duration::from_secs(1), move |_| (200, body.clone())).await;
        let relayer = Relayer { timeout: Duration::from_millis(100), ..local(&server.url) };
        let got = trader().grant_through(&client(), &builder(), &[1], relayer).await;
        assert_eq!(got, Err(GrantError::Unreachable));
        assert_eq!(server.count(), 1);
    }

    #[tokio::test]
    async fn pvt25_only_a_transaction_hash_is_returned() {
        let hex = "a".repeat(64);
        for hash in [
            String::new(),
            "0x".into(),
            hex.clone(),
            format!("0x{}", &hex[1..]),
            format!("0x{hex}a"),
            format!("0x{}g", &hex[1..]),
            format!("https://example.com/{WALLET}"),
        ] {
            let answer = json!({ "state": "STATE_CONFIRMED", "transaction_hash": hash });
            let server = relayer_fake(answer).await;
            assert_eq!(grant(&server, &[1]).await, Ok(String::new()), "{hash}");
        }
    }

    /// A redirect would give our headers, and the RPC URL as the `Referer`, to another host.
    #[tokio::test]
    async fn pvt25_a_redirect_is_not_followed() {
        for status in [302, 307] {
            let other = fake(Duration::ZERO, |_| (200, "{}".into())).await;
            let location = Some(format!("{}/other", other.url));

            let server =
                fake_at(Duration::ZERO, location.clone(), move |_| (status, String::new())).await;
            let got = read_within(&client(), &server.url, WALLET, Duration::from_secs(5)).await;
            assert_eq!(got, Err(ReadError::Unreachable), "{status}");
            assert_eq!((server.count(), other.count()), (1, 0), "{status}");

            // `failing` is the request that is redirected: the nonce, the submit, the poll.
            for failing in 1..=3 {
                let calls = Mutex::new(0);
                let server = fake_at(Duration::ZERO, location.clone(), move |_| {
                    let mut n = calls.lock().unwrap();
                    *n += 1;
                    let code = if *n == failing { status } else { 200 };
                    let body = json!({ "nonce": "0", "transactionID": "t", "state": "STATE_NEW" });
                    (code, body.to_string())
                })
                .await;
                assert_eq!(grant(&server, &[1]).await, Err(GrantError::Unreachable), "{status}");
                assert_eq!((server.count(), other.count()), (failing, 0), "{status}");
            }
        }
    }

    #[test]
    fn pvt25_the_real_relayer_and_times() {
        assert_eq!(RELAYER.base, "https://relayer-v2.polymarket.com");
        assert_eq!(RELAYER.timeout, Duration::from_secs(10));
        assert_eq!(RELAYER.poll_every, Duration::from_secs(3));
        assert_eq!(RELAYER.confirm_timeout, Duration::from_secs(120));
        assert_eq!(READ_TIMEOUT, Duration::from_secs(10));
        assert_eq!(MAX_ANSWER, 65_536);
        assert!(approvals_client().is_ok());
    }

    #[tokio::test]
    async fn pvt25_bad_ids_no_key_and_a_bad_secret_send_nothing() {
        let server = relayer_fake(json!({ "state": "STATE_CONFIRMED" })).await;
        for ids in [&[][..], &[0], &[9], &[255], &[1, 9], &[7, 7], &[1, 8, 1]] {
            assert_eq!(grant(&server, ids).await, Err(GrantError::BadIds), "{ids:?}");
        }

        let gateway = PolyTrader::via_transport(Arc::new(NoTransport));
        let got = gateway.grant_through(&client(), &builder(), &[1], local(&server.url)).await;
        assert_eq!(got, Err(GrantError::NoKey));
        // The public function too: it returns before it can reach the real relayer.
        assert_eq!(
            gateway.grant_approvals(&client(), &builder(), &[1]).await,
            Err(GrantError::NoKey)
        );

        let bad = RelayerAuth::Builder {
            key: API_KEY.into(),
            secret: "not base64 !".into(),
            passphrase: PASSPHRASE.into(),
        };
        let got = trader().grant_through(&client(), &bad, &[1], local(&server.url)).await;
        assert_eq!(got, Err(GrantError::Credential(0)));
        assert_eq!(server.count(), 0);
    }

    /// The transport of a gateway-mode trader that must never be used.
    #[derive(Debug)]
    struct NoTransport;

    impl venue_core::transport::VenueTransport for NoTransport {
        fn send<'a>(
            &'a self,
            _req: venue_core::transport::VenueRequest,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = anyhow::Result<venue_core::transport::VenueResponse>,
                    > + Send
                    + 'a,
            >,
        > {
            panic!("an approval went through the transport")
        }

        fn is_direct(&self) -> bool {
            false
        }

        fn label(&self) -> &'static str {
            "none"
        }
    }

    #[tokio::test]
    async fn pvt26_debug_holds_no_key_secret_or_url() {
        assert_eq!(format!("{:?}", builder()), "Builder");
        assert_eq!(format!("{:#?}", RelayerAuth::Relayer { key: API_KEY.into() }), "Relayer");

        // Real failures against a URL that holds a key, then every error's text.
        let closed = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            format!("http://{}/v3/SECRET-IN-URL", listener.local_addr().unwrap())
        };
        let read = read_within(&client(), &closed, WALLET, Duration::from_secs(2)).await;
        assert_eq!(read, Err(ReadError::Unreachable));
        let sent = trader().grant_through(&client(), &builder(), &[1], local(&closed)).await;
        assert_eq!(sent, Err(GrantError::Unreachable));

        let answering = fake(Duration::ZERO, |_| (401, format!("{API_KEY} {PASSPHRASE}"))).await;
        let refused = grant(&answering, &[1]).await;
        let text = format!("{read:?} {sent:?} {refused:?} {:?}", ReadError::BadAnswer);
        assert_eq!(text, "Err(Unreachable) Err(Unreachable) Err(Credential(401)) BadAnswer");
    }

    /// 3.3 runs both on a spawned task.
    #[test]
    fn pvt25_the_futures_are_send() {
        fn send<T: Send>(_: T) {}
        let (trader, http, auth) = (trader(), client(), builder());
        send(trader.grant_approvals(&http, &auth, &[1]));
        send(read_approvals(&http, "", WALLET));
    }
}
