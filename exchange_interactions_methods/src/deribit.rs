//! Deribit's public market data: the instrument list, the index, and one websocket carrying a
//! perpetual's trades and an option chain's tickers. No private methods, no orders.

use std::collections::HashMap;

use adapters::generics::{
	tokio_tungstenite::tungstenite::Message,
	ws::{ContentEvent, ResponseOrContent, Topic, WsConnection, WsError, WsHandler},
};
use ahash::AHashSet;
use jiff::Timestamp;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use trading_data_core::{Asset, BatchTrades, InnerTrade, Local, OptionContract, OptionKind, OptionTicker, Precision, PrecisionPriceQty, Side, Ts, Venue};

use crate::{ExchangeError, ExchangeResult, ExchangeStream};

const REST: &str = "https://www.deribit.com/api/v2/public/";
const WS: &str = "wss://www.deribit.com/ws/api/v2";
const HEARTBEAT_S: u64 = 10;
const SUBSCRIBE_CHUNK: usize = 100;
const ID_HEARTBEAT: u64 = 1;
const ID_TEST: u64 = 2;
const ID_SUBSCRIBE: u64 = 10;

/// One instrument as listed.
#[derive(Clone, Debug)]
pub struct Listing {
	/// What its channels are subscribed by.
	pub name: String,
	pub contract: Contract,
	/// Decimals of the finest tick and of the minimum amount — what this instrument's raw prices and
	/// sizes are scaled by.
	pub prec: PrecisionPriceQty,
	pub tick_size: f64,
	/// `(above_price, tick_size)`: the tick past each threshold.
	pub tick_size_steps: Vec<(f64, f64)>,
	pub min_trade_amount: f64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Contract {
	Perpetual,
	Future { expiry: Ts<Venue> },
	Option(OptionContract),
}

#[derive(Clone, Debug)]
pub enum Note {
	/// The perpetual's.
	Trades(BatchTrades),
	Ticker(OptionTicker),
}

/// Every future (the perpetual among them) and every option of `currency`.
pub async fn instruments(currency: Asset) -> ExchangeResult<Vec<Listing>> {
	let (futures, options) = (
		[("currency", currency.as_str()), ("kind", "future")],
		[("currency", currency.as_str()), ("kind", "option")],
	);
	let (futures, options) = futures_util::try_join!(get::<Vec<RawInstrument>>("get_instruments", &futures), get::<Vec<RawInstrument>>("get_instruments", &options))?;
	futures.into_iter().chain(options).map(Listing::try_from).collect()
}

/// `currency`'s USD index.
pub async fn index_price(currency: Asset) -> ExchangeResult<f64> {
	#[derive(Deserialize)]
	struct Index {
		index_price: f64,
	}
	let name = format!("{}_usd", currency.as_str().to_lowercase());
	Ok(get::<Index>("get_index_price", &[("index_name", &name)]).await?.index_price)
}

/// The perpetual's trades and each option's best bid/ask, on one socket that resubscribes on every reconnect.
pub fn stream(perp: &Listing, options: &[Listing]) -> ExchangeResult<Box<dyn ExchangeStream<Item = Note>>> {
	assert_eq!(perp.contract, Contract::Perpetual, "{}: trades are streamed for the perpetual", perp.name);
	let decoder = Decoder {
		trades: format!("trades.{}.100ms", perp.name),
		perp: perp.prec,
		options: options
			.iter()
			.map(|l| {
				let Contract::Option(c) = l.contract else {
					panic!("{}: tickers are streamed for options", l.name)
				};
				(format!("ticker.{}.100ms", l.name), (c, l.prec))
			})
			.collect(),
	};
	let handler = Handler {
		channels: std::iter::once(decoder.trades.clone()).chain(decoder.options.keys().cloned()).collect(),
		asked: HashMap::new(),
	};
	Ok(Box::new(Stream {
		connection: WsConnection::try_new(WS, handler)?,
		decoder,
	}))
}

async fn get<T: DeserializeOwned>(method: &str, query: &[(&str, &str)]) -> ExchangeResult<T> {
	let other = |e: reqwest::Error| ExchangeError::Other(e.into());
	let reply: Value = reqwest::Client::new().get(format!("{REST}{method}")).query(query).send().await.map_err(other)?.json().await.map_err(other)?;
	result(reply).map_err(|e| ExchangeError::Other(eyre::eyre!("{method}: {e}")))
}

/// A JSON-RPC reply's `result`, or what went wrong with it.
fn result<T: DeserializeOwned>(mut reply: Value) -> Result<T, String> {
	match (reply.get_mut("result").map(Value::take), reply.get("error")) {
		(Some(r), None) => serde_json::from_value(r).map_err(|e| e.to_string()),
		(_, Some(e)) => Err(format!("rpc error {e}")),
		(None, None) => Err(format!("reply with neither result nor error: {reply}")),
	}
}

#[derive(Deserialize)]
struct RawInstrument {
	instrument_name: String,
	kind: String,
	settlement_period: String,
	expiration_timestamp: i64,
	strike: Option<f64>,
	option_type: Option<String>,
	tick_size: f64,
	tick_size_steps: Vec<RawStep>,
	min_trade_amount: f64,
}

#[derive(Deserialize)]
struct RawStep {
	above_price: f64,
	tick_size: f64,
}

impl TryFrom<RawInstrument> for Listing {
	type Error = ExchangeError;

	fn try_from(i: RawInstrument) -> ExchangeResult<Self> {
		let bad = |what: &str| ExchangeError::Other(eyre::eyre!("{}: {what}", i.instrument_name));
		// the perpetual's is a year-3000 sentinel, past what nanoseconds hold, so only a dated contract reads it
		let expiry = || i.expiration_timestamp.checked_mul(1_000_000).map(Ts::from_nanos).ok_or_else(|| bad("expiration past i64 nanoseconds"));
		let contract = match (i.kind.as_str(), i.settlement_period.as_str(), i.strike, i.option_type.as_deref()) {
			("future", "perpetual", None, None) => Contract::Perpetual,
			("future", _, None, None) => Contract::Future { expiry: expiry()? },
			("option", _, Some(strike), Some(kind)) => {
				if strike.fract() != 0.0 || !(0.0..=u32::MAX as f64).contains(&strike) {
					return Err(bad(&format!("strike {strike} is not whole quote units")));
				}
				Contract::Option(OptionContract {
					expiry: expiry()?,
					strike: strike as u32,
					kind: match kind {
						"call" => OptionKind::Call,
						"put" => OptionKind::Put,
						k => return Err(bad(&format!("option_type {k}"))),
					},
				})
			}
			(kind, ..) => return Err(bad(&format!("kind {kind} with strike {:?}, option_type {:?}", i.strike, i.option_type))),
		};
		let price = i.tick_size_steps.iter().map(|s| decimals(s.tick_size)).chain([decimals(i.tick_size)]).max().expect("chained a tick_size");
		Ok(Self {
			contract,
			prec: PrecisionPriceQty {
				price,
				qty: decimals(i.min_trade_amount),
			},
			tick_size: i.tick_size,
			tick_size_steps: i.tick_size_steps.iter().map(|s| (s.above_price, s.tick_size)).collect(),
			min_trade_amount: i.min_trade_amount,
			name: i.instrument_name,
		})
	}
}

/// `f64`'s `Display` is the shortest text that reads back as the same number, and never exponential —
/// which for a venue's short decimals is the decimal the venue sent.
fn decimals(x: f64) -> Precision {
	Precision(x.to_string().split_once('.').map_or(0, |(_, f)| f.len()) as i8)
}

#[derive(Debug)]
struct Handler {
	channels: Vec<String>,
	/// Subscribe requests in flight, by id: the reply has to name exactly these.
	asked: HashMap<u64, Vec<String>>,
}

fn rpc(id: u64, method: &str, params: Value) -> Message {
	Message::text(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string())
}

impl WsHandler for Handler {
	/// A public session has nothing to authenticate; this runs on every (re)connect, so it is where the
	/// session is set up.
	fn handle_auth(&mut self) -> Result<Vec<Message>, WsError> {
		let mut out = vec![rpc(ID_HEARTBEAT, "public/set_heartbeat", json!({"interval": HEARTBEAT_S}))];
		out.extend(self.handle_subscribe(self.channels.iter().cloned().map(Topic::String).collect())?);
		Ok(out)
	}

	fn handle_subscribe(&mut self, topics: AHashSet<Topic>) -> Result<Vec<Message>, WsError> {
		let channels: Vec<String> = topics
			.into_iter()
			.map(|t| match t {
				Topic::String(s) => s,
				Topic::Order(o) => panic!("a public session places no orders: {o}"),
			})
			.collect();
		self.asked.clear();
		Ok(channels
			.chunks(SUBSCRIBE_CHUNK)
			.enumerate()
			.map(|(i, chunk)| {
				let id = ID_SUBSCRIBE + i as u64;
				self.asked.insert(id, chunk.to_vec());
				rpc(id, "public/subscribe", json!({"channels": chunk}))
			})
			.collect())
	}

	fn handle_jrpc(&mut self, jrpc: Value) -> Result<ResponseOrContent, WsError> {
		let unexpected = || WsError::UnexpectedEvent(jrpc.clone());
		match (jrpc.get("id").and_then(Value::as_u64), jrpc.get("method").and_then(Value::as_str)) {
			(Some(id), None) => {
				let got: Value = result(jrpc.clone()).map_err(WsError::Subscription)?;
				if let Some(mut asked) = self.asked.remove(&id) {
					let mut got: Vec<String> = serde_json::from_value(got)?;
					got.sort();
					asked.sort();
					if got != asked {
						return Err(WsError::Subscription(format!("subscribed {got:?}, asked {asked:?}")));
					}
				}
				Ok(ResponseOrContent::Response(vec![]))
			}
			(None, Some("heartbeat")) => match jrpc["params"]["type"].as_str() {
				Some("test_request") => Ok(ResponseOrContent::Response(vec![rpc(ID_TEST, "public/test", json!({}))])),
				Some("heartbeat") => Ok(ResponseOrContent::Response(vec![])),
				_ => Err(unexpected()),
			},
			(None, Some("subscription")) => {
				let (Some(topic), Some(data)) = (jrpc["params"]["channel"].as_str(), jrpc["params"].get("data")) else {
					return Err(unexpected());
				};
				let newest = match data {
					Value::Array(rows) => rows.iter().filter_map(|r| r["timestamp"].as_i64()).max(),
					row => row["timestamp"].as_i64(),
				};
				Ok(ResponseOrContent::Content(ContentEvent {
					topic: topic.to_owned(),
					// a notification states no send time; its newest venue reading is the nearest one it has
					time: newest.and_then(|ms| Timestamp::from_millisecond(ms).ok()).ok_or_else(unexpected)?,
					exec_time: None,
					event_type: "subscription".to_owned(),
					data: data.clone(),
				}))
			}
			_ => Err(unexpected()),
		}
	}
}

#[derive(Debug)]
struct Decoder {
	trades: String,
	perp: PrecisionPriceQty,
	options: HashMap<String, (OptionContract, PrecisionPriceQty)>,
}

impl Decoder {
	fn note(&self, c: ContentEvent, recv: Ts<Local>) -> Result<Option<Note>, WsError> {
		let at = |ms: i64| Ts::from_nanos(ms * 1_000_000);
		// shortest decimal text, so the precision assert sees what the venue sent
		let raw_price = |prec: PrecisionPriceQty, x: f64| prec.price.parse_i32(&x.to_string());
		let raw_qty = |prec: PrecisionPriceQty, x: f64| prec.qty.parse_u32(&x.to_string());
		if c.topic == self.trades {
			#[derive(Deserialize)]
			struct Trade {
				timestamp: i64,
				price: f64,
				amount: f64,
				direction: Side,
			}
			let mut trades: Vec<InnerTrade> = serde_json::from_value::<Vec<Trade>>(c.data)?
				.into_iter()
				.map(|t| InnerTrade {
					time: at(t.timestamp),
					sent: None,
					price: raw_price(self.perp, t.price),
					qty: raw_qty(self.perp, t.amount),
					side: t.direction,
				})
				.collect();
			trades.sort_by_key(|t| t.time);
			return Ok((!trades.is_empty()).then(|| Note::Trades(BatchTrades::new(self.perp, trades, recv))));
		}
		let Some(&(contract, prec)) = self.options.get(&c.topic) else {
			return Err(WsError::UnexpectedEvent(c.data));
		};
		#[derive(Deserialize)]
		struct Ticker {
			timestamp: i64,
			best_bid_price: Option<f64>,
			best_bid_amount: f64,
			best_ask_price: Option<f64>,
			best_ask_amount: f64,
			underlying_price: f64,
		}
		let t: Ticker = serde_json::from_value(c.data.clone())?;
		let side = |price: Option<f64>, amount: f64| match (price, amount) {
			(_, 0.0) => Ok(None),
			(Some(p), a) if p > 0.0 && a > 0.0 => Ok(Some((raw_price(prec, p), raw_qty(prec, a)))),
			_ => Err(WsError::UnexpectedEvent(c.data.clone())),
		};
		Ok(Some(Note::Ticker(OptionTicker {
			prec,
			ts_venue_exec: at(t.timestamp),
			ts_local_recv: recv,
			contract,
			bid: side(t.best_bid_price, t.best_bid_amount)?,
			ask: side(t.best_ask_price, t.best_ask_amount)?,
			underlying: t.underlying_price,
		})))
	}
}

#[derive(Debug)]
struct Stream {
	connection: WsConnection<Handler>,
	decoder: Decoder,
}

#[async_trait::async_trait]
impl ExchangeStream for Stream {
	type Item = Note;

	async fn next(&mut self) -> Result<Vec<Note>, WsError> {
		let batch = self.connection.next().await?;
		// one reading per socket read: the frames drained together arrived together
		let recv = Ts::from(Timestamp::now());
		let mut out = Vec::with_capacity(batch.len());
		for c in batch {
			out.extend(self.decoder.note(c, recv)?);
		}
		Ok(out)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	macro_rules! fixture {
		($f:literal) => {
			serde_json::from_str::<Value>(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/deribit/", $f))).unwrap()
		};
	}

	fn listings(reply: Value) -> Vec<Listing> {
		result::<Vec<RawInstrument>>(reply).unwrap().into_iter().map(|i| Listing::try_from(i).unwrap()).collect()
	}

	fn content(frame: Value) -> ContentEvent {
		let mut h = Handler { channels: vec![], asked: HashMap::new() };
		match h.handle_jrpc(frame).unwrap() {
			ResponseOrContent::Content(c) => c,
			r => panic!("{r:?}"),
		}
	}

	const DEC2_26: i64 = 1_796_198_400_000_000_000;

	#[test]
	fn listings_carry_identity_and_precision() {
		let futures = listings(fixture!("instruments_future_reply.json"));
		assert_eq!(futures[0].contract, Contract::Perpetual);
		assert_eq!(futures[0].prec, PrecisionPriceQty::new(Precision(1), Precision(0)));
		assert!(matches!(futures[1].contract, Contract::Future { .. }));

		let options = listings(fixture!("instruments_reply.json"));
		let put = options.iter().find(|l| l.name == "BTC-2DEC26-58500-P").unwrap();
		assert_eq!(
			put.contract,
			Contract::Option(OptionContract {
				expiry: Ts::from_nanos(DEC2_26),
				strike: 58_500,
				kind: OptionKind::Put
			})
		);
		assert_eq!(put.prec, PrecisionPriceQty::new(Precision(4), Precision(1)));
		assert_eq!(put.tick_size_steps, vec![(0.005, 0.0005)]);
	}

	#[test]
	fn notes_decode_onto_the_listing_precision() {
		let put = OptionContract {
			expiry: Ts::from_nanos(DEC2_26),
			strike: 58_500,
			kind: OptionKind::Put,
		};
		let call = OptionContract {
			expiry: Ts::from_nanos(DEC2_26),
			strike: 125_000,
			kind: OptionKind::Call,
		};
		let opt = PrecisionPriceQty::new(Precision(4), Precision(1));
		let d = Decoder {
			trades: "trades.BTC-PERPETUAL.100ms".into(),
			perp: PrecisionPriceQty::new(Precision(1), Precision(0)),
			options: [("ticker.BTC-2DEC26-58500-P.100ms".to_owned(), (put, opt)), ("ticker.BTC-25DEC26-125000-C.100ms".to_owned(), (call, opt))].into(),
		};
		let recv = Ts::from_nanos(7);
		let note = |f| d.note(content(f), recv).unwrap().unwrap();

		let Note::Trades(b) = note(fixture!("perp_trades.json")) else { panic!() };
		let raw: Vec<_> = b.iter().map(|t| (t.price, t.qty, t.side)).collect();
		assert_eq!(raw, [(603_520, 5_000, Side::Buy), (603_525, 10, Side::Buy)]);

		let Note::Ticker(t) = note(fixture!("ticker.json")) else { panic!() };
		assert_eq!((t.contract, t.bid, t.ask, t.underlying), (put, Some((10, 614)), Some((13, 303)), 60_326.75));
		assert_eq!(t.ts_venue_exec, Ts::from_nanos(1_796_148_416_298_000_000));

		let Note::Ticker(t) = note(fixture!("ticker_one_sided.json")) else { panic!() };
		assert_eq!((t.contract, t.bid, t.ask), (call, None, Some((1, 397))));
	}

	#[test]
	fn the_session_answers_and_checks_the_venue() {
		let mut h = Handler {
			channels: vec!["trades.BTC-PERPETUAL.100ms".into()],
			asked: HashMap::new(),
		};
		assert_eq!(h.handle_auth().unwrap().len(), 2, "heartbeat setup and one subscribe");
		let ResponseOrContent::Response(reply) = h.handle_jrpc(fixture!("heartbeat.json")).unwrap() else { panic!() };
		assert!(reply[0].to_text().unwrap().contains("public/test"));
		assert!(h.handle_jrpc(fixture!("error_reply.json")).is_err());
		let mut wrong = fixture!("subscribe_reply.json");
		wrong["id"] = json!(ID_SUBSCRIBE);
		assert!(matches!(h.handle_jrpc(wrong), Err(WsError::Subscription(_))), "a reply naming other channels than asked");
	}

	/// 30 s of the mainnet feed for the nearest expiry's options: every frame decodes, tickers arrive.
	#[tokio::test]
	#[ignore = "network"]
	async fn live_chain() {
		let _ = rustls::crypto::ring::default_provider().install_default(); // Err: another test installed it first
		let btc = Asset::new("BTC");
		let all = instruments(btc).await.unwrap();
		let index = index_price(btc).await.unwrap();
		let perp = all.iter().find(|l| l.contract == Contract::Perpetual).unwrap();
		let near = all
			.iter()
			.filter_map(|l| match l.contract {
				Contract::Option(c) => Some(c.expiry),
				_ => None,
			})
			.min()
			.unwrap();
		let chain: Vec<Listing> = all
			.iter()
			.filter(|l| matches!(l.contract, Contract::Option(c) if c.expiry == near && (f64::from(c.strike) / index).ln().abs() < 0.05))
			.cloned()
			.collect();
		let mut s = stream(perp, &chain).unwrap();
		let (mut tickers, mut trades) = (0, 0);
		let until = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
		while let Ok(batch) = tokio::time::timeout_at(until, s.next()).await {
			for n in batch.unwrap() {
				match n {
					Note::Ticker(_) => tickers += 1,
					Note::Trades(_) => trades += 1,
				}
			}
		}
		eprintln!("{} options near {index}: {tickers} tickers, {trades} trade batches", chain.len());
		assert!(tickers > 0);
	}
}
