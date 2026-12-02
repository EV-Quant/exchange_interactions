use exchange_interactions::adapters::{Client, bybit::BybitOption};

#[tokio::main]
async fn main() {
	let client = Client::default();
	let hype: serde_json::Value = client
		.get(
			"/v5/market/account-ratio",
			&[("category", "linear"), ("symbol", "BTCUSDT"), ("period", "1h"), ("limit", "50")],
			[BybitOption::None],
		)
		.await
		.expect("failed to get ticker");
	println!("{hype:#?}");
}
