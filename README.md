# Harvest

A trading bot for Kalshi's 15-minute crypto markets, with a desktop window. It follows twelve coins, works out the settlement value as it forms, and trades four ideas built on it.

It's part of [Quarter Hour](https://flintglade.com/quarter-hour/), a free set of software and recordings for these markets.

It starts OFF. While it is OFF it reads the markets, writes a journal and notes the orders it would have sent, but the strategies send nothing. ON is live and uses real money from your Kalshi account.

## Run it

You need Linux, [Rust](https://rustup.rs) and WebKitGTK 4.1 (`webkit2gtk4.1` on Fedora, `libwebkit2gtk-4.1-0` on Debian and Ubuntu).

```sh
git clone https://github.com/draconitic-labs/quarter-hour-bot
cd quarter-hour-bot
cargo run --release
```

Without a key it finds the open markets and shows their targets and closing times. Order books, the settlement index and trading need a Kalshi API key, which is free with an account:

- `~/.config/harvest/key-id`: the key ID, as plain text
- `~/.config/harvest/private-key.pem`: the private key file from Kalshi

A key with read access only is enough to watch and to see what the strategies would do.

## The strategies

Every 15-minute market settles on the average of the 60 one-second index values before it closes. As that last minute goes by, more of the average is already known.

| Strategy | What it was built to catch |
|---|---|
| **Mode L** | The last two minutes. It works out how likely each side is from the index values already in and how much the price has been moving, then buys the favored side when it is priced below that. It can take the offer or rest a bid |
| **Box** | The hourly "above" market and the 15-minute market that close together settle on the same number. When a YES in one and a NO in the other cover every outcome and cost less than $1 after fees, it buys both |
| **Pickup** | Mode L's rule for sudden cheap offers, checked on every book change and trade instead of ten times a second |
| **Scan** | The Box idea for more pairs, including the hourly range markets |

A guard compares the index with Coinbase, which moves first. When Coinbase has just jumped, it lowers the likelihood the strategies work with.

## Money controls

All of them are in the window.

- **FUNDS** is the most one order can cost, with fees. It starts at $1.
- **Pickup** and **Scan** have their own budget, order size and daily loss stop, all starting at $0.
- **SAFE STOP** turns the strategies off, cancels resting orders and keeps positions. A daily loss stop can trigger it.
- **KILL** blocks every order until you clear it. Creating the file `~/.local/share/harvest/KILL` does the same.
- **Order fuse:** Kalshi cancels the bot's orders if more than 100 contracts fill within 15 seconds.
- **Ledger:** after every fill, the bot's own cash count is compared with Kalshi's balance.

The manual order form works while the strategies are OFF, and its orders are live too.

## Settings

`config/harvest.toml` has every setting with a comment. To use your own copy:

```sh
cargo run --release -- --config config/harvest.toml
```

The journal goes to `~/.local/share/harvest/journal`, one file an hour, compressed when the hour ends. It holds every message as Kalshi sent it, your own orders included.

## Replay a recording

The strategies can run on recorded hours with modelled fills and nothing sent. October recordings made by this bot are [free to download](https://huggingface.co/datasets/flintglade/quarter-hour-recordings) in the `bot/` folder. [`src/engine/replay.rs`](src/engine/replay.rs) explains the settings and what the replay leaves out. For other strategies and more months, use [Quarter Hour Sim](https://github.com/draconitic-labs/quarter-hour-sim).

`cargo test --release` runs 112 tests, including the settlement rule on recorded index values.

## License

[MIT](LICENSE). Not affiliated with Kalshi.
