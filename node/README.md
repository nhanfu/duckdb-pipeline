# node

Code for the read node. Design: [DESIGN.md](DESIGN.md). Example config: [duck-node.example.conf](duck-node.example.conf).

## Build and test

    cd node
    zig build              # builds zig-out/bin/duck-node
    zig build test         # unit tests (config parsing, format version)
    ./zig-out/bin/duck-node duck-node.example.conf

Status: reads and checks the config file (`src/config.zig`); holds the log format version
(`src/format.zig`); decodes and authenticates the duck log's records (`src/record.zig`); replays
them into a DuckDB file (`src/replay.zig`), with the replica's rules for commit intents and
sessions. Checked against a real primary's segment (`src/fixtures/primary-kv.seg`): all 16
records decode, and replay gives 2000 rows matching the primary.

Not implemented yet: fetching the log over libpq (`duck.log_read`), the snapshot bootstrap,
the read endpoint, TLS, client authentication, and the token file check. Replay refuses epoch
records, prepare requests, and anything other than simple queries, so a log that needs them is
not replayed.
