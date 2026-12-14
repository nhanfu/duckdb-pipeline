# node

Code for the read node. Design: [DESIGN.md](DESIGN.md). Example config: [duck-node.example.conf](duck-node.example.conf).

## Build and test

    cd node
    zig build              # builds zig-out/bin/duck-node
    zig build test         # unit tests (config parsing, format version)
    ./zig-out/bin/duck-node duck-node.example.conf

Status: reads and checks the config file (`src/config.zig`); holds the log format version
(`src/format.zig`); decodes and authenticates the duck log's records (`src/record.zig`). Checked
against a real primary's segment: all 16 records decode, 1038 of 1038 bytes.

Not implemented yet: applying the records to a DuckDB file (replay), fetching the log over libpq,
the read endpoint, TLS, client authentication, and the token file check.
