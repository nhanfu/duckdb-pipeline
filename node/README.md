# node

Code for the read node. Design: [DESIGN.md](DESIGN.md). Example config: [duck-node.example.conf](duck-node.example.conf).

## Build and test

    cd node
    zig build              # builds zig-out/bin/duck-node
    zig build test         # unit tests (config parsing, format version)
    ./zig-out/bin/duck-node duck-node.example.conf

Status: the first slice only. It reads and checks the config file and holds the log format
version (`src/format.zig`). Not implemented yet: replay of the primary's log, the DuckDB file,
the read endpoint, TLS, client authentication, and the token file check.
