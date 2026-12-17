# Rul kernels inside DuckDB (stage 0 and 1)

This harness checks whether [Rul](https://github.com/rul-lang/rul) can replace DuckDB's own per-row DOUBLE functions. It registers each Rul kernel as a DuckDB scalar function, compares the result bit by bit with DuckDB's built-in function, and times both. A Zig `@Vector(4, f64)` version of each function is the "C" baseline.

Functions: `sqrt`, `abs`, `floor`, `ceil`, `+`, `-`, `*`, `/`, `least`, `greatest`, and `x * y + z`.

## Requirements

- DuckDB 2.0.1 shared library and `duckdb.h` (the `libduckdb-linux-amd64.zip` release).
- Rul 1.3.1 prebuilt toolchain (`rul-linux-x86_64.tar.gz` release).
- Zig 0.17.1.

## Build and run

```
cd bench/rul
python3 kernels/gen_f64.py > kernels/f64.rul    # only after editing the generator
zig build -Doptimize=ReleaseFast -Dduckdb_dir=/path/to/duckdb -Drul=/path/to/rul
./zig-out/bin/rulbench 10000000 5               # rows, timing runs
```

Run the binary from `bench/rul`: it finds `librulk.so` through a path relative to that directory. It exits with status 1 if any bit differs.

## What it checks

1. Lengths 0 to 70 and 2040 to 2056 against a scalar reference, with a guard value to catch writes past the end.
2. Special values (±0, ±inf, NaN, subnormals, the largest and smallest normals, and others) through SQL, built-in against `rul_`.
3. A table of random values with NULLs and with ±0 in the divisor: raw bits and the NULL mask of every row, at one thread.
4. `SELECT sum(f(...)) FROM t` timings at one thread and at all CPUs.
5. The kernel alone, outside DuckDB, at 2048 rows (one DuckDB chunk) and at 4M rows, plus the cost of an empty Rul call.
6. 100 DuckDB threads calling Rul at once (Rul keeps a pool of 64 contexts).

## Notes on semantics

- DuckDB's `least` and `greatest` keep the first argument when the two compare equal (so `least(0.0, -0.0)` is `0.0`), treat NaN as the largest value, and skip NULL arguments. The x86 `minpd` and `maxpd` instructions keep the second operand and return the second operand when either is NaN. The kernels therefore take the columns in the order (y, x), and the shim fixes NaN and NULL after the kernel. This extra pass is why `least` and `greatest` are slower than the other functions in the tables below.
- In DuckDB 2.0.1, `sqrt` of a negative number returns NaN, and division by zero returns ±inf or NaN; neither raises an error.
- Rul does not fuse `x * y + z` into an FMA instruction, and neither does DuckDB, so the results match.

## Results (Dec 17, 2026)

Intel Xeon @ 2.10 GHz, 4 CPUs, AVX2. 10M rows, median of 5 runs.

Bit-exact: 0 differing rows for all 11 functions (110M values), 0 differences on the special values, 0 in the tail check.

In DuckDB, one thread, ms (reading and summing the columns alone takes 54.5 ms):

| Function | Built-in | Rul | Zig (C) | Zig/Rul |
|---|---|---|---|---|
| sqrt | 92.3 | 24.1 | 23.4 | 0.97x |
| abs | 19.7 | 21.3 | 20.3 | 0.95x |
| add | 26.1 | 27.2 | 25.7 | 0.95x |
| mul | 24.3 | 25.0 | 24.3 | 0.97x |
| div | 25.2 | 28.1 | 26.7 | 0.95x |
| least | 134.4 | 56.8 | 55.6 | 0.98x |
| greatest | 132.0 | 52.6 | 55.5 | 1.05x |
| x*y+z | 35.7 | 38.1 | 37.7 | 0.99x |

Kernel alone: an empty Rul call costs about 94 to 106 ns. At 2048 rows that is 5% of `sqrt` but 15 to 31% of cheap functions such as `abs` and `+`, so Rul runs at 0.65 to 0.8x of the Zig loop there. At 4M rows the two are equal, because the work is limited by memory.

DuckDB's built-in `sqrt`, `least` and `greatest` are 2.4 to 3.8x slower than both Rul and Zig, so that gain comes from replacing DuckDB's implementation, not from Rul itself.
