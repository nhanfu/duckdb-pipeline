# Rul kernels inside DuckDB (stages 0 to 4)

This harness checks whether [Rul](https://github.com/rul-lang/rul) can replace DuckDB's own per-row DOUBLE functions. It registers each Rul kernel as a DuckDB scalar function, compares the result bit by bit with DuckDB's built-in function, and times both. A Zig `@Vector(4, f64)` version of each function is the "C" baseline.

Functions: `sqrt`, `abs`, `floor`, `ceil`, `+`, `-`, `*`, `/`, `least`, `greatest`, and `x * y + z`.

## Requirements

- DuckDB 2.0.1 shared library and `duckdb.h` (the `libduckdb-linux-amd64.zip` release).
- Rul 1.3.1 prebuilt toolchain (`rul-linux-x86_64.tar.gz` release).
- Zig 0.17.1.

## Build and run

```
cd bench/rul
python3 kernels/gen.py > kernels/kernels.rul     # only after editing the generator
zig build -Doptimize=ReleaseFast -Dduckdb_dir=/path/to/duckdb -Drul=/path/to/rul
./zig-out/bin/rulbench 10000000 5               # rows, timing runs; stages 1 to 4
./zig-out/bin/rulbench 100000000 3 4            # third argument picks stages, e.g. "3", "4" or "1234"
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

Kernel alone, outside DuckDB. An empty Rul call costs about 102 ns with one input, 106 ns with two and 110 ns with three. Subtracting it gives the kernel's own time, which is what judges Rul's code (ratio is Zig time / Rul time, above 1 means Rul is faster):

| Rows | Unary (sqrt, abs, floor, ceil) | Binary (+ - * /, least, greatest) | x*y+z |
|---|---|---|---|
| 2048 | 1.01 to 1.29x | 0.81 to 1.00x | 0.91x |
| 16384 | 0.96 to 1.00x | 0.92 to 1.00x | 0.99x |
| 4M | 0.98 to 1.00x | 0.98 to 1.07x | 0.88 to 0.97x |

With the call included, Rul is 0.63 to 0.96x at 2048 rows, because the call is 15 to 35% of a cheap kernel. The binary kernels lag at 2048 rows even without the call: Rul's loop handles one AVX2 register per iteration with two branches, while LLVM unrolls the Zig loop.

DuckDB's built-in `sqrt`, `least` and `greatest` are 2.4 to 3.8x slower than both Rul and Zig, so that gain comes from replacing DuckDB's implementation, not from Rul itself.

## Stage 4: `hash(BIGINT)`

DuckDB 2.0.1 hashes a BIGINT with MurmurHash64 (`x ^= x >> 32; x *= 0xd6e8feb86659fd93; x ^= x >> 32; x *= M; x ^= x >> 32`), and a NULL hashes to `0xbf58476d1ce4e5b9`; the result is UBIGINT and never NULL. `src/hash.zig` registers three functions on BIGINT and checks each against the built-in `hash()`:

- `rul_hash`: the Rul loop, one row per iteration.
- `rul_hash4`: the same loop written with four rows per iteration in the Rul IR, then a one-row tail loop.
- `zig_hash`: a plain Zig loop (LLVM makes it scalar and unrolls it four times; no AVX-512 multiply).

The kernel writes every row and the callback then writes the NULL hash into NULL rows. The test table mixes NULL, 0, -1, 1, INT64_MIN, INT64_MAX, small values and random 64-bit values. A Rul loop without `cap DIVERGE` needs a bound proof, so a single call takes at most 1,000,000 rows; the harness checks that 1,000,001 rows returns a nonzero status (70).

Results on 100,000,000 rows (10^8, 100,000 NULL), Dec 17, 2026, Xeon 2.1 GHz with 4 CPUs:

| | built-in | rul_hash | rul_hash4 | zig_hash |
|---|---|---|---|---|
| Mismatched rows vs built-in | | 0 | 0 | 0 |
| DuckDB, 1 thread, ms (column alone 255) | 381 | 522 | 420 | 368 |
| C / Rul in DuckDB, 1 thread | | 0.71x | 0.88x | |
| DuckDB, 4 threads, ms (column alone 55) | 80 | 114 | 114 | 95 |

Kernel alone, outside DuckDB, ns per row, with the cost of an empty Rul call (104 ns) taken out:

| rows per call | rul_hash | rul_hash4 | zig | C / Rul (plain, x4) |
|---|---|---|---|---|
| 2,048 | 1.17 | 1.02 | 0.63 to 0.70 | 0.54x, 0.69x |
| 16,384 | 1.17 | 1.10 | 0.63 to 0.66 | 0.54x, 0.61x |
| 65,536 | 1.21 | 1.03 | 0.61 to 0.63 | 0.52x, 0.59x |
| 1,000,000 | 1.39 | 1.13 | 0.76 to 0.87 | 0.62x, 0.67x |

The empty call is under 5% of a 2,048-row call, so the gap is in the loop itself: Rul emits one scalar multiply chain per row with a bounds check on each load and store, while LLVM unrolls and overlaps four. Writing the unrolled loop by hand in Rul recovers about a third of the gap. Raw output: `run-100M-stage4-2026-12-17.txt` in the project files.

## Stage 2: filters on DOUBLE

DuckDB 2.0.1 orders DOUBLE totally: NaN equals NaN and is greater than every other value (+inf included), and -0.0 equals 0.0. `src/cmp.zig` registers, for `rul_` and `zig_`, functions that return BOOLEAN and follow that rule: `gt`, `lt`, `eq`, `between` (`x > lo AND x < hi`) and `outside` (`x < lo OR x > hi`), plus `gt_ieee`, `lt_ieee` and `eq_ieee`, the bare compare, timed to see what the NaN rule costs (they differ from DuckDB on NaN by design).

Two Rul limits shape the kernels:

- A C export cannot hand back a mask region (only u8, i64 or f64 buffers), and a columnar kernel cannot mix SIMD columns with scalar loads or stores. So the Rul kernel writes 1.0/0.0 as DOUBLE and the shim turns that into BOOLEAN bytes; that pass is counted against Rul.
- A columnar kernel has no vector `MaskNot`, so the NaN rule is done with arithmetic on 1.0/0.0 (see `kernels/gen.py`).

The shim also applies three-valued logic for AND and OR where an input is NULL (a false side makes AND false, a true side makes OR true).

Results on 10,000,000 rows, Dec 17, 2026, Xeon 2.1 GHz with 4 CPUs. Checks: lengths 0 to 4,096 against a scalar reference, 3,888 pairs and triples of special values (NULL, ±0, ±NaN, ±inf, subnormal, DBL_MAX) through DuckDB, then 7 expressions on every row (value and NULL) and the row set of `WHERE`: **0 differences** for both `rul_` and `zig_`.

In DuckDB, 1 thread, ms (reading the columns alone: 30):

| expression | built-in | rul_ | zig_ | C / Rul |
|---|---|---|---|---|
| `count_if(x > y)` | 38 | 35 | 27 | 0.78x |
| `count_if(x > 0.5)` | 29 | 42 | 28 | 0.67x |
| `count_if(x = y)` | 34 | 34 | 27 | 0.79x |
| `count_if(x > -0.5 AND x < 0.5)` | 44 | 47 | 40 | 0.85x |
| `count_if(x < y OR x > z)` | 58 | 58 | 51 | 0.88x |
| `WHERE x > y` | 31 | 82 | 78 | 0.94x |
| `WHERE x > -0.5 AND x < 0.5` | 35 | 96 | 83 | 0.87x |

In `WHERE`, DuckDB's own compare is 2.5 to 3x faster than any function of ours, Zig included: its filter works on selection vectors and never builds a BOOLEAN column. A filter can only gain from Rul inside DuckDB itself (stage 7), not as a function.

Kernel alone, ns per row, empty call (about 120 ns) taken out:

| op | rows | Rul kernel | Rul + shim | Zig (BOOLEAN) | Zig writing DOUBLE like Rul | C / (Rul + shim) | Zig DOUBLE / Rul kernel |
|---|---|---|---|---|---|---|---|
| gt | 2,048 | 0.40 | 0.51 | 0.13 | 0.16 | 0.26x | 0.39x |
| gt | 1M | 0.94 | 1.30 | 0.62 | 0.91 | 0.47x | 0.97x |
| between | 2,048 | 0.71 | 0.83 | 0.18 | 0.35 | 0.21x | 0.49x |
| between | 1M | 1.21 | 1.48 | 0.89 | 1.17 | 0.60x | 0.97x |
| gt_ieee | 2,048 | 0.27 | 0.35 | 0.10 | 0.12 | 0.27x | 0.44x |

At DuckDB's 2,048 rows, the data sits in cache and Rul's loop is the cost: one AVX2 register per iteration with no unrolling, and the 8-byte output. At 1M rows both sides wait on memory and Rul matches Zig given the same output shape. The NaN rule costs Rul about 50% over the bare compare (0.40 vs 0.27 ns per row), and Zig about 40%. Raw output: `run-10M-stage2-2026-12-17.txt` in the project files.

## Stage 3: `min`, `max`, `sum`, `avg` over DOUBLE

`src/agg.zig` registers aggregates through DuckDB's C API: `rul_agg_{sum,avg,min,max}` (Rul's `ReduceSum`, `ReduceMin`, `ReduceMax`) and `zig_agg_*` (Zig `@Vector`). The names carry `agg_` because stage 1 already has scalar `rul_min`/`rul_max`.

### What DuckDB 2.0.1 does, and how the shim matches it

- `min`/`max`: NaN is the largest value and NaN equals NaN. On a tie the row read last wins, which shows in the sign of a zero (`min` over `0.0, -0.0` gives `-0.0`) and in the sign of a NaN. This holds across chunk boundaries.
- `sum` adds the rows one after another in a single thread; `avg` is that sum over the count. `fsum` is the compensated (Kahan) sum. An empty or all-NULL input gives NULL.
- Rul's `ReduceMin`/`ReduceMax` skip NaN and give ±inf on an empty input. Per chunk of 2,048 rows the shim runs the kernel, then: if the result is NaN or ±inf (a NaN may be hiding), it redoes that chunk in Zig with DuckDB's rule; if the result is a zero, it scans back for the last zero so the sign matches. NULL rows are copied out first and replaced by a neutral value. Chunks are merged with DuckDB's tie rule.
- `ReduceMax` gives no NaN signal, so the Rul `max` kernel counts NaN in a second reduction and folds a flag into the result. That second pass is why `rul_agg_max` is the slowest kernel below.
- `ReduceSum` adds in 8 lanes (`acc[k & 7] += x[k]`) and folds `((a0+a1)+(a2+a3))+((a4+a5)+(a6+a7))`. `zigSum8` does exactly the same, so Rul and Zig give the same bits. Neither matches DuckDB's sequential order, so `sum` is judged by its error against an exact sum instead.
- GROUP BY hands the aggregate one state per row; the shim then goes row by row in Zig (no Rul call), as DuckDB does.

### Results on 10,000,000 rows, Dec 17, 2026

Bit checks: lengths 0 to 2,048 against DuckDB's rule with and without NULLs (2,432 cases), 1,111 queries over every sequence of up to 3 values from {NULL, ±0, ±NaN, ±inf, ±1, 2.5}, 121 queries over chunk edges (1 to 10,000 rows), and 97 GROUP BY groups: **0 differences** in `min`/`max` for `rul_` and `zig_`. `sum`/`avg`: Rul and Zig give the same bits, except where the input holds both NaN and -NaN, where the NaN that comes out depends on the order of the additions (IEEE does not fix it). DuckDB itself shows the same NaN-sign-only differences against our sum on 16 chunk-edge queries.

Error of `sum` against an exact (f128) sum, largest over 16 prefixes, in ulp:

| column | data | Rul (8 lanes) | DuckDB (sequential) |
|---|---|---|---|
| xm | signed, 14 decades | 33 | 4,017 |
| xp | random() in [0, 1) | 10 | 285 |
| xn | xm with NULLs | 66 | 9,051 |
| xc | ± pairs on adjacent rows that cancel | 200,128,832 | 20,146 |
| xz | small integers and ±0 | 0 | 0 |

The 8 lanes are more accurate than DuckDB on ordinary data, but fail badly when neighbouring rows cancel: with signs alternating row by row, all the positive values go to even lanes and all the negative ones to odd lanes, so each lane grows huge before the final fold. On `xc` Rul's error is about 9,000 times DuckDB's. That fails the plan's gate for `sum` on such data.

In DuckDB, ms, median of 10 (bi/rul above 1 means Rul is faster than the built-in):

| column | f | 1 thread: built-in | rul_ | zig_ | 4 threads: built-in | rul_ | zig_ |
|---|---|---|---|---|---|---|---|
| xm | sum | 18.1 | 20.3 | 14.6 | 6.1 | 5.4 | 4.3 |
| xm | avg | 17.2 | 18.6 | 13.8 | 5.4 | 5.8 | 4.5 |
| xm | min | 37.5 | 16.3 | 15.5 | 9.3 | 5.5 | 4.6 |
| xm | max | 37.7 | 24.1 | 16.8 | 9.6 | 7.2 | 4.9 |
| xn | sum | 19.5 | 22.1 | 25.2 | 5.8 | 6.5 | 6.9 |
| xn | min | 41.3 | 24.1 | 24.1 | 11.9 | 8.0 | 7.2 |
| xn | max | 46.2 | 29.1 | 24.8 | 12.7 | 9.6 | 7.6 |

DuckDB's `min`/`max` are 1.3 to 2.3x slower than ours; its `sum` is about as fast as Rul. Zig is 0.7 to 1.0x Rul's time.

Kernel alone, ns per row, empty call (about 90 ns) taken out:

| op | 2,048 rows Rul | Zig | 64K Rul | Zig | 1M Rul | Zig |
|---|---|---|---|---|---|---|
| sum | 0.13 | 0.10 | 0.12 | 0.12 | 0.53 | 0.45 |
| min | 0.31 | 0.08 | 0.27 | 0.08 | 0.47 | 0.40 |
| max | 0.66 | 0.10 | 0.66 | 0.10 | 0.72 | 0.38 |

Rul's `ReduceSum` is close to Zig. `ReduceMin` and `ReduceMax` are about 3.5x slower than Zig while the data is in cache (0.27 against 0.08 ns per row), and `max` doubles that with its NaN count. At 1M rows memory hides most of it. Raw output: `run-10M-stage3-2026-12-17.txt` in the project files.
