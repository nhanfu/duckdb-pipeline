# Rul kernels inside DuckDB (stages 0, 1, 2 and 4)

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
./zig-out/bin/rulbench 10000000 5               # rows, timing runs; stages 1, 2 and 4
./zig-out/bin/rulbench 100000000 3 4            # third argument picks stages, e.g. "2", "4" or "124"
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

### With the fixed Rul compiler (branch `int-loop-opt`)

The gap above came from code generation, not from the language. The branch `int-loop-opt` of [nhanfu/rul-lang](https://github.com/nhanfu/rul-lang/tree/int-loop-opt) (a fork of rul-lang/rul) adds a fast path to the x86_64 backend for counted `i64x1` loops that read and write i64 regions at `i .. i+C-1`. Before the loop it checks the region lengths and the loop-bound budget once, then runs as many whole iterations as are safe with no per-row checks, with region addresses and the multiplier kept in registers, four rows per iteration. The original loop then runs the rest, so results and error codes (70 for the loop bound, 71 for an out-of-bounds index) do not change. The hash loop goes from about 27 instructions per row to about 12, the same as the C loop.

Same machine, 10^8 rows, both compilers measured back to back (Dec 17, 2026). Bit-exact: 0 mismatched rows for `rul_hash` and `rul_hash4`, and 1,000,001 rows still returns status 70.

Kernel alone, ns per row with the empty call taken out (C / Rul, above 1 means Rul is faster):

| rows per call | rul_hash before | rul_hash after | rul_hash4 before | rul_hash4 after |
|---|---|---|---|---|
| 2,048 | 0.98 (0.53x) | 0.53 (0.98x) | 0.86 (0.61x) | 0.53 (0.98x) |
| 16,384 | 0.98 (0.56x) | 0.52 (1.00x) | 0.86 (0.61x) | 0.52 (0.99x) |
| 65,536 | 0.99 (0.53x) | 0.52 (1.00x) | 0.86 (0.60x) | 0.52 (1.00x) |
| 1,000,000 | 1.06 (0.72x) | 0.74 (1.01x) | 1.01 (0.78x) | 0.74 (0.99x) |

In DuckDB, C / Rul in the same run (absolute times move with machine load, so compare ratios):

| | rul_hash before | rul_hash after | rul_hash4 before | rul_hash4 after |
|---|---|---|---|---|
| 1 thread | 0.79x | 0.93x | 0.90x | 1.00x |
| 4 threads | 0.88x | 1.04x | 0.97x | 1.08x |

#### AVX-512 on top (same branch)

AVX2 has no 64-bit multiply: gcc and clang loops that emulate it are only 2 to 11% faster than scalar here, so the branch goes straight to AVX-512 (`vpmullq`, 8 rows per register, 16 rows per iteration). The compiler still targets AVX2; the generated code checks the CPU once (CPUID and XGETBV, cached per Rul context) and falls back to the scalar fast path on CPUs without AVX-512 F + DQ. It only uses `zmm16`..`zmm31`, which the AVX2 code never touches. Bit-exact again on 10^7 and 10^8 rows; 1,000,001 rows still returns status 70.

Kernel alone, ns per row with the empty call taken out (C / Rul):

| rows per call | rul_hash scalar | rul_hash AVX-512 | rul_hash4 scalar | rul_hash4 AVX-512 |
|---|---|---|---|---|
| 2,048 | 0.54 (0.97x) | 0.25 (2.13x) | 0.53 (0.98x) | 0.26 (2.07x) |
| 16,384 | 0.52 (1.00x) | 0.25 (2.15x) | 0.53 (1.00x) | 0.26 (2.01x) |
| 65,536 | 0.54 (0.98x) | 0.26 (2.02x) | 0.53 (1.00x) | 0.25 (2.18x) |
| 1,000,000 | 0.63 (1.00x) | 0.71 (1.12x) | 0.63 (1.00x) | 0.68 (1.15x) |

At a million rows per call the loop waits on memory, so the gain shrinks. In DuckDB at 10^8 rows, `rul_hash` now takes 272 ms against 282 ms for the built-in `hash` and 322 ms for the C loop with 1 thread (1.04x the built-in), and 76 ms against 77 ms and 91 ms with 4 threads.

Raw output: `rul-bench/int-loop-opt/` in the project files.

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
