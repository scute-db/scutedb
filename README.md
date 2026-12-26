# ScuteDB

A database engine written from scratch in Go, one layer at a time.

A *scute* is one of the bony plates that make up a turtle's shell. A shell is
made of plates; a database file is made of pages. 


**Status:** Phases 0, A, B and C complete; Phase D (durability and transactions) is in
progress. The engine is a real data store: typed rows in a heap file under
RowIDs that never change, a catalog, unique, non-unique and bitmap indexes
kept in step with the rows, and a small query layer behind a
transaction-shaped API. Since `0x13` every page carries a checksum and a failed
fsync stops the database. Since `0x14` a database is two files, the pages and a
write-ahead log: `Commit` makes the log durable, and after a kill or a power
cut every committed change is brought back by replaying the log. Atomicity
(begin, commit, abort: `0x15`) is next.

**The layers today**, top to bottom. Each layer is built on the ones below it:

```
transactions    tx := db.Begin(); tx.Insert / Get / Select / Update / Delete    internal/db
queries         conditions -> planner -> operators, one row at a time           internal/exec
tables          rows and every index changed together, or not at all            internal/table
rows | indexes  heap file of rows | B+Tree on disk, bitmaps in memory           internal/heap, record | disktree, bitmap
buffer pool     a few pages kept in memory, latches, all-or-nothing changes     internal/bufpool, latch
log | recovery  every change written to a log first; replayed after a crash     internal/wal, recovery
page store      one file, a free list, checkpoints                              internal/pagestore
pages           4,096 bytes each, read and written whole                        internal/page, fileio
```

What it does not do yet: undo a failed or uncommitted change (work that was
never committed can survive a crash in part), or keep two transactions out of
each other's way. Those are the rest of Phase D.

---

## Quick start

```
go test ./...              # everything
make demo                  # list the runnable experiments
make demo-scan             # watch a file-based database degrade
make hexdump               # write real pages and look at the bytes
make demo-delete           # borrow, merge and root collapse, traced live
make demo-nodepage         # decode a real B+Tree page out of a real file
make demo-pagestore        # free lists, checkpoints, and twenty kill -9 restarts
make demo-bufpool          # LRU vs LRU-K under a scan, and a disk B+Tree that survives a restart
make demo-latch            # a deadlock caught and released, lock order, lock striping
make demo-crabbing         # coarse lock vs latch crabbing at 1/2/4/8 goroutines
make demo-record           # a row byte by byte, an old row under a new schema, keys that sort as bytes
make demo-heap             # a slotted page in hex, a tombstone vs a free slot, a moved row, the FSM rebuilt
make demo-index            # point lookup by a unique index vs a full scan over 100,000 rows
make demo-bitmap           # low vs high cardinality: bitmap index vs B+Tree index vs full scan
make demo-query            # Explain plans, index vs seq scan, a million-row streaming scan, update/delete by Where
make demo-durability       # torn pages caught, what a power cut keeps, a real kill -9, the price of a sync per insert
make demo-wal              # log records decoded, a torn page repaired, group commit, twenty kill -9 restarts that keep every committed row
```

---

## Roadmap I am trying to follow plan first execute second

| Phase | What | Status |
|-------|------|--------|
| **0** | Foundations — interfaces, the naive database, pages | **done** |
| **A** | Bytes & the B+Tree | **done** |
| **B** | Persistence — storage manager, buffer pool, locking | **done** |
| **C** | A real data store — schema, rows, indexes | **done** |
| D | Transactions — WAL, recovery, 2PL, MVCC | in progress (`0x13`, `0x14` done) |
| E | Beyond — LSM engine, Raft, server, query planner | |

---

## Phase 0 — Foundations

### `0x00` Project setup and the three interfaces

Three interfaces were defined before any implementation, so that later work is
addition rather than rewrite.

| Interface | Package | Implemented later by |
|---|---|---|
| `File` | `internal/fileio` | `OSFile` now; mmap / `O_DIRECT` / `io_uring` later |
| `Index` | `internal/index` | B+Tree (`0x06`), bitmap (`0x11`), HNSW (`0x22`) |
| `Engine` | `internal/storage` | heap file (`0x0F`), LSM-tree (`0x1B`) |

Two decisions worth recording:

- **`File` has no `Seek`.** All I/O is positional (`ReadAt` / `WriteAt`). A
  shared file with a cursor cannot be used safely from multiple goroutines,
  and step `0x0C` depends on this.
- **`Engine.Update` returns a new `RowID`.** A record that grows may not fit
  where it was and can be forced to move. Row IDs are not stable, and the
  signature says so rather than leaving it to be discovered.

### `0x01` The naive database, and four ways it fails

`internal/naive` is a database whose entire format is `key\tvalue\n`, appended.
It exists to be measured and thrown away. Four experiments, all reproducible:

**1. Lookup is O(n)** — `make demo-scan`

```
     records     file size     lookup time      per record
      10,000      359.2 KB           721µs            72ns
     100,000        3.7 MB         4.191ms            41ns
     500,000       19.3 MB        13.844ms            27ns
```

Per-record cost flattens, so total time is N × a constant. At 500k records one
lookup costs ~14ms.

**2. Write amplification** — `make demo-update`

Changing one 29-byte record in a 100,000-record database, then reclaiming the
dead space:

```
bytes that changed      29 B
compaction wrote        3.2 MB
write amplification     116,475x
```

**3. Concurrent writers destroy data** — `make demo-race`

Two goroutines sharing a write offset with no lock. Expected 1,000 records:

```
intact records          503
records LOST            497
```

Silent. No error returned. `go test -race` names the exact line.

**4. Buffered data does not survive a crash** — `make demo-crash`

A child process writes records and is `SIGKILL`ed:

```
child reported writing  328,456 records
actually on disk        326,017 records
VANISHED                  2,439 records
```

`Put()` returned `nil` for every one of those. They were in a userspace
`bufio.Writer` and never reached the operating system.

Note the limit of this experiment: data that *did* reach the OS survives
`kill -9` fine, because the kernel still holds it. Losing that requires a power
cut, and defending against it is `fsync`'s job — covered properly in `0x13`.

### `0x02` Pages

Every failure above has the same root cause: no fixed unit. Records of
unpredictable length at unpredictable offsets cannot be found, updated, or
handed to a writer safely.

`internal/page` fixes the unit at **4096 bytes** — matching the APFS/ext4
filesystem block size, and a whole number of 512-byte disk sectors. (It does
*not* match the virtual-memory page size everywhere: x86-64 uses 4 KB but Apple
Silicon uses 16 KB. The filesystem block is the alignment that matters for
I/O.) Postgres uses 8 KB,
SQLite defaults to 4 KB, InnoDB uses 16 KB.

**Page header — 16 bytes, big-endian:**

| offset | size | field | notes |
|---|---|---|---|
| 0 | 4 | page id | caps the database at 2³² pages × 4 KB = 16 TB |
| 4 | 1 | kind | free / meta / heap / btree-leaf / btree-internal |
| 5 | 1 | flags | 8 unused bits |
| 6 | 2 | item count | |
| 8 | 2 | free start | moves as the page fills |
| 10 | 2 | free end | moves down once slots exist (`0x0F`) |
| 12 | 4 | checksum | CRC32-C of the other 4092 bytes (`0x13`) |

Big-endian is deliberate: it reads correctly in a hexdump, and big-endian
integers sort correctly when compared as raw bytes, which is what makes them
usable as B+Tree keys (`0x03`).

**The payoff** is one line:

```go
func Offset(id core.PageID) int64 { return int64(id) * Size }
```

Reading page 900,000 costs exactly what reading page 0 costs.

**Verify it yourself** — `make hexdump`:

```
00000000  00 00 00 00 01 00 00 01  00 24 10 00 8f fe be 2e  |.........$......|
00000010  68 65 6c 6c 6f 20 66 72  6f 6d 20 70 61 67 65 20  |hello from page |
```

`00 24` is 36 — and 16 (header) + 20 (`"hello from page zero"`) = 36. The page
describes itself truthfully. `make demo-header` decodes every field with the
arithmetic shown.

---

## Phase A — Bytes & the B+Tree

### `0x03` Binary serialization

`internal/page` could store bytes but not tell two items apart: appending
`"scute-db"` then `"hello"` produced `"scute-dbhello"` with no recoverable
boundary. `internal/codec` gives bytes structure.

The package is deliberately split in two, because **keys and values have
different jobs**:

| | goal | encoding |
|---|---|---|
| **values** (`value.go`) | be small | varint, zigzag for signed, length-prefixed bytes |
| **keys** (`key.go`) | sort correctly as raw bytes | fixed-width big-endian, sign-flipped |

Conflating these is a common mistake, and it is not recoverable later: an index
built on a non-order-preserving key encoding returns wrong answers for every
range query.

**Length prefixing** solves the boundary problem — write the length, then the
bytes:

```
08 73 63 75 74 65 2D 64 62 05 68 65 6C 6C 6F
^^ 8 bytes follow         ^^ 5 bytes follow
```

**Varints** cost 1 byte for values under 128 and grow to 10 for the largest
`uint64`, versus a flat 8 for fixed-width. Signed values use zigzag first, so
`-1` costs 1 byte rather than 10. Verified byte-identical to `encoding/binary`.

**Keys use big-endian** because the B+Tree will compare them with
`bytes.Compare` and nothing else. Sorting `[1 2 255 256 300]` by raw bytes:

```
big-endian     [1 2 255 256 300]   correct
little-endian  [256 1 2 300 255]   wrong
varint         [1 2 256 300 255]   wrong
```

**Signed keys flip the top bit.** In two's complement `-1` is all `FF` bytes and
sorts above `1`. XOR-ing the sign bit shifts the signed range onto the unsigned
range, preserving order:

```
value   raw two's complement      key encoding
-1      FF FF FF FF FF FF FF FF   7F FF FF FF FF FF FF FF
 0      00 00 00 00 00 00 00 00   80 00 00 00 00 00 00 00
 1      00 00 00 00 00 00 00 01   80 00 00 00 00 00 00 01
```

Floats use the same idea: flip the sign bit if positive, flip every bit if
negative.

**Round-trip property tests.** Table tests cover the specific cases; four Go
fuzz targets cover the rest — value round-tripping, integer and float key order
preservation (`a < b` must imply `bytes.Compare < 0`, for every pair the fuzzer
can find), and that no decoder panics on arbitrary input. Roughly 430–480k
executions/sec.

Two correctness details the float fuzzer exists to protect:

- **`-0.0` is normalised to `+0.0` before encoding.** IEEE-754 says they are
  equal, but their bit patterns differ maximally, so without normalisation an
  index would place them at opposite ends and `WHERE x = 0.0` would miss rows
  stored as `-0.0`.
- **All NaN payloads canonicalise to one.** NaN has many bit patterns; without
  this, two NaNs would be different index keys. They sort above every real
  number, matching Postgres.

**`Bytes` copies, `BytesRef` does not.** `BytesRef` returns a view into the
caller's buffer for hot paths; `Bytes` copies. The distinction matters because
page buffers are recycled by the buffer pool, so a view outlives its backing
bytes. The name is the only warning, so the split is deliberate rather than a
single ambiguous function.

Run it: `make demo-encode`.

### `0x04` Nulls

A byte of zeros in a page is ambiguous: it may be the number `0`, or a field
that was never given a value. Those mean different things and must be
distinguishable.

Sentinel values (`-1`, `0`, `MinInt64`, `""`) do not work, because every
sentinel removes a legal value from the type's range. MySQL's `0000-00-00` date
and the `-1` "no sensor reading" convention are the same mistake in production.

`internal/nullbits` puts the answer outside the data instead: a **bitmap in the
record header**, one bit per field.

```
field    value      stored?
id       42         yes
name     suhail     yes
age      NULL       NO - 0 bytes
email    NULL       NO - 0 bytes
score    9.1        yes

bitmap:   ..NN.---   (N null, . present, - padding)
record:   0C 54 06 73 75 68 61 69 6C 40 22 33 33 33 33 33 33
          ^^ header, then only the three present values
```

Two consequences worth stating explicitly:

- **A null field occupies zero bytes.** The bitmap is not a description of the
  data, it is the only record that the field exists at all.
- **The bitmap must precede the values.** A reader cannot parse the value area
  without first knowing which fields were skipped. This is why it lives in the
  header, and it is why Postgres puts `t_bits` in its tuple header.

One bit per field rather than one byte: a 32-column row spends 4 bytes instead
of 32.

The bitmap is sized in whole bytes, so a 5-field record has 3 unused trailing
bits. The bitmap does not know the field count — the schema does. `Describe`
renders padding as `-` so this is visible rather than misleading.

**Three-valued logic.** SQL's `NULL` means *unknown*, not *empty*, which makes
comparison return `UNKNOWN` rather than true or false. `internal/nullbits`
implements `Bool3` with the SQL truth tables. The consequence:

```
age is NULL

age = 30                  -> UNKNOWN
age != 30                 -> UNKNOWN
age = 30 OR age != 30     -> UNKNOWN
WHERE keeps the row?      -> false
```

A condition that holds for every number that exists still excludes the row,
because `WHERE` keeps `TRUE` only. That is why SQL needs `IS NULL` as separate
syntax: `= NULL` can never be true.

Unknown does not always propagate — `FALSE AND UNKNOWN` is `FALSE`, because the
answer is already decided. The truth tables are pinned by test.

Two API details that fall out of getting this right:

- `Count(fields)` and `Any(fields)` take the field count rather than reading the
  whole bitmap. A bitmap is sized in whole bytes, so a corrupt or stray padding
  bit would otherwise be reported as a phantom null field.
- `Bool3` normalises out-of-range values to `UNKNOWN`, so a garbage value cannot
  make `AND` return `TRUE`.

Run it: `make demo-nulls`.

### `0x05` Alignment and padding

`internal/slots` lays fixed-size records out inside a page so that any slot is
reachable by arithmetic rather than by scanning.

```
slot     offset       how it is found
0        16           16 + 0 x 16
1        32           16 + 1 x 16
199      3200         16 + 199 x 16
```

Measured against packed, length-prefixed records in the same page:

```
fixed slot, first          4-6 ns
fixed slot, 200th          4-5 ns     flat
packed record, first       6-7 ns
packed record, 200th       ~990 ns    about 200x slower
```

The fixed layout does not care which slot you ask for. The packed layout has to
decode every record before the one it wants.

Ranges rather than single figures on purpose: across three runs this
microbenchmark varies by about 1.7 ns, so the fixed-slot first and 200th figures
overlap. That overlap *is* the result — the cost does not depend on the index.
The packed 200th figure is stable to within 4 ns, because 990 ns of real work
drowns out the noise.

**Alignment** is why slot sizes are rounded up to a multiple of 8. Memory is
fetched in words, not bytes, so an 8-byte integer starting at offset 6 straddles
two words and costs two fetches. The same shape appears at page scale: a record
straddling two 4096-byte pages costs two page reads. Rounding up buys
single-fetch access; the rounding is the padding.

Go's compiler already does this to every struct:

```
badOrder    bool, int64, bool, int64    32 bytes
goodOrder   int64, int64, bool, bool    24 bytes
```

Same four fields, 8 bytes saved by ordering them largest-first.

**The cost is real and worth seeing:**

```
record  slot  pad  per page  wasted  waste %
1       8     7    510       3570    87.2%
8       8     0    510       0        0.0%
13      16    3    255       765     18.7%
16      16    0    255       0        0.0%
17      24    7    170       1190    29.1%
```

Sizes already a multiple of 8 waste nothing. A 1-byte record padded to 8 throws
away 87% of the page — small fixed records are where this design stops paying.

**The trade:** fixed slots spend bytes to buy constant-time access; packed
records spend time to save bytes. Rows of varying length cannot use fixed slots
at all, which is why the heap file will need a slot directory instead.

Run it: `make demo-align`, `make bench`.

### `0x06` B+Tree in memory

`internal/btree` is the first structure that makes "find this key" fast. No disk
yet, so the algorithm is the only thing being debugged.

**Why a tree and not something simpler**, measured over 100,000 keys:

```
structure     find one key   range query   problem
linear scan   ~60,000 ns     yes           reads everything
hash map      5-10 ns        NO            no order at all
B+Tree        55-60 ns       yes           -
```

Ranges across three runs. A hash map is roughly **8x faster than the B+Tree** at
finding one key, and completely useless for `WHERE id BETWEEN 200 AND 300`. That
single column is why databases index with trees rather than hash tables: the
B+Tree is not the fastest way to find one key, it is the fastest way to find one
key *while keeping the ability to walk in order*.

**Internal nodes hold only separators; every value lives in a leaf.** This is
the difference between a B-Tree and a B+Tree, and it is what will make range
scans cheap once leaves are chained together.

```
internal [070]
    internal [030 050]
        leaf     [010 020]
        leaf     [030 040]
        leaf     [050 060]
    internal [090 110]
        leaf     [070 080]
        leaf     [090 100]
        leaf     [110 120]
```

**Splitting** happens when a node exceeds `order - 1` keys, and the two cases
differ in a way that is easy to get wrong:

- a **leaf** split *copies* its middle key upward — the key still has a value,
  so it must stay in the leaf as well
- an **internal** split *moves* its middle key upward — it is only a separator,
  so keeping a copy would be duplication

When the root itself splits, a new root is created above it. That is the only
way the tree gets taller, which is why **all leaves stay at the same depth**
automatically.

**Why three levels is enough:**

```
order   level 2      level 3        level 4
64      4,032        258,048        16,515,072
256     65,280       16,711,680     4,278,190,080
512     261,632      133,955,584    68,585,259,008
```

At order 512 a four-level tree addresses over 68 billion keys. Height grows like
log(n), so multiplying the data by 500 adds **one** level. On disk each level is
one page read, so that is 4 reads rather than 4 billion.

Measured: 100,000 keys built in 18ms at order 64, height 4, any key found in
about 55 ns. Inserting costs ~110 ns, roughly twice a lookup, which is the cost
of shifting keys within a node.

The zero value is usable: an unconfigured `Tree` reads as empty and initialises
itself at `DefaultOrder` (64) on first write, rather than panicking.

**Invariants**, checked by `Validate()` after every insert in the tests and in
two fuzz targets:

- keys sorted within every node
- every key inside its subtree's bounds
- all leaves at the same depth
- `len(children) == len(keys) + 1` in internal nodes
- no node over `order - 1` keys, no non-root node under `(order-1)/2`
- the root is a leaf or has at least two children

**The trap the tree cannot save you from:** it sorts with `bytes.Compare` and
nothing else, so a wrong key encoding gives wrong answers silently.

```
sorted by raw bytes (codec.AppendKeyUint64):  [20 30 100 110 120]
sorted as text:                               [100 110 120 20 30]
```

That is exactly what `0x03` was for.

Run it: `make demo-btree`.

### `0x07` Range scans and the iterator

Leaves are now chained left to right, and `Scan(from, to)` returns a cursor that
descends once and then walks sideways.

```
internal [070]
    internal [030 050]
        leaf     [010 020] ──┐
        leaf     [030 040] ──┤  chained in order
        leaf     [050 060] ──┘
```

**Ranges are half-open, `[from, to)`** — `from` included, `to` excluded, a `nil`
bound unbounded. Half-open means ranges join cleanly: `[0,10)` then `[10,20)`
covers everything once, with no gap and no overlap.

**Why the chain is worth it.** Node visits for a range, at order 64 over 100,000
keys:

```
range     Scan (chained)   Get in a loop   ratio
10        4                40              10x
100       7                400             57x
1,000     35               4,000           114x
10,000    316              40,000          127x
```

`Scan` pays for one descent and then walks; calling `Get` per key pays a full
descent every time. Once the tree is on disk a node visit is a page read, so
that is 316 reads against 40,000.

**Lazy evaluation** is the other half. Rows are produced one at a time, so work
not asked for is never done:

```
first 10        (10 rows)       200ns
first 1,000     (1,000 rows)    7.4µs
first 100,000   (100,000 rows)  758.8µs
```

Ten rows out of a hundred thousand costs almost nothing, because the other
99,990 are never touched. That is what `LIMIT` rides on.

**Streaming rather than materialising:**

```
                          time      memory
streaming (iterator)      521µs     80 bytes, 1 allocation
collecting into a slice   8.4ms     18.5 MB, 100,030 allocations
```

Both walk the same 100,000 rows. The iterator holds a position, not the rows —
which is why a database can return a billion-row result to a client that only
wants the first page.

**Why a B+Tree beats a B-Tree here.** A B-Tree keeps values in internal nodes
too, so an in-order scan has to climb between levels and its reads land all over
the file. A B+Tree keeps every value in a leaf and chains the leaves, so a scan
touches one level, in order — turning random reads into sequential ones.

**A new invariant.** `Validate()` now checks the leaf chain visits every leaf
exactly once, in tree order, and terminates. A split that forgets to link
produces a scan that silently returns partial results, so there is a negative
test proving `Validate` rejects both a broken chain and a cyclic one.

`Scan` is verified against a brute-force filter over 300 random ranges, and by a
fuzz target that ran 2.9M cases comparing scan output to the same brute force.

Run it: `make demo-range`.

### `0x08` B+Tree deletion

The step most from-scratch databases stop at. Insert has one failure mode and
one answer; delete has one failure mode and **three**, any of which can cascade.

```
insert                     delete
does it fit? done          still enough keys? done
too full -> split          too empty -> borrow from left
                                     or borrow from right
                                     or merge
                           and the merge may cascade up
                           and the root may collapse
```

Every one of those six behaves differently for a leaf than for an internal node,
which is where the "3x harder" comes from.

**All four repair paths in one trace** at order 4 (max 3 keys, min 1) — the demo
reports what actually happened rather than what was expected:

```
delete 030 -> fitted, no repair needed
delete 040 -> BORROWED from the LEFT sibling
delete 010 -> MERGED two nodes into one
delete 020 -> BORROWED from the RIGHT sibling
delete 050 -> MERGED two nodes into one
delete 060 -> BORROWED from the RIGHT sibling
delete 070 -> MERGED two nodes into one, then the ROOT COLLAPSED
```

**Borrowing rewrites one separator. Merging deletes one** — which is what can
make the parent underflow in turn, and so on up. The tree grew from the root and
it shrinks back to the root:

```
2000 keys      -> height 7
delete 1990    -> height 3
along the way: 1487 borrows, 1485 merges, 4 root collapses
```

**The leaf/internal asymmetry mirrors the split asymmetry exactly.** A leaf
*split* copies its middle key up; an internal split *moves* it. A leaf *merge*
discards the separator; an internal merge *pulls it down* between the two halves,
because for an internal node that separator is the only copy of the key.

**Ghost separators.** A separator only has to point a search the right way — it
does **not** have to name a key that exists. Deleting every key that appears as a
separator, then re-checking:

```
deleted all 49 keys that appeared as separators
49 of the 49 separators left now name keys that are gone
lookups that return the wrong answer: 0 of 100
validate: <nil>
```

This is why deletion never has to hunt upward and repair separators — a large
amount of work the algorithm gets to skip, and the reason a stale separator is
correct rather than a bug.

**Why some engines never merge at all.** Merging keeps the index dense:

```
                     leaves   keys   fill
4000 keys            500      4000   53%
after deleting half  249      2000   54%
```

251 leaves handed back, fill unchanged. Without merging the leaf count would
have stayed at 500 and the fill halved — the index growing while the data
shrinks. And yet **Postgres's B-Tree does not merge partially-empty pages**; it
only reclaims entirely empty ones. That is exactly why index bloat is an
operational concern there and why `REINDEX` exists. Merging costs write
amplification and page locks on a hot path, and some engines judge that trade
not worth making.

**`index.Index` is now satisfied.** With `Delete` in place, `btree.Index` wraps
the tree to match the interface written in `0x00` — asserted by
`var _ index.Index = (*Index)(nil)`. The natural API stays natural (`Get`
returns a bool, `Put` cannot fail in memory); the adapter translates.

**How it is verified.** A reference `map` is maintained alongside the tree
through 4,000 random insert/delete operations at five orders, with `Validate()`
after **every** operation and an exhaustive `Get` check over the whole key space
at the end. `TestMinKeysHoldsForEveryOrder` inserts 400 and deletes 400 for
every order from 3 to 40. `FuzzInsertDeleteAgainstReference` ran 344,719
executions, each up to 3,000 operations, validating after each one.

Run it: `make demo-delete`.

### Phase A in one paragraph

Six steps turned raw bytes into a working index. `codec` ships two encodings
because keys and values have different jobs — values optimise for size, keys
optimise for sorting correctly as raw bytes, and conflating them is not
recoverable later. `nullbits` makes "no value" a property of the row rather than
a magic value hidden inside it, and carries the three-valued logic that follows
from that. `slots` buys O(1) addressing inside a page for a few bytes of padding.
`btree` turns a linear scan into three or four hops, keeps the leaves chained so
a range costs one descent and then a sideways walk, and now repairs itself when
deletes empty a node out.

What is still missing is the part that makes this a database rather than a data
structure: none of it survives a restart. Every node is a Go pointer. Phase B
replaces those pointers with page IDs, and the tree starts living on disk.

### Known gaps at the end of Phase A

Deliberate, each one is a later step:

- ~~`Page.Append` writes items with no separator~~ → fixed in `0x03`
- ~~The B+Tree is pointers in memory and nothing persists~~ → fixed in `0x09` and `0x0B` (nodes are pages, the tree lives on disk)
- ~~No way to find item *n* without walking items 1..*n-1*~~ → fixed in `0x0F` (slot directory)
- ~~`File.Allocate` never reuses a freed page~~ → fixed in `0x0A` (free list)
- ~~The reserved header bytes hold no checksum~~ → fixed in `0x13` (CRC32-C on every page)
- ~~Nothing is thread-safe~~ → fixed in `0x0C` and `0x0D`

---

## Phase B — Persistence

### `0x09` Nodes as pages

Every node in `0x06` to `0x08` was a Go struct held together by pointers. A
pointer is a RAM address: it is meaningless in the next process, so the entire
tree evaporates on exit. This step gives a node a byte layout and swaps every
pointer for a **page number**.

```
in memory                          on disk
children []*node   8 bytes each    child core.PageID   4 bytes each
                   a RAM address                       a page number
                   valid until exit                    valid forever
```

Page 12 is at byte `12 * 4096 = 49152` — in this process, in the next one, and on
another machine. That single swap is the whole step; everything below follows
from it.

**The layout.** `internal/nodepage` is a *slotted page*, the same shape Postgres
and SQLite use:

```
region         bytes         holds
page header    0..15         id, kind, key count, free start, free end, checksum
node header    16..23        next leaf / first child, level, 2 pad
slot array     24..          4 bytes per entry, in KEY order
free space                   shrinks from both ends
cells          ..4095        key + payload, in INSERTION order
```

Slots grow up from byte 24, cells grow down from byte 4095, and free space is
whatever is left between them. The trick worth noticing: **the slot array is
sorted, the cells are not.** A slot is 4 bytes (`offset`, `length`) and inserting
a key in the middle means shifting a few 4-byte slots, never the key bytes
themselves. Binary search reads the slot array, so lookups stay `O(log n)` while
writes stay cheap.

**Two cell shapes**, and the key length never needs storing because the suffix is
fixed:

```
leaf cell      key bytes || row page (4) || row slot (2)      key = len - 6
internal cell  key bytes || child page  (4)                   key = len - 4
```

An internal node with *n* keys has *n+1* children. The extra child has no slot to
live in, so it lives in the node header — that is what `first child` is.

**Fanout is computed, not chosen.** With a 4096-byte page and an 8-byte key:

```
  page header        16
  node header         8
  left for entries 4072

  internal entry = 4 slot + 8 key + 4 child  = 16 bytes -> 254 keys, 255 children
  leaf entry     = 4 slot + 8 key + 6 row id = 18 bytes -> 226 keys

  levels   reads per get  keys it holds
  1        1              226
  2        2              57,630
  3        3              14,695,650
  4        4              3,747,390,750
```

This corrects a number stated earlier in this file. `0x06` estimated ~340 keys
per internal node from `4080 / (8 + 4)`, which quietly ignored the node header
and the 4-byte slot every entry needs. The real figure is **254** — the
bookkeeping costs 25% of the fanout. The estimate was optimistic in the usual
direction: it counted the data and forgot the structure that makes the data
findable.

**A real page, out of a real file.** Three pages written to disk, then read back
with `xxd` — no ScuteDB code involved in the reading:

```
$ xxd -s 4096 -l 32 tree.db
00001000: 0000 0001 0300 0002 0020 0fe4 9431 210a  ......... ...1!.
00001010: 0000 0002 0000 0000 0ff2 000e 0fe4 000e  ................
```

Decoding it by hand, left to right:

| bytes | value | meaning |
|---|---|---|
| `0000 0001` | 1 | page id |
| `03` | 3 | kind, `btree-leaf` |
| `00` | 0 | flags |
| `0002` | 2 | key count |
| `0020` | 32 | free start, `24 + 2 slots x 4` |
| `0fe4` | 4068 | free end, where the lowest cell begins |
| `9431 210a` | 0x9431210A | CRC32-C of the page's other 4092 bytes, stamped by `page.File.Write` (`0x13`) |
| `0000 0002` | 2 | next leaf is page 2 |
| `0000` | 0 | level, 0 means leaf |
| `0000` | — | padding, keeps slots 4-byte aligned |
| `0ff2 000e` | 4082, 14 | slot 0 points at a 14-byte cell |
| `0fe4 000e` | 4068, 14 | slot 1 points at a 14-byte cell |

Slot 0 says byte 4082 of page 1, which is file offset `4096 + 4082 = 8178`:

```
$ xxd -s 8178 -l 14 tree.db
00001ff2: 7fff ffff ffff ffff 0000 0064 0000       ...........d..
```

`7F FF FF FF FF FF FF FF` is the key **-1**, sign bit flipped by the ordered
encoding from `0x03`. Then `0000 0064` is row page 100, and `0000` is slot 0.
Every layer built so far is visible in those fourteen bytes.

**Walking the tree with no pointers at all**, reading pages back from the file:

```
looking up 30, starting at page 0
  read page 0 at byte offset 0, kind btree-internal, 1 keys
  not a leaf, so follow a page id: next is page 2
  read page 2 at byte offset 8192, kind btree-leaf, 2 keys
  found at slot 1 -> row id page 200 slot 30
```

**How the real ones do it.** Postgres calls a page number a `BlockNumber`, a
`uint32` index into the relation file, and its B-Tree pages carry a `btpo_level`
exactly like the level field here. SQLite uses 1-based 32-bit page numbers, with
page 1 always holding the schema. InnoDB uses 32-bit page numbers inside a
tablespace with 16 KB pages. Nobody stores an address.

**How it is verified.** `Validate` checks twelve structural facts, including that
the cells exactly tile the region from `free end` to the end of the page with no
gaps and no overlaps, and that the slot array is in strictly ascending key order.
Eleven separate corruptions are asserted to fail it. `TestGoldenLeafLayout`
pins fourteen exact byte ranges so the format cannot drift silently, and
`TestMaxKeysMatchesWhatActuallyFits` fills a page for every key length from 1 to
64 and checks the count against the arithmetic. A fuzz target built pages from
arbitrary keys for 2.38M executions.

Run it: `make demo-nodepage`.

### `0x0A` The index storage manager

`0x09` made a tree node into bytes. It left one question open, and it is the
first thing any reader of the file asks: **where does the tree start?** After a
restart nothing is in memory. A file holding 14 million perfectly formatted keys
is useless if nothing says which page is the root.

`internal/pagestore` answers it, and takes on everything that comes with owning
a file: handing pages out, taking them back, growing the file, and making sure a
crash at any moment leaves something that still makes sense.

**The meta page is the one fixed address.** Page 0 is the only place a reader can
look without being told where to look, so it holds everything needed to find
everything else:

```
page 0, the meta page

0000  00 00 00 00 01 00 00 00  00 48 10 00 2C 03 BA 7A  |.........H..,..z|
0010  53 43 55 54 45 44 42 00  00 00 00 02 00 00 10 00  |SCUTEDB.........|
0020  00 00 00 01 00 00 00 00  00 00 00 00 00 00 00 02  |................|
0030  00 00 00 10 00 00 00 02  00 00 00 00 00 00 00 00  |................|
0040  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|

offset    bytes                      meaning
8..9      00 48                      free start = 72, after the 56 meta bytes
12..15    2C 03 BA 7A                checksum = CRC32-C of the other 4092 bytes
16..23    53 43 55 54 45 44 42 00    magic = "SCUTEDB", NUL-terminated
24..27    00 00 00 02                format version = 2
28..31    00 00 10 00                page size = 4096
32..35    00 00 00 01                root = page 1
36..39    00 00 00 00                free list = none (nothing is free)
40..43    00 00 00 00                free page count = 0
44..47    00 00 00 02                next page to hand out = 2
48..51    00 00 00 10                pages the file holds = 16 (65536 bytes)
52..55    00 00 00 02                checkpoint generation = 2
56..63    00 00 00 00 00 00 00 00    redo LSN = 0 (the log arrives in 0x14)
64..71    00 00 00 00 00 00 00 00    checkpoint LSN = 0
```

Page 0 doubles as the "no page" value — `root = 0` means no root yet, and a
free-list chain ends at 0. That is the trick `0x04` warned against, and here it is
safe for exactly the reason it was unsafe there: a sentinel is only dangerous when
the value it steals could be real. `-1` can be a real integer. Page 0 can never be
a root or a free page, because it is always this page.

**Magic numbers and versions exist to refuse.**

```
open a text file          -> rejected, not a scutedb file
open a version-3 file     -> rejected, unknown format version
open 8192-byte pages      -> rejected, wrong page size
```

None of those would crash if accepted. Reading 8 KB pages as 4 KB pages would
quietly return wrong rows, which is worse. Two rules make the refusal *useful*:

- **The magic never carries the version.** An earlier draft ended the magic with
  a `01` byte, so a version-2 file would have been called foreign rather than
  newer. The magic answers "is this ours?"; the version field answers "which
  one?". Keeping them apart is what lets a reader say *this is a ScuteDB file,
  newer than me* instead of *this is not a ScuteDB file*.
- **Check identity, then version, then the checksum, then everything else.** Everything after the
  version is allowed to change between versions — including the page header — so
  a newer file must be recognised before any of it is read.

SQLite's first sixteen bytes are `SQLite format 3` followed by a NUL, for the same
reason.

**The file grows in chunks.** Pages handed out and pages the file holds are two
different numbers, so the meta page stores both:

```
handed out   file size        grown
0            64.0 KB          1 times
15           64.0 KB          1 times
16           128.0 KB         2 times
31           128.0 KB         2 times
32           192.0 KB         3 times
40           192.0 KB         3 times
```

Forty pages, three growths, one write each.

**Free lists, and why a freed page has to wait.** The first draft of this step did
what most tutorials do: freeing a page wrote a "free" marker and a next-pointer
into the page itself, so the free list was a chain threaded through the free
pages. Two crash tests broke it:

- **Data loss.** Checkpoint a root, make a new root, free the old one — exactly
  what a B+Tree root collapse does — then crash before the next checkpoint. On
  restart the meta page correctly points at the old root, but `Free` had already
  overwritten it. The last committed tree was destroyed by work that was never
  committed.
- **A corrupt free list.** Reusing a free page overwrote its link, so after a
  crash the durable free list walked into a leaf.

One cause behind both: **overwriting a page the last durable state still points
at.** Until a new checkpoint is durable, nothing the previous one references may
be touched. The fix is the design LMDB and BoltDB use:

```
Free(page)       goes on a PENDING list, bytes untouched
                 not reusable until the checkpoint that stops referencing it

checkpoint       pending pages join the free list
                 the free list is written into its OWN pages, taken only from
                 pages already free in the durable state — never from pending
                 pages, never from the current free-list pages
```

```
free pages 3, 4 and 5
  reusable now               none
  pending, after checkpoint  3 4 5

allocate -> page 7. a NEW page, not one just freed.

checkpoint
  reusable now               3 4 5
  holding the free list      8

allocate -> page 5. reused, and the file did not grow.
```

The old free-list pages are listed as free in the new list, so they are recycled
rather than leaked — two hundred allocate-free-checkpoint rounds keep the file at
one chunk.

**Data durability is not structural durability.** Data durability means a page's
bytes reached the disk. Structural durability means the file *as a whole*
describes a state that makes sense. A checkpoint turns the first into the second,
and the order is the whole algorithm:

```
1. fsync            every page written since the last checkpoint
2. write            the new free list into its own pages
3. fsync            so the list is on disk
4. write page 0     the new root, list, and page counts
5. fsync            the commit point
```

The meta page is written last. A crash anywhere before step 5 leaves page 0
describing the previous checkpoint, with nothing it points at disturbed. That
relies on a 72-byte write being atomic, which holds because it sits inside one
disk sector; Postgres makes the same bet with `pg_control`, which it keeps under
512 bytes for exactly this reason. On macOS a plain `fsync` does not flush the
drive's own write cache, but Go's `File.Sync` already issues `F_FULLFSYNC` there
(falling back to `fsync` where a filesystem cannot do it), so these really do
reach the storage.

**The page cache is not the disk.** Most of what went wrong in this step came from
one confusion. A read returns what the *operating system* holds, which is not
necessarily what the *disk* holds. Three separate bugs trusted the first as if it
were the second:

| trusted as durable | what could really be on disk | fix |
|---|---|---|
| the meta page `Open` just read | an older meta page | **recovery-on-open**: rewrite the meta and fsync it before handing out a single page |
| the file size | a shorter file | growth writes zeros for exactly the new pages, from the store's own count, never from the file's reported size |
| the file's name in its directory | no directory entry at all | `Open` and `Create` fsync the directory that *really* holds the file, following symlinks, every time |

The first is the subtle one. If a checkpoint's final fsync fails, or the process
dies during it, the new meta page sits in the cache but not on disk. The next
`Open` would believe it and start reusing pages the *on-disk* checkpoint still
needs; a later power cut then reverts to that older checkpoint, now overwritten.
Rewriting the meta on open makes what the store believes and what the disk holds
agree before anything else happens. SQLite does the equivalent when it rolls back
a hot journal on open.

The directory row took three tries, and the way it went wrong twice is the lesson.
The first fix fsynced `filepath.Dir(path)` — the directory named in the path's
*text*. Through a symlink the kernel puts the file's entry in the *target's*
directory, so the fsync hit the wrong one. The second fix resolved the path with
`filepath.EvalSymlinks` and fsynced that. It was right about where the file is,
but it built the whole resolved path as one string, which fails once it passes
`PATH_MAX` even though the kernel reaches the same file one step at a time. And it
also fsynced a "lexical parent" computed with `filepath.Dir`, which tidies away
`..` before following symlinks and can name a directory that does not exist. Both
made valid files unopenable.

The third fix stops resolving paths in strings at all. It splits off the last
component without cleaning anything, opens that prefix as a directory, and lets
the kernel resolve every symlink and `..` along the way. The only thing it follows
itself is a symlink in the *final* component, using `Lstat` and `Readlink` and
joining the target onto the raw prefix.

**A missing database is an error, not an empty database.** `Open` used to create
the file if it did not exist. That is what turned every lost directory entry into
silent data loss: after a power cut dropped the file's name, the next `Open`
quietly handed back a fresh, empty store. Now only `Create` makes files, and
`Open` of a missing path fails with `fs.ErrNotExist`. `Open` still initialises a
file that exists but is blank, because that is what an interrupted `Create` leaves
behind.

**When fsync fails, stop.** Any failed fsync poisons the store; every later call
returns `ErrPoisoned`, carrying the original error, until the file is reopened.
In 2018 Postgres found that Linux could drop dirty pages on a failed fsync, mark
them clean, and report success on the retry — so a retry can "succeed" having
written nothing. Postgres now panics instead. Errors that happen before anything
durable is touched, such as running out of page ids, return plainly and leave the
store usable.

One consequence worth stating plainly: **after a failed checkpoint, the outcome
is unknown.** If only the final fsync failed, the new meta may already be in the
cache, and the next `Open` will make it durable. The caller has to reopen and read
the root to find out — the same position as a Postgres client whose `COMMIT` timed
out.

**Restart as a test.** The demo runs a child process that loops — new root, stamp
it with the checkpoint number it is about to produce, free the old root,
checkpoint — and `kill -9`s it at an arbitrary moment, twenty times:

```
run   child said   file says    root stamp verify
1     4            5            5          ok
2     6            6            6          ok
3     6            7            7          ok
...
19    26           27           27         ok
20    27           27           27         ok

20 of 20 recovered to a consistent checkpoint.
```

"File says" is sometimes one ahead: the child finished a checkpoint and died
before it could print. What must never happen is the file being *behind*.

The same thing runs as an ordinary test, `TestARealKillNineAtAnyMomentAlwaysRecovers`.
The test binary starts a copy of itself as the child, kills it with a real
`kill -9` twelve times at different moments, and checks each file. So it runs in
CI on Linux with every pull request, not only when someone runs the demo.

A `kill -9` only kills the process; the OS still flushes what it was handed. The
harder cases cannot be staged from a demo, so the tests use a simulated disk that
models an operating system in front of a drive:

- a **power cut** keeps the last synced image plus any chosen subset of the writes
  since;
- a **failed fsync** behaves like Linux after 2018 — some writes land, the rest are
  marked clean and never reach the disk, though reads still see them;
- a **process restart** keeps the page cache, which is exactly where the
  cache-versus-disk bugs live;
- **eviction** lets those clean-but-unwritten pages silently revert to the older
  bytes on disk.

`FuzzCrashAnywhereKeepsTheLastCheckpoint` runs random sequences of allocate, free,
set-root, checkpoint, clean restart, process crash, power cut, failed checkpoint
and failed sync, and after every single step checks that every page the last
checkpoint referenced still holds its original bytes, and that every page ever
handed out is in exactly one state. It ran 2,436,886 executions of up to 400
operations each.

**What independent review found.** Four reviewers, each working in a private copy
of the repository, attacked the first version from different angles — crash
consistency, page accounting, the file format, and misuse of the API. Every
finding had to come with a failing test, and a separate skeptic had to reproduce
it before it counted. A second round attacked the fixes; one of its reviewers
wrote an independent crash fuzzer from scratch, with a different definition of
"correct", and it found nothing. A third round attacked what the second round
changed, and a fourth attacked what the third changed — finding that the third
round's own fix had introduced two ways to make a valid file unopenable.

| bug | severity | found by |
|---|---|---|
| `Free` overwrote pages the last checkpoint still referenced | data loss | crash tests, first draft |
| `Open` trusted a meta page that existed only in the cache | data loss | review, round 1 |
| a failed `Sync` did not poison, so the next checkpoint committed lost pages | data loss | review, round 1 |
| page ids could wrap past 2³² into the meta page | data loss | review, round 1 |
| a root that was also a free-list page was accepted, and later handed out | corruption | review, round 1 |
| a crash during `Create` left a file that could never be opened | unrecoverable | review, round 1 |
| `Verify` never compared live state with the durable free list | blind spot | review, round 1 |
| growth trusted the file size the cache reported | corruption | **the fuzzer, while testing another fix** |
| the directory was fsynced only when `Open` created the file | data loss | review, round 2 |
| running out of page ids reported "an fsync failed" and hid the cause | wrong error | review, round 2 |
| the directory fsync followed the path's text, not its symlink | data loss | review, round 3 |
| that fix built the resolved path as one string, which fails past `PATH_MAX` | unopenable | review, round 4 |
| that fix also tidied away `..` before following symlinks | unopenable | review, round 4 |
| a failed `Allocate` that had grown the file left the store reporting the bigger size | wrong state | fault-injection tests |
| a failed `Write` still marked the store as needing a checkpoint | wrong state | fault-injection tests |

**How strong are the tests?** A test suite can pass and still miss bugs. Two
measures say how much it would really catch.

*Coverage* asks which lines run during the tests. It is the weaker measure: a
line can run without any test checking its result.

*Mutation testing* is the stronger one. A script breaks the code on purpose —
flips a `<` to `<=`, switches off an `if`, makes an error return `nil`, deletes
a line that updates state — one change at a time, 563 changes in all. For each
broken copy it runs the whole suite. If no test fails, that break "survived",
which means the tests would not have noticed that bug.

Every fix above was also broken on purpose by hand, and all 28 were caught. That
number turned out to be flattering: those were the exact spots I had just fixed.
The full sweep told a different story:

```
                         before hardening    after hardening
coverage, storage code   79.7%               93.5%
mutation score           68.9%               93.1%
breaks nobody caught     174                 39
tests                    181                 238
```

The 174 surviving breaks pointed straight at what was missing, and that drove a
round of new tests:

- **Hostile files.** 81 ways of damaging a real store's bytes on disk, each of
  which `Open` must reject with the right error *and without changing the file*,
  plus a fuzzer that fed `Open` random bytes 20.7 million times.
- **Fault injection.** A fake file that fails the Nth write, read, sync or size
  call, or tears a write halfway. It does this at 251 separate points inside
  every operation, and after each one checks that the store either stayed
  exactly as it was or poisoned itself, and that the file still reopens.
- **An independent oracle.** A second crash fuzzer that reads the bytes on the
  simulated disk with its *own* decoder, instead of trusting the store's.
- **Each safety check on its own.** `Open` checks a file twice: once with
  `checkMeta` and `checkFreeSet`, once with `verifyLive`. Break either and the
  other still catches it, so the sweep could never test them separately. Now
  each one is also tested directly.
- **A real `kill -9`** as an ordinary test, described above.

The sweep also caught **weak tests I had written**. Six symlink tests passed if
`Open` failed for *any* reason, not the right one. A `Discard` test passed only
because the test itself called `Close` afterwards. Both now check the exact
cause.

The 39 breaks still surviving were each checked by hand. None is an untested
gap. They fall into three groups:

```
17  no observable difference   e.g. capping at a limit with > or >= gives the same value
15  a second check catches it   two layers guard the same thing; each is tested alone
 7  needs a faked OS failure    e.g. closing a directory failing, which the OS
                                will not do on demand
```

In short: coverage says the code ran; mutation testing says the tests would
notice if it were wrong. The second number went from 69% to 93%.

**How the real ones do it.** SQLite's header is page 1, with a free list of trunk
pages that each list leaf pages. BoltDB keeps two alternating meta pages chosen by
transaction id and checksum, writes its free list to a fresh page on every commit,
and holds freed pages as pending until no reader can still see them. LMDB tracks
free pages in a B-Tree of its own. Postgres keeps its checkpoint location in
`pg_control`.

**Known limits**, each deliberate:

- A single meta page relies on a sector-sized write being atomic. Since `0x13` the
  meta page carries a checksum, so a damaged first sector is caught, but with one
  meta page the store then refuses to open; two alternating meta pages would let
  it fall back.
- A database path whose *final* component is a symlink with a relative target
  cannot be opened if that target, joined to the link's directory, is longer than
  `PATH_MAX` (1024 bytes on macOS). Resolving it without building that string
  needs `openat`, which Go's standard library does not expose on macOS.
- A full disk with an empty free list cannot checkpoint, because the new free list
  needs a page nothing durable references.
- A directory fsync is treated as done when the filesystem says it cannot do one
  at all (`EINVAL`, `ENOTSUP`), as SQLite does; on those filesystems a new file's
  name is only as durable as the filesystem makes it. Every other error fails.
- There is no file lock, so two processes can open the same store; that belongs
  with concurrency in `0x0C`. Windows is not supported.
- A checkpoint can occasionally write one empty trailing free-list page; it is
  valid, and recycled at the next checkpoint.
- Nothing is thread-safe yet (`0x0C`). The B+Tree uses this store from `0x0B`,
  through the buffer pool.

Run it: `make demo-pagestore`.

### `0x0B` Buffer pool

`0x0A` can hand out pages and find the root after a restart. But every read
still goes to the file. A **buffer pool** is a fixed set of page-sized slots in
memory, called **frames**, that keeps recently used pages close. This step builds
one in `internal/bufpool`, and then moves the B+Tree onto disk for real:
`internal/disktree` stores every node in a page and reaches it through the pool.

In short: the pool decides which pages stay in memory; the tree no longer knows
or cares whether a node came from memory or from the file.

**What the pool holds.** A *page table* maps a page id to the frame that holds
it. Each frame has a *pin count* (how many callers are using it right now) and a
*dirty* flag (it changed since it was read).

```
page table              frames (one 4 KB buffer each, allocated once)
  page 7  -> frame 2      frame 0  page 12  pins 0  clean
  page 12 -> frame 0      frame 1  (free)
  page 31 -> frame 3      frame 2  page 7   pins 2  dirty
                          frame 3  page 31  pins 0  clean
```

`Fetch(id)` pins a page, reading it from the file only on a miss. `Unpin(f, dirty)`
gives it back. A pinned frame is never evicted; if every frame is pinned, `Fetch`
fails with `ErrNoFreeFrame`. `Frame.Page()` is the live buffer, so two callers
that pin the same page see each other's changes.

**When does a changed page reach the file?** Two modes. *Write-through* writes a
page every time it is unpinned dirty. *Write-back* waits until the page is evicted
or flushed. Inserting 20,000 keys in random order into a disk tree through a
16-frame pool:

```
mode           page writes   per insert
write-back     12,517        0.63
write-through  20,255        1.01
```

**Choosing a victim.** When the pool is full, a *replacer* picks the frame to
reuse. Each of the three is tested with exact eviction orders:

- **LRU** evicts the page unused for longest.
- **Clock** gives each frame one bit, set on use. A hand sweeps the frames; a
  set bit is cleared and skipped (a "second chance"), a clear bit is the victim.
  Nearly LRU, with less bookkeeping.
- **LRU-K** (K = 2) ranks a page by its K-th most recent use. A page used fewer
  than K times counts as infinitely old, so it goes first, oldest first. Each
  frame keeps K timestamps, so `New` refuses a K above 64 (`MaxK`).

**Sequential flooding** is why LRU-K exists. A 64-frame pool over a real file;
48 hot pages are read again and again; a scan reads 1,000 cold pages once each:

```
scan 1,000 pages, then read the hot set (3 rounds)
policy  hot hits    hot      all accesses
LRU     0/144       0.0%     0.0%
Clock   0/144       0.0%     0.0%
LRU-K   144/144     100.0%   4.6%

one cold page, one hot page, ... (2,000 pairs)
LRU     16/2000     0.8%     0.4%
Clock   32/2000     1.6%     0.8%
LRU-K   2000/2000   100.0%   50.0%
```

LRU treats the scan's pages as the most valuable, because they are the newest.
LRU-K sees that each was used once, so scan pages evict each other and the hot
set stays. `TestASequentialScanWipesTheHotSetUnderLRUButNotUnderLRUK` asserts it.

How the real ones do it: Postgres uses clock-sweep with a small use counter per
buffer, and gives a big sequential scan its own small *ring* of buffers so it
cannot flood the rest. InnoDB inserts new pages in the middle of its LRU list, and
only promotes them if they are touched again after a delay. SQLite keeps a plain
LRU cache per connection.

**The B+Tree on disk.** `disktree` is a B+Tree whose nodes are `nodepage` pages.
Reads pin one frame at a time; a split pins every page it changes at once, up to
`2 x height + 1` frames (`disktree.MinFrames`). Every pin is released on every
path; tests check that no frame is left pinned after any operation, even with a
failing disk. An iterator holds no pin between `Next` calls: it copies one
leaf's keys, and to refill it walks down from the root to the last key it
returned, so a scan keeps working while the tree changes under it.

**The root never moves.** When the root splits, its contents are copied into
two new pages and the root page becomes their parent. Its page id stays the
same, so the id is stored once, in the meta page, forever. SQLite does the same.
In the demo, 50,000 random inserts take the tree from height 1 to 3; the root
split twice and was page 1 throughout.

```
before                       after
page 1: [a b c d e]          page 1: [c]  ->  page 9, page 10
                             page 9: [a b]    page 10: [c d e]
```

**Splits go by bytes, not by count.** Keys have different lengths, so a node
splits where the bytes balance. Keys are limited to 1,000 bytes (`MaxKeySize`),
which guarantees at least four entries per node. When two split points balance
equally well, the first one wins, so the page that stays keeps the smaller half.
Inserted in order, 400 eight-byte keys need 3 leaves and 2 levels; 400 keys of
1,000 bytes need 199 leaves and 6 levels.

**Delete never merges.** A delete removes the key from its leaf and stops. A leaf
may end up nearly empty, or completely empty, and the tree is still valid. After
deleting 90% of 50,000 keys, the tree still has all 288 leaves; they went from 77%
full to 8% full. Merging would make a delete change a leaf, its sibling and their
parent at once. In `0x0D`, where readers and writers share the tree, that would
mean holding more locks at once, and a scan could land on a page that a merge
just removed. Without merges, a delete touches one leaf, and a page that was part
of the tree stays part of it. Postgres's B-Tree never merges either; it removes a
page only once it is completely empty, during `VACUUM`.

**A split is all or nothing.** A split runs inside one mini-transaction (see
`0x0C`): it pins and write-latches every page it will change, and allocates
every new page, before it changes any of them. If a read, a write or an
allocation fails on the way, the mini-transaction puts every page back and
frees the new pages, so the tree is exactly as it was.

**Bytes from disk are checked before use.** The pool clears a frame's *verified*
mark whenever it reads the page from the file. The tree runs `Validate` on a
node the first time it sees it after that, so a cache hit costs nothing extra.
A child must sit exactly one level below its parent, which makes a cycle of
child pointers impossible. A split reads the parent again just before changing
it; if that copy no longer points at the child the split came from (an older
copy came back from the file, say), the split stops with `ErrCorrupt`. A scan's
keys must strictly increase, and a leaf chain that loops back stops with
`ErrCorrupt`. A fuzzer damages one page of a real tree and checks that nothing
panics and no pin is left behind.

`nodepage` gained `InsertLeaf`, `InsertInternal`, `Remove`, `SetRow` and
`SetChild`. `Remove` closes the gap at once, so freed bytes are reusable straight
away, as in Postgres; SQLite keeps a list of free blocks in the page instead.

**How strong are the tests?** Statement coverage is 99.7% for `bufpool`, 97.5%
for `disktree` and 96.9% for `nodepage`. The model tests run random puts,
deletes, gets and scans against a Go map through an 8-frame pool; one run made
129,107 evictions. Of eighteen bugs planted by hand, seventeen made a test fail
(one only by hanging; scans now fail at once on a key that does not increase).
The last, write-through not retrying a failed write, now has its own test. A
review then made 288 small automatic changes (*mutants*), one at a time: 211 made
a test fail, and 41 of the rest were real gaps that now each have a test. Four
fuzzers ran 60 seconds each and found nothing: 898,627 runs of tree operations
against a map, 53,251 on a tree with one damaged page, 45,885 of the pool
against a model, 27,399 of node edits.

**Known limits**, each deliberate:

- The tree overwrites pages in place, so the file is whole only after a clean
  `FlushAll` and checkpoint; a crash in between can leave it part old and part
  new. The write-ahead log in `0x14` fixes that. In memory the tree is never
  left half split, and a `Put` that fails is rolled back by its mini-transaction.
- Pages emptied by deletes are never given back to the store.
- Leaves split in half even when keys arrive in order, so an in-order load leaves
  them about half full. Postgres and SQLite both have a special case for this.
- Separators are full copies of keys; shortening them would fit more per page.
- LRU-K forgets a page's history when the page is evicted. The original design
  keeps it for a while longer.

Run it: `make demo-bufpool`.

### `0x0C` Concurrency — locks and the race detector

Up to `0x0B`, one goroutine did everything. Now many goroutines can share the
buffer pool, the page store and the disk B+Tree at once. A new package,
`internal/latch`, takes several locks without deadlocking, and the pool gains
**mini-transactions**: several page changes that all happen or none do.

In short: short-lived *latches* guard bytes in memory, every lock is taken in one
global order so no deadlock can form, the page table is split into stripes, and a
B+Tree split is one all-or-nothing mini-transaction.

**Latches and locks.** Databases use two words for two jobs.

- A **latch** guards bytes in memory for a moment, such as one page while it is
  read or changed. It is held for microseconds and always taken in a fixed order,
  so it needs no deadlock detector. Each frame has one `sync.RWMutex` (many
  readers or one writer), reached only through the pool (`pool.RLatch(f)`,
  `pool.WLatch(f)`) or a mini-transaction, so `0x14` can hook the write latch.
- A **lock** guards a logical thing, such as a row, for a whole transaction. It
  can be held for seconds, deadlocks are normal, and a detector breaks them.
  Locks arrive in `0x18`.

Postgres calls its latches LWLocks and its locks heavyweight locks; InnoDB has
rw-latches and record locks.

**Lock granularity.** A lock can cover a lot or a little. Coarse is simple and
takes few locks. Fine lets more goroutines work at once, but takes more locks and
gives more chances to deadlock.

```
level     guards              in ScuteDB now                          later
database  the whole file      nothing yet                             a db gate for DDL (0x15)
table     one tree or table   Tree.mu: readers share, writers alone   table mutex (0x10), crabbing (0x0D)
page      one 4 KB frame      the frame latch, via pool or MTR        heap page latches (0x0F)
row       one row or key      nothing yet                             the lock manager (0x18)
```

**Deadlock and lock order.** Goroutine A holds lock 1 and waits for lock 2;
goroutine B holds lock 2 and waits for lock 1. Neither can move: a **deadlock**.
`make demo-latch` builds exactly this with `latch.Mutex`, a mutex that can give
up when a channel closes, so a watchdog can break what a `sync.Mutex` would keep
forever:

```
after 500ms neither has finished: each waits for the lock the other holds.
A gave up and let go of its first lock
B gave up and let go of its first lock
```

A cycle of waits needs someone to take locks against the order. If everyone
takes locks in one agreed order, no cycle can form. `latch.LockInOrder` sorts a
set of locks by id first: with A listing (1, 2) and B listing (2, 1), DEMO_ORDERED
with no deadlock. ScuteDB's **global lock order**, which every step follows:

```
db gate
 -> catalog / table mutex
 -> tree latches (top-down, left to right)
 -> heap mutex
 -> heap page latches (one at a time, or by ascending page id)
 -> pool stripe
 -> pagestore mutex
 -> WAL mutex
```

Never enter a tree while holding a heap latch, or the reverse. Never wait in the
lock manager while holding any latch, pin or mutex: lock first, then latch, read,
and check again. Inside the pool, a stripe comes before the replacer mutex, and
no pool lock is held while a page is read or written or while waiting for a latch.

**Striping.** With one mutex around the page table, every `Fetch` waits in one
queue. **Lock striping** splits the table into N small maps, each with its own
lock, chosen by a hash of the page id (multiply by `0x9E3779B97F4A7C15`, keep the
top bits). Two goroutines that want different pages usually take different
locks. Each stripe is padded to its own 64-byte cache line, so two stripes never
share one (*false sharing* would make CPUs fight over a line neither needs).
`make demo-latch`, 10-CPU laptop, best of three, millions of operations a second:

```
DEMO_TABLE
```

The page table alone gains DEMO_GAIN. The whole pool barely moves: every `Fetch`
and `Unpin` also takes the one replacer mutex (LRU order and pin counts), so
striping only moved the queue there. Postgres splits its buffer table into 128
partitions too, then avoids a global replacer with clock-sweep and an atomic pin
count in each buffer header.

**How the pool stays right.** A frame is `free`, `loading`, `ready` or `in
transit`.

- A page being read is in the page table, marked *loading*. A second `Fetch`
  waits for that one read, so nobody sees a half-loaded frame.
- A dirty victim stays in the page table, marked *in transit*, until its write
  finishes. A `Fetch` of it waits, then reads the new bytes; if the page left the
  table first, that `Fetch` would read the old bytes from the file.
- `Fetch` never waits for a free frame. If every frame is pinned or in transit,
  it returns `ErrNoFreeFrame` at once.
- `Flush` holds the page's read latch while it copies and writes it, and clears
  *dirty* under that same latch, so no change slips in between.
- An evictor that picked a victim checks again under the stripe lock, because a
  reader may have pinned it a moment before.

Each rule has a test that blocks a fake disk on a channel and watches the pool
through a hook, with no sleeps.

**Mini-transactions.** A split changes up to `2 x height + 1` pages: each node on
the way up, a new right sibling for each, and two new pages when the root splits.
Any subset of those changes is a broken tree, so a split is one
**mini-transaction** (*MTR*), the idea InnoDB calls `mtr`:

```go
m := pool.Begin()
f, err := m.Fetch(id)    // pin; m.NewPage(kind) pins a new page
err = m.WLatch(f)        // write latch, plus a copy of the page: the before-image
...                      // change f.Page()
err = m.Commit()         // mark changed pages dirty, unlatch, unpin
err = m.Abort()          // or: put every before-image back, free the new pages
```

`m.Release(f)` lets go of a page early, but refuses one this MTR changed.
`m.Free(id)` frees at commit. `m.SetUndo(txn, prevLSN, payload)` keeps an undo
record for `0x15`. `m.TakeLock(l)` takes a coarser lock, such as a tree's mutex,
once per MTR and keeps it until `Commit` or `Abort`, which let go of it only
after every latch and pin. The lock must be a non-nil pointer such as `&mu`,
so the MTR can tell locks apart with `==`; anything else gets `ErrBadLock`. `Put`, `Delete` and `Create` make their own MTR;
`PutMTR`, `DeleteMTR` and `CreateMTR` take the caller's, so later steps keep
these signatures. A split plans with one read latch at a time, write-latches
every page it will change top-down, allocates its new pages, and only then
writes. Any failed read, write or allocation aborts it and leaves the tree
exactly as it was; a test cuts a split short at every disk call it makes (2, 2,
4 and 7 calls in four kinds of split). This replaces `0x0B`'s "finish it at the
next change". The price: a writer needs `disktree.MinFrames(height)` =
`2 x height + 1` free frames.

In `0x14`, `Commit` will append **one** log record (the undo payload, a full page
image or byte diff per changed page, the allocations) and set each page's LSN
before it unlatches. Recovery replays whole MTRs, so no crash leaves half a split.

**The tree and the store.** Each tree has one `sync.RWMutex`: `Get`, `Validate`
and scan refills share it; `Put` and `Delete` hold it alone until their MTR
commits. `PutMTR`, `DeleteMTR` and `CreateMTR` give it to the caller's MTR with
`m.TakeLock`, so it stays taken until that MTR commits or aborts, even across
several calls. It must: the MTR keeps its write latches between calls, so if the
lock were let go after each call, a `Get` could take the lock, wait for one of
those latches, and leave the MTR's next call waiting for the lock forever. The
order stays tree lock first, page latches second. Two more rules follow: a tree
operation reads a page its MTR has only pinned under that page's read latch,
like any other page, and a goroutine with an open MTR must not touch that tree
outside it (`Get`, `Scan`, `Validate`, `Put`, `Delete` or a second MTR), which
would wait for the lock it holds. A scan holds no lock, latch or pin between
`Next` calls: it copies one leaf and finds its place again by its last key.
`0x0D` replaces the tree lock with latch crabbing. `pagestore` puts one mutex
around every method.

**What the race detector does and does not prove.** `go test -race` watches every
memory access and every lock while tests run. It reports two goroutines touching
the same memory, at least one writing, with nothing ordering them. Every test
passes under it, including a pool stress test (8 goroutines, pages holding a
pattern and a counter, MTR transfers that must keep a total) and two tree stress
tests: 8 writers on their own key ranges beside 4 readers running `Validate` and
scans, and 4 writers that change 2 or 3 keys in each MTR, then commit or abort,
beside 3 readers through a 20-frame pool. Each final tree must equal the
writers' models exactly.

It does **not** prove the code right. It sees only code that ran, in the orders
that happened. It never reports a deadlock; the opposite-order test needs its own
watchdog. And it misses races in logic: steps that each take a lock but should
have been one step. Two planted bugs show this. One let a dirty victim leave the
page table before its write finished; the other let `Put` share the tree lock.
Under `-race` both gave **zero** race reports, because every byte was still
touched under some latch. The stress tests caught them anyway: a page counter
behind by one ("163 after 164 increments: an update was lost") and a leaf chain
`Validate` rejected. A third plant, `pagestore.Allocate` without its mutex, is a
plain data race: 33 reports. The detector also costs time: `bufpool`'s tests take 5.0 s
plain and 45.4 s with `-race`, `disktree`'s 4.8 s and 58.5 s.

**How strong are the tests?** Statement coverage is 99.9% for `bufpool`, 100% for
`latch`, 97.3% for `disktree` and 98.3% for `pagestore`. Thirteen planted bugs were
each caught. A review round then made one-line changes to the code (mutants): 37 that
no test caught now have tests that catch them, and 24 more were shown to change
nothing a caller can see. The mini-transaction fuzzer, which checks random
`Fetch`/`WLatch`/`Commit`/`Abort` scripts against a model, ran 60,212 scripts in 30 s
with no failure.

**Known limits**, each deliberate:

- One lock per tree: writers to one tree go one at a time until `0x0D`, and an
  MTR that changes a tree keeps the whole tree to itself until it ends. An MTR
  that changes two trees takes their locks in the order it touches them, so
  callers must touch trees in one agreed order.
- The replacer mutex is global, so pool hits stop scaling past two goroutines.
- `pagestore` holds its mutex while it reads or writes the file.
- MTRs log nothing yet (`0x14`). The file is consistent only after a clean
  `FlushAll` and checkpoint.
- `Fetch` fails rather than waits when every frame is pinned, so a pool must be
  sized for its busiest moment.

Run it: `make demo-latch`.

### `0x0D` Latch crabbing

In `0x0C` each tree had one lock. Readers shared it; a writer had the whole tree
to itself. Now a tree can also run without that lock: each operation latches only
the pages it walks through, and lets go of them as it goes down.

In short: hold the parent until the child is latched, take write latches only
where a change can happen, start again carefully when a leaf is full, let scans
walk right along the leaves (nothing ever merges), and do one tree operation per
mini-transaction.

`CreateWith(pool, disktree.Options{Concurrency: disktree.Crabbing})` and
`OpenWith` turn it on; `Create` and `Open` still make a `Coarse` (`0x0C`) tree.

**Hand over hand.** A **latch** is a short lock on one page in memory (`0x0C`).
**Latch crabbing** (or *lock coupling*) moves down the tree like a crab: one claw
holds while the other reaches. A goroutine latches the child **before** it lets go
of the parent, so no split can slip in between and move its key elsewhere.

```
Get(k), height 3              held after the step
  R-latch root                 [root]
  R-latch child               [root, child]
  let go of root               [child]
  R-latch leaf                 [child, leaf]
  let go of child              [leaf]
  read k, let go of leaf       []
```

**Optimistic, then pessimistic.** Most inserts fit in their leaf, so `Put` first
takes cheap read latches down and a write latch only on the leaf (level 0). A leaf
root gets the write latch at once. `sync.RWMutex` cannot turn a read latch into a
write latch, so after taking any latch the code checks the page's kind and level
again: the root can stop being a leaf while a `Put` waits for it.

```
optimistic Put(k)                       pessimistic Put(k)  (only if the leaf was full)
  R root                                  W root      safe? let go of everything above
  R level 1, let go of root               W level 1   safe? let go of the root
  W leaf, let go of level 1               W leaf      safe? insert, done
  fits? insert, commit, done              full: split with the latches held, all its
  full? let go, start again  -------->    pages (old and new) in ONE mini-transaction
```

A node is **safe** when a change below it cannot make it split:

```
node      safe when                                  why
leaf      the new entry fits (or the key is there)   then the leaf itself will not split
internal  FreeSpace >= 1008 bytes                    a child split pushes up one separator,
(root     = EntrySize(MaxKeySize)                    and it can be as long as the longest
too)      = 4 slot + 1000 key + 4 child id           key allowed
```

A parent with 600 free bytes looks roomy for a 20-byte key, but a leaf split may
push up a 1000-byte separator. `Delete` is optimistic only: nothing merges.

**Scans move right.** A scan holds no latch or pin between `Next` calls (C3). To
refill, it latches the leaf it read last, takes keys greater than its last key, and
follows the leaf's next pointer, one leaf latch at a time. This is the B-link
**move right** idea. It is safe here because of **no merges**: a split keeps the
lower half in place and moves the upper half to a **new right sibling**, so every
key above the last one is in this leaf or to its right; data changes never free a
page, so the remembered page id still names this tree's leaf; only the root
changes kind, and if the remembered page is no longer a leaf, the scan descends
again from the root by its last key. With merges, keys could move **left**, past
the scan. A crabbing scan ends only when a refill finds nothing new, so it also
sees keys added after the last leaf it read; a coarse scan stops at the last leaf.

**No deadlock.** Latches are always taken top-down, and leaves left to right; a
scan holds one leaf at a time. A test records every latch of 4,000 mixed
operations (33,830 latches) and fails if one is taken at or above a level already
held, or with nothing held unless it is the root (or a leaf, for a scan).

**One tree operation per mini-transaction.** A mini-transaction (MTR, `0x0C`)
keeps its write latches until `Commit`, so a second `PutMTR` in the same MTR would
start at the root while holding the first one's leaf: a latch taken bottom-up.
One reader closes the cycle:

```
MTR m:   PutMTR(k1)   leaf A write-latched until Commit
Get(k0): read-latches the root, waits for leaf A
MTR m:   PutMTR(k2)   a split needs W root, waits for the Get  -> deadlock
```

So in crabbing mode `PutMTR` and `DeleteMTR` first ask the MTR how many pages it
latches (`MTR.Latches()`, new in `bufpool`) and, if any, refuse with
`ErrMTRHoldsLatches` before touching a page. That also covers latches the caller
took itself (rule C4: never enter a tree holding other latches). Pages the caller
only **pinned** (`m.Fetch`, no latch) are fine: when the tree latched such a page
and lets go of it unchanged (a full leaf before the restart, a delete that found
nothing), the new `MTR.Unlatch` hands back only the latch, and the caller keeps its
pin and its frame. `Coarse` still allows many calls per MTR: its MTR holds the tree
lock until `Commit`.

**Sizing the pool.** `Fetch` never waits for a free frame (`ErrNoFreeFrame`,
`0x0C`), so the pool must cover everything pinned at one moment. A `Get`, a scan
refill, `Validate` or an optimistic `Put`/`Delete` pins at most 2 frames (parent
and child during the hand-over). A pessimistic `Put` on a tree of height h pins at
most `MinFrames(h)` = 2h+1: h latched pages on the path plus h+1 new pages when the
split reaches the root. So:

```
frames >= writers x (2h + 1) + readers x 2   (+ pages the callers' MTRs pinned)
```

It is a safe bound, not a tight one (two writers that both keep the root take
turns). The `0x0C` stress rule, goroutines x (h + 3), is too small for crabbing
once h > 2. A test runs every operation but a split through exactly 2 frames on a
height-3 tree, and shows a `Get` through 1 frame and a leaf split through 2 fail
with `ErrNoFreeFrame`. The stress tests size their pools by the rule and check the
final height: 8 writers and 4 readers up to height 5 get 96 frames.

**What real engines go further with.** Lehman and Yao's **B-link tree** (1981)
gives **every** node a right-link and a **high key** (the largest key it may hold).
A reader whose key is above a node's high key knows the node split under it and
follows the right-link, so it needs no coupling. ScuteDB has right-links only on
leaves and no high keys: scans can move right, but a point lookup cannot tell its
key moved away, so descents must couple.

- **Postgres** (`nbtree`) is a Lehman–Yao tree. It holds one page lock at a time
  while descending and moves right when a split got there first. It never merges
  half-full pages; VACUUM deletes only empty ones, in two careful stages.
- **InnoDB** has one rw-latch per index plus a latch per page. A change that may
  split takes the index latch in **SX** mode (MySQL 5.7+): readers still pass, one
  structure change at a time (before 5.7, **X**, like our `Coarse` writer). Its
  mini-transactions also keep page latches until commit, and it merges pages.
- **SQLite** lets one writer change a file at a time, so its B-tree needs no
  crabbing; in WAL mode readers keep reading a snapshot meanwhile.

**Benchmark.** `make demo-crabbing` on this 10-CPU laptop (Apple M1 Pro), shared
with other jobs (load average 4 to 5 during the run). Thousands of operations per
second, best of 3, a fresh tree of 100,000 8-byte keys (height 3), 400,000
operations per cell, a pool big enough that nothing is evicted:

```
              read-heavy (95% Get)            write-heavy (80% Put)
goroutines    coarse  crabbing  ratio         coarse  crabbing  ratio    pool only
1               1883      1684  0.89x            765       779  1.02x         8161
2               1491      1499  1.01x            631       939  1.49x         1738
4                970       804  0.83x            586       560  0.96x          946
8                801       620  0.77x            676       426  0.63x          748
```

The honest result: crabbing wins only with two writers (1.49x; an earlier run at
load average 17 gave 1.36x), costs a little alone (a latch per level instead of one
lock), and **loses** from 4 goroutines on. The last column says why: the pool
alone, doing the 3 `Fetch`+`Unpin` pairs one `Get` costs, falls from 8.2 to 0.75
million a second once goroutines share its one mutex (`0x0C`). Removing the tree
lock moved the queue into the pool; Postgres avoids it with an atomic pin count per
buffer and a clock sweep. `go test -bench CoarseVsCrabbing` gives the same shape
(write-heavy, 2 goroutines: 2,153 ns per op coarse, 1,397 crabbing).

**How strong are the tests?** 51 existing `disktree` tests and both fuzz targets
run in **both** modes; tests of the coarse split's re-read checks, of several tree
calls in one MTR, or of write-through pools stay coarse-only. 34 new tests, among
them: 8 writers putting 4,800 keys into shared leaves while 4 readers run `Get`s
and scans that check every key written before they started; a deadlock watchdog
(12 goroutines, 18,000 mixed operations); a second `PutMTR` or `DeleteMTR` refused
while a `Get`, `Validate` or scan is parked on the MTR's leaf; a `PutMTR` whose
caller only pinned the full leaf, checked at the restart while a `Get` reads that
leaf. Hooks, never sleeps, force the interleavings.

The package takes 9 s (`go test -cover`, measured at load average above 20);
coverage 97.0%, `bufpool` 99.9%. 32 planted bugs, all caught. The first 13: parent
let go before the child is latched; the safe rule at `> 1008`, or sized by the new
key; ancestors never let go; no kind re-check on the root; a level check of `>`
instead of `!=`; a scan trusting its old page, or stopping at the last leaf; a read
latch where a write latch belongs; no self-loop guard; the leaf kept latched into
the pessimistic pass; `Validate` without the root latch; crabbing allowed on a
write-through pool. The review added 19 more, among them: the caller's pinned leaf
kept write-latched into the restart (the original bug); no refusal of a second
`PutMTR` or `DeleteMTR`; `Unlatch` that keeps the latch or lets go of a changed
page; a caller's pin dropped; the root kept after it split; a refill that forgets
or misplaces its last leaf; a split plan that climbs past its path and panics.

**Known limits:**

- Crabbing refuses a write-through pool (`ErrBadOptions`). A write-through `Unpin`
  writes the page under its read latch, and crabbing unpins a parent while it holds
  a child: a latch taken bottom-up.
- One tree operation per MTR in crabbing mode (`ErrMTRHoldsLatches`). Changing
  several keys of one tree atomically needs a `Coarse` tree for now.
- Every operation passes the root latch, and the pool has one replacer mutex.
- `Validate` in crabbing mode holds the root's read latch for its whole walk, so
  every split waits for it (a pessimistic pass starts with a write latch on the
  root).
- A scan is not a snapshot. It sees keys added ahead of it and misses keys added
  behind it.

Run it: `make demo-crabbing`.

### Phase B in one paragraph

Five steps moved the tree from memory onto disk and made it safe to share.
`nodepage` gives a tree node a byte layout that fits one 4 KB page. `pagestore`
owns the file: page 0 says where the root is, freed pages go on a free list,
and a checkpoint is the moment everything is forced onto the disk. `bufpool`
keeps a few pages in memory so the tree does not go to the file for every
read, and picks which page to throw out when it is full. `0x0C` makes the pool
and the tree safe for many goroutines: a latch (a short lock) on every page,
one agreed lock order, and mini-transactions that change several pages all or
nothing. `0x0D` adds latch crabbing, where each operation latches only the
pages it walks through.

**In short:** the index now lives in a file, survives a restart, and can be
used by many goroutines at once.

What is still missing: the tree stores plain bytes. Nothing says what a row
is, what its columns are, or which tables exist. Phase C adds that.

### Known gaps at the end of Phase B

Deliberate, each one is a later step:

- ~~The tree stores bytes; nothing knows what a row or a table is~~ → fixed in `0x0E` (rows, schema, catalog)
- ~~Rows have no home on disk and no address~~ → fixed in `0x0F` (heap file, RowIDs)
- ~~Nothing ties an index to the rows it points at~~ → fixed in `0x10` (tables)
- The file is only whole after a clean checkpoint or close → `0x14` (write-ahead log)
- A torn page is not detected: the header holds no checksum → `0x13`
- Latch crabbing loses from 4 goroutines on, because every page fetch still takes the pool's one lock → not planned yet

---

## Phase C — A real data store

### `0x0E` Records, schema, and types

Until now a page stored keys and row ids. This step defines what a **row** is: a
list of typed values turned into bytes. It also adds the **catalog**, the list of
tables that says what each row's bytes mean.

In short: a row is a small header, a null bitmap, a fixed area where every number
has a fixed seat, and a tail of strings. Every row says which schema version
wrote it, so old rows still read correctly after `ADD COLUMN` and `DROP COLUMN`.

**Five types.** `int64`, `float64`, `bool`, `text`, `bytes`. A `record.Value` holds
one of them, or a NULL of one of them. A **schema** is a version number plus a
list of columns. Each column has an id, a name, a type, NULL or NOT NULL, and an
optional default.

**The row, byte by byte.** `users(id int64 NOT NULL, name text, age int64,
score float64, active bool NOT NULL, avatar bytes)` holding
`(42, "suhail", NULL, 9.1, true, x'cafe')` is 42 bytes. Real output of
`make demo-record`:

```
bytes 0..1    0001               schema version
bytes 2..3    0006               column count
byte  4       04                 null bitmap ..N...--  (age is NULL)
bytes 5..12   000000000000002a   id = 42
bytes 13..20  0000000000000000   age = NULL  (seat kept, zeroed)
bytes 21..28  4022333333333333   score = 9.1
byte  29      01                 active = true
bytes 30..31  0006               name ends at var byte 6
bytes 32..33  0008               avatar ends at var byte 8
bytes 34..39  73756861696c       name = "suhail"
bytes 40..41  cafe               avatar = x'cafe'
```

The rule that matters: **every fixed-width column always keeps its seat**, even
when it is NULL. So `score` is at byte 21 in every row of this schema, whatever
the strings hold. Strings live at the end, and each one has a 2-byte **end
offset**, so string *k* is the bytes between end *k-1* and end *k*.

`0x04` made a NULL cost zero bytes. Here a NULL `int64` costs 8 zero bytes. That
is a trade: a few bytes for a column whose position never moves. An empty string
and a NULL are still different: in the demo the two rows are both 36 bytes and
differ in exactly 1 byte, the bitmap.

`record.Field(resolve, schema, row, i)` reads one column and never touches the
bytes of any other column. A test breaks one string's end offset and shows
`Field` still reads every column that does not depend on it, while a full
`Decode` reports the damage. Measured with `go test -bench` on an Apple M1 Pro,
on a 64-column row: `Decode` of all 64 columns takes 826 ns; `Field` takes
100 ns for column 0, 100 ns for column 62, and 134 ns for column 63 (bytes,
which are copied out). Encoding the 42-byte row above takes 51 ns and one
allocation; decoding it takes 93 ns.

**Schema evolution.** Every row starts with the schema version that wrote it.
`Decode` asks a **resolver** (a function from version to schema) for that old
schema, then matches columns **by id, never by position or name**:

- a column the row has and the target has: read it from the row;
- a column added later: use its default, or NULL;
- a column dropped since: skip its bytes.

Column ids are never reused. Real demo output after `ADD country DEFAULT 'IN'`,
`DROP age`, `ADD age text`:

```
v1  id#1 name#2 age#3 score#4 active#5 avatar#6
v4  id#1 name#2 score#4 active#5 avatar#6 country#7 age#8

the version-1 row (7, "asha", 31, 8.5, false, NULL) read as v4:
  country  #7  "IN"   not in the row: default
  age      #8  NULL   not in the row: NULL
```

The old `age` (31) is still in that row's bytes, but no column has id 3 any
more, so it is skipped. The new `age` is a different column. Reading the row
costs no rewrite: the old row is 38 bytes and stays 38 bytes until it is written
again (36 bytes at v4).

**Keys that sort as plain bytes.** An index compares keys with `bytes.Compare`
and knows nothing about types. `record.EncodeKey(types, values)` makes that
work for a tuple of columns:

```
NULL           00                       sorts before every value
int64 / float  01 + 8 order-preserving bytes (sign bit flipped, from 0x03)
bool           01 00 or 01 01
text / bytes   01 + bytes with 00 written as 00 ff, then 00 00 at the end
```

The end marker is what makes tuples work. Gluing the raw values together sorts
`("ab", 1)` before `("a", 9)`, which is wrong. With the marker, `"a"` ends in
`00 00`, which is smaller than any next character, so `("a", 9)` comes first.
No key is a prefix of another key, so `0x10` can append a 6-byte RowID and the
order still holds (a test checks this).

**The catalog.** `internal/catalog` holds every `TableDef`: id, name, the full
list of schema versions, the primary key, the indexes (each with `Unique` and
`Kind`, `BTree` or `Bitmap`), the heap's first page, each index's root page, and
`NextColumnID`. DDL: `CreateTable`, `DropTable`, `AddColumn`, `DropColumn`,
`CreateIndex`, `DropIndex`, `Lookup`. Every table needs a NOT NULL primary key,
and it becomes a unique B-tree index named `primary` (MySQL names it `PRIMARY`).
The checks: names are 1 to 63 ASCII letters, digits or `_`, case-insensitive and
unique; no unknown or repeated columns; a NOT NULL column added later needs a
default; a column used by an index cannot be dropped; a bitmap index cannot be
unique; the primary index cannot be dropped. A refused DDL changes nothing.
Case folding is ASCII only: `USERS` finds `users`, but the Kelvin sign `K`
(U+212A) never finds `k`, so a look-alike name can never drop a real table.

`Encode` turns the whole catalog into bytes (`SCAT`, a format byte, then every
table). The empty catalog is 14 bytes; the demo's one-table catalog is 359.
`Decode` checks every rule above again, plus the history rules: versions go up;
an id keeps its name, type, NULL rule and default; a dropped id never comes
back; a NOT NULL column added after version 1 has a default; every primary key
column is in every version. Without the last two, bad bytes could make every
old row unreadable, or give every old row the same primary key. It rejects
anything else.

**How the real ones do it.**
- Postgres also gives each column a number that is never reused. Since version
  11, `ADD COLUMN ... DEFAULT` does not rewrite the table: old rows read the
  default from the catalog, like here. `DROP COLUMN` only marks the column
  dropped. A NULL takes no space, so Postgres caches column offsets only up to
  the first NULL or variable-length column.
- MySQL InnoDB puts a list of string lengths and a null bitmap before the
  values. Since 8.0.29 a row carries a version, so columns can be added and
  dropped instantly.
- SQLite starts each record with one small type code per column. Finding column
  *k* means adding up the sizes of the *k-1* before it. Columns are matched by
  position, which is why its `DROP COLUMN` rewrites the whole table.
- FoundationDB and CockroachDB encode strings in keys with the same `00 -> 00 ff`
  escape. Postgres and InnoDB instead call a compare function for each type.

**How it is tested.** Both packages have 100% statement coverage. A property
test checks 270,000 pairs of random tuples: byte order equals value order. A
model test runs 3,000 random steps against a plain Go map: 895 schema versions,
1,208 rows, 518,978 decode checks. A second model test runs 20,000 random DDL
operations against a small reference (2,229 accepted, 17,771 refused, each with
the expected error). Every cut-off of a valid catalog is rejected; of 2,520
single-byte changes to a 504-byte catalog, 1,963 are rejected and the other 557
decode to another valid catalog that re-encodes to exactly those bytes. Five fuzz
targets ran with `-parallel 2`: row decode 4.36M runs in 45 s, key decode 4.88M
in 45 s, row round trip 2.82M in 30 s, key order 3.36M in 30 s, catalog decode
6.82M in 60 s. Thirteen planted bugs were each caught. A later review planted 39
more that slipped past (a `>` turned into `>=`, a lock removed, a check
skipped); each now has a test that fails on it. A removed catalog lock shows up
as a DATA RACE in a test where every DDL method runs at once under `-race`.

**Known limits.**
- `Field` reads only its column's bytes, but finding them walks the schema's
  column types on every call. A real engine caches that walk.
- A row is at most 65,535 bytes and 1,600 columns (Postgres's limit). The heap
  in `0x0F` will cap rows lower, at what fits in a page.
- Text sorts by raw bytes: no collations, so `"Z"` sorts before `"a"`.
- In keys, `-0` equals `0`, and every NaN is equal and sorts after `+Inf`.
- Old schema versions are kept forever; nothing rewrites old rows yet.
- No `RENAME`, no type change, no NULL / NOT NULL change.
- The catalog is only bytes in memory here. `0x10` stores it in pages, and it is
  crash-safe only after a clean checkpoint until the log arrives in `0x14`.

Run it: `make demo-record`.

### `0x0F` Heap file and slotted pages

A table's rows need a home on disk. A **heap file** is that home: a chain of pages
that holds rows in no order at all ("heap" means an unsorted pile). Indexes, which
come next, will point into it. The new package is `internal/heap`. Its pages are
`page.KindHeap` pages reached through the buffer pool.

In short: each page keeps a slot directory at the front and the rows at the back; a
row's address (its **RowID**, page plus slot) never changes, even when the row grows
too big for its page and has to live somewhere else.

**The slotted page.** The slot directory grows forward from the header; row bytes
grow backward from the end of the page; the free gap sits in between.

```
0        16        24                                                       4096
| header | next    | slot 0 | slot 1 | slot 2 | -> free gap <- | row 2 | row 1 | row 0 |
| 16 B   | owner   |  8 bytes each            |                |  grows backward       |
```

- `next` (4 bytes) is the next page of the chain; 0 ends it. `owner` (4 bytes) is the
  first page of the heap, so a page from another heap is caught at once.
- A **slot** is 8 bytes: offset, capacity, length (2 bytes each), state, flags.
- Every row starts with a 28-byte **tuple header** `{xmin u64, xmax u64, prev RowID,
  head RowID}`. It is all zeros now. MVCC (`0x19`) fills it in with no format change.

Three rows, from `make demo-heap`. Header bytes 8..11 say free space runs from
`0x30` (48) to `0x0f85` (3973). Slot 0 says offset `0x0fd6`, capacity and length
`0x2a` (42 = 28 + 14), state 1 (live):

```
0010  00 00 00 00 00 00 00 01  0f d6 00 2a 00 2a 01 00  |...........*.*..|
0fe5  00 00 00 00 00 00 00 00  00 00 00 00 00 61 6c 69  |.............ali|
0ff5  63 65 3a 65 6e 67 69 6e  65 65 72                 |ce:engineer|
```

**Four slot states.**

```
state      what it holds                          can a new row take it?
free       nothing (offset, capacity 0)           yes, before any new slot
live       a row (or a moved row's copy)          no
tombstone  a deleted row, bytes kept              no, not until Reclaim
moved      a 6-byte pointer to the row's copy     no
```

`Delete` makes a tombstone and keeps every byte, so an undo (`0x15`) only flips the
state back. `Reclaim(rid)` turns it free. The layer above calls it when it is safe:
at once without transactions, after commit with them, by vacuum with MVCC. In the
demo, deleting bob leaves his 40 bytes in place; an insert then gets a new slot 3;
after `Reclaim`, the next insert reuses slot 1.

**Rows that grow: stable RowIDs.** `Update` always returns the original RowID.

1. The new value fits the slot's **capacity** (the bytes it owns): write in place. A
   shrink keeps the old capacity, so growing back, or an undo, never needs new space.
2. It fits the page: give the slot a bigger area. If the free bytes are scattered,
   **compact** first: slide every row to the page end. Bytes move; slot numbers never.
3. It does not fit: **move** it. The copy goes to another page and starts with a
   6-byte *origin* (its own RowID). The old slot keeps its capacity and becomes
   *moved*: its first 6 bytes point at the copy.

```
page 1, slot 0: moved  [00 00 00 02 00 01] --> page 2, slot 1: [00 00 00 01 00 00][tuple header][alice:xx...]
                        page 2, slot 1                          origin page 1, slot 0
```

A read follows at most one hop. A second move writes the new address into the
**original** slot and frees the old copy, so no chain of pointers builds up. In the
demo alice grows to 1506 bytes and moves to `{2 1}`, then to 3006 bytes and moves to
`{3 1}`; `{2 1}` is free again and a read takes one hop.

A move is **two mini-transactions** (MTRs, from `0x0C`). The first inserts the copy,
latching only its page. The second latches the original page (and the old copy's
page, lower page id first), checks the row is still the one it saw, and writes the
pointer. If a delete or another move got there first, the copy is removed and the
update starts again. Why not one MTR? The copy's page may have a lower id than the
row's page, and rule C4 lets us hold two heap pages only in ascending order.

**The free space map** (FSM) remembers, per page, how many bytes are free. It lives in
memory and is only a **hint**: an insert picks a page from it (newest page first),
write-latches the page, and checks again. If the page is full after all, the insert
corrects the hint and tries another page. It asks for room for the record plus one
new slot entry (8 bytes), so a page that refuses always drops below the ask and is
never picked twice for the same insert. The price: a page with a free slot but only
the bare record's room is skipped. A hint is written after the latch is let
go. `Open` rebuilds the map by walking the chain once: in the demo, three pages read,
and the rebuilt map equals the old one (70, 1616 and 888 free bytes).

Postgres keeps its FSM on disk, in a separate `_fsm` file: a small tree with one byte
per heap page (free space in 32-byte steps), so a big table opens without a scan.
ScuteDB does not build that; its map costs one read per page at open.

**Locks.** A heap mutex guards the chain: only one goroutine adds a page at a time,
and adding a page (allocate, link from the old last page, first insert) is one MTR.
Rule C4: heap mutex, then heap page latches, one at a time or by ascending page id.
`extend` refuses (`ErrLockOrder`) if its MTR still holds any page. Each FSM number is
an atomic counter, so writing a hint takes no lock at all. A reader of a moved row
latches both pages in ascending id order, so it never sees a half-done move.

**Scans** walk the chain and each page's slots in order. A moved row comes back under
its original RowID, at its original slot; copies are skipped. A scan keeps at most one
page of rows and holds no latch or pin between `Next` calls (rule C3). It resumes
after the last slot it read on the current page, then re-reads the `next` link, so
pages added during the scan are seen. A row that lives through the whole scan comes
back exactly once, even while other goroutines move it.

**API.** `Create`, `Open(pool, head)`, `Insert`, `Read`, `ReadTuple`, `Update`,
`Delete`, `Reclaim`, `Scan`, `Stats`, `Validate`, `FreeSpace`, `PageImage`. Each change
also has an MTR form (`CreateMTR`, `InsertMTR`, `UpdateMTR`, `DeleteMTR`,
`ReclaimMTR`) so `0x14` can log it and `0x15` can attach undo with `m.SetUndo`. A heap
change must start in an MTR that holds no page (`ErrMTRBusy`): one heap change per
MTR. `*Heap` satisfies `storage.Engine` in autocommit. Sizes are named constants:
`MaxRecordSize` = 4030, `TupleHeaderSize` = 28, `SlotSize` = 8, `MaxSlots` = 1024.

**How full is a page?** From the demo: 113 rows with an empty payload, 29 with
100-byte payloads, 3 with 1000-byte payloads (each row costs 8 + 28 bytes on top of
its payload). At most 509 slots fit physically, under the cap of 1024 that keeps
`page<<10 | slot` a valid bitmap key for `0x11`. A row over 4030 bytes gets
`ErrRecordTooLarge`.

**How others do it.**

- **Postgres** has the same slotted page (4-byte *line pointers*). A row's address is
  its `ctid` (block, offset). An UPDATE writes a new version, so the ctid changes and
  every index gets a new entry. **HOT** (heap-only tuples) avoids that when the new
  version fits on the same page and no indexed column changed: indexes keep pointing
  at the old line pointer, which leads to the new version. Big values go to
  **TOAST**: compressed, or cut into chunks in a side table. ScuteDB has no TOAST.
- **InnoDB** (MySQL) has no heap. Rows live inside the primary key B+Tree (a
  *clustered* index), and secondary indexes store the primary key, not an address.
  Rows move freely during page splits; a secondary lookup pays a second tree descent.
- **SQLite** stores each table as a B-tree keyed by rowid, with overflow pages for
  big rows.

**Tests.** 87 tests and 2 fuzz targets, 94.6% coverage, 1.5 s (12.0 s with `-race`):
page-level edits and 40 kinds of damaged page (13 of them just one step past a limit); a model test (12 seeds x 1500 random
operations against a map, 4-frame pool); RowIDs stable through 1200 random updates;
reopen after `FlushAll` and checkpoint, with the same FSM; every operation cut short
at each disk call it makes (it must leave the heap as it was); interleavings forced
by a hook (a delete or a rival move between the two MTRs of a move); and a `-race`
stress test: 6 writers, 2 scanners, a `Validate` loop, 60 rows that every scan must
return exactly once. Fuzzing ran clean for 45 s each: 2,192,695 page edits and
352,782 operation scripts. 14 planted bugs were each caught, among them a RowID
that changes on a move, an old copy left after a second move, a shrink that lowers
capacity, a delete that wipes a tombstone, a slot cap off by one, a stale FSM hint
never corrected, a page latch held while taking the heap mutex, and a scan that
stops at the old last page. A later mutation pass made 47 one-line changes to the
code (a `<` turned into `<=`, a check, a byte wipe or a hint update dropped); each one
now makes a named test fail.

**Known limits**, each deliberate:

- No TOAST: a row must fit in one page.
- The FSM is in memory: `Open` reads every page, and picking a page looks at every
  hint. A hint can be stale after an aborted MTR until that page is touched again.
- If a caller aborts the MTR that writes a move's pointer, the copy stays as an
  **orphan**: valid, counted in `Stats.Copies`, but unused. Vacuum (`0x19`) cleans it.
  An autocommit `Update` can leave one too, but only if both its pointer write and
  its cleanup fail (for example every frame pinned by others, a pool smaller than
  the sizing rule). The row still reads its old value and `Update` returns the error.
- Pages are never given back to the store (rule C2), and tombstones wait for
  `Reclaim`.
- Only rows that live through a whole scan are promised; a row inserted into an early
  free slot during the scan may be missed.
- Nothing is logged yet: the file is consistent only after a clean `FlushAll` and
  checkpoint (rule C10).

Run it: `make demo-heap`.

### `0x10` Unique indexes over real data

`0x0F` gave rows a home (the heap); `0x0D` gave us a B+Tree many goroutines can share.
This step joins them. A **table** is one heap plus one or more **indexes**: disk B+Trees
that map a key to a row's address. A **database** is one file holding every table and a
**catalog**, the list of tables and where each one lives. New packages: `internal/table`
and `internal/db`.

In short: an index entry is the key's bytes followed by the row's 6-byte RowID; a unique
index refuses a key, before anything is written, if any entry starts with it; one
function keeps every index in step with the heap; the catalog is a set of ordinary heap
rows behind a head page that never moves.

**An index entry, byte by byte** (rule C7). The key is `record.EncodeKey` of the index
columns (`0x0E`) with the RowID (page, then slot, big-endian) glued on the end; the
tree's value is the same RowID. From `make demo-index`, the `by_email` entry of
`bo@x.io` at RowID {2 1}:

```
01 | 62 6f 40 78 2e 69 6f | 00 00    | 00 00 00 02 00 01
^    b  o  @  x  .  i  o    end of     page 2      slot 1
present (00 = NULL)         the text
```

Why the RowID? Two rows may share a key value: two NULL phones now, two versions of one
row under MVCC (`0x19`, where old versions stay for old readers). Each gets its own entry,
and equal keys sort by RowID. Postgres 12+ does the same with the heap address.

**Uniqueness by a prefix probe.** Let P = `EncodeKey(values)`. The probe scans from P to
the first key after every key that starts with P (drop P's trailing `ff` bytes, add one
to the last byte) and stops at the first entry that does not start with P. Any entry
means "duplicate". A longer value cannot fool it: the encoding is *prefix-free* (`"ab"`
ends `00 00`, `"ab\x00"` ends `00 ff 00 00`), so an entry that starts with P holds exactly
P's values. A test checks `"ab"`, `"abc"`, `"ab\x00"`, `""` and the int64 extremes.

**NULLs never collide** (the SQL rule): if any key column is NULL, there is no probe. In
the demo two rows have phone NULL; both have entries (`00` + RowID), and a lookup of
`phone = NULL` finds nothing. Floats keep `0x0E`'s key rules: `-0` equals `0` and NaN
equals NaN, so a unique index refuses the second of each pair.

**Insert: check everything, then write.**

```
1. encode the row and every index key (over 994 bytes = 1000 - 6: refused)
2. probe every unique index                  -> ErrDuplicate, nothing written
3. heap insert                               one mini-transaction (MTR, 0x0C)
4. for each index: put key ++ RowID          one MTR each
```

A test copies every page of the heap and of three unique indexes, tries inserts that
collide on the first, the second and the third, and finds every page byte-for-byte the
same, the same entries, and no page allocated.

**One function keeps the indexes in step** (rule C8): `maintain(indexes, rid, old keys,
new keys)`. Insert is (none, new); delete is (old, none); update is (old, new) and skips
each index whose key did not change; `CreateIndex` fills a new index with (none, new) per
row. If a step fails, the same code runs backwards over the steps already done, and the
heap change is undone. Updates never move a RowID (rule C6), so an update of non-key
columns leaves every index page byte-identical, even when the row grows to 3,000 bytes
and the heap moves it to another page. **Delete** removes the entries, then marks the
slot deleted (a *tombstone*) and frees it at once, as there are no transactions yet.

**Reading.** `Get(pk)`, `GetBy(index, key)`, `Scan()` (heap order) and `IndexScan(index,
from, to)` over `[from, to)`; a shorter tuple bounds by prefix: from `("ann")` includes
every `("ann", ...)`, to `("ann")` excludes them all. Each `Next` takes the table's read
lock, reads one entry (refilling at most one leaf), reads the row, checks the row's key
still equals the entry's (else skips it), and lets go: nothing is held between calls
(rule C3), and the scan resumes strictly after its last entry. A scan is not a snapshot:
in a test making 3 random changes after every `Next`, 129 of 1,500 rows came back twice,
because an update moved their key ahead of the scan (the *Halloween problem*).

**Locks.** Each table has a reader/writer mutex: readers share, a writer is alone. Order
(rule C4): db mutex, table mutexes (by id), tree, heap mutex, heap page latches, pool. A
writer does the heap step and each index step one after another, never two at once, so
it never enters a tree while holding a heap latch. Trees are `Coarse` (`0x0C`: one
reader/writer lock per tree, which a writer's MTR keeps until it commits). Every mutator
takes a `*table.Ctx`; nil means autocommit now, and it will carry the transaction later.
Pool sizing as in `0x0D`: a writer pins at most 2h + 2 frames (an index change deletes
and puts in one MTR), a reader 2.

**The checker** (rule C8) proves: every live heap row has exactly its entry in every
index; every entry points at a live row whose key columns equal the entry's key; no two
rows share a non-NULL unique key. It speaks only of (key, RowID) pairs, so under MVCC it
still holds with "live row" read as "a visible version of the row".

**The database file.**

```
page 0   pagestore meta: root = 1, set once at Create (rule C1)
page 1   catalog heap head, an ordinary heap page; each row is
         [seq u32][count u32][total u32][crc32c u32][up to 4,014 catalog bytes]
others   more catalog pages, table heaps, index trees: all found from the catalog
```

On open the rows must agree on count, size and checksum, with each piece there once. The
head never moves: a test grows the catalog to 12,854 bytes (24 tables, 4 rows), shrinks
it to 549 (1 row), reopens, and the head is page 1 throughout. SQLite keeps its
`sqlite_schema` table on page 1 the same way; Postgres keeps its catalog in heap tables.

**DDL** (`CreateTable`, `DropTable`, `CreateIndex`, `DropIndex`) is not transactional
here: run it when nothing else is in flight. Each one changes the catalog in memory,
builds or drops pages, rewrites the catalog rows, then checkpoints. On failure the
catalog is decoded again from the last stored bytes, which are written back
(`ErrBroken` if that fails too); if only the checkpoint fails, the change stands and the
error is `ErrNotDurable`. Dropping is the only place pages are freed (rule C2).
`Checkpoint` takes every table's write lock, flushes the pool, then checkpoints the
store. `Check` adds **page accounting**: every allocated page has exactly one owner.

**Write amplification** is how many pages one insert changes or writes. Demo, 20,000
inserts, keys in scrambled order; "changes" are the pages in the insert's MTRs, which is
what the log will record from `0x14`:

```
secondary   page changes per insert      pages written per insert
indexes     heap   indexes   total       write-through   write-back, 64 frames
0           1.03   1.02      2.05        2.05            0.040
1           1.03   2.05      3.08        3.08            0.697
2           1.03   3.08      4.10        4.10            1.788
3           1.03   4.10      5.13        5.13            2.748
```

Each table always has its primary key index, so "0" is one tree. Every index adds one
changed page per insert; write-back hides it only while the hot pages fit in the pool.

**Point lookup, unique index vs full scan**, 100,000 rows, best of 3 runs. The table
has 5,479 pages: 2,703 heap, 1,248 primary index, 1,528 `by_email`. A heap scan reads
each heap page twice (once for its rows, once more to see rows added since), so 5,406.

```
pool          by index                          full scan                          ratio
8192 frames   1.1 us, 4 page fetches            15,151 us, 5,406 page fetches      13,381x
256 frames    10.6 us, 11,337 misses in 6,000   27,490 us, 40,541 misses in 15     2,584x
```

`go test -bench` agrees: 1,698 ns per index lookup, 17.3 ms per scan (Apple M1 Pro,
shared with other jobs, load average about 11).

**How others do it.** Postgres checks in `_bt_check_unique`: it finds the equal keys and
asks whether their heap rows are still live; NULLs are distinct unless the index says
`NULLS NOT DISTINCT` (version 15). InnoDB secondary indexes store the primary key, not
an address, and check uniqueness under row locks. SQLite's unique index is a B-tree of
(columns, rowid).

**How strong are the tests?** `table`: 82 tests, 98.1% coverage; `db`: 19 tests,
94.1%. A model test runs 3 seeds x 700 random inserts, updates,
deletes and duplicates against a Go map through a 16-frame pool (300,896 evictions,
trees up to height 4), checker after every step; another mixes DDL, rows and 15 reopens.
Every table write is cut short at each disk call and each step, every DDL at each disk
call: each leaves the before or after state, and a reopen matches. Fuzzing, 60 s each:
329,551 operation scripts, 4,842,615 catalog chunk sets, 3,988 damaged files, no
failure. 20 planted bugs were all caught, among them: a probe after the heap write, an
entry without its RowID, a rollback that skips earlier indexes, a scan that keeps its
lock or skips the recheck, chunks joined out of order, a checkpoint without a flush.

**What review found.** Three independent checkers had to reproduce each claimed bug.
Two were confirmed. **The problem:** in a write-through pool, a page write that failed
inside a mini-transaction's commit was treated as "the change never happened", though
the change was already in memory, so a failed insert could leave a heap row with no
index entry. **The fix:** the table now treats such a failure as "the change happened",
and undoes it the normal way. **The problem:** `Check` counted each table's pages one
table at a time, so a page added to an already counted table looked like it had no
owner, and a healthy database was called corrupt. **The fix:** `Check` holds every
table still, in id order, for the whole check. Seven new tests fail on the old code and
pass now.

**Known limits**, each deliberate:

- Consistent after a crash only if a clean `Checkpoint` or `Close` came last (rule
  C10). Nothing is logged until `0x14`.
- No transactions: a failed write is undone by hand; if the undo fails too, the error
  says so and `Check` shows the damage.
- Only unique B-tree indexes; non-unique and bitmap ones come in `0x11`.
- One writer per table at a time; `CreateIndex` holds the write lock while it fills.
- Scans are not snapshots (above).
- Every DDL rewrites the whole catalog; catalog pages are never freed.
- A page whose free fails is tried again at once and at `Close`; if both fail, it stays
  allocated and `Check` reports it after a reopen.
- Keys are at most 994 bytes.

Run it: `make demo-index`.

### `0x11` Non-unique indexes — lists and bitmaps

Until now every secondary index was unique: one key, one row. Real columns are
not like that. Many orders share one `status`; many people share one `city`.
This step adds the two classic ways to index such a column. A **list index**
is a B+Tree that stores one entry per row, duplicates and all. A **bitmap
index** keeps, for each value, the set of rows that have it, as a roaring
bitmap (built in `0x11-core`). Bitmaps can then be combined with AND, OR and
AND NOT to answer questions with several conditions at once.

**In short:** a non-unique B+Tree index is the unique index minus the
uniqueness check. A bitmap index maps each value to a bitmap of row numbers,
lives in memory, and is rebuilt from the table when the database opens. Several
bitmaps combine in microseconds, and the result comes back in heap order.

**Value lists: the same entry, no check.** Since `0x10` every index entry has
been `EncodeKey(values) ++ RowID` (6 bytes: page u32, slot u16). A unique index
probes for the key before it inserts. A non-unique index simply skips the
probe. Two rows with the same key are still two different entries, because
their RowIDs differ, and they sort by RowID inside the key:

```
key "open"                         RowID
01 6f 70 65 6e 00 00               00 00 00 02  00 00     page 2, slot 0
01 6f 70 65 6e 00 00               00 00 00 02  00 02     page 2, slot 2
01 6f 70 65 6e 00 00               00 00 00 02  00 04     page 2, slot 4
```

(`make demo-bitmap` prints exactly these bytes.) A lookup is a range scan from
the key to the key's *successor* (the shortest byte string that sorts after
every string starting with the key). `Lookup(index, values...)` does this. With
fewer values than index columns it is a prefix lookup: `(name)` on an index of
`(name, code)` finds every code. Postgres 12 and later store duplicates this
way too (the heap TID is part of the key). MySQL's InnoDB appends the primary
key instead. SQLite appends the rowid.

`GetBy` (one row) now refuses a non-unique index with `ErrNotUnique`.

**Bitmap index: value to row set.** A bitmap index is a Go map from the
encoded key to a `*bitmap.Bitmap`. Each row is one number:

```
RowID (page 3, slot 7)  ->  3 << 10 | 7  =  3 x 1024 + 7  =  3079
```

The heap allows at most 1024 slots per page, so 10 bits hold the slot. One
roaring container covers 65,536 numbers, which is 64 heap pages. `RowBit` and
`RowAt` convert both ways. A value with no rows left is deleted from the map,
so the index never holds an empty bitmap. NULL is a value like any other: both
new kinds index it, and `Eq(index, NULL)` means `IS NULL`.

**One maintenance function.** Insert, Update, Delete, their rollbacks, and
`AddIndex`'s backfill all go through `maintain`. For a tree it deletes and puts
entries in one mini-transaction; for a bitmap it removes and adds one bit. The
bitmap step checks first that the old bit is there and the new one is not, so a
refused change leaves nothing half done. Tests make every index step fail in
turn and check that the rows and every index (bitmaps included) are as before.

**In memory, rebuilt on open.** A bitmap index has no pages: its catalog root
is 0. `table.Open` rebuilds all bitmap indexes of a table in one heap scan.
This is a trade-off. Opening costs a scan, but there is nothing to log, flush
or recover. Oracle does the other thing and stores bitmap indexes on disk.
Later steps keep the promise in DESIGN: abort (`0x15`) undoes bitmap changes in
memory, recovery (`0x16`) rebuilds them after undo, and under MVCC (`0x19`)
each hit is rechecked against the visible row version.

**Several conditions at once.** Expressions are built from `Eq`, `In`, `And`,
`Or` and `AndNot`:

```go
e := table.AndNot(
    table.And(table.Eq("bm_status", shipped), table.In("bm_region", r2, r5)),
    table.Eq("bm_gift", true))
```

`Match` turns each `Eq` into a bitmap and folds them with the bitmap set
operations. An `Eq` on a bitmap index copies that value's bitmap. An `Eq` on a
B+Tree index (unique or not) scans the key's range and adds each RowID to a new
bitmap, just like a Postgres *Bitmap Index Scan*. So a tree index and a bitmap
index can be mixed in one expression. `MatchIDs` returns the RowIDs in heap
order (page, then slot). `Select` returns the rows: it reads each row from the
heap and **rechecks** it against the expression, because the row may have
changed after the bitmap was built (Postgres calls this the *recheck*). Rows
that start matching later are not added.

**Scans hold nothing between calls.** A `Lookup` or `IndexScan` on a bitmap
index takes the table's read lock for one `Next`, then lets go. To resume it
looks the value's bitmap up again and calls `Iterator.SeekAfter(last)`. That
never repeats a row and never skips one that stayed matching. `SeekAfter`
handles the largest possible value instead of wrapping to 0. A test changes the
value under an open scan thousands of times (deletes, moves, inserts, a
container switching shape) and checks no duplicates, ascending RowIDs, and that
every row matching for the whole scan came back.

**Numbers.** `make demo-bitmap`: 200,000 orders, a 16,384-frame pool (so
everything is cached), Apple M1 Pro shared with other jobs. Sizes:

```
index         kind     values  entries   bytes       bytes/row
bm_status     bitmap        4  200,000     407,056     2.04    780 array containers
bt_status     btree         4  200,000   9,609,216    48.05    2,346 pages
bm_customer   bitmap   50,000  200,000   2,650,000    13.25    200,000 array containers
bt_customer   btree    50,000  200,000   8,458,240    42.29    2,065 pages
```

The bitmap is 24 times smaller for 4 values, 3 times for 50,000. With 50,000
values almost every row is alone in its container and pays a 9-byte header.
The table's rows are about 35 per page and the heap's pages are spread over
page ids 2 to 12,464, because the six trees take pages in between. So one
64-page container sees only about 28 heap pages, under 4096 rows, and every
container stays an array.

Time to find the RowIDs of every match (best of 3):

```
                                         bitmap     B+Tree list   full scan
status = 'shipped' (50,000 rows)         188 us       2,539 us    33,970 us
customer = 12345 (4 rows)                0.2 us         0.9 us    33,856 us
status AND region IN (2) AND NOT gift    295 us       2,810 us    34,175 us   (7,970 rows)
```

The last line's middle column takes `status` from the B+Tree index and the
rest from bitmaps. `go test -bench . ./internal/table/` on 100,000 rows gives
the same shape: 86 us vs 1.23 ms vs 16.2 ms for one low-cardinality value.

Open with 4 bitmap indexes took 439 ms; open after dropping them 302 ms. So the
rebuild costs about 137 ms per 200,000 rows here.

**The checker.** `Check` was written MVCC-proof in `0x10`: every live row has
its entries, and every entry points at a live row whose key matches. It now
covers every kind. For bitmaps it also refuses an empty bitmap and a number
past the last possible page. A random model test runs 600 steps per seed (3
seeds; 250 steps on a smaller pool under `-short`, so it still evicts) on a table with a unique index, two list indexes and three bitmap
indexes, runs `Check` after every step, compares lookups and 360 random
expressions with a Go map, and reopens the table 12 times to compare the
rebuilt bitmaps byte for byte. A fuzzer builds random expressions and compares
`Match` and `Select` with a full scan: 39,255 inputs in 60 s, no failure.
A second one damages bytes of a database file with bitmap indexes and opens
it: 7,752 inputs in 60 s, no panic.

**Bitmap fixes from review.** `Decode` now checks every byte before it
allocates anything: a 2,000-container input with a flaw at the end makes no
allocation (before: one per container). `And` and `AndNot` give back an array's
spare room when it shrinks to under half: the values move to a new array of
exactly the right size, so the old one can be freed. The list of containers
does the same. A nil `*Bitmap` acts as the empty
set. The Decode fuzzer ran 5,523,557 inputs in 60 s after the change.

**Fixes from the second review.** Dropping a table that has a bitmap index
used to free none of its pages: `Drop` emptied the bitmap first, and the page
walk then mistook the bitmap index for a tree and read page 0. The code now asks
the index *kind*, never whether its map is empty. `Create` now clears any root
page a caller put on a bitmap index, as `AddIndex` already did, so the
definition it hands back always reopens.

**Tests have teeth.** Seventeen planted bugs, one at a time, each made a test
fail, and a second review found 21 more that no test caught (a missing table
lock in `Match`, off-by-one slot and page limits, a scan that drops the RowID
from its key, an AND that keeps going after it is empty, array trims that keep
the old memory). Each now has a test that fails when the bug is put back. The
first seventeen include a bitmap scan that keeps the last RowID of the previous value,
AND NOT run as AND, an OR that stops at an empty first argument, a `Select`
without its recheck, `RowBit` using `page<<16`, `Open` skipping the rebuild, and
a checker that accepts an empty bitmap.

**Known limits.**

- Bitmap indexes are rebuilt on every open: about 0.7 ms per 1,000 rows here.
- An ordered scan of a bitmap index finds the next value by looking at every
  value, so it suits few distinct values. Equality lookups go straight to the
  value.
- `Select` builds the whole result bitmap first (about 2 bytes per matching
  row), like Postgres, instead of streaming one page at a time.
- Interleaved page ids dilute containers, as above. A per-table page range or
  a page-number map would fix it.
- No range predicates in row expressions; the planner of `0x12` handles ranges through index scans.

### `0x12` CRUD and query operators

Until now you had to tell the engine *how* to find rows: "scan this table",
"look in that index". This step lets you say *what* you want instead: "rows
where `customer = 12345` and `amount > 9000`". A small **planner** (the part
that decides how to run a query) picks the cheapest way it knows, builds a
chain of small **operators** (each does one job), and hands rows back one at a
time. There is still no SQL text: a query is a Go value.

**In short:** `internal/exec` holds the operators (`SeqScan`, `IndexScan`,
`BitmapAnd`, `Filter`, `Project`, `Limit`), the conditions, the planner and
`Explain`. `internal/db` gains `tx := db.Begin()` with
`Insert/Get/Select/Update/Delete/Commit`. A scan of a million rows keeps about
one page of rows in memory, not the table.

**The Volcano model: one row at a time.** Every operator has the same three
calls: `Next()` (move to the next row; false at the end), `Row()` (the current
row) and `Close()`. An operator gets its rows by calling `Next()` on the
operator under it. Think of a line of people passing buckets: nobody holds
more than one bucket. This design is called the **Volcano** (or iterator)
model, after the 1994 research system that made it popular. Postgres, MySQL
and SQLite all run queries this way.

```
Limit 5                          <- stops asking after 5 rows
  -> Filter (amount > 9990)      <- drops rows that fail the condition
    -> SeqScan orders            <- reads the table, row by row
```

The six operators:

| Operator | What it does |
|---|---|
| `SeqScan` | reads every row of the table, in heap order |
| `IndexScan` | walks one B+Tree index between two keys, then fetches each row |
| `BitmapAnd` | ANDs the bitmaps of several `column = value` conditions (from `0x11`), then fetches the rows |
| `Filter` | passes on only the rows that meet every condition |
| `Project` | keeps only the columns you asked for |
| `Limit` | stops after N rows |

**Conditions (predicates).** A condition is `column op constant`, where `op` is
one of `=`, `<`, `<=`, `>`, `>=`. Several conditions are joined with AND. There
is no OR and no `!=` at this level. Column names are matched without regard to
case. A condition whose value has the wrong type for its column is refused
before anything is read (`ErrBadPredicate`). **NULL never matches**: `age = NULL`
is false for every row, as in SQL. (The row expressions of `0x11` can still ask
for `IS NULL` through a bitmap index.)

**From a condition to an index range.** An index is sorted by key. So
`customer >= 500 AND customer < 600` is one continuous stretch of the index,
and the scan only needs a first key and a last key:

```
condition            first key (inclusive)       last key (exclusive)
c = 500              key(500)                    successor(key(500))
c >= 500             key(500)                    end of index
c >  500             successor(key(500))         end of index
c <  600             first non-NULL key          key(600)
c <= 600             first non-NULL key          successor(key(600))
```

`successor(k)` is the shortest byte string that sorts after every key starting
with `k`. It is how "greater than" and "less than or equal" become plain byte
bounds. The "first non-NULL key" matters: NULLs sort first in an index, and a
range condition must not return them. Two lower bounds on the same column
(`c > 5 AND c >= 9`) are merged into the tighter one; the same for upper
bounds. On an index over `(a, b)`, equalities must come first: `a = 1 AND b > 7`
uses both columns, `b > 7` alone uses none.

**The planner.** It is rule-based: it has no statistics about the data. It
looks at every index and gives each one a class:

| Class | The index can answer... | Example |
|---|---|---|
| 3 | equality on every column of a **unique** index (one row at most) | `id = 424242` |
| 2 | equality on one or more leading columns | `customer = 12345` |
| 1 | only a range on the leading column | `customer < 600` |

The highest class wins. Ties go to more equal columns, then to having a range
as well, then to a B+Tree over a bitmap, then to a unique index. One extra
rule: when two or more equalities each have their own index, and at least one
of those is a bitmap index, the planner uses `BitmapAnd`, unless a single
index already covers two or more of the equalities. Conditions that the chosen
index does not cover are kept as a `Filter` on top. With no usable index the
plan is `SeqScan` plus `Filter`.

**Explain.** `Explain` prints the operator chain, top first. These lines are
real output of `make demo-query` on a table of 1,000,000 orders:

```
-- point lookup by primary key: 1 rows
IndexScan orders using primary (id = 424242)

-- customer range plus a filter: 375 rows
Filter (amount > 9000)
  -> IndexScan orders using by_customer (customer >= 500 AND customer < 600)

-- two equalities on bitmap indexes: 31,250 rows
BitmapAnd orders (bm_status: status = "lost" AND bm_region: region = "r3")

-- no usable index: 5 rows
Limit 5
  -> Filter (amount > 9990)
    -> SeqScan orders
```

The tests assert the planner's choice through this text, so a change of plan
cannot slip by unnoticed.

**An index is not always faster.** Measured on the same million rows (best of
three; 8 MB buffer pool):

```
query                                       index       seq scan       rows
customer = 12345                              6µs      258.685ms         10
customer in [500, 600)                      381µs      264.448ms      1,002
customer < 10000 (10% of rows)           442.88ms      258.174ms    100,007
```

For 10 rows the index is about 43,000 times faster. For 10% of the table it is
*slower* than reading everything. The reason: an index scan fetches rows one by
one, in index order, which jumps all over the heap, while a sequential scan
reads each page once. Real planners keep statistics so they can switch to a
sequential scan at that point (the usual rule of thumb is somewhere around
5–10% of the table). This planner has no statistics, so it always takes the
index. That is a known limit, shown honestly in the demo.

**Streaming: a million rows in constant memory.** No operator collects rows.
A scan keeps at most one page worth of entries (one heap page or one index
leaf) and holds **no pinned frame and no lock between two `Next()` calls**
(rule C3 from the design notes: scans hold nothing). The demo measures it:

```
streamed 1,000,000 rows through SeqScan -> Filter -> Project in 297ms
live heap growth, measured after a forced GC every 100,000 rows: 305.4 KB at most
most entries buffered at once: 40 (one heap page); frames pinned between rows: 0
for contrast, collecting all 1,000,000 rows in a slice first: +270.0 MB live after a GC
```

Timing and memory numbers make poor tests (they change from machine to
machine), so the tests prove streaming by *structure* instead: after every
single `Next()` they ask the pool how many frames are pinned (must be 0) and
ask the operator how many entries it has buffered (must be at most one page),
over a table 20 or more times bigger than a page, in a pool small enough that
it must evict. A second test has a writer insert and update rows in between a
scan's `Next()` calls; if the scan held the table, that test would hang.

**Update and Delete with a Where.** Both work in two phases:

```
phase 1 (read):   run the plan, remember only the RowIDs of matching rows
phase 2 (write):  for each RowID: lock the table, read the row again,
                  check the conditions again, then change or delete it
```

Two classic problems are solved by this shape.

- **The Halloween problem.** Say `UPDATE ... SET age = 59 WHERE age >= 10`
  walks the `age` index. If rows were changed *while* the scan walked, a row
  moved to `age = 59` would land ahead of the scan and be found again. (IBM's
  System R team found this on Halloween 1976: a query meant to give one raise
  kept giving raises.) Because phase 1 finishes before phase 2 starts, each row
  is seen once. RowIDs never change (`0x0F`), so the remembered list stays
  valid.
- **The row changed in between.** The scan holds nothing, so another writer
  may change or delete a row between phase 1 and phase 2. Phase 2 reads the row
  again under the table's write lock and skips it if it is gone or no longer
  matches. This is `UpdateRow`/`DeleteRow` in `internal/table`.

All index upkeep still goes through the one `maintain` function of `0x10`, so
every index kind stays in step. A statement stops at its first failing row and
reports how many rows it changed before that. There is no rollback of the
earlier rows yet; that needs undo (`0x15`). The price of phase 1 is a few bytes of
memory per matching row.

**The transaction-shaped API.** All reads and writes now go through a
transaction handle:

```go
tx := d.Begin()
tx.Insert("orders", row)
r, err := tx.Get("orders", record.IntValue(424242))
rows, err := tx.Select("orders", exec.Query{
    Where:   []exec.Pred{exec.Gte("customer", record.IntValue(500)), exec.Lt("customer", record.IntValue(600))},
    Columns: []string{"id", "amount"},
    Limit:   10,
})
n, err := tx.Update("orders", where, exec.Set("status", record.TextValue("refunded")))
n, err = tx.Delete("orders", exec.Eq("status", record.TextValue("refunded")))
tx.Commit()
```

Be clear about what this is today: **the shape of a transaction, not yet the
guarantees.** Every statement takes effect at once. `Commit()` only marks the
handle as finished (any later call returns `ErrTxDone`); it becomes a real
durable commit with the write-ahead log in `0x14`. `Abort()` returns
`ErrNotSupported`, because undoing work needs the undo records of `0x15`. The
API has its final shape now so that later steps add behaviour without changing
every caller. `Limit: 0` means "no limit".

**Two hooks for later steps.** `exec.Ctx` carries two optional callbacks, both
do-nothing today:

- `OnRead(table, index, lo, hi)` is called once before a scan reads anything,
  with the key range it is about to read. The lock manager (`0x18`) will lock
  that range there, which is what stops phantom rows.
- `Visible(rowID, header)` is asked for every row before it is returned,
  updated or deleted. MVCC (`0x19`) will answer "can this transaction see this
  version?" there.

Tests already drive both hooks: a refused `OnRead` stops every operator before
it reads a page, and rows a hook hides are skipped by reads, updates and
deletes alike.

**What changed in older packages** (all additions; no existing test changed):
the heap iterator remembers each row's tuple header and reports how many
entries it has buffered; the B+Tree iterator reports the same; `table.Row`
gains `Header`; `internal/table` gains `ScanRange` (an index scan between two
raw keys) and `UpdateRow`/`DeleteRow` (change one row by RowID after a
re-check under the write lock).

**Run it.**

```
make demo-query            # Explain, index vs seq scan, a million-row streaming scan, update/delete by Where
go test ./internal/exec/   # 77 tests, 97.9% of statements
```

**How it is tested.**

- **Model tests.** Every plan is compared with a brute-force filter over a
  plain Go map, on random data and random conditions, including NULLs, values
  at both ends of the range and multi-column indexes. Random updates and
  deletes run against the same model, and the consistency checker of `0x10`
  (`Check`) runs after every statement.
- **Fuzzing.** `FuzzPlansAgreeWithABruteForceFilter` builds random queries
  from fuzzer bytes and compares plan and brute force: 1,083,597 runs in 60 s
  with no failure.
- **Planner tests** assert the exact `Explain` text for each rule above.
- **Streaming and hook tests**, as described.
- **Through the db API**: random transactions against a model across database
  reopens; unknown tables, bad queries and a closed database give clear errors.
- **Planted bugs.** 21 deliberate bugs were put into the code one at
  a time (for example: `>` treated as `>=`, the limit off by one, AND run as
  OR, an update that skips the re-check); the tests caught all 21. Two of them (an update or a delete that skips
  the second check) slipped through at first; a new test now changes a row
  after the scan has read it and proves the second check runs.
- **Mutation testing.** After that, 238 small changes were made to the code
  one at a time (a flipped comparison, a removed check, a skipped close). The
  tests of the time caught 168 and missed 70. 43 new tests now catch 63 of
  those. The last 7 change nothing a caller can see (for example a second,
  harmless close of a scan that is already closed), so no test can catch them.
- **Review.** An independent reviewer attacked query results with random
  tables against a brute-force filter and raised three points. Two checkers
  judged each one: none is a wrong answer under the rules of this step. All
  three are written down under known limits below.

**Known limits.**

- No statistics: an index is used whenever one fits, even when a sequential
  scan would be faster (see the 10% row above).
- AND only; no OR, no `!=`, no joins, no sorting, no aggregates.
- A failed multi-row update or delete keeps the rows it already changed
  (no undo until `0x15`).
- `Commit` and `Abort` are placeholders until `0x14` and `0x15`.
- A query handed out before `Commit` can still be read after it. Only new
  calls on the handle are refused. Real transactions (`0x15`) will end open
  queries.
- Schema changes must run alone, as in `0x10`. If an index is dropped and
  another is created under the same name while a query is planned but not yet
  read, that query reads the wrong index.
- An update with two values for the same column keeps the last one. Postgres
  refuses such a statement.
- No isolation yet. A table scan keeps one page of rows, so it can return a
  row that was deleted after that page was read. Isolation arrives with
  `0x17` to `0x1A`.

### Phase C in one paragraph

Five steps turned an index over bytes into a small data store. `record` gives
a row a byte format with types, NULLs and a schema version, so a column can be
added or dropped without rewriting old rows; `catalog` is the list of tables.
`heap` stores rows in pages under an address (a RowID) that never changes,
even when the row grows and has to move. `table` ties the heap to its indexes:
every change to a row and to all of its indexes goes through one function, and
a duplicate key is refused before anything is written. `db` puts tables, their
indexes and the catalog into one file that can be opened again. `0x11` adds
indexes for values that repeat: value lists in a B+Tree, and bitmap indexes
that answer several conditions at once. `exec` lets a caller say what they
want: a planner picks a route, and small operators pass rows up one at a time.

**In short:** you can create a table, add indexes, insert rows, ask for rows
by condition, and update or delete them, and every index stays in step.

What is still missing is the part that makes it safe to trust with data: a
crash between two checkpoints can lose or tear changes, a failed statement
cannot be undone, and two transactions can see each other's half-done work.
Phase D adds the write-ahead log, undo, recovery, locking and versions.

### Known gaps at the end of Phase C

Deliberate, each one is a later step:

- A torn page is not detected → `0x13` (page checksums)
- ~~A crash between two checkpoints can lose changes~~ → fixed in `0x14` (write-ahead log: every committed change survives)
- `Commit` only marks the handle finished, `Abort` is not supported, and a failed multi-row statement keeps the rows it already changed → `0x15` (undo)
- Nothing repairs half-done work after a crash → `0x16` (recovery)
- No isolation between transactions → `0x17` to `0x1A` (anomalies, locking, MVCC, isolation levels)
- Bitmap indexes live in memory and are rebuilt when the database opens → a deliberate trade-off
- The planner has no statistics, conditions are AND only, and there is no SQL text → Phase E (query planner, server)

---

## Phase D — Transactions

### `0x13` Durability, and the lie of Write()

A program calls `Write`, gets `nil` back, and believes its data is safe. It is
not. The bytes sit in the operating system's memory, and a power cut can still
take them, or take *part* of them. This step makes ScuteDB notice when that
happened, and shows exactly what survives which kind of crash. The first
sections are about pages and the file. The section "Through the database" then
does the same to whole tables: a real `kill -9`, a power cut, and the price of
syncing every insert.

**In short:** every page now carries a CRC32-C checksum, so a half-written page is
an error instead of silently wrong data; the file format is version 2; a fake
disk proves which writes a power cut keeps; and a database promises only what
its last finished `Checkpoint` wrote. A crash at a quiet moment falls back to
exactly that. A crash in the middle of a checkpoint can leave a mix of old and
new rows that nothing reports, until the log of `0x14`.

This section describes the code as it stood at `0x13`. Since `0x14` the
database runs on top of the log, so `make demo-durability` now prints the
picture after `0x14`, and the outputs quoted below are the `0x13` ones.

#### Page checksums

A **checksum** is a small number computed from a block of bytes. Store it next
to the bytes; later, compute it again. If the two differ, the bytes changed.

ScuteDB uses **CRC32-C** (a *cyclic redundancy check*, 32 bits, with the
*Castagnoli* polynomial). Three reasons:

- It is built for accidents, not attackers. Any set of 1, 2 or 3 flipped bits
  anywhere in a page is caught (a small program checked every 2- and 3-bit
  pattern for a 4096-byte page: none goes unnoticed). So is any damage that
  stays inside 4 bytes in a row, with one exception at the checksum field
  itself, explained below. Anything else slips through about once in 4 billion.
- Modern CPUs have an instruction for it. Go's `hash/crc32` uses it. Measured on
  this Apple M1 Pro: **482–502 ns per 4096-byte page**, 8.2–8.5 GB/s (three runs of
  `BenchmarkChecksumOfOnePage`). SHA-256 of the same bytes took 1.83 µs, 3.7
  times longer, to guard against an attacker a database file does not have.
- Others chose it too: InnoDB, ext4 and btrfs metadata, iSCSI.

Where it lives: the 4 reserved header bytes, which waited for this since `0x02`.

```
page header, format version 2 (16 bytes, big-endian)
offset  0       4     5      6           8            10          12         16
        page id kind  flags  item count  free start   free end    CRC32-C    data...
        4 bytes 1     1      2           2            2           4
                                                                  ^ covers bytes 0..11 and 16..4095,
                                                                    everything except itself
```

**A checksum in the middle of what it covers.** The CRC reads bytes 0..11, then
16..4095, as one stream. Its promise about a *burst* (damage that stays inside
one short run of bits) holds only for a run in that stream. Damage that crosses byte 12 or byte 16 hits the
end of one part, the stored checksum and the start of the other part. To the
CRC that is scattered damage, so the promise does not cover it. A test checks
every 4-byte window of a page, using the fact that a CRC is linear:

```
4-byte windows that stay inside 0..11, 12..15 or 16..4095   4,087   none hides anything
4-byte windows that cross an edge of the checksum field         6   3 can hide damage
damage patterns those 3 windows let through                    7   e.g. bytes 9..12 XOR EF BA 27 56
runs of 32 bits, in the order the CRC reads them,
  that cross an edge                                           62   33 can hide damage
```

All of these sit in bytes 8..19, and bytes 8..11 are the free start and free
end. A torn write cannot cause them: those bytes all live in sector 0. Any other
damage there is caught with the same odds as anywhere else, all but about 1 in 4
billion. Rule C11 fixed the field at offset 12, so this is a known limit, pinned
by a test that shows the 7 patterns passing `Verify`. A checksum stored after
the bytes it covers, as on a network packet, has no such gap.

Three rules, each with its own test:

- **Write stamps a private copy.** `page.File.Write` copies the page, seals the
  copy, and writes the copy. The caller's page is never touched. This matters
  because a buffer pool frame is read by other goroutines while it is flushed.
  A test writes a frame from two goroutines while four others read it;
  `-race` is clean. Planting the obvious bug (seal in place) makes it fail.
  The cost is one 4 KB copy per write.
- **Read checks every page.** `page.File.Read` returns `page.ErrChecksum` on a
  mismatch, and no page with it, so a caller cannot use the damaged bytes by
  mistake. `ReadRaw` skips the check; only code that must look at bad bytes
  uses it (the meta page, below, and diagnostics). On an in-memory file a checked
  read took 1085–1283 ns against 723–741 ns raw.
- **An all-zero page is valid.** The file grows by writing zeros, so a page that
  was never written is all zeros, and it has no checksum yet. Postgres has the
  same rule.

`pagestore` wraps `page.ErrChecksum` from data pages as `pagestore.ErrCorrupt`,
so `errors.Is(err, ErrCorrupt)` and `errors.Is(err, page.ErrChecksum)` are both
true. Code that already handled "corrupt" handles "torn" with no change.

#### Format version 2: the meta page

```
page 0, the meta page, version 2
offset   size  field
0..15    16    page header (kind = meta, free start = 72, CRC32-C at 12..15)
16..23   8     magic "SCUTEDB\0"
24..27   4     format version = 2          (was 1)
28..31   4     page size = 4096
32..35   4     root page
36..39   4     first free-list page
40..43   4     free page count
44..47   4     next page to hand out
48..51   4     pages the file holds
52..55   4     checkpoint generation
56..63   8     redo LSN        new: where crash recovery starts reading the log
64..71   8     checkpoint LSN  new: where the last checkpoint record sits in the log
72..4095       zeros
```

An **LSN** (*log sequence number*) is a position in the write-ahead log. There is
no log yet (`0x14`), so both are zero. `SetRedoLSN` and `SetCkptLSN` change them
in memory; only the next `Checkpoint` (or `Close`) writes them. Lagging one
checkpoint behind is safe; `0x14` explains why.

**The order of checks on open:** magic, then version, then page size, then the
checksum, then everything else. `pagestore` reads page 0 *raw* for this. A
version-1 file has no checksum at all, and a future version may move it, so a
checksum failure must never hide "this file is newer than me". A version-1 file
gives `ErrBadVersion`, never `ErrChecksum`.

**The meta page cannot tear.** All 72 meaningful bytes sit in the first 512-byte
sector, and the other seven sectors are zeros in every version. Any mix of old
and new sectors is therefore exactly the old page or exactly the new one. A test
cuts the power in the middle of a real checkpoint's meta write, keeping 0 to 8
sectors: 0 reopens the old checkpoint, 1 to 8 the new one, every time.

#### Torn sectors

A drive promises that one **sector**, 512 bytes, is written all or nothing. A page
is eight sectors. Cut the power mid-write and some sectors are new, some old: a
**torn page**. From `make demo-durability`, a checkpointed leaf rewritten in
place, with the power cut after 3 sectors:

```
sector   bytes        holds
0           0..511    new        <- the header is here, so it says "btree-leaf, 7 items"
1         512..1023   new
2        1024..1535   new
3        1536..2047   old
...
7        3584..4095   old

it stores checksum 83B75551; the bytes on disk sum to F7FC5C85.
Read says: scutedb/pagestore: structure is inconsistent: scutedb/page: checksum mismatch,
the page is torn or corrupt: page 1 stores 83B75551, its bytes sum to F7FC5C85

sectors kept   0 old page whole | 1..7 ErrChecksum | 8 new page whole
```

Before this step that page read back without error, and a B+Tree would have
followed slots into the old half. The checksum turns silent garbage into an
error, through every layer: `pagestore.Read`, `bufpool.Fetch` (which keeps no
frame for the page and leaves nothing pinned), and `disktree.Get`, which returns
the error and never a wrong row.

**Repair is not here yet.** Detecting a torn page is half the job; the other half
needs a good copy. In `0x14` the log stores a *full-page image*, a whole copy of a
page the first time it changes after a checkpoint, and recovery writes it back.
That is Postgres's `full_page_writes`. InnoDB instead writes every page twice,
first to a *doublewrite buffer*. A test already shows the repair step works:
rewrite the torn page whole, and it reads cleanly again.

#### fsync, fdatasync, F_FULLFSYNC

`fsync` pushes a file's changed bytes *and* its metadata (size, times) to the
drive. `fdatasync` skips metadata not needed to read the data back, which can
save a write; `fileio.File.Datasync` is `fdatasync` on Linux. On macOS a plain
`fsync` stops at the drive's own cache, so Go's `File.Sync` sends `F_FULLFSYNC`,
and `Datasync` calls `Sync`. Measured in `0x13-core` on this machine (300
one-page writes per run, three runs):

```
write one page, no sync            3.7 - 3.9 µs
write one page, then Sync          3.98 - 4.01 ms    (F_FULLFSYNC)
write one page, then Datasync      3.62 - 3.89 ms    (the same call on macOS)
write one page, then Sync, faultfs 0.61 - 0.75 µs
```

A real flush costs about a thousand buffered writes. That is why databases batch
syncs, and why the tests use a fake disk.

#### The lie of Write(), and kill -9 versus power loss

`write` puts bytes into the **page cache**, the kernel's in-memory copy of the
file. Reads see them at once. They reach the drive later, or when someone syncs.

- **`kill -9`** ends the process, not the kernel. Everything handed to `write` is
  still in the cache and still reaches the drive. It cannot lose a byte.
- **A power cut** loses the cache. Only synced bytes survive, plus whatever the
  kernel happened to write back, perhaps torn.

The demo does both to the same work: 100 pages checkpointed, then 100 more
written, every `Write` returning `nil`, 206 writes pending in the fake cache:

```
after          late pages in the file   checkpointed pages intact
kill -9        100 of 100                100 of 100
power cut        0 of 100                100 of 100
```

Either way the store reopens at its last checkpoint: the meta page never heard of
the late pages. 20 more power cuts with random kept and torn writes after a
checkpoint: 20 of 20 reopened with every checkpointed page whole.

**fsyncgate.** In 2018 Postgres found that when `fsync` failed on Linux, the kernel
could drop the unwritten pages, mark them clean, and report success on the next
`fsync`. The demo: a checkpoint whose fsync fails, then a raw retry that returns
`nil`. Before the power cut, reads showed 10 of 10 pages. After it, 0 of 10 were on
the disk. So `pagestore` already treats the first failed fsync as final: the store
is **poisoned**, every later call returns `ErrPoisoned`, nothing retries, `Close`
writes nothing, and only reopening the file recovers. New tests fail each fsync
inside a checkpoint in turn and check the store reopens at a consistent
checkpoint after a kill and after a power cut.

**Reopening must not trust the cache.** Reopening has a trap of its own, and
the first version of this step fell into it. A reopened store read its pages
through the cache, which still showed the writes the failed fsync had dropped. Nothing wrote them again: the pages were no longer "dirty", so
no later fsync carried them. The next checkpoint and close returned `nil`, and a
power cut then brought back the older page, with a valid checksum. Through the
B+Tree: key 42 was found, `Validate` passed, `Checkpoint` and `Close` succeeded,
and after the power cut `Get(42)` said "not found" with no error.

The fix: `Open` now copies every page it has handed out (pages 1 to next page
minus 1) from the cache back to the file, byte for byte, before its one fsync.
Whatever the reopened store shows is then on the disk.

```
after the failed fsync   cache shows page 1 new                 disk: page 1 old (write dropped)
Open, before the fix     shows new, writes page 0 only, fsync   disk: page 1 still old
Open, now                copies pages 1..n-1 back, fsync        disk: page 1 new
```

From the demo: 10 checkpointed pages rewritten in place, a checkpoint whose
fsync fails, `kill -9`, reopen, power cut. Before the fix 0 of 10 rewrites
survived; now 10 of 10 do.

- It copies raw bytes and never reseals, so a torn page stays torn and still
  fails its checksum.
- It is the same for a clean file: `Open` cannot tell whether the last run
  ended well. Measured with `BenchmarkOpeningAStoreOnARealFile` (three runs of
  20 opens on a busy machine), most of the cost is the one `F_FULLFSYNC`:

  ```
  store size            open before      open now
  16 pages, 64 KB       4.5 - 4.9 ms     5.6 - 8.9 ms
  1,024 pages, 4 MB     6.1 - 9.4 ms     6.4 - 11.2 ms
  16,384 pages, 64 MB   6.0 - 12.4 ms    20.5 - 22.4 ms
  ```
- A power cut during that copy can tear a page whose old copy on the disk was
  whole. The checksum catches it; before `0x14` nothing repairs it.

Postgres does the same job with its log: after a failed fsync it stops
(`PANIC`), and recovery replays the log, which writes every page changed since
the last checkpoint again. From `0x14` ScuteDB can do it that way too.

#### What is promised now

Until the log arrives in `0x14`, a ScuteDB file is consistent **only after a
clean `Checkpoint` or `Close`** (and every `Open` makes what it shows durable
before it returns). A crash between checkpoints falls back to the last
one, provided nothing overwrote a page that checkpoint uses. The buffer pool
does write pages in place between checkpoints, so before `0x14` such a crash can
leave a damaged tree. The checksum makes a torn page *visible*; it cannot undo it.
A *whole* page of the wrong age has a good checksum, so the checksum cannot see
it at all ("A checkpoint cut in half", below).

#### Through the database

Everything above was about single pages. A database is rows, a catalog (the list
of tables and indexes) and index trees, spread over many pages. The same
questions come back one level up.

**The promise, said plainly (rule C10).** Until the write-ahead log of `0x14`:

- After `Checkpoint` or `Close` returns `nil`, everything written before it is on
  the disk and the file is consistent.
- Rows written after the last checkpoint are **lost by any crash**. `Insert`
  returning `nil` means "it is in memory", nothing more.
- A crash while changed pages are being written over old ones can **damage**
  the file. That happens inside `Checkpoint`, and whenever the buffer pool
  writes a page early. It cannot be undone yet, and it is **not always
  reported**:
  - a torn page (half old, half new) is always reported, by its checksum;
  - whole pages of different ages are reported only if rows and indexes stop
    agreeing (`Check` fails, or the file does not open);
  - whole pages of different ages that still agree are reported by nothing.
    The file opens, passes `Check`, and holds some of the later changes
    without the others.

That is the promise of a text editor that saves in place: your work is safe at
the last Save, as long as the power does not fail *during* a Save.

**Three places a row can be.** A crash is a question about which of them
survive.

```
              buffer pool            page cache             disk
              (our process)          (the kernel)           (the drive)
Insert        row is here            -                      -
page written  row is here            row is here            -
fsync         row is here            row is here            row is here

kill -9       lost                   kept                   kept
power cut     lost                   lost                   kept
```

The **buffer pool** is ScuteDB's own memory of pages (`0x0B`). It writes a
changed page to the file when it runs out of room (an *eviction*) or at a
checkpoint. A checkpoint writes every changed page, calls `fsync`, and only then
writes the *meta page* (page 0), which says where everything is.

**The file system is now a parameter.** `db.Options` has a new field,
`FS fileio.FS`. `db.CreateWith(path, db.Options{FS: disk})` makes its file, opens
it and syncs its directory through that value and nothing else. Leave it empty
and the real file system is used, so `db.Create(path)` and `db.Open(path)` work
as before. This is what lets a test put a whole database on the fake disk.

**A real `kill -9`.** The test starts a child process, the test program run
again with an environment variable set. The child inserts N rows, calls
`Checkpoint`, prints N, inserts M more rows, changes all N old rows, deletes
half of them, reads everything back, prints `ready` and waits on its standard
input. The parent sends `SIGKILL` only after it has read `ready`. No sleeps.

One detail decides whether the test means anything. If the pool evicted a
changed page before the kill, that page would be in the file with the old meta
page: a mix. So the child's pool is large (4,096 frames), and before it says
`ready` it checks the pool's counters: 0 evictions and 0 page writes since the
checkpoint. If not, it exits instead. A second test gives a child 12 frames
and checks that it refuses.

```
child   checkpointed   written after   read back before the kill   rows after reopen
1       0              40              40                          0
2       1              300             301                         1
3       250            1               126                         250
4       600            600             900                         600
5       1,500          900             1,650                       1,500
```

Every write returned `nil`, every read saw it, and after the kill exactly the
checkpointed rows are back, with their old values, and `db.Check` passes. The
demo does 20 more: 20 of 20.

**The power cut, which a kill cannot show.** `kill -9` cannot lose the page
cache. The fake disk can. The same work on `faultfs` (1,000 rows, checkpoint,
1,000 more), from `make demo-durability`:

```
after                   rows   Check   file pages that differ from the checkpoint
kill -9 (cache kept)    1000   ok      47
power cut (cache lost)  1000   ok      0
```

The kill leaves 47 late pages in the file; the power cut leaves none. The
database is the same either way, because the last checkpoint's meta page never
points at them. A power cut may also keep *some* unsynced writes, and tear some.
The tests try 55 such plans (none, all, a prefix, every write torn after 0 to 7
sectors, 40 random mixes): the checkpointed rows come back every time.

**Why the pool size matters, measured.** An 8-frame pool must write pages early
to make room. From the demo, 20 runs each, 300 rows checkpointed, then 20 to 420
more:

```
crash                         back at the checkpoint   fails Check   does not open   opens with other rows
kill -9 (keeps early writes)  3                        1             16              0
power cut that keeps none     20                       0             0               0
```

A page written early overwrites a page the last checkpoint still uses. The kill
keeps that page and loses the pages that went with it. This is the third line
of the promise, in numbers. Here the damage showed every time, but only
because of the workload: an insert also changes an index, and `Check` compares
every row with every index. A test does the same with changes that touch no
index (a new name of the same length): 60 kills with a 6-frame pool, and 60 of
60 files opened and passed `Check` with only some of the later changes.
Postgres and InnoDB allow early writes too (it is called *steal*), and they are
safe only because the log can undo and redo them. ScuteDB gets that log in
`0x14`.

**A checkpoint cut in half.** A large pool does not make `Checkpoint` itself
safe. `Checkpoint` writes every changed page *over* the old one, then calls
`fsync`, then writes the meta page. If the power fails after some of those page
writes reached the drive, the old meta page points at a mix of old and new
pages. Each page is whole, so each checksum is good.

From the demo: 1,000 accounts, `Checkpoint`, then move 300 from account 999 to
account 0. The two rows sit on two pages and no index holds a balance. The
next `Checkpoint` writes those two pages, and the power fails before its first
`fsync`:

```
page writes on the drive   Open   Check   account 0   account 999   sum of all balances
none                       ok     ok      0           99,900        49,950,000
only the first             ok     ok      300         99,900        49,950,300
only the second            ok     ok      0           99,600        49,949,700
both                       ok     ok      300         99,600        49,950,000
```

Two of the four files hold half of the transfer: money made, or money gone.
They open and pass `Check` (and, in the test, `pagestore.Verify`). Nothing can
tell, because nothing is damaged *inside* any page. So calling `Checkpoint` puts the
checkpoint before it at risk for a moment.

A bank clerk who updates two ledger pages with a pen, one after the other, has
the same problem if the lights go out between the pages. The fix is the same
too: first write "move 300 from 999 to 0" in a separate journal, then touch the
ledger. That journal is the write-ahead log of `0x14`. Postgres, InnoDB and
SQLite never overwrite a page before the change is in their log (SQLite's
older mode saves the old page in a rollback journal first).

A test pins all four rows of that table with 40 accounts. A second test cuts 60
random checkpoints short and keeps a random half of each one's whole page
writes: 18 files came back at the last checkpoint, 9 at the one being written,
10 opened and passed `Check` with a mix of the two, 21 failed `Check`, 2 did not
open. No row ever held a value that neither checkpoint wrote, and nothing
panicked.

**A torn page in a database is found, not served.** A test stops a checkpoint at
its first `fsync`, cuts the power, and keeps one page write torn after 1 to 7
sectors. Over 8 different pages: 56 torn pages, all 56 reported as
`pagestore.ErrCorrupt` (and `page.ErrChecksum`), 35 already by `Open`, 21 by a
later `Check`. No scan returned a row the checkpoint did not hold.

**A failed fsync poisons the database.** `pagestore` already refuses to go on
after a failed `fsync` (fsyncgate, above). `db` now does the same one level up:
`Checkpoint` returns `db.ErrPoisoned`, and from then on every call that could
report success returns it too: `Checkpoint`, `Insert`, reads, `Commit`, `Check`,
DDL, `Close`. `Commit` matters most: it is the call a program reads as "my work
is accepted", so a transaction that is still open when the fsync fails cannot
commit. (A review found that `Commit` still returned `nil` here; it now asks the
database first, and a refused transaction stays open rather than "done".)
Nothing is retried; a test counts
the fsyncs after the failed one and finds 0. A checkpoint with free pages makes
3 fsyncs. The test fails each of the three in turn. Reopening is the only way
back, and whatever the reopened database shows is on the disk.

**What durability costs.** Inserts into one table on a real file (this Apple M1
Pro, APFS), with a checkpoint after every row, every 100, every 10,000. Three
runs of `BenchmarkInsertsWithACheckpointEvery`:

```
checkpoint every   time per row       rows per second     rows a crash can lose
1 row              8.98 - 9.24 ms     108 - 111           0
100 rows           110 - 111 µs       8,981 - 9,061       up to 99
10,000 rows        6.6 - 6.7 µs       148,320 - 151,089   up to 9,999
1 row, fake disk   23.7 - 24.4 µs     40,919 - 42,242     (no real fsync)
```

One checkpoint is two `fsync` calls of about 4 ms each. An insert is a few
microseconds. Syncing every row is about 1,350 times slower than every 10,000 rows.
On the fake disk the same work takes 24 µs, so the gap is the drive, not the
code. Every database has this dial: Postgres `synchronous_commit`, MySQL
`innodb_flush_log_at_trx_commit`, SQLite `PRAGMA synchronous`. They can leave it
on "safe" because they sync a small log, not whole pages, and let many commits
share one sync. That is `0x14`.

**Damage under a good checksum.** Older tests flipped bytes to check that the
catalog, heap and tree readers return errors and never panic. In a version 2
file the checksum now rejects those bytes first. So each layer has a twin test
that flips the same bytes in a real file and *restamps* the checksum (a small
helper, `internal/hostile`), so the reader behind the checksum is still reached:

```
layer       flips   old checksum kept   restamped: caught by the layer   unnoticed
db          160     160 caught          151                              9
heap        300     300 caught          131                              169
disktree    120     120 caught          82                               38
table       150     150 caught          85                               65
exec        100     100 caught          70                               30
```

"Unnoticed" means the flip landed in row bytes or unused space, where only a
checksum can see it. That column is the reason the checksum exists.

#### The fake disk (`internal/faultfs`, from `0x13-core`)

```
file "data.db"   cache    what ReadAt sees          [ page 0 v2 | page 1 v2 ]
                 pending  writes not yet on disk    0: write 0..4095  1: write 4096..8191
                 durable  what the drive holds      [ page 0 v1 | page 1 v1 ]
```

`Crash(plan)` cuts the power for all files at once; a plan says which pending
writes reached the drive and how many 512-byte sectors of each survive.
`Restart` models `kill -9`: the cache is kept, open handles die. `FailSyncs`
gives fsyncgate behaviour, and `GateSync` parks a sync on a channel so a test can
act while it waits (the meta-tear test above uses it). Its own model test ran
200 runs of 500 steps with 12,501 crashes; coverage 100%.

`pagestore.CreateFile(f)` and `OpenFile(f)` take any `fileio.File`, so a store can
live on `faultfs`. On success the store owns `f`; on error the caller still owns
it and must close it. Making the file's *name* durable is the caller's job
(`FS.SyncDir`); the path-based `Create` and `Open` still do it themselves.

#### How it is tested

- A model test writes, syncs, kills and cuts the power at random over a page file
  and checks every page after each crash: it must be a version that was really
  written, or fail its checksum. 120 seeds: 9,004 crashes, 3,015 torn pages, every
  one caught, none slipped through.
- A model test runs random copy-on-write work on a store over `faultfs`: 60 seeds
  of 250 steps, 755 kills, 1,527 power cuts, 1,444 failed checkpoints (244 of
  which a restart adopted), always reopening at an allowed checkpoint with every
  page byte-identical.
- 20 new hostile files damage bytes *without* fixing the checksum: each is
  rejected with `ErrCorrupt` plus `page.ErrChecksum`, or with `ErrBadVersion`,
  `ErrBadPageSize`, `ErrNotScuteDB` when the damage is in a field checked first.
- Every bit of the first 72 bytes of the meta page and of a free-list page is
  flipped, both with and without resealing the checksum: 3,456 opens.
- Fuzzers, 60 s each with `-parallel 2` on a shared machine, no failures (the
  last three run again after `Open` started rewriting pages):

  ```
  FuzzTornPagesNeverPassTheirChecksum                 83,322 runs   new
  FuzzVerifyNeverPanicsAndCatchesEverySingleBitFlip  4,123,097 runs   new
  FuzzOpenNeverPanicsOnArbitraryBytes               1,690,379 runs   new reseal mode
  FuzzDiskImageAgreesWithTheStore                      41,260 runs   new reseal mode
  FuzzCorruptPagesNeverPanic (disktree)                15,373 runs   unchanged, still no panic
  ```
- Sixteen bugs planted by hand, one at a time, each made a test fail. Among them:
  sealing the caller's page in place (the `-race` reader test caught it),
  checking the checksum before the version (every version-1 file became
  "corrupt"), the IEEE polynomial instead of Castagnoli, a zero checksum meaning
  "not checked", a checksum failure not wrapped as `ErrCorrupt`, the redo LSN not
  written by `Checkpoint`, the checkpoint LSN not read back by `Open`, `SetRedoLSN`
  not marking the store dirty, and a failed `Sync` that did not poison.
- A review then found three problems; each now has a test that fails without
  its fix: the burst claim (now stated with its limit, and the limit pinned),
  `nodepage.Describe` still calling the stored CRC "reserved", and the reopen
  hole above (a `pagestore` test for each way in: kill, discard, a failed open;
  and a B+Tree test of 600 keys, overwrites and deletes, through a failed fsync,
  a reopen and a power cut).
- It also listed thirteen planted bugs no test caught. Each is caught now:
  `File.Read` handing back the damaged page with the error, `SetCkptLSN` not
  marking the store dirty, `Verify` reading the meta page through the checksum
  (a bare `page.ErrChecksum`, not `ErrCorrupt`), `Verify` ignoring the LSNs,
  `Durable()` moving before the meta page's fsync, a refused `Create` leaking its
  file, a third fsync on a checkpoint with nothing free, the meta hexdump
  stopping before the checkpoint LSN, `DescribeMeta` never naming a damaged
  checksum, and the four LSN accessors without the mutex (caught by `-race`).
- Coverage, each package measured with `-cover` on its own tests: `page` 97.0%,
  `pagestore` 99.2%, `nodepage` 96.9%, `disktree` 97.0%, `faultfs` 100%.

Through the database (65 new tests, fuzz targets and benchmarks in all):

- The real `kill -9` test above: 5 children in a normal run, none under
  `-short`, plus the child that must refuse. It waits on a pipe, never on a clock.
- A model test does random inserts, updates, deletes, checkpoints, index drops
  and rebuilds, clean reopens, kills and power cuts on the fake disk, and keeps
  a plain map of what the last checkpoint held. 40 seeds: 7,858 row changes, 857
  checkpoints, 221 index drops and rebuilds, 344 clean reopens, 425 kills and 674
  power cuts, every one back at exactly its last checkpoint with `Check` passing.
- The same with a 6-frame pool, which writes pages early: 483 power cuts that
  keep no unsynced write, all exact. And 60 kills between checkpoints, where no
  promise holds: 44 came back at the checkpoint, 9 failed `Check`, 7 did not
  open, none panicked, and no row held a value that was never written.
- Torn pages, the three fsyncs of a checkpoint failing one by one, a failed
  fsync inside `Close` and inside DDL, a directory sync that fails, and a file
  handle count that must be zero after every failure.
- Every crash in the tests above happens at a quiet moment, or tears a page.
  Three more tests cover what was missing, a crash that leaves only *whole*
  pages of different ages: the transfer table above (all four outcomes
  pinned), the 60 checkpoints cut short, and the 60 kills after early pool
  writes. They state a limit, not a guarantee: when the log arrives, the
  expected outcome of each becomes "never a mix", and the tests change with it.
- `Commit` on a poisoned, broken or closed database: refused with the same
  error as every other call, the transaction left open, and a transaction that
  committed before the failure still answers "already committed".
- Fuzzers, 60 s each with `-parallel 2`, no failures:

  ```
  FuzzAnyCrashReopensTheDatabaseAtItsLastCheckpoint          120,385 runs   new
  FuzzOpenNeverPanicsOnADamagedFileWithAValidChecksum        207,697 runs   new
  FuzzOpenWithBitmapIndexesNeverPanicsWithAValidChecksum     240,343 runs   new
  FuzzOpenNeverPanicsOnADamagedFile                            4,861 runs   unchanged
  FuzzOpenWithBitmapIndexesNeverPanics                         7,328 runs   unchanged
  ```
- 25 more bugs planted by hand in the new code, one at a time, in a copy of the
  tree. 24 made a test fail (two of those first had to be rewritten, because
  they did not compile). Among them: `Create` not syncing the
  directory (the new database vanished in a power cut), `Options.FS` ignored, a
  file handle leaked when the store refuses the file, a failed fsync that did
  not poison, a poisoned database that still took inserts, a poisoned `Close`
  that returned `nil`, and the poison error losing its cause. One was missed:
  `Close` skipping its own poison check gave the right answer by luck, because
  the store below refused too. A new test now catches it (a table handle taken
  before the failure keeps changing pages; `Close` must still say poisoned and
  try no fsync).
- Coverage: `db` 95.4%, `hostile` 100%, `fileio` 96.7%.

**Existing tests changed by the format** (rule 9): the golden meta layout, the
describe-meta test, two torn-page tests and an end-of-file read test in `page`,
the oracle's independent decoder (now checks version 2, the LSNs and its own
CRC32-C), the bit-flip test, the nodepage real-file round trip, and three
raw-patch tests that now reseal the page so they still test the check they name.
The 81 hostile cases now reseal every page they damage, and fail if the checksum
is what rejected the file, so each still proves its own check. The hostile
fuzzer's follow-up now accepts an in-use page that fails its checksum, but
requires it to fail again after a checkpoint and reopen (the store never wrote it).

**Existing tests changed by the reopen fix** (rule 9): the oracle's write guard
flagged *any* write to a page in use at the last checkpoint. It now flags a write
that would change that page's bytes on the disk, so `Open`'s byte-for-byte copy
passes. Planting a copy that flips one byte makes the guard fire again, in the
three oracle tests and in the oracle fuzzer's seeds. In
`nodepage`, the byte-layout test's description of bytes 12..15 says "checksum"
instead of "reserved"; the bytes it checks did not change.

#### How the real ones do it

Postgres stores a 16-bit checksum in each page header, mixes the block number
into it, treats an all-zero page as new, and turns data checksums on by default
from version 18. InnoDB uses CRC32-C by default plus the doublewrite buffer.
SQLite has no page checksums unless you load the `cksumvfs` extension; its WAL
frames carry their own checksums. ZFS and btrfs checksum every block.

**Known limits**, each deliberate:

- Rows written after the last checkpoint are lost by any crash, and a crash
  while pages are written in place can damage the file (rule C10). `0x14` fixes
  both with the log.
- That damage is not always reported. A crash inside `Checkpoint`, or after
  the pool wrote a page early, can leave a file that opens and passes `Check`
  with some of the later changes and not the others. Only torn pages and
  rows that disagree with their indexes are noticed. Nothing in the file says
  "a checkpoint was in progress"; the log of `0x14` makes that unnecessary.
- Nothing stops the pool from writing pages between checkpoints. The `kill -9`
  test avoids it with a large pool and checks the counters; there is no option
  that forbids it.
- A poisoned database refuses every call made through `db` that could report
  success. `Begin`, `Tables`, `Pool`, `CatalogHead` and `CatalogSize` return no
  error, so they cannot refuse; `Abort` keeps answering "not supported yet". A
  `*table.Table` taken before the failure can still change pages in memory.
  They are never written, and `Close` still reports the poison.
- `db` syncs the directory that holds the file on `Create` and on `Open`. A
  file system passed in `Options.FS` is asked with `SyncDir(dir of path)`; only
  the real one also follows a symlink to the directory that really holds the
  file.

- An all-zero page is valid, so a page wiped to zeros reads as empty. A test pins
  this.
- Damage that crosses an edge of the checksum field (bytes 12..15) is not covered
  by the CRC's burst promise: 7 exact 4-byte patterns at bytes 9..16 pass
  `Verify`. A test pins them.
- Every `Open` rewrites every page handed out, so opening costs one pass over the
  file (64 MB: about 15 ms more here). From `0x14` the log can make it cheaper.
- The checksum covers the page id in the header, not the page's position. A
  whole valid page written to the wrong place passes it; the buffer pool's header
  id check (`ErrIDMismatch`) and the free list's own check catch that instead.
- `Verify` checks structure; it does not read every data page. A torn data page
  is found when something reads it.
- Nothing repairs a torn page before `0x14`.
- One meta page: a damaged first sector, which drives promise never happens, is
  now caught, but the store then refuses to open.
- The fake disk tears a write as a prefix of its sectors; a real drive can land a
  later sector without an earlier one.

### `0x14` Write-ahead log

A *log* is a diary the database writes **before** it acts. Before a page in the
data file may change on disk, a short note saying what changed is added to the
end of one file and made durable. If the power fails, the diary says what to do
again. This is the *write-ahead log* (WAL).

Why bother? Pages sit all over the data file, and making one durable costs a
write plus an `fsync` (the call that asks the operating system to put bytes on
the drive for real). A change to a B+Tree split touches three pages; a commit
that had to force all three would pay for three. With a log, the commit forces
one record at the end of one file, and the pages follow later, in any order.

**In short:** a database is now two files, `name` (the pages) and `name.wal`
(the log). Every *mini-transaction* (one structural step, rule C5) writes one
log record holding a full image or a byte diff of each page it changed. The
pool never writes a page before the log covers it. `Commit` makes the log
durable and writes no page. A checkpoint flushes everything and notes where
restart must begin. Opening a database replays the log ("redo") and ends with a
checkpoint.

**What is promised now (rule C10).** When `Commit` has returned, every change
made before it survives a kill and a power cut. In `0x13` the promise was
"back at the last checkpoint"; a crash between two checkpoints now loses
nothing that was committed. Below that line: every mini-transaction whose log
record was on disk when the power failed is fully there after restart, and
every tree and every heap passes its own `Validate`. There are no transactions
yet, so work that was *not* committed may come back in part (see "What a crash
can still do"). Undo, and "all of a transaction or none of it", arrive in
`0x15` and `0x16`.

#### Two files, and what Commit does

```
accounts.db        the page store of 0x09 - 0x13: 4096-byte pages, a meta page, checksums
accounts.db.wal    the log: a 32-byte header, then records back to back
```

`db.Create(path)` and `db.Open(path)` go through `recovery.Create` and
`recovery.Open` on the file system given in `Options.FS`. `db.LogPath(path)` is
`path + ".wal"`. A data file whose log is missing is refused with `ErrNoLog`,
and nothing is written.

```
tx.Insert / Update / Delete    change pages in the buffer pool; each step appends
                               one record to the log's buffer in memory
tx.Commit                      log.FlushAll(): write the buffer to the end of the
                               log file, fsync it, return. no page is written.
db.Checkpoint                  write every changed page, fsync, note the restart
                               point (the protocol is below)
```

An everyday picture: a shop that writes every sale in a till roll first and
tidies the shelves later. The till roll is the truth. If the lights go out,
the shelves are put right from the roll.

`Commit` flushes the whole log, not only its own records, so a row written
through a plain table handle (`db.Table(name).Insert`) becomes durable with the
next `Commit` or `Checkpoint` of anyone. A test checks that one `Commit` after
100 inserts makes exactly 1 `fsync` of the log, 0 of the data file, 0 page
writes, and that a second `Commit` with nothing new makes none.

A write that returned `nil` is still not durable by itself. That is "the lie of
`Write()`" from `0x13`, now with a way out: rows written and never committed
are gone after a power cut (when nothing else forced the log out), and rows
that were committed are all there.

#### The log file

One append-only file. A 32-byte header (`SCUTEWAL`, version 1, its own CRC),
then records back to back. Every number is big-endian.

```
record   offset size  field
         0      4     length        41 + payload
         4      4     crc32c        over every byte after this field
         8      8     lsn           the record's own byte offset
         16     8     prevRecLSN    the record just before it (a chain)
         24     1     type          1 MTR, 2 CKPT_BEGIN, 3 CKPT_END
         25     8     txn           0 for now
         33     8     txnPrevLSN    0 for now
         41     ...   payload
```

An *LSN* (log sequence number) names a record by its byte offset, so a smaller
LSN means "earlier". `Append` copies a record into memory and returns its LSN.
`Tail()` is where the next record goes. `FlushedLSN()` is an *end* offset: a
record is durable when its end is at or below it. `Flush(lsn)` returns once the
record that *starts* at `lsn`, and everything before it, is on disk.

`Open` stops at the first record that fails a check (length, CRC, `lsn` equal
to its offset, `prevRecLSN` naming the record before), cuts the file there,
**writes the bytes it just read back to the file**, `fsync`s, and only then
trusts it. It issues the cut **every time**, even when the file already looks
the right length: if an earlier `Open`'s `fsync` failed, its cut can sit in the
OS cache and look done while the old tail is still on the disk. A test plants
exactly that. So a torn or damaged tail is simply a shorter log.

Why write back bytes that are already there? Because reading a byte does not
prove the disk has it. After a failed `fsync` the operating system can keep the
bytes in its cache, mark them "clean", and never write them (the *fsyncgate*
story below). A later `fsync` then skips them. If `Open` trusted such bytes,
everything appended afterwards would sit behind a hole on the disk, and the
next power cut would cut the log at the hole. It is like copying your notes out
again before you build on them, instead of trusting a photo of the page. A
write makes the bytes "dirty" again, so the `fsync` that follows really puts
them on the disk. The cost is one extra pass over the log (in 1 MiB pieces):
opening a 64 MiB log took 46 ms with the write-back and 34 ms without.

The log core has 100% coverage, a crash model with 5,279 power cuts and a
fuzzer.

`Close` writes whatever is still in the buffer. `Discard` (new) closes without
writing it: a database that is poisoned or broken must not make half of a
failed catalog write durable on its way out.

#### One mini-transaction, one record

A mini-transaction (MTR) groups every page change of one structural step, such
as a whole B+Tree split. Its record's payload:

```
flags u8 (bit 0: undo present) | [undo length u32 | undo bytes] | entry count u16 | entries...

entry   kind u8 | page id u32 | ...
  ALLOC 1        page kind u8                 redo formats the page as new
  FREE  2        (nothing)                    the page goes back to the store
  IMAGE 3        the whole 4096-byte page     a full-page image (FPI)
  DIFF  4        range count u16, then per range: offset u16 | length u16 | bytes
```

Inside a record the ALLOCs come first, then one IMAGE or DIFF per changed page,
then the FREEs. The undo bytes (set by `MTR.SetUndo`) are carried but not read
yet; `0x15` gives them a meaning. From `make demo-wal`:

```
creating a B+Tree allocates its root leaf:
record at LSN 146: type MTR, 62 bytes (41 header + 21 payload), 2 entries
  ALLOC page 1 as a btree-leaf page
  DIFF  page 1: 1 changed byte ranges        <- the diff is from a freshly formatted page
         at    9,   1 bytes: 18

after a checkpoint, the first change to the root logs all of it:
record at LSN 334: type MTR, 4145 bytes (41 header + 4104 payload), 1 entries
  IMAGE page 1: the whole 4096-byte page

the next change to the same page logs only the bytes that moved:
record at LSN 4479: type MTR, 84 bytes (41 header + 43 payload), 1 entries
  DIFF  page 1: 3 changed byte ranges
         at    7,   5 bytes: 02 00 20 0F E9
         at   28,   4 bytes: 0F E9 00 0C
         at 4073,  12 bytes: 62 61 6E 61 6E 61 00 00 00 07 00 02   ("banana", its RowID)
```

`Commit` of an MTR builds the record **while it still holds every write
latch**, appends it, sets each changed frame's *pageLSN* (the LSN of the last
record that changed it, kept in memory) and marks it dirty, and only then
unlatches and unpins. A diff is computed from the *before-image*, the copy of
the page taken when the MTR write-latched it. An MTR that changed nothing logs
nothing. If the record cannot be written, the MTR rolls back exactly like
`Abort`.

One row operation is **several** records: an insert into a table with two
indexes is one record for the row in the heap and one for each index entry.
Dropping a table logs one FREE record per page (`table.FreePage`), so restart
frees the pages again.

#### Torn pages, and the two answers

A drive writes 512-byte *sectors* all or nothing, but a 4096-byte page is eight
of them. A power cut in the middle of a page write leaves a *torn page*: some
sectors new, some old. `0x13`'s checksum makes it an error. Now the log repairs
it. The first change to a page after it became clean is logged as a **full-page
image**, so redo can rebuild the page from the image alone and never needs to
read the torn copy (`pool.Install` writes the image into a frame without reading
the disk). That is Postgres's `full_page_writes`.

InnoDB answers the same problem the other way round, with the *doublewrite
buffer*: every page is first written, with an `fsync`, to a scratch area, and
only then to its real place. Its log stays small (no images), but every page is
written twice.

Through the database: a test cuts the power inside a checkpoint, keeps exactly
one of its page writes and tears it after 1 to 7 sectors. 42 such cuts. Each
time the page on disk fails its checksum before restart; restart opens, the
full `Check` passes, every committed row is there, `Verify` of the file passes,
and redo read 0 pages from the disk. In `0x13` the same test expected
`ErrCorrupt`.

#### The write-ahead rule

**The pool never writes a dirty page until the log is durable up to that page's
pageLSN.** One place enforces it: the function every page write goes through
(eviction, `Flush`, `FlushAll`, write-through `Unpin`). It reads the pageLSN
under the frame's read latch and calls `log.Flush(pageLSN)` first if needed. A
failed log flush stops the page write and leaves the page dirty.

A test wraps the fake disk's files and checks every data-page write against the
*durable* bytes of the log: 1,147 page writes, 118 log fsyncs, 1,060 writes of
logged pages checked, none early. A pool with a log refuses `Unpin(f, true)`
with `ErrUnlogged`: every change must go through an MTR.

This rule is why a small pool is safe now. A pool that runs out of frames
writes pages long before any checkpoint (it *steals* them). In `0x13` the
kill -9 test had to refuse such a run. Now the same child, with 12 frames, 366
evictions and 257 early page writes, is killed and comes back with all 2,700
committed rows.

#### Dirty pages and "clean"

The pool keeps a *dirty page table* (DPT): each page changed since it was last
known clean, with its *recLSN* (the first record that dirtied it). A page leaves
the table only when a write of its latest version was followed by an `fsync`
(rule C12: a write without an `fsync` can still tear). The FPI decision ("is
this page in the table?") is made under the page's write latch (C14).

#### Checkpoint (the quiesced form of C12)

`db.Checkpoint` takes the database gate and every table's lock, so no MTR runs,
and then:

```
0  only if the DPT has more entries than one CKPT_BEGIN holds (87,375):
   pool.FlushAll(); mark := pool.WriteMark(); pagestore.Sync(); pool.MarkSynced(mark)
                                    every page is written and fsynced, so the DPT is empty
1  redoLSN := log.Tail()
2  append CKPT_BEGIN { redoLSN u64, nextTxnID u64 (0), ATT count u32 (0), DPT count u32, (page u32, recLSN u64)... }
3  pool.FlushAll()                  every dirty page written (each after its log)
4  log.FlushAll()
5  mark := pool.WriteMark(); pagestore.Checkpoint(); pool.MarkSynced(mark)
                                    the store's first fsync makes step 3 durable
6  append CKPT_END { beginLSN u64 } and flush it
7  store.SetRedoLSN(redoLSN); store.SetCkptLSN(endLSN)      memory only
8  pagestore.Checkpoint() once more   (db only) the restart point is on disk now
```

Steps 0-7 are `recovery.Checkpoint`. After step 7 the data file's restart point
lags one checkpoint behind, which is safe (restart reads a little more log).
`db` adds step 8 so that restart really begins at the last checkpoint, and so
that the pages of a dropped table are reusable as soon as the DDL returns: a
freed page becomes reusable only once the durable restart point has passed its
FREE record (C13). The price: a checkpoint makes 6 `fsync`s of the data file
where `0x13` made 3. A power cut between step 7 and step 8 just leaves the
lagging form. DDL still ends with a checkpoint, because `SetRoot` is not logged.

A test watches the order on the fake disk: every dirty page written before the
data fsync, the log durable past CKPT_BEGIN before it, past CKPT_END after it.

Step 0 exists because the DPT has no upper bound: a page stays in it until a
data `fsync` follows its write, and only a checkpoint does that, so the table
grows with every page changed since the last checkpoint, whatever the pool
size. CKPT_BEGIN is one log record of at most 1 MiB, room for 87,375 entries
(about 341 MB of changed pages). Before step 0 existed, a bigger table made
`Checkpoint` fail, then `Close`, then every later `Open` (restart ends with the
same checkpoint, after redo has rebuilt the same table). Now the checkpoint
first writes and `fsync`s the pages, which empties the table, and the record
is small. Restart's last checkpoint takes the same path. Checked at full size
once, on real files: 87,475 rows of about 2.1 KB in one commit with a 256-frame
pool (100 more rows than the record has room for pages), then
Checkpoint, Close and Open. All three worked and the rows were there. That run
took 225 s, so it is not part of the test suite; the suite lowers the limit
instead (see "How it is tested").

#### Page lifetimes (C13)

`pagestore.Allocate` writes a fresh page and moves "next page" in memory; none of
that is logged by the store. So ALLOC entries carry the page kind, and redo
calls the idempotent `pagestore.EnsureAllocated(id, kind)` and formats the page
itself. FREE entries are redone with `EnsureFreedAt(id, lsn)`. Analysis finds
each page's **last** ALLOC or FREE in the window. Redo skips all of a page's
records before its last ALLOC, and all of them if its last op is a FREE.

#### Restart (C16, without undo yet)

```
pagestore.OpenFile -> wal.Open -> analysis -> lifetimes -> physical redo -> checkpoint
   -> sync the directory -> read the catalog from the redone pages
   -> open heaps (rebuild free-space maps) and trees, rebuild bitmap indexes -> accept work
```

- **Analysis** reads from the data file's restart point to the end of the log:
  it notes each page's last ALLOC/FREE and the last complete checkpoint.
- **Redo** replays whole records only: ALLOC formats, IMAGE is installed
  without reading, DIFF is applied to the page as it stands. It needs no
  catalog: it works on page ids.
- **A full flushing checkpoint**, before anything new may start.
- Only then does `db` read the catalog. Bitmap indexes live in memory and are
  rebuilt from the rows redo brought back; a test checks a bitmap lookup after
  a power cut.

`db.Recovery()` reports what restart did. After a kill with 60 committed rows
in the log it shows images and diffs applied; after a clean `Close` it shows 0
records replayed; after a checkpoint and 5 more committed inserts it starts
exactly at that checkpoint.

Redo is safe to repeat: every page's first record in the window is an image or
an allocation. The crash sweeps assert that redo read 0 pages from disk.

#### Group commit

One flusher goroutine does all log writing; callers that arrive while an
`fsync` runs share the next one. The tests have no sleeps: a gate on the fake
disk holds fsync #1, a hook reports when N more committers are asleep, the gate
opens, and the count must be exactly 2 fsyncs. Through `db` (`tx.Insert` +
`tx.Commit` per goroutine) this is checked with 1, 2, 16 and 48 waiting
committers. A failed log `fsync` poisons the log, and through it the database:
`Commit` returns `ErrPoisoned`, the transaction stays open, nothing retries the
fsync, and only a reopen gets the database back (the 2018 *fsyncgate* story:
after a failed `fsync` Linux marks the cached pages clean, so a second `fsync`
says "ok" without writing them). The reopen is safe because `Open` writes the
log back before it trusts it (see "The log file" above): rows committed after
the reopen survive a later power cut, and so does a checkpoint. The rows of the
commit that *failed* are another matter: they were never promised, and they
come back if the cache still held them and are gone if the power went first.

**Measured** on an Apple M1 Pro, APFS, real files, shared machine.

```
through the database (go test -bench, 300 commits per line)

  one row, then                      time per row    rows per second
  Commit (1 committer)               4.32 ms         232       268 log bytes per commit
  Checkpoint                         26.74 ms        37

  committers   time per commit   commits per second   commits per fsync
   1           4.32 ms           232                  1.00
   4           2.01 ms           498                  2.00
  16           0.62 ms           1,618                7.90
  64           0.16 ms           6,377                30.0

restart (fake disk, so this is CPU only)
  1,000 committed rows in the log     2,000 records,   259 KiB    2.4 ms
  10,000 committed rows in the log   20,000 records, 2,508 KiB   17.7 ms
```

A commit costs one `fsync`, about 4 ms here, however many rows it covers. A
checkpoint per row costs 6.2 times that, because it writes pages and makes
several fsyncs. And commits share: 64 committers got 27 times the commits per
second of one. From `make demo-wal`: 200 rows with a Checkpoint after each
wrote 609 pages and 2,531,241 log bytes (a full image of each page after every
checkpoint); with a Commit after each, 0 pages and 90,006 log bytes.

The same two questions one layer down (`internal/recovery`, three runs each):

```
make one 64-byte change durable
  append to the log + fsync           3.95 - 4.04 ms     118 log bytes per change
  no log: write the page + fsync      3.86 - 4.16 ms

group commit (MTR + Commit per goroutine)
  committers   time per commit    commits per fsync
   1           3.85 - 4.25 ms     1.01
   4           1.85 - 2.18 ms     2.00
  16           0.46 - 0.49 ms     7.90 - 8.11
  64           0.13 - 0.14 ms     27.3 - 30.0
```

#### What a crash can still do

Without undo, the durable log can end between two records of one operation,
if that operation was not committed. Three honest pictures, each pinned by a
test that cuts the log at **every** record:

- **Rows.** 14 operations, 46 records. The 15 cuts at an operation boundary
  reopen exactly as the model stood there and pass the full `Check`. The 31
  cuts inside an operation reopen, every tree and heap validates on its own,
  and every row holds a value that was written; 28 of them fail the full
  `Check`, because a row is there and one of its index entries is not.
- **DDL.** Create table, drop table, create index, drop index: 172 cuts. Every
  one reopens with the tables and rows of before or after the DDL, never
  between. 12 pass `Check`; 160 leave pages that nothing owns (`ErrLeaked`):
  a half-built index, or a dropped table whose pages were not all freed yet.
- **A catalog larger than one heap record** (4,014 bytes) is stored in several
  records, and each is its own log record. Of 6 places to cut the log inside
  one `CREATE TABLE` on such a catalog, 5 open and 1 stops with
  `ErrBadCatalog`. This is a real limit until DDL can be undone.

`db.Validate()` (new) is the check that matches this step's promise: the
catalog heap, every table's heap and trees, the checksum of every page in use
as it is **on the disk**, and no cross-checks. The last part reads the file,
not the buffer pool: the meta page, the free-list pages, and every allocated
page (`pagestore.VerifyPages`, new). A page that is free, or freed and waiting
for a checkpoint, holds no data and is skipped. So a page that went bad on the
disk is found even while a good copy of it is still cached. `db.Check()` is the full check; it needs every operation whole.

#### How it is tested

Through the database (`internal/db`):

- **Seeded crash model, large pool** (2,048 frames, 40 seeds): 6,811 row
  changes, 1,286 commits, 628 checkpoints, 213 index drops and rebuilds, 345
  clean reopens, 432 kills, 689 power cuts (keep none, keep all, random halves
  with torn sectors). The model notes the log position after every operation.
  Every crash reopened with exactly what was committed, checkpointed or made
  durable by DDL; the 2,240 changes after that point were gone.
- **Small pool** (3 frames, 20 seeds, every crash plan): 256 kills and 396
  power cuts. 413 reopened exactly at an operation boundary at or after the
  last commit; 239 found the log cut inside one operation, and there every
  structure validated on its own and no row held an unwritten value.
- **60 kills between commits** with a 3-frame pool: all opened; 40 inside an
  operation, 20 at a boundary.
- **Power cut inside a checkpoint**: 60 cuts each keeping a random half of the
  checkpoint's page writes (201 in all): every one reopened exact. A transfer
  between two accounts, cut 4 ways: 2 of the cuts leave half of the transfer
  in the data file alone, and all 4 restarts show the whole transfer. In
  `0x13` the same test had to show 2 files with money made or lost.
- **Real kill -9** (5 child processes): rows checkpointed, more committed,
  more written and never committed, SIGKILL. Each reopened with exactly the
  committed rows; the largest replayed 10,281 log records. A sixth child with a
  12-frame pool that wrote 257 pages early came back with all 2,700 rows.
- **Concurrent writers** under `-race`: 6 goroutines on two tables, a commit
  after every row, the power cut while they run: every row whose `Commit` had
  returned is there.
- **Damaged logs**: 185 logs with a flipped bit or a cut opened and validated
  (183 of them damaged after the last checkpoint, where a damaged record is
  just the end of the log and the database must open); 5 with damage in the
  header or at the restart point were refused. `FuzzOpenNeverPanicsOnADamagedLog` ran 1,100,378 times
  in 60 s, `FuzzAnyCrashReopensTheDatabaseWithExactlyItsCommittedWork`
  18,660 times, no failure. An earlier run of the second one found a
  flaw in the *test's* model (an update that changes nothing logs nothing, so
  two model states shared one log position); the input is kept as a seed.
- **Fsync failures**: each of a checkpoint's 6 data fsyncs fails in turn; a log
  fsync fails inside `Commit`. Always `ErrPoisoned`, never a retry, and the
  reopened database holds every committed row.
- **Reopening after a failed log fsync** (4 tests): the fsync of a commit
  fails, then Close and Open, or a kill and Open; or the first or the second
  log fsync of `Open` itself fails and `Open` is tried again. Each time more
  rows are committed, the power is cut, and every one of them must be there;
  a checkpoint and a clean Close after the reopen must leave a file that still
  opens after a power cut. Before the write-back in `Open`, 60 of 60 such rows
  were lost and the checkpointed file never opened again.
- **A dirty page table that does not fit** (2 tests through `db`, 3 in
  `recovery`): the limit is lowered from 87,375 to 32 (16 in `recovery`) for
  the test, more pages than that are changed, and Checkpoint, Close, a power
  cut and two restarts must all work with every committed row present.
- **A damaged page under a good cached copy**: one byte of a table's heap page
  is flipped in the file after a checkpoint; `Validate` must report a checksum
  error.

One layer down (`internal/recovery`, `internal/bufpool`, `internal/wal`):

- **Crash sweep**: 200 runs of random work on a Coarse tree, a Crabbing tree
  and a heap through a 20-frame logging pool. 216,449 operations, 1,000 power
  cuts (204 KeepNone, 204 KeepAll, 203 KeepPrefix, 389 RandomPlan with torn
  sectors; 182 inside a checkpoint's data `fsync`, 174 after it but before
  CKPT_END was durable, 133 after a clean `Close`, 179 inside a log flush, 272
  followed by a second cut inside restart's own checkpoint). 185 data pages
  were torn by the cuts and all repaired. Redo installed 11,097 images, applied
  33,013 diffs, formatted 2,191 pages, skipped 418 entries, read 0 pages.
- **Cut anywhere**: 40 seeds, a power cut at a random `fsync` or at any data or
  log write, one restart in three cut again.
- Unit tests for the record format, the image/diff choice, the DPT, the WAL
  rule, `Install`, `Redo`, every analysis error, `Create` cut at each fsync.
- Fuzzers: `FuzzDecodeLogRecordNeverPanicsAndRoundTrips` 3,866,717 runs,
  `FuzzCheckpointRecordsNeverPanicAndRoundTrip` 1,090,382 runs in 60 s each.

**Bugs planted on purpose.** 24 realistic bugs were put into this step's new
code one at a time, each in a copy of the tree and each still compiling: Commit
without the flush; the transaction marked done before the flush; a poisoned
log not treated as poison; a failed commit that does not poison; a checkpoint
that leaves its restart point in memory; a poisoned or a broken database that
flushes on Close instead of discarding; `Discard` that writes the tail (in
`recovery` and in `wal`); a running flush told "closed"; DDL frees that are
not logged; a missing log reported as a missing database; Open without its
directory sync; `SyncParent` bypassed; `Check` blind to leaked pages; an
unallocated owned page called a leak; `Validate` skipping tables, trees or the
heap; the `Source` option ignored; Create without its checkpoint; Close not
mapping a failed fsync to poison; the restart report dropped; usability
checked after the flush. 23 were caught by the tests as they stood. One was
not (a broken database flushing on Close), and a new test now catches it.
The pool half had its own 15 planted bugs and a 267-change mutation pass.

Coverage: `db` 95.6%, `wal` 100%, `recovery` 98.3%, `table` 97.8%, `bufpool`
99.5%, `pagestore` 99.2%. `go test ./internal/db` takes about 28 s.

#### The `0x13` tests that changed

Rule C10 changed the promise, so the tests that said "back at the last
checkpoint" now say "every committed change". None was deleted. The main ones:

| `0x13` test said | it now says |
|---|---|
| rows never checkpointed are gone after a power cut | rows committed but never checkpointed survive; rows never *committed* are gone |
| checkpointed rows survive every crash plan | checkpointed and committed rows survive every crash plan |
| a kill falls back to the checkpoint | a kill loses nothing; redo brings back every committed row |
| a torn page is reported when read | a torn page is repaired from the log |
| a real kill -9 keeps exactly the rows of the last checkpoint | it keeps every committed row and drops the uncommitted ones |
| the kill child refuses to say ready when its pool wrote pages early (2 tests) | the child is killed anyway and comes back whole |
| random work with crashes reopens at the last checkpoint (test and fuzzer) | it reopens with exactly the committed work |
| a small pool loses nothing checkpointed when no late write survives | a small pool loses nothing committed under any crash plan |
| before the log, a cut inside a checkpoint can leave half a transfer (3 "before the log" tests) | with the log it never does (3 "with the log" tests) |
| a failed checkpoint fsync leaves the state before or after | it leaves the committed state |

Three tests count things that moved: a checkpoint's data fsyncs (3 to 6), the
directory syncs and files of Create and Open (two files now), and the rows left
after a poisoned Close (the committed ones stay). The full list, test by test
with reasons, is in the integration notes of this step.

#### How the real ones do it

- **Postgres** writes one WAL record per low-level operation, each with
  `xl_prev` and a CRC-32C. Every page header holds the LSN of its last change
  (`pd_lsn`), so redo skips records a page already has. `full_page_writes`
  puts a page image in the WAL the first time a page changes after each
  checkpoint. Its checkpoints are fuzzy (ScuteDB gets there in `0x16`). A
  commit is a WAL flush; `commit_delay` and `commit_siblings` tune how long it
  waits for company, which is group commit.
- **MySQL InnoDB** groups the redo of one mini-transaction (`mtr_t`, the name
  ScuteDB borrows), uses a byte-offset LSN, and handles torn pages with the
  doublewrite buffer instead of images. `innodb_flush_log_at_trx_commit=1`
  is "fsync the log at every commit"; 2 and 0 trade the last second for speed.
- **SQLite** in WAL mode appends whole new page versions to the `-wal` file
  (the same two-file shape as here) and readers look there first; a checkpoint
  copies pages back. There are no diffs and no redo pass: the log *is* the
  newer pages.

#### Known limits

- **No undo.** Uncommitted work can survive a crash in part, a crash inside
  DDL can leak pages, and a catalog larger than one heap record can be left
  unreadable (all three are measured above). `0x15` and `0x16` fix them.
- **`Commit` is a log flush, not a transaction.** It makes everything written
  so far durable, by anyone. `Abort` still returns `ErrNotSupported`.
- **Checkpoints are quiesced**: nothing else runs during one. `0x16` makes
  them fuzzy. A checkpoint also costs 6 data fsyncs now (see step 8).
- **No pageLSN on disk.** The page header has no room left, so redo cannot ask
  a page "do you already have this change?" It relies on every page's first
  record in the window being an image or an allocation, and replays everything
  from there.
- **The log only grows**: no segments, no trimming of records before the
  restart point. `Open` reads all of it and writes all of it back, so opening
  gets slower as the log grows (46 ms for 64 MiB here).
- A new database refuses to be created over a log file that already exists,
  and leaves the new, empty data file behind; remove both files and try again.
- After a failed log `fsync` and a kill without a power cut, the OS cache can
  still show log bytes the disk never got. `Open` uses them, but only after
  writing them back and `fsync`ing, so nothing later depends on bytes the disk
  lacks. What stays odd: a `Commit` that returned `ErrPoisoned` can still show
  up after the reopen. A test pins it at the database level: after a failed
  `Commit` and a kill, all of its rows are there; after a power cut, none.
  The data file has no such write-back: a failed data `fsync` poisons the
  store, and the log replays those pages at the next restart.
- If a logged FREE fails at the pool after the record is written, the record
  says freed and the page is not; restart will free it. A test shows it for a
  `DROP INDEX` whose frees were refused.
- `SetRoot` is not logged; DDL (which sets roots) must checkpoint.
- `NextTxnID` and the ATT are written as zero until `0x15`.
- Records hold at most 4,096 entries and 1 MiB; a checkpoint's DPT is limited
  to 87,375 pages and its ATT to 65,531 transactions. A bigger DPT is handled
  (step 0 of the checkpoint: write and fsync the pages first). That works
  because checkpoints are quiesced; a fuzzy checkpoint (`0x16`) will have to
  split the table over several records instead. The DPT itself is still an
  unbounded map in memory, one entry per page changed since the last checkpoint.
- `Validate` holds the page store's lock while it reads every page in use, so
  page reads and writes of other goroutines wait for it.
- `go test -race ./internal/db` takes about 110 s here, more than the
  ~90 s this project aims for: every crash case now replays a log.

---

## Layout

```
cmd/scutedb-demo/     the runnable experiments
internal/
  core/             PageID, RowID, shared errors
  fileio/           File interface + OSFile, Truncate, Datasync; the FS interface and its OS implementation
  index/            Index interface
  storage/          Engine interface
  naive/            the throwaway from 0x01
  page/             fixed-size pages, header codec, header decoder, CRC32-C checksum stamped on write and checked on read
  codec/            value encoding (compact) and key encoding (ordered)
  nullbits/         null bitmaps and SQL three-valued logic
  slots/            fixed-size, aligned record slots inside a page
  btree/            in-memory B+Tree: search, insert, split, range scans, delete
  nodepage/         the on-disk byte layout of a B+Tree node
  pagestore/        page allocation, free list, meta page (format v2), checkpoints, poisoning after a failed fsync, idempotent allocate and free for redo, VerifyPages
  bufpool/          buffer pool: frames, pins, latches, mini-transactions, LRU / Clock / LRU-K, logging (full-page images, diffs, the write-ahead rule)
  disktree/         the B+Tree on disk: nodepage pages reached through the pool, coarse lock or latch crabbing
  heap/             heap file: slotted pages, stable RowIDs, forwarding slots, free space map
  latch/            lock striping, ordered locking, a cancellable mutex
  record/           typed values, the row format, schema evolution, order-preserving composite keys
  catalog/          tables, schema history, indexes, DDL checks, the catalog as bytes
  table/            a table: heap + unique, non-unique and bitmap indexes, one maintain path, row expressions, the checker
  bitmap/           roaring bitmap: array and bitmap containers, set operations, strict Decode
  exec/             Volcano operators (SeqScan, IndexScan, BitmapAnd, Filter, Project, Limit), predicates, a small planner, Explain, Update/Delete by Where
  db/               a database file: catalog rows behind a fixed head page, DDL, checkpoint, page accounting, Begin/Tx, Options.FS, poisoning, opens through recovery (data file + .wal), Commit = log flush
  faultfs/          fake disk: page cache vs disk, power cuts, torn sectors, failed and gated fsync (0x13)
  hostile/          test helper: a store on the fake disk, and page edits that keep or restamp the checksum (0x13)
  wal/              the write-ahead log file: records, group commit, torn-tail cut, poisoning, Discard (0x14)
  recovery/         checkpoint (quiesced), restart: analysis, page lifetimes, physical redo; the Store db opens through (0x14)
```

## Conventions

- Go 1.22+, standard library only. No dependencies, on purpose.
- `gofmt` and `go vet` clean before every commit.
- Comments are omitted; the reasoning lives here and in commit messages.
- Every step ships with a test, and where bytes are involved, a hexdump.

## License

MIT — see [LICENSE](LICENSE).

Copyright (c) 2026 Syed Suhail Ahmed.

`ScuteDB` has no third-party dependencies, so there are no license-compatibility
constraints to check.
