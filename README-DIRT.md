# Assignment 3 — DIRT Inference Rule Discovery on AWS EMR

A distributed implementation of the **DIRT (Discovery of Inference Rules from Text)** algorithm using a six-stage MapReduce pipeline on Amazon EMR. Given a corpus of syntactic dependency parse trees, the system discovers pairs of semantically equivalent inference rules — e.g. learning that *"X cause Y"* entails *"X result in Y"*.

---

## Architecture overview

See [`architecture.svg`](./architecture.svg) for the full system diagram.

```
App.java ──RunJobFlow──► EMR Cluster (3 × m5.xlarge)
                                │
     ┌──────────────────────────┼───────────────────────┐
     ▼                          ▼                       ▼
Syntactic N-grams (S3)   pos/neg-preds (S3)         JAR (S3)
     │
  Job 1 — DirtMapper + DirtReducer → S3: job1
     │                    │
     │             globals.txt (extracted) ──► Distributed Cache
     │
  Job 2 — MiMapper + MiReducer (reads cache) → S3: job2
     │                    │
     ├────────────────────┤
     ▼                    ▼
 PathStrength          Job 3 — SimMapper + SimReducer
 S(p,slot)=Σ MI    shared fillers for test pairs → S3: job3
     │                    │
     │                 Job 4 — IntersectionSumReducer
     │                 I(p1,p2,slot) = Σ contributions → S3: job4
     │                    │
     └────────────┬────────┘
               Job 5A — MultipleInputs join (I + S)
               emits I · S_left · S_right → S3: job5A
                    │
               Job 5B — sim(p1,p2,slot) = I / (S1+S2)
                    │
               Job 6  — Sim(p1,p2) = √(simX × simY) → S3: final
```

---

## Components

### `App.java` — EMR launcher

Reads AWS credentials from environment variables and submits a single-step EMR job flow:

- **Cluster**: 3 × `m5.xlarge` (1 master + 2 core nodes), EMR release `emr-6.10.0`
- **Arguments passed to step**: `inputPath posPredsPath negPredsPath outputPath`
- Cluster auto-terminates when the step finishes

### `DirtExtraction.java` — six chained MapReduce jobs

#### Job 1 — Path extraction & count aggregation

Parses raw syntactic N-gram lines and emits four types of count facts per bigram.

| Component | Role |
|---|---|
| `DirtMapper` | Tokenises the dependency parse (`word/POS/dep/idx` format). Identifies the head verb (must be a verb; auxiliary verbs are skipped via Snowball stemmer). Extracts X (nsubj noun), Y (dobj/pobj noun), and optional preposition. Emits four keys per occurrence: `(p, slot, w)`, `(p, slot, *)`, `(*, slot, w)`, `(TOTAL, slot)`. |
| `DirtReducer` | Sums all counts for each composite key. |

**Path format**: `X verb [prep] Y` — e.g. `X caus Y`, `X result in Y`, `X die of Y`.

After Job 1, global statistics (`*` and `TOTAL` rows) are extracted from the output into `globals.txt` and added to the Distributed Cache for Job 2.

#### Job 2 — Mutual Information MI(p, slot, w)

Computes how strongly each word `w` is associated with a given path `p` and slot `X`/`Y`.

| Component | Role |
|---|---|
| `MiMapper` | Filters out global rows; re-keys as `(p, slot) → (w, count)`. |
| `MiReducer` | Reads `c(*, slot, w)` and `TOTAL_slot` from Distributed Cache, then computes: `MI = log( c(p,s,w) × N_s / c(p,s,*) × c(*,s,w) )`. Negative MI is clamped to 0. |

Output: `p TAB slot TAB word TAB MI_score`

#### PathStrength — S(p, slot)

Runs in parallel with Job 3 using Job 2 output.

`S(p, slot) = Σ_w MI(p, slot, w)` — the total informativeness of a path for a given slot.

#### Job 3 — Shared filler contributions

Finds pairs of paths from the test set that share a slot filler and accumulates their MI contributions.

| Component | Role |
|---|---|
| `SimMapper` | Loads test path templates from Distributed Cache (pos/neg-preds). Filters Job 2 output to only those paths, re-keying by `(slot, word)`. |
| `SimReducer` | For each `(slot, word)` group, enumerates all pairs of paths `(p1, p2)` that appear in the test set. Emits `MI_i + MI_j` as the contribution of word `w` to `(p1, p2, slot)`. |

#### Job 4 — Intersection sum I(p1, p2, slot)

Sums all per-word contributions across all shared fillers:

`I(p1, p2, slot) = Σ_w (MI(p1,slot,w) + MI(p2,slot,w))`

#### Job 5A — Join I with S(p, slot)

Uses `MultipleInputs` to join two data sources:

- `jobAIntersectionMapper` (reads Job 4): tags records with `L` (left path perspective)
- `jobAStrengthMapper` (reads PathStrength): tags records with `S`
- `jobAReducer`: joins on `(p, slot)`, emitting `(p1, p2, slot, side, I, S)` for each direction

#### Job 5B — Per-slot similarity

`sim(p1, p2, slot) = I(p1, p2, slot) / (S(p1, slot) + S(p2, slot))`

Implemented by `SimSlotMapper` + `SimSlotReducer`.

#### Job 6 — Final similarity score

Combines the X-slot and Y-slot similarities with the geometric mean:

`Sim(p1, p2) = √(sim(p1,p2,X) × sim(p1,p2,Y))`

Implemented by `PairSimMapper` + `finalCalculationReducer`. Pairs for which both simX and simY are not positive are suppressed.

---

## Input format

Standard syntactic N-gram format (tab-separated):

```
cause    cause/VB/ROOT/0 fire/NN/nsubj/1 damage/NN/dobj/2    12
```

Fields: `head_word TAB syntactic_parse TAB frequency`.

Each token in the parse is `word/POS/dependency/head_index`.

---

## Predicate test files

`positive-preds.txt` and `negative-preds.txt` contain one path-pair per line:

```
X cause Y    X result in Y
X die of Y   X kill Y
```

Paths use the template format `X verb [prep] Y` (verbs are stemmed at runtime).

---

## Output format

Final output — one inference rule pair per line:

```
X caus Y    X result in Y    1.0
X die of Y  X kill Y         1.0
X indic Y   X manifest by Y  0.9999999999999999
```

Score of `1.0` means perfect overlap between the slot-filler distributions of the two paths.

---

## Sample results

| Path 1 | Path 2 | Similarity |
|---|---|---|
| X cause Y | X result in Y | 1.0 |
| X die of Y | X kill Y | 1.0 |
| X indicate Y | X manifest by Y | ~1.0 |

---

## How to run

### Prerequisites

- Java 17, Maven
- AWS credentials in environment variables:
  ```bash
  export AWS_ACCESS_KEY_ID=...
  export AWS_SECRET_ACCESS_KEY=...
  export AWS_SESSION_TOKEN=...   # if using temporary credentials
  ```
- Pre-upload to S3:
  - `s3://mtmv-bguproject/DIRTProject/jar/DIRT-MapReduce-Assignment-1.0-SNAPSHOT.jar`
  - `s3://mtmv-bguproject/DIRTProject/positive-preds.txt`
  - `s3://mtmv-bguproject/DIRTProject/negative-preds.txt`
  - Input corpus under `s3://mtmv-bguproject/DIRTProject/input_100/`

### Build

```bash
cd DIRT-MapReduce-Assignment
mvn package -DskipTests
```

### Launch

```bash
java -jar target/DIRT-MapReduce-Assignment-1.0-SNAPSHOT.jar
```

The EMR job flow ID is printed to stdout. The cluster self-terminates when all six jobs complete.

---

## AWS resources used

| Resource | Value | Purpose |
|---|---|---|
| EMR release | `emr-6.10.0` | Managed Hadoop cluster |
| Instance type | `m5.xlarge` | Master + core nodes (×3 total) |
| S3 bucket | `mtmv-bguproject` | JAR, predicates, corpus, intermediate outputs, logs |
| IAM roles | `EMR_DefaultRole` / `EMR_EC2_DefaultRole` | Service and instance permissions |

---

## Design notes

- **Distributed Cache** (`globals.txt`): global word statistics extracted after Job 1 and broadcast to all reducers in Job 2 — avoids a full join MapReduce job.
- **MultipleInputs** in Job 5A: allows two differently-shaped datasets (intersection scores and path strengths) to flow into a single reducer with different mapper logic per source.
- **Snowball stemmer**: applied to both head verbs and slot-filling nouns so that morphological variants (`cause` / `causing`, `disease` / `diseases`) are treated as the same item.
- **Auxiliary verb filter**: verbs like *be*, *have*, *do* are discarded by `DirtMapper` as they contribute no semantic content to inference rules.
- **Path normalisation**: `Y verb X` templates are flipped to canonical `X verb Y` form so path pairs are compared consistently regardless of argument order in the source sentence.
- **Safety guard** in `SimReducer`: groups with more than 5000 paths are skipped to prevent quadratic blowup on very frequent verbs.
