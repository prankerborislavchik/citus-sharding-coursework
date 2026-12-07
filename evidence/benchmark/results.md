# Citus / PostgreSQL measurements
Complete benchmark matrix. The completion record, calibration, configuration IDs and environment/generator acceptance flags were verified.

Measured runs: 120. Scenario groups: 24.

TPS = successful measured operations / measured wall-clock seconds. Latency describes successful measured operations in milliseconds. Per-run p95 uses linear interpolation at rank (n − 1) × 0.95 in the sorted samples (zero-based rank; Hyndman–Fan type 7). Median uses the middle sample or the arithmetic mean of the two middle samples.

Each scenario reports the median of the independent per-run metrics and their minimum and maximum. Samples from different repeats are not pooled. The chart error bars show the repeat range, not confidence intervals.

| Backend | Orders | Clients | Operation | Operations / warmup | Repeats | TPS median [min, max] | p95 ms median [min, max] |
|---|---:|---:|---|---:|---:|---:|---:|
| citus | 9600 | 1 | aggregate | 672 / 32 | 5 | 130.370 [126.949, 130.864] | 8.733 [8.592, 9.137] |
| citus | 9600 | 1 | insert | 1632 / 32 | 5 | 454.631 [419.674, 498.720] | 3.188 [2.864, 3.602] |
| citus | 9600 | 1 | recent | 4832 / 32 | 5 | 944.032 [880.471, 946.242] | 1.304 [1.251, 1.509] |
| citus | 9600 | 8 | aggregate | 672 / 32 | 5 | 20.712 [19.938, 21.244] | 602.061 [595.094, 608.561] |
| citus | 9600 | 8 | insert | 1632 / 32 | 5 | 1229.955 [828.190, 1251.851] | 11.655 [9.501, 21.531] |
| citus | 9600 | 8 | recent | 4832 / 32 | 5 | 1849.018 [1776.192, 1899.547] | 5.958 [5.213, 6.707] |
| citus | 96000 | 1 | aggregate | 64 / 32 | 5 | 6.346 [5.118, 11.179] | 200.843 [110.163, 281.569] |
| citus | 96000 | 1 | insert | 2336 / 32 | 5 | 430.406 [387.534, 462.170] | 3.163 [2.965, 3.650] |
| citus | 96000 | 1 | recent | 1280 / 32 | 5 | 257.634 [228.922, 261.031] | 4.502 [4.422, 5.753] |
| citus | 96000 | 8 | aggregate | 64 / 32 | 5 | 4.584 [4.247, 4.694] | 2298.182 [2138.847, 2753.844] |
| citus | 96000 | 8 | insert | 2336 / 32 | 5 | 506.373 [412.089, 607.448] | 35.229 [30.348, 40.959] |
| citus | 96000 | 8 | recent | 1280 / 32 | 5 | 191.242 [168.561, 210.089] | 93.834 [92.371, 96.694] |
| postgres | 9600 | 1 | aggregate | 672 / 32 | 5 | 129.834 [125.506, 134.491] | 9.480 [8.588, 10.473] |
| postgres | 9600 | 1 | insert | 1632 / 32 | 5 | 678.866 [649.395, 690.593] | 2.128 [1.901, 2.411] |
| postgres | 9600 | 1 | recent | 4832 / 32 | 5 | 1350.451 [1342.798, 1356.002] | 0.888 [0.884, 0.916] |
| postgres | 9600 | 8 | aggregate | 672 / 32 | 5 | 215.001 [198.269, 217.938] | 83.471 [82.830, 85.525] |
| postgres | 9600 | 8 | insert | 1632 / 32 | 5 | 1926.696 [1739.532, 2054.311] | 5.786 [5.135, 6.805] |
| postgres | 9600 | 8 | recent | 4832 / 32 | 5 | 3797.390 [3475.407, 3967.519] | 2.606 [2.416, 2.645] |
| postgres | 96000 | 1 | aggregate | 64 / 32 | 5 | 6.056 [5.695, 12.184] | 183.491 [86.112, 194.598] |
| postgres | 96000 | 1 | insert | 2336 / 32 | 5 | 691.880 [603.815, 780.125] | 1.889 [1.728, 2.859] |
| postgres | 96000 | 1 | recent | 1280 / 32 | 5 | 286.454 [257.128, 288.223] | 3.958 [3.889, 5.184] |
| postgres | 96000 | 8 | aggregate | 64 / 32 | 5 | 15.332 [15.118, 15.554] | 577.149 [575.411, 583.134] |
| postgres | 96000 | 8 | insert | 2336 / 32 | 5 | 903.246 [788.034, 996.010] | 12.489 [11.038, 15.041] |
| postgres | 96000 | 8 | recent | 1280 / 32 | 5 | 319.421 [305.210, 405.864] | 73.647 [68.911, 75.674] |

![Throughput](throughput.png)

![p95 latency](p95.png)

Accepted measured source files are listed below. Machine-readable tables: [runs](summary-runs.csv), [groups](summary.csv). Vector charts: [throughput](throughput.svg), [p95](p95.svg).

These are measurements for the recorded scenarios, not a claim that either database is universally faster. Resource allocation, data validity and query plans must accompany any interpretation.

Rejected environmental attempts: 9 (calibration: 2; measured: 7).

The [continuation manifest](resume-manifest.json) was validated. Each scheduled slot uses its first admissible attempt; TPS and latency are not selection criteria. Rejected attempts remain retained and are excluded from the measured statistics above. Calibration probes are also excluded from those statistics.

All rejected attempts: [machine-readable table](rejected-attempts.csv).

| Kind | Slot | Attempt | Reason | Raw metadata | Raw samples |
|---|---|---:|---|---|---|
| calibration | citus-9600-1-insert-r1 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/calibration/citus-9600-1-insert-r1/0001/runs/citus-9600-1-insert-r1.json) | [CSV](attempts/calibration/citus-9600-1-insert-r1/0001/runs/citus-9600-1-insert-r1.csv) |
| calibration | postgres-9600-1-aggregate-r1 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/calibration/postgres-9600-1-aggregate-r1/0001/runs/postgres-9600-1-aggregate-r1.json) | [CSV](attempts/calibration/postgres-9600-1-aggregate-r1/0001/runs/postgres-9600-1-aggregate-r1.csv) |
| measured | postgres-9600-8-recent-r5 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/postgres-9600-8-recent-r5/0001/runs/postgres-9600-8-recent-r5.json) | [CSV](attempts/measured/postgres-9600-8-recent-r5/0001/runs/postgres-9600-8-recent-r5.csv) |
| measured | citus-96000-1-insert-r4 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/citus-96000-1-insert-r4/0001/runs/citus-96000-1-insert-r4.json) | [CSV](attempts/measured/citus-96000-1-insert-r4/0001/runs/citus-96000-1-insert-r4.csv) |
| measured | citus-96000-1-recent-r4 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/citus-96000-1-recent-r4/0001/runs/citus-96000-1-recent-r4.json) | [CSV](attempts/measured/citus-96000-1-recent-r4/0001/runs/citus-96000-1-recent-r4.csv) |
| measured | citus-96000-1-recent-r4 | 2 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/citus-96000-1-recent-r4/0002/runs/citus-96000-1-recent-r4.json) | [CSV](attempts/measured/citus-96000-1-recent-r4/0002/runs/citus-96000-1-recent-r4.csv) |
| measured | citus-96000-1-aggregate-r5 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/citus-96000-1-aggregate-r5/0001/runs/citus-96000-1-aggregate-r5.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r5/0001/runs/citus-96000-1-aggregate-r5.csv) |
| measured | postgres-96000-8-insert-r1 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/postgres-96000-8-insert-r1/0001/runs/postgres-96000-8-insert-r1.json) | [CSV](attempts/measured/postgres-96000-8-insert-r1/0001/runs/postgres-96000-8-insert-r1.csv) |
| measured | citus-96000-8-insert-r3 | 1 | observed swap/load/background CPU exceeded unchanged thresholds | [JSON](attempts/measured/citus-96000-8-insert-r3/0001/runs/citus-96000-8-insert-r3.json) | [CSV](attempts/measured/citus-96000-8-insert-r3/0001/runs/citus-96000-8-insert-r3.csv) |

Accepted measured inputs, in schedule order:

| Run | Raw metadata | Raw samples |
|---|---|---|
| postgres-9600-1-insert-r1 | [JSON](attempts/measured/postgres-9600-1-insert-r1/0001/runs/postgres-9600-1-insert-r1.json) | [CSV](attempts/measured/postgres-9600-1-insert-r1/0001/runs/postgres-9600-1-insert-r1.csv) |
| citus-9600-1-insert-r1 | [JSON](attempts/measured/citus-9600-1-insert-r1/0001/runs/citus-9600-1-insert-r1.json) | [CSV](attempts/measured/citus-9600-1-insert-r1/0001/runs/citus-9600-1-insert-r1.csv) |
| citus-9600-1-insert-r2 | [JSON](attempts/measured/citus-9600-1-insert-r2/0001/runs/citus-9600-1-insert-r2.json) | [CSV](attempts/measured/citus-9600-1-insert-r2/0001/runs/citus-9600-1-insert-r2.csv) |
| postgres-9600-1-insert-r2 | [JSON](attempts/measured/postgres-9600-1-insert-r2/0001/runs/postgres-9600-1-insert-r2.json) | [CSV](attempts/measured/postgres-9600-1-insert-r2/0001/runs/postgres-9600-1-insert-r2.csv) |
| postgres-9600-1-insert-r3 | [JSON](attempts/measured/postgres-9600-1-insert-r3/0001/runs/postgres-9600-1-insert-r3.json) | [CSV](attempts/measured/postgres-9600-1-insert-r3/0001/runs/postgres-9600-1-insert-r3.csv) |
| citus-9600-1-insert-r3 | [JSON](attempts/measured/citus-9600-1-insert-r3/0001/runs/citus-9600-1-insert-r3.json) | [CSV](attempts/measured/citus-9600-1-insert-r3/0001/runs/citus-9600-1-insert-r3.csv) |
| citus-9600-1-insert-r4 | [JSON](attempts/measured/citus-9600-1-insert-r4/0001/runs/citus-9600-1-insert-r4.json) | [CSV](attempts/measured/citus-9600-1-insert-r4/0001/runs/citus-9600-1-insert-r4.csv) |
| postgres-9600-1-insert-r4 | [JSON](attempts/measured/postgres-9600-1-insert-r4/0001/runs/postgres-9600-1-insert-r4.json) | [CSV](attempts/measured/postgres-9600-1-insert-r4/0001/runs/postgres-9600-1-insert-r4.csv) |
| postgres-9600-1-insert-r5 | [JSON](attempts/measured/postgres-9600-1-insert-r5/0001/runs/postgres-9600-1-insert-r5.json) | [CSV](attempts/measured/postgres-9600-1-insert-r5/0001/runs/postgres-9600-1-insert-r5.csv) |
| citus-9600-1-insert-r5 | [JSON](attempts/measured/citus-9600-1-insert-r5/0001/runs/citus-9600-1-insert-r5.json) | [CSV](attempts/measured/citus-9600-1-insert-r5/0001/runs/citus-9600-1-insert-r5.csv) |
| postgres-9600-1-recent-r1 | [JSON](attempts/measured/postgres-9600-1-recent-r1/0001/runs/postgres-9600-1-recent-r1.json) | [CSV](attempts/measured/postgres-9600-1-recent-r1/0001/runs/postgres-9600-1-recent-r1.csv) |
| citus-9600-1-recent-r1 | [JSON](attempts/measured/citus-9600-1-recent-r1/0001/runs/citus-9600-1-recent-r1.json) | [CSV](attempts/measured/citus-9600-1-recent-r1/0001/runs/citus-9600-1-recent-r1.csv) |
| citus-9600-1-recent-r2 | [JSON](attempts/measured/citus-9600-1-recent-r2/0001/runs/citus-9600-1-recent-r2.json) | [CSV](attempts/measured/citus-9600-1-recent-r2/0001/runs/citus-9600-1-recent-r2.csv) |
| postgres-9600-1-recent-r2 | [JSON](attempts/measured/postgres-9600-1-recent-r2/0001/runs/postgres-9600-1-recent-r2.json) | [CSV](attempts/measured/postgres-9600-1-recent-r2/0001/runs/postgres-9600-1-recent-r2.csv) |
| postgres-9600-1-recent-r3 | [JSON](attempts/measured/postgres-9600-1-recent-r3/0001/runs/postgres-9600-1-recent-r3.json) | [CSV](attempts/measured/postgres-9600-1-recent-r3/0001/runs/postgres-9600-1-recent-r3.csv) |
| citus-9600-1-recent-r3 | [JSON](attempts/measured/citus-9600-1-recent-r3/0001/runs/citus-9600-1-recent-r3.json) | [CSV](attempts/measured/citus-9600-1-recent-r3/0001/runs/citus-9600-1-recent-r3.csv) |
| citus-9600-1-recent-r4 | [JSON](attempts/measured/citus-9600-1-recent-r4/0001/runs/citus-9600-1-recent-r4.json) | [CSV](attempts/measured/citus-9600-1-recent-r4/0001/runs/citus-9600-1-recent-r4.csv) |
| postgres-9600-1-recent-r4 | [JSON](attempts/measured/postgres-9600-1-recent-r4/0001/runs/postgres-9600-1-recent-r4.json) | [CSV](attempts/measured/postgres-9600-1-recent-r4/0001/runs/postgres-9600-1-recent-r4.csv) |
| postgres-9600-1-recent-r5 | [JSON](attempts/measured/postgres-9600-1-recent-r5/0001/runs/postgres-9600-1-recent-r5.json) | [CSV](attempts/measured/postgres-9600-1-recent-r5/0001/runs/postgres-9600-1-recent-r5.csv) |
| citus-9600-1-recent-r5 | [JSON](attempts/measured/citus-9600-1-recent-r5/0001/runs/citus-9600-1-recent-r5.json) | [CSV](attempts/measured/citus-9600-1-recent-r5/0001/runs/citus-9600-1-recent-r5.csv) |
| postgres-9600-1-aggregate-r1 | [JSON](attempts/measured/postgres-9600-1-aggregate-r1/0001/runs/postgres-9600-1-aggregate-r1.json) | [CSV](attempts/measured/postgres-9600-1-aggregate-r1/0001/runs/postgres-9600-1-aggregate-r1.csv) |
| citus-9600-1-aggregate-r1 | [JSON](attempts/measured/citus-9600-1-aggregate-r1/0001/runs/citus-9600-1-aggregate-r1.json) | [CSV](attempts/measured/citus-9600-1-aggregate-r1/0001/runs/citus-9600-1-aggregate-r1.csv) |
| citus-9600-1-aggregate-r2 | [JSON](attempts/measured/citus-9600-1-aggregate-r2/0001/runs/citus-9600-1-aggregate-r2.json) | [CSV](attempts/measured/citus-9600-1-aggregate-r2/0001/runs/citus-9600-1-aggregate-r2.csv) |
| postgres-9600-1-aggregate-r2 | [JSON](attempts/measured/postgres-9600-1-aggregate-r2/0001/runs/postgres-9600-1-aggregate-r2.json) | [CSV](attempts/measured/postgres-9600-1-aggregate-r2/0001/runs/postgres-9600-1-aggregate-r2.csv) |
| postgres-9600-1-aggregate-r3 | [JSON](attempts/measured/postgres-9600-1-aggregate-r3/0001/runs/postgres-9600-1-aggregate-r3.json) | [CSV](attempts/measured/postgres-9600-1-aggregate-r3/0001/runs/postgres-9600-1-aggregate-r3.csv) |
| citus-9600-1-aggregate-r3 | [JSON](attempts/measured/citus-9600-1-aggregate-r3/0001/runs/citus-9600-1-aggregate-r3.json) | [CSV](attempts/measured/citus-9600-1-aggregate-r3/0001/runs/citus-9600-1-aggregate-r3.csv) |
| citus-9600-1-aggregate-r4 | [JSON](attempts/measured/citus-9600-1-aggregate-r4/0001/runs/citus-9600-1-aggregate-r4.json) | [CSV](attempts/measured/citus-9600-1-aggregate-r4/0001/runs/citus-9600-1-aggregate-r4.csv) |
| postgres-9600-1-aggregate-r4 | [JSON](attempts/measured/postgres-9600-1-aggregate-r4/0001/runs/postgres-9600-1-aggregate-r4.json) | [CSV](attempts/measured/postgres-9600-1-aggregate-r4/0001/runs/postgres-9600-1-aggregate-r4.csv) |
| postgres-9600-1-aggregate-r5 | [JSON](attempts/measured/postgres-9600-1-aggregate-r5/0001/runs/postgres-9600-1-aggregate-r5.json) | [CSV](attempts/measured/postgres-9600-1-aggregate-r5/0001/runs/postgres-9600-1-aggregate-r5.csv) |
| citus-9600-1-aggregate-r5 | [JSON](attempts/measured/citus-9600-1-aggregate-r5/0001/runs/citus-9600-1-aggregate-r5.json) | [CSV](attempts/measured/citus-9600-1-aggregate-r5/0001/runs/citus-9600-1-aggregate-r5.csv) |
| postgres-9600-8-insert-r1 | [JSON](attempts/measured/postgres-9600-8-insert-r1/0001/runs/postgres-9600-8-insert-r1.json) | [CSV](attempts/measured/postgres-9600-8-insert-r1/0001/runs/postgres-9600-8-insert-r1.csv) |
| citus-9600-8-insert-r1 | [JSON](attempts/measured/citus-9600-8-insert-r1/0001/runs/citus-9600-8-insert-r1.json) | [CSV](attempts/measured/citus-9600-8-insert-r1/0001/runs/citus-9600-8-insert-r1.csv) |
| citus-9600-8-insert-r2 | [JSON](attempts/measured/citus-9600-8-insert-r2/0001/runs/citus-9600-8-insert-r2.json) | [CSV](attempts/measured/citus-9600-8-insert-r2/0001/runs/citus-9600-8-insert-r2.csv) |
| postgres-9600-8-insert-r2 | [JSON](attempts/measured/postgres-9600-8-insert-r2/0001/runs/postgres-9600-8-insert-r2.json) | [CSV](attempts/measured/postgres-9600-8-insert-r2/0001/runs/postgres-9600-8-insert-r2.csv) |
| postgres-9600-8-insert-r3 | [JSON](attempts/measured/postgres-9600-8-insert-r3/0001/runs/postgres-9600-8-insert-r3.json) | [CSV](attempts/measured/postgres-9600-8-insert-r3/0001/runs/postgres-9600-8-insert-r3.csv) |
| citus-9600-8-insert-r3 | [JSON](attempts/measured/citus-9600-8-insert-r3/0001/runs/citus-9600-8-insert-r3.json) | [CSV](attempts/measured/citus-9600-8-insert-r3/0001/runs/citus-9600-8-insert-r3.csv) |
| citus-9600-8-insert-r4 | [JSON](attempts/measured/citus-9600-8-insert-r4/0001/runs/citus-9600-8-insert-r4.json) | [CSV](attempts/measured/citus-9600-8-insert-r4/0001/runs/citus-9600-8-insert-r4.csv) |
| postgres-9600-8-insert-r4 | [JSON](attempts/measured/postgres-9600-8-insert-r4/0001/runs/postgres-9600-8-insert-r4.json) | [CSV](attempts/measured/postgres-9600-8-insert-r4/0001/runs/postgres-9600-8-insert-r4.csv) |
| postgres-9600-8-insert-r5 | [JSON](attempts/measured/postgres-9600-8-insert-r5/0001/runs/postgres-9600-8-insert-r5.json) | [CSV](attempts/measured/postgres-9600-8-insert-r5/0001/runs/postgres-9600-8-insert-r5.csv) |
| citus-9600-8-insert-r5 | [JSON](attempts/measured/citus-9600-8-insert-r5/0001/runs/citus-9600-8-insert-r5.json) | [CSV](attempts/measured/citus-9600-8-insert-r5/0001/runs/citus-9600-8-insert-r5.csv) |
| postgres-9600-8-recent-r1 | [JSON](attempts/measured/postgres-9600-8-recent-r1/0001/runs/postgres-9600-8-recent-r1.json) | [CSV](attempts/measured/postgres-9600-8-recent-r1/0001/runs/postgres-9600-8-recent-r1.csv) |
| citus-9600-8-recent-r1 | [JSON](attempts/measured/citus-9600-8-recent-r1/0001/runs/citus-9600-8-recent-r1.json) | [CSV](attempts/measured/citus-9600-8-recent-r1/0001/runs/citus-9600-8-recent-r1.csv) |
| citus-9600-8-recent-r2 | [JSON](attempts/measured/citus-9600-8-recent-r2/0001/runs/citus-9600-8-recent-r2.json) | [CSV](attempts/measured/citus-9600-8-recent-r2/0001/runs/citus-9600-8-recent-r2.csv) |
| postgres-9600-8-recent-r2 | [JSON](attempts/measured/postgres-9600-8-recent-r2/0001/runs/postgres-9600-8-recent-r2.json) | [CSV](attempts/measured/postgres-9600-8-recent-r2/0001/runs/postgres-9600-8-recent-r2.csv) |
| postgres-9600-8-recent-r3 | [JSON](attempts/measured/postgres-9600-8-recent-r3/0001/runs/postgres-9600-8-recent-r3.json) | [CSV](attempts/measured/postgres-9600-8-recent-r3/0001/runs/postgres-9600-8-recent-r3.csv) |
| citus-9600-8-recent-r3 | [JSON](attempts/measured/citus-9600-8-recent-r3/0001/runs/citus-9600-8-recent-r3.json) | [CSV](attempts/measured/citus-9600-8-recent-r3/0001/runs/citus-9600-8-recent-r3.csv) |
| citus-9600-8-recent-r4 | [JSON](attempts/measured/citus-9600-8-recent-r4/0001/runs/citus-9600-8-recent-r4.json) | [CSV](attempts/measured/citus-9600-8-recent-r4/0001/runs/citus-9600-8-recent-r4.csv) |
| postgres-9600-8-recent-r4 | [JSON](attempts/measured/postgres-9600-8-recent-r4/0001/runs/postgres-9600-8-recent-r4.json) | [CSV](attempts/measured/postgres-9600-8-recent-r4/0001/runs/postgres-9600-8-recent-r4.csv) |
| postgres-9600-8-recent-r5 | [JSON](attempts/measured/postgres-9600-8-recent-r5/0002/runs/postgres-9600-8-recent-r5.json) | [CSV](attempts/measured/postgres-9600-8-recent-r5/0002/runs/postgres-9600-8-recent-r5.csv) |
| citus-9600-8-recent-r5 | [JSON](attempts/measured/citus-9600-8-recent-r5/0001/runs/citus-9600-8-recent-r5.json) | [CSV](attempts/measured/citus-9600-8-recent-r5/0001/runs/citus-9600-8-recent-r5.csv) |
| postgres-9600-8-aggregate-r1 | [JSON](attempts/measured/postgres-9600-8-aggregate-r1/0001/runs/postgres-9600-8-aggregate-r1.json) | [CSV](attempts/measured/postgres-9600-8-aggregate-r1/0001/runs/postgres-9600-8-aggregate-r1.csv) |
| citus-9600-8-aggregate-r1 | [JSON](attempts/measured/citus-9600-8-aggregate-r1/0001/runs/citus-9600-8-aggregate-r1.json) | [CSV](attempts/measured/citus-9600-8-aggregate-r1/0001/runs/citus-9600-8-aggregate-r1.csv) |
| citus-9600-8-aggregate-r2 | [JSON](attempts/measured/citus-9600-8-aggregate-r2/0001/runs/citus-9600-8-aggregate-r2.json) | [CSV](attempts/measured/citus-9600-8-aggregate-r2/0001/runs/citus-9600-8-aggregate-r2.csv) |
| postgres-9600-8-aggregate-r2 | [JSON](attempts/measured/postgres-9600-8-aggregate-r2/0001/runs/postgres-9600-8-aggregate-r2.json) | [CSV](attempts/measured/postgres-9600-8-aggregate-r2/0001/runs/postgres-9600-8-aggregate-r2.csv) |
| postgres-9600-8-aggregate-r3 | [JSON](attempts/measured/postgres-9600-8-aggregate-r3/0001/runs/postgres-9600-8-aggregate-r3.json) | [CSV](attempts/measured/postgres-9600-8-aggregate-r3/0001/runs/postgres-9600-8-aggregate-r3.csv) |
| citus-9600-8-aggregate-r3 | [JSON](attempts/measured/citus-9600-8-aggregate-r3/0001/runs/citus-9600-8-aggregate-r3.json) | [CSV](attempts/measured/citus-9600-8-aggregate-r3/0001/runs/citus-9600-8-aggregate-r3.csv) |
| citus-9600-8-aggregate-r4 | [JSON](attempts/measured/citus-9600-8-aggregate-r4/0001/runs/citus-9600-8-aggregate-r4.json) | [CSV](attempts/measured/citus-9600-8-aggregate-r4/0001/runs/citus-9600-8-aggregate-r4.csv) |
| postgres-9600-8-aggregate-r4 | [JSON](attempts/measured/postgres-9600-8-aggregate-r4/0001/runs/postgres-9600-8-aggregate-r4.json) | [CSV](attempts/measured/postgres-9600-8-aggregate-r4/0001/runs/postgres-9600-8-aggregate-r4.csv) |
| postgres-9600-8-aggregate-r5 | [JSON](attempts/measured/postgres-9600-8-aggregate-r5/0001/runs/postgres-9600-8-aggregate-r5.json) | [CSV](attempts/measured/postgres-9600-8-aggregate-r5/0001/runs/postgres-9600-8-aggregate-r5.csv) |
| citus-9600-8-aggregate-r5 | [JSON](attempts/measured/citus-9600-8-aggregate-r5/0001/runs/citus-9600-8-aggregate-r5.json) | [CSV](attempts/measured/citus-9600-8-aggregate-r5/0001/runs/citus-9600-8-aggregate-r5.csv) |
| postgres-96000-1-insert-r1 | [JSON](attempts/measured/postgres-96000-1-insert-r1/0001/runs/postgres-96000-1-insert-r1.json) | [CSV](attempts/measured/postgres-96000-1-insert-r1/0001/runs/postgres-96000-1-insert-r1.csv) |
| citus-96000-1-insert-r1 | [JSON](attempts/measured/citus-96000-1-insert-r1/0001/runs/citus-96000-1-insert-r1.json) | [CSV](attempts/measured/citus-96000-1-insert-r1/0001/runs/citus-96000-1-insert-r1.csv) |
| citus-96000-1-insert-r2 | [JSON](attempts/measured/citus-96000-1-insert-r2/0001/runs/citus-96000-1-insert-r2.json) | [CSV](attempts/measured/citus-96000-1-insert-r2/0001/runs/citus-96000-1-insert-r2.csv) |
| postgres-96000-1-insert-r2 | [JSON](attempts/measured/postgres-96000-1-insert-r2/0001/runs/postgres-96000-1-insert-r2.json) | [CSV](attempts/measured/postgres-96000-1-insert-r2/0001/runs/postgres-96000-1-insert-r2.csv) |
| postgres-96000-1-insert-r3 | [JSON](attempts/measured/postgres-96000-1-insert-r3/0001/runs/postgres-96000-1-insert-r3.json) | [CSV](attempts/measured/postgres-96000-1-insert-r3/0001/runs/postgres-96000-1-insert-r3.csv) |
| citus-96000-1-insert-r3 | [JSON](attempts/measured/citus-96000-1-insert-r3/0001/runs/citus-96000-1-insert-r3.json) | [CSV](attempts/measured/citus-96000-1-insert-r3/0001/runs/citus-96000-1-insert-r3.csv) |
| citus-96000-1-insert-r4 | [JSON](attempts/measured/citus-96000-1-insert-r4/0002/runs/citus-96000-1-insert-r4.json) | [CSV](attempts/measured/citus-96000-1-insert-r4/0002/runs/citus-96000-1-insert-r4.csv) |
| postgres-96000-1-insert-r4 | [JSON](attempts/measured/postgres-96000-1-insert-r4/0001/runs/postgres-96000-1-insert-r4.json) | [CSV](attempts/measured/postgres-96000-1-insert-r4/0001/runs/postgres-96000-1-insert-r4.csv) |
| postgres-96000-1-insert-r5 | [JSON](attempts/measured/postgres-96000-1-insert-r5/0001/runs/postgres-96000-1-insert-r5.json) | [CSV](attempts/measured/postgres-96000-1-insert-r5/0001/runs/postgres-96000-1-insert-r5.csv) |
| citus-96000-1-insert-r5 | [JSON](attempts/measured/citus-96000-1-insert-r5/0001/runs/citus-96000-1-insert-r5.json) | [CSV](attempts/measured/citus-96000-1-insert-r5/0001/runs/citus-96000-1-insert-r5.csv) |
| postgres-96000-1-recent-r1 | [JSON](attempts/measured/postgres-96000-1-recent-r1/0001/runs/postgres-96000-1-recent-r1.json) | [CSV](attempts/measured/postgres-96000-1-recent-r1/0001/runs/postgres-96000-1-recent-r1.csv) |
| citus-96000-1-recent-r1 | [JSON](attempts/measured/citus-96000-1-recent-r1/0001/runs/citus-96000-1-recent-r1.json) | [CSV](attempts/measured/citus-96000-1-recent-r1/0001/runs/citus-96000-1-recent-r1.csv) |
| citus-96000-1-recent-r2 | [JSON](attempts/measured/citus-96000-1-recent-r2/0001/runs/citus-96000-1-recent-r2.json) | [CSV](attempts/measured/citus-96000-1-recent-r2/0001/runs/citus-96000-1-recent-r2.csv) |
| postgres-96000-1-recent-r2 | [JSON](attempts/measured/postgres-96000-1-recent-r2/0001/runs/postgres-96000-1-recent-r2.json) | [CSV](attempts/measured/postgres-96000-1-recent-r2/0001/runs/postgres-96000-1-recent-r2.csv) |
| postgres-96000-1-recent-r3 | [JSON](attempts/measured/postgres-96000-1-recent-r3/0001/runs/postgres-96000-1-recent-r3.json) | [CSV](attempts/measured/postgres-96000-1-recent-r3/0001/runs/postgres-96000-1-recent-r3.csv) |
| citus-96000-1-recent-r3 | [JSON](attempts/measured/citus-96000-1-recent-r3/0001/runs/citus-96000-1-recent-r3.json) | [CSV](attempts/measured/citus-96000-1-recent-r3/0001/runs/citus-96000-1-recent-r3.csv) |
| citus-96000-1-recent-r4 | [JSON](attempts/measured/citus-96000-1-recent-r4/0003/runs/citus-96000-1-recent-r4.json) | [CSV](attempts/measured/citus-96000-1-recent-r4/0003/runs/citus-96000-1-recent-r4.csv) |
| postgres-96000-1-recent-r4 | [JSON](attempts/measured/postgres-96000-1-recent-r4/0001/runs/postgres-96000-1-recent-r4.json) | [CSV](attempts/measured/postgres-96000-1-recent-r4/0001/runs/postgres-96000-1-recent-r4.csv) |
| postgres-96000-1-recent-r5 | [JSON](attempts/measured/postgres-96000-1-recent-r5/0001/runs/postgres-96000-1-recent-r5.json) | [CSV](attempts/measured/postgres-96000-1-recent-r5/0001/runs/postgres-96000-1-recent-r5.csv) |
| citus-96000-1-recent-r5 | [JSON](attempts/measured/citus-96000-1-recent-r5/0001/runs/citus-96000-1-recent-r5.json) | [CSV](attempts/measured/citus-96000-1-recent-r5/0001/runs/citus-96000-1-recent-r5.csv) |
| postgres-96000-1-aggregate-r1 | [JSON](attempts/measured/postgres-96000-1-aggregate-r1/0001/runs/postgres-96000-1-aggregate-r1.json) | [CSV](attempts/measured/postgres-96000-1-aggregate-r1/0001/runs/postgres-96000-1-aggregate-r1.csv) |
| citus-96000-1-aggregate-r1 | [JSON](attempts/measured/citus-96000-1-aggregate-r1/0001/runs/citus-96000-1-aggregate-r1.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r1/0001/runs/citus-96000-1-aggregate-r1.csv) |
| citus-96000-1-aggregate-r2 | [JSON](attempts/measured/citus-96000-1-aggregate-r2/0001/runs/citus-96000-1-aggregate-r2.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r2/0001/runs/citus-96000-1-aggregate-r2.csv) |
| postgres-96000-1-aggregate-r2 | [JSON](attempts/measured/postgres-96000-1-aggregate-r2/0001/runs/postgres-96000-1-aggregate-r2.json) | [CSV](attempts/measured/postgres-96000-1-aggregate-r2/0001/runs/postgres-96000-1-aggregate-r2.csv) |
| postgres-96000-1-aggregate-r3 | [JSON](attempts/measured/postgres-96000-1-aggregate-r3/0001/runs/postgres-96000-1-aggregate-r3.json) | [CSV](attempts/measured/postgres-96000-1-aggregate-r3/0001/runs/postgres-96000-1-aggregate-r3.csv) |
| citus-96000-1-aggregate-r3 | [JSON](attempts/measured/citus-96000-1-aggregate-r3/0001/runs/citus-96000-1-aggregate-r3.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r3/0001/runs/citus-96000-1-aggregate-r3.csv) |
| citus-96000-1-aggregate-r4 | [JSON](attempts/measured/citus-96000-1-aggregate-r4/0001/runs/citus-96000-1-aggregate-r4.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r4/0001/runs/citus-96000-1-aggregate-r4.csv) |
| postgres-96000-1-aggregate-r4 | [JSON](attempts/measured/postgres-96000-1-aggregate-r4/0001/runs/postgres-96000-1-aggregate-r4.json) | [CSV](attempts/measured/postgres-96000-1-aggregate-r4/0001/runs/postgres-96000-1-aggregate-r4.csv) |
| postgres-96000-1-aggregate-r5 | [JSON](attempts/measured/postgres-96000-1-aggregate-r5/0001/runs/postgres-96000-1-aggregate-r5.json) | [CSV](attempts/measured/postgres-96000-1-aggregate-r5/0001/runs/postgres-96000-1-aggregate-r5.csv) |
| citus-96000-1-aggregate-r5 | [JSON](attempts/measured/citus-96000-1-aggregate-r5/0002/runs/citus-96000-1-aggregate-r5.json) | [CSV](attempts/measured/citus-96000-1-aggregate-r5/0002/runs/citus-96000-1-aggregate-r5.csv) |
| postgres-96000-8-insert-r1 | [JSON](attempts/measured/postgres-96000-8-insert-r1/0002/runs/postgres-96000-8-insert-r1.json) | [CSV](attempts/measured/postgres-96000-8-insert-r1/0002/runs/postgres-96000-8-insert-r1.csv) |
| citus-96000-8-insert-r1 | [JSON](attempts/measured/citus-96000-8-insert-r1/0001/runs/citus-96000-8-insert-r1.json) | [CSV](attempts/measured/citus-96000-8-insert-r1/0001/runs/citus-96000-8-insert-r1.csv) |
| citus-96000-8-insert-r2 | [JSON](attempts/measured/citus-96000-8-insert-r2/0001/runs/citus-96000-8-insert-r2.json) | [CSV](attempts/measured/citus-96000-8-insert-r2/0001/runs/citus-96000-8-insert-r2.csv) |
| postgres-96000-8-insert-r2 | [JSON](attempts/measured/postgres-96000-8-insert-r2/0001/runs/postgres-96000-8-insert-r2.json) | [CSV](attempts/measured/postgres-96000-8-insert-r2/0001/runs/postgres-96000-8-insert-r2.csv) |
| postgres-96000-8-insert-r3 | [JSON](attempts/measured/postgres-96000-8-insert-r3/0001/runs/postgres-96000-8-insert-r3.json) | [CSV](attempts/measured/postgres-96000-8-insert-r3/0001/runs/postgres-96000-8-insert-r3.csv) |
| citus-96000-8-insert-r3 | [JSON](attempts/measured/citus-96000-8-insert-r3/0002/runs/citus-96000-8-insert-r3.json) | [CSV](attempts/measured/citus-96000-8-insert-r3/0002/runs/citus-96000-8-insert-r3.csv) |
| citus-96000-8-insert-r4 | [JSON](attempts/measured/citus-96000-8-insert-r4/0001/runs/citus-96000-8-insert-r4.json) | [CSV](attempts/measured/citus-96000-8-insert-r4/0001/runs/citus-96000-8-insert-r4.csv) |
| postgres-96000-8-insert-r4 | [JSON](attempts/measured/postgres-96000-8-insert-r4/0001/runs/postgres-96000-8-insert-r4.json) | [CSV](attempts/measured/postgres-96000-8-insert-r4/0001/runs/postgres-96000-8-insert-r4.csv) |
| postgres-96000-8-insert-r5 | [JSON](attempts/measured/postgres-96000-8-insert-r5/0001/runs/postgres-96000-8-insert-r5.json) | [CSV](attempts/measured/postgres-96000-8-insert-r5/0001/runs/postgres-96000-8-insert-r5.csv) |
| citus-96000-8-insert-r5 | [JSON](attempts/measured/citus-96000-8-insert-r5/0001/runs/citus-96000-8-insert-r5.json) | [CSV](attempts/measured/citus-96000-8-insert-r5/0001/runs/citus-96000-8-insert-r5.csv) |
| postgres-96000-8-recent-r1 | [JSON](attempts/measured/postgres-96000-8-recent-r1/0001/runs/postgres-96000-8-recent-r1.json) | [CSV](attempts/measured/postgres-96000-8-recent-r1/0001/runs/postgres-96000-8-recent-r1.csv) |
| citus-96000-8-recent-r1 | [JSON](attempts/measured/citus-96000-8-recent-r1/0001/runs/citus-96000-8-recent-r1.json) | [CSV](attempts/measured/citus-96000-8-recent-r1/0001/runs/citus-96000-8-recent-r1.csv) |
| citus-96000-8-recent-r2 | [JSON](attempts/measured/citus-96000-8-recent-r2/0001/runs/citus-96000-8-recent-r2.json) | [CSV](attempts/measured/citus-96000-8-recent-r2/0001/runs/citus-96000-8-recent-r2.csv) |
| postgres-96000-8-recent-r2 | [JSON](attempts/measured/postgres-96000-8-recent-r2/0001/runs/postgres-96000-8-recent-r2.json) | [CSV](attempts/measured/postgres-96000-8-recent-r2/0001/runs/postgres-96000-8-recent-r2.csv) |
| postgres-96000-8-recent-r3 | [JSON](attempts/measured/postgres-96000-8-recent-r3/0001/runs/postgres-96000-8-recent-r3.json) | [CSV](attempts/measured/postgres-96000-8-recent-r3/0001/runs/postgres-96000-8-recent-r3.csv) |
| citus-96000-8-recent-r3 | [JSON](attempts/measured/citus-96000-8-recent-r3/0001/runs/citus-96000-8-recent-r3.json) | [CSV](attempts/measured/citus-96000-8-recent-r3/0001/runs/citus-96000-8-recent-r3.csv) |
| citus-96000-8-recent-r4 | [JSON](attempts/measured/citus-96000-8-recent-r4/0001/runs/citus-96000-8-recent-r4.json) | [CSV](attempts/measured/citus-96000-8-recent-r4/0001/runs/citus-96000-8-recent-r4.csv) |
| postgres-96000-8-recent-r4 | [JSON](attempts/measured/postgres-96000-8-recent-r4/0001/runs/postgres-96000-8-recent-r4.json) | [CSV](attempts/measured/postgres-96000-8-recent-r4/0001/runs/postgres-96000-8-recent-r4.csv) |
| postgres-96000-8-recent-r5 | [JSON](attempts/measured/postgres-96000-8-recent-r5/0001/runs/postgres-96000-8-recent-r5.json) | [CSV](attempts/measured/postgres-96000-8-recent-r5/0001/runs/postgres-96000-8-recent-r5.csv) |
| citus-96000-8-recent-r5 | [JSON](attempts/measured/citus-96000-8-recent-r5/0001/runs/citus-96000-8-recent-r5.json) | [CSV](attempts/measured/citus-96000-8-recent-r5/0001/runs/citus-96000-8-recent-r5.csv) |
| postgres-96000-8-aggregate-r1 | [JSON](attempts/measured/postgres-96000-8-aggregate-r1/0001/runs/postgres-96000-8-aggregate-r1.json) | [CSV](attempts/measured/postgres-96000-8-aggregate-r1/0001/runs/postgres-96000-8-aggregate-r1.csv) |
| citus-96000-8-aggregate-r1 | [JSON](attempts/measured/citus-96000-8-aggregate-r1/0001/runs/citus-96000-8-aggregate-r1.json) | [CSV](attempts/measured/citus-96000-8-aggregate-r1/0001/runs/citus-96000-8-aggregate-r1.csv) |
| citus-96000-8-aggregate-r2 | [JSON](attempts/measured/citus-96000-8-aggregate-r2/0001/runs/citus-96000-8-aggregate-r2.json) | [CSV](attempts/measured/citus-96000-8-aggregate-r2/0001/runs/citus-96000-8-aggregate-r2.csv) |
| postgres-96000-8-aggregate-r2 | [JSON](attempts/measured/postgres-96000-8-aggregate-r2/0001/runs/postgres-96000-8-aggregate-r2.json) | [CSV](attempts/measured/postgres-96000-8-aggregate-r2/0001/runs/postgres-96000-8-aggregate-r2.csv) |
| postgres-96000-8-aggregate-r3 | [JSON](attempts/measured/postgres-96000-8-aggregate-r3/0001/runs/postgres-96000-8-aggregate-r3.json) | [CSV](attempts/measured/postgres-96000-8-aggregate-r3/0001/runs/postgres-96000-8-aggregate-r3.csv) |
| citus-96000-8-aggregate-r3 | [JSON](attempts/measured/citus-96000-8-aggregate-r3/0001/runs/citus-96000-8-aggregate-r3.json) | [CSV](attempts/measured/citus-96000-8-aggregate-r3/0001/runs/citus-96000-8-aggregate-r3.csv) |
| citus-96000-8-aggregate-r4 | [JSON](attempts/measured/citus-96000-8-aggregate-r4/0001/runs/citus-96000-8-aggregate-r4.json) | [CSV](attempts/measured/citus-96000-8-aggregate-r4/0001/runs/citus-96000-8-aggregate-r4.csv) |
| postgres-96000-8-aggregate-r4 | [JSON](attempts/measured/postgres-96000-8-aggregate-r4/0001/runs/postgres-96000-8-aggregate-r4.json) | [CSV](attempts/measured/postgres-96000-8-aggregate-r4/0001/runs/postgres-96000-8-aggregate-r4.csv) |
| postgres-96000-8-aggregate-r5 | [JSON](attempts/measured/postgres-96000-8-aggregate-r5/0001/runs/postgres-96000-8-aggregate-r5.json) | [CSV](attempts/measured/postgres-96000-8-aggregate-r5/0001/runs/postgres-96000-8-aggregate-r5.csv) |
| citus-96000-8-aggregate-r5 | [JSON](attempts/measured/citus-96000-8-aggregate-r5/0001/runs/citus-96000-8-aggregate-r5.json) | [CSV](attempts/measured/citus-96000-8-aggregate-r5/0001/runs/citus-96000-8-aggregate-r5.csv) |

Experiment evidence: [completion](complete.json), [configuration](configuration.json), [calibration](calibration.json).
