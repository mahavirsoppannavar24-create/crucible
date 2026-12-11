## Crucible run `20261201T090000Z-0000abcd`

label `pr-123` · environment `ci` · mode live · seed `0x000000000000002a` · crucible test

**Result: fail.** 3 scenarios, 34 trials: 1 failed, 1 inconclusive, 1 passed.

| Scenario | Verdict | Passed / valid | Pass rate | 95% interval (wilson) | pass^1, pass^3 | Stopping | Flake |
|---|---|---|---|---|---|---|---|
| book-appointment | **fail** | 6 / 12 | 0.5 | [0.2538, 0.7462] | 0.5, 0.09091 | 12 of 12 | flaky |
| reschedule | **inconclusive** | 3 / 3 | 1 | [0.4385, 1] | 1, 1 | 3 of 6 | stable-pass |
| cancel-appointment | pass | 14 / 14 | 1 | [0.7847, 1] | 1, 1 | SPRT accept at 14 | stable-pass |

### book-appointment: fail

pass rate 0.5 (6/12) < minRate 0.9.

Trials: 6 pass, 6 fail, 0 error, 0 diverged, 0 cancelled.

| Failure signature | Trials | Examples |
|---|---|---|
| analyzer:duplicate-write, assert:one-booking-per-customer | 6 | 1, 3, 4 |

Reproduce:

```sh
crucible replay 20261201T090000Z-0000abcd/book-appointment/1 --env ci
crucible replay 20261201T090000Z-0000abcd/book-appointment/3 --env ci
crucible replay 20261201T090000Z-0000abcd/book-appointment/4 --env ci
crucible run scenarios/book-appointment.yaml --env ci --seed 0x000000000000002a
```

| Fault rule | Occurrence | Failed when fired | Failed otherwise | p | q | Attribution |
|---|---|---|---|---|---|---|
| drop-create | probability | 6 / 7 | 0 / 5 | 0.01515 | 0.0303 | **association** |
| slow-slots | nth | 0 / 2 | 6 / 10 | 0.4545 | 0.4545 | not significant |

### reschedule: inconclusive

2 error trials exceed maxErrors 1.

Trials: 3 pass, 0 fail, 2 error, 0 diverged, 1 cancelled.

Reproduce:

```sh
crucible replay 20261201T090000Z-0000abcd/reschedule/1 --env ci
crucible replay 20261201T090000Z-0000abcd/reschedule/4 --env ci
crucible run --env ci --seed 0x000000000000002a
```

### Regression check against `20261130T090000Z-00001234`

One-sided Barnard exact test of a lower candidate pass rate; regression when Benjamini-Hochberg q <= 0.05. 1 regression.

| Scenario | Baseline | Candidate | Effect (95% CI) | p | q | Regression |
|---|---|---|---|---|---|---|
| book-appointment | 12 / 12 | 6 / 12 | -0.5 [-0.7462, -0.1544] | 0.003416 | 0.006831 | **yes** |
| cancel-appointment | 14 / 14 | 14 / 14 | 0 [-0.2153, +0.2153] | 1 | 1 | no |

Only in the baseline (not compared): `legacy-flow`.

Only in the candidate (not compared): `reschedule`.

