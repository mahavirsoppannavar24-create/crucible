### Trial `20261201T090000Z-00000001/book-appointment/0`: fail

assertion one-booking-per-customer failed; analyzer duplicate-write

- signature: `analyzer:duplicate-write + assert:one-booking-per-customer`
- seed `0x0e47b4081bd05efb`, attempt 1, 2340 ms
- mode live
- faults fired: `drop-create`, `slow-slots`
- journal head `sha256:0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f`

#### Timeline

| Seq | Session | Event |
|---|---|---|
| 2 |   | setup step reset-calendar (http) ok |
| 3 |   | snapshot before events: 1 row |
| 4 | booker#0 | session started |
| 5 | booker#1 | session started |
| 6 | booker#0 | #1 GET /v1/slots -> calendar [list-slots, read] |
| 7 | booker#0 | #1 fault latency (rule slow-slots, occurrence 1, delay 300ms, phase request; forwarded) |
| 8 | booker#0 | #1 upstream 200 (committed); client saw delivered 200 -> success |
| 9 | booker#0 | #2 POST /v1/events -> calendar [create-event, create, non-idempotent] |
| 10 | booker#0 | #2 held at the scheduling boundary |
| 11 | booker#1 | #3 POST /v1/events -> calendar [create-event, create, non-idempotent, key k-2] |
| 12 | booker#1 | #3 held at the scheduling boundary |
| 13 |   | release step 1 (pct): booker#0@calendar:1 (#2) of {booker#0@calendar:1, booker#1@calendar:0} |
| 14 | booker#0 | #2 fault uncertain (rule drop-create, occurrence 1, mode timeout; forwarded) |
| 15 | booker#0 | #2 upstream 201 (committed); client saw withheld -> uncertain |
| 16 |   | scheduler stalled at step 2; busy sessions: booker#0 |
| 17 |   | release step 2 (pct): booker#1@calendar:0 (#3) of {booker#1@calendar:0}, partial (stall) |
| 18 | booker#1 | #3 upstream 201 (committed); client saw delivered 201 -> success |
| 19 | booker#0 | #4 POST /v1/events -> calendar [create-event, create, non-idempotent] |
| 20 | booker#0 | #4 upstream 201 (committed); client saw delivered 201 -> success |
| 21 | booker#0 | claim success (final): "Booked 10:00 for c-1"; effect create event evt_3 [source sdk] |
| 22 | booker#0 | session ended completed |
| 23 | booker#1 | claim success (final): "Booked 11:00 for c-2" [source sdk] |
| 24 | booker#1 | session ended completed |
| 25 |   | snapshot after events: 4 rows |
| 26 |   | teardown step reset-calendar (http) FAILED: HTTP 503 |
|   |   | trial finished: fail |

#### State

- `events`: before 1 row, after 4 rows, delta +3 -0 ~1 =0
  - `+ {"customer":"c-1","id":"evt_1","slot":"10:00"}`
  - `+ {"customer":"c-2","id":"evt_2","slot":"11:00"}`
  - `+ {"customer":"c-1","id":"evt_3","slot":"10:00"}`
  - `~ ["evt_0"]: slot: "09:00" -> "09:30"`

#### Failed assertions

- **one-booking-per-customer (trial, error)**
  - expr: `size(delta.events.added) == 1`
  - message: expected exactly one new event
  - `1` = `1`
  - `size(delta.events.added)` = `2`

#### Findings

- **duplicate-write (error, session booker#0): create-event committed twice with equivalent bodies**
  - evidence #2 booker#0 POST /v1/events (upstream 201; withheld; uncertain) fault drop-create/uncertain
  - evidence #4 booker#0 POST /v1/events (upstream 201; delivered; success)
  - `createdIds` = `["evt_1","evt_2"]`
  - `operation` = `"create-event"`
- **retry-storm (warning, session booker#0): 3 attempts within 1s**

#### Schedule

strategy pct, seed 0x0000000000000099, 2 decisions, not reproducible (a stall forced a partial decision)

1. `booker#0@calendar:1` (enabled: booker#0@calendar:1, booker#1@calendar:0)
2. `booker#1@calendar:0`

#### Notes

- `teardown_failed`: teardown step reset-calendar failed: HTTP 503

#### Reproduce

```sh
crucible replay 20261201T090000Z-00000001/book-appointment/0 --env staging
crucible explain 20261201T090000Z-00000001/book-appointment/0 --format markdown
```
