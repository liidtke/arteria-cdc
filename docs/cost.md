# Cost estimate vs AWS MSK

The pure model in `engine/cost.blood` (`estimate(CostInputs {})`) assumes 500 events/s, 400 B
compressed payloads, 7-day local retention, 30-day S3 archive, 730 h/month, gp3 $0.08/GB-month,
S3 Standard $0.023/GB-month, a small Arteria instance ($15/mo), a small Kvrocks instance ($12/mo)
+ 20 GB EBS, and a 3-broker MSK cluster (`kafka.m5.large` at $0.21/h + 3×100 GB broker storage at
$0.10/GB-month).

| Item | Monthly USD |
| --- | ---: |
| Arteria gp3 storage (120.96 GB for 7d) | 9.68 |
| Arteria instance | 15.00 |
| Kvrocks instance + 20 GB EBS | 13.60 |
| S3 30-day archive (518.4 GB) | 11.92 |
| **Hybrid CDC total** | **50.20** |
| **AWS MSK (3 brokers + storage)** | **489.90** |
| **Estimated savings** | **439.70 (89.8%)** |

Run `arteria-cdc cost` to recompute; the values are estimates for capacity planning, not a billed
quote. Local gp3 EBS has no per-request fees; S3 is used only for the batched cold archive and
small backup snapshots, not per-row PUTs.
