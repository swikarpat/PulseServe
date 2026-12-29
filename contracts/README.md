# Shared Event Contracts (`v1.0.0`)

All three repositories communicate **exclusively** through versioned Kafka/Redpanda topics over the shared external Docker bridge network `social-ai-net`. **No databases are shared across repos.**

| Topic | Producer | Consumer(s) | Partition Key | Guarantee |
| :--- | :--- | :--- | :--- | :--- |
| `social.events.raw` | `eventshield` | `pulseserve` | `author_id` (fallback `post_id`) | Per-partition chronological |
| `social.events.dlq` | `eventshield` | Security / SIEM | `event_id` | Quarantine (no ordering) |
| `social.risk.scored` | `pulseserve` | `ledgerguard` | `author_id` | Per-partition chronological |
| `social.audit.immutable` | `ledgerguard` | WORM S3 / Lakehouse | `case_id` | Append-only hash chain |

See `contracts-v1.json` for required fields, enums, retention, and sample fixture payloads. Any breaking change requires bumping `contract_version` to `2.x.x` across all three repos.
