
---

## 📄 Step 2: Create `DESIGN.md`
Summarize your design choices and trade-offs.

Example:

```markdown
# DESIGN.md

## Error Handling
- Used `anyhow` for internal errors and `thiserror` for domain-specific ones (`LightsparkError`).
- Exponential retry on transient network failures (3 attempts, doubling backoff).
- Rate-limiting via semaphore (10 concurrent requests).

## Trade-offs
| Approach | Pros | Cons |
|-----------|------|------|
| **Lightspark SDK** | Abstracts LN routing, easier setup | Less control than raw LND RPC |
| **Direct BOLT RPC (LND/CLN)** | Fine-grained control, faster in some cases | More complex setup, key custody risks |

## Security
- AEAD encryption (`ring::aead`) for memos.
- Key isolation per process instance.
- Rate limit + timeout for DoS protection.

## Scaling Plan
- Use a distributed task queue (Redis + Tokio background workers).
- Scale horizontally with consistent hashing of invoices.
- Persistent state via PostgreSQL or Redis Streams for payment logs.
- Async message coordination using NATS or Kafka.

