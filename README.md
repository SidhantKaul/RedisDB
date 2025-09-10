# MyRedis – Lightweight Redis Clone in Go

`MyRedis` is a custom in-memory key–value database built in **Go**, inspired by Redis.  
It speaks the **Redis Serialization Protocol (RESP)** over TCP, supports core data types, provides **AOF persistence with background rewrite**, and implements a **Pub/Sub** system.  

This project was developed to learn and demonstrate backend systems concepts: **networking, concurrency, database internals, and durability**.

---

## ✨ Features

- **RESP Protocol Support**  
  - Full parsing of RESP arrays and bulk strings.

- **Core Data Types**  
  - `SET` / `GET` for strings  
  - `HSET` / `HGET` for hash maps  
  - `LPUSH` / `LPOP` / `LRANGE` for lists

- **Pub/Sub**  
  - `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` with fanout to multiple clients

- **Persistence (AOF)**  
  - Append-Only File for durability  
  - Background rewrite to compact AOF safely without blocking clients

- **Concurrency Model**  
  - Goroutine-per-client for TCP I/O  
  - Central command processor ensures thread safety  
  - Dedicated goroutines for AOF writing & Pub/Sub fanout

- **Testing Harness**  
  - Automated stress tests for `SET`, `HSET`, `LPUSH` with validation  

---
## 📈 Metrics

| Command | Count  | Avg (ms) | P50 (ms) | P90 (ms) | P99 (ms) |
|---------|--------|----------|----------|----------|----------|
| SET     | 40,008 | 0.631    | 0.408    | 0.963    | 2.738    |
| GET     | 45,068 | 0.674    | 0.422    | 0.988    | 2.654    |
| HSET    | 29,841 | 0.666    | 0.411    | 0.982    | 2.873    |
| HGET    | 35,078 | 0.665    | 0.437    | 1.001    | 2.886    |
| LPUSH   | 30,151 | 0.660    | 0.421    | 0.988    | 2.803    |
| LPOP    | 19,854 | 0.673    | 0.442    | 1.035    | 2.895    |

**Total Ops:** 200,000  
**Throughput:** ≈ 244,374.4 ops/sec
