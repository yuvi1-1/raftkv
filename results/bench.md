Environment: darwin/arm64, 8 CPUs, go1.27.4, 64 closed-loop clients, 128B values, 10s per run (after 2s warm-up). Each configuration is a fresh cluster of separate processes on localhost with fsync'd WALs on the local SSD.

| nodes | batch | workload | ops/s | p50 | p99 | p99.9 | max |
|---:|---:|---|---:|---:|---:|---:|---:|
| 3 | 1 | put | 121 | 494.55ms | 1567.68ms | 1665.93ms | 1671.80ms |
| 3 | 16 | put | 1392 | 45.67ms | 68.55ms | 82.18ms | 89.39ms |
| 3 | 64 | put | 2105 | 30.42ms | 44.93ms | 54.08ms | 54.40ms |
| 3 | 256 | put | 2031 | 30.27ms | 65.87ms | 162.03ms | 163.87ms |
| 3 | 256 | get | 33847 | 1.50ms | 8.13ms | 20.00ms | 64.47ms |
| 5 | 1 | put | 75 | 640.15ms | 3786.56ms | 3844.27ms | 3844.27ms |
| 5 | 16 | put | 722 | 87.05ms | 139.99ms | 172.66ms | 180.79ms |
| 5 | 64 | put | 1654 | 37.54ms | 64.73ms | 77.26ms | 79.30ms |
| 5 | 256 | put | 1623 | 38.87ms | 70.43ms | 80.95ms | 81.13ms |
| 5 | 256 | get | 27576 | 1.86ms | 10.50ms | 30.77ms | 81.51ms |
