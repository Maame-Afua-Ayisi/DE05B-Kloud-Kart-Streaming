# Measurement machine

Every throughput or latency number in this repo was measured on this machine, unless a report says otherwise.
Collected 2026-12-17 with `Get-CimInstance` (host), `docker info`, `docker inspect` and the container's cgroup files.

## Host

| Item | Value |
|---|---|
| CPU | 11th Gen Intel Core i7-1165G7 @ 2.80 GHz (laptop part, 4 physical cores / 8 logical) |
| RAM | 31.8 GB |
| OS | Windows 11 Business 10.0.26300 (build 26300) |
| Host timezone | UTC (`tzutil /g`). The generator's file-name clock and event clock therefore agree on this machine. |
| Host Python (runs the generator) | 3.15.2 |

## Docker Desktop

| Item | Value |
|---|---|
| Version | 29.9.2, WSL2 backend (kernel 6.18.58.1-microsoft-standard-WSL2) |
| Resources visible to Docker | 8 CPUs, 15.5 GiB memory (16,648,925,184 bytes) |
| Landing / checkpoint storage | Bind mounts from the Windows filesystem (`./landing`, `./checkpoints`), the slow path the compose file warns about |

## Spark container (from `.env`, verified with `docker inspect` and cgroups)

| Setting | Value | How verified |
|---|---|---|
| `SPARK_CPUS` | 2 | `NanoCpus=2000000000`, `cpu.max = 200000 100000` |
| `SPARK_MEM_LIMIT` | 4g | `Memory=4294967296`, `memory.max = 4294967296` |
| `SPARK_DRIVER_MEMORY` | 2g | container env |
| Spark / Java / Python | 4.1.3 / OpenJDK 17.0.19 / 3.10.12 | `spark-submit --version`, `java -version` |
| psycopg | 3.3.6 | `import psycopg` |

**Note:** `nproc` inside the container reports 8, because the 2-CPU limit is a CFS quota and not a cpuset. So the job runs with `master=local[2]`. `local[*]` would start 8 task threads competing for 2 CPUs of quota.

## Other load on the host during measurements

The Module 5A containers (`lab05a-spark-1`, `lab05a-spark-history-1`) were left running at the user's request, mostly idle. That's why the 5B Spark UI is on host port **4042** (`SPARK_UI_PORT=4042` in `.env`) and not 4040. Each report states whether they were running during its runs.
