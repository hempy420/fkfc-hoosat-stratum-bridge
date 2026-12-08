# FKFC Hoosat Stratum Bridge

A fork of the official [Hoosat stratum bridge](https://github.com/HoosatNetwork/htn-stratum-bridge) with hashrate figures you can trust, automatic tuning, backup nodes and a text interface.

[![Discord](https://img.shields.io/badge/Discord-Join%20us-5865F2?logo=discord&logoColor=white)](https://discord.gg/ShtDCPuHDX)

Questions, help and news: join the [FKFC Discord](https://discord.gg/ShtDCPuHDX).

**Last updated:** 2026-12-08 23:45 NZDT (v0.1.1)

> v0.1.x is the first release series. Run it beside your current bridge on another port before you switch your rigs over.

## What you get

**Hashrate that matches your miner**
- 5 minute, 1 hour and 24 hour hashrate for every worker, correct from the first minutes after a rig connects.
- Stale shares shown separately, with a percentage.
- Fewer lost shares and dropped connections on busy rigs.
- Blocks are counted only when a block is really found.

**Auto-tune**
- The bridge picks the right share difficulty for every miner, from a CPU miner to a full rig. Nothing to set.

**Backup nodes**
- List spare nodes like backup pools in a miner. If the main node stops or falls out of sync the bridge moves to the next one, and moves back when the main node is healthy again.

**Text interface**
- Live worker table, node and network status, your share of the network and expected blocks a day.
- `S` settings: change options while mining, `W` saves them to `config.yaml`.
- `L` log, `Q` quit.
- An owl hoots when you find a block (`O` for a preview).
- Under systemd, docker or a pipe the bridge prints a plain stats table instead.

## Quick start

1. Download the file for your system from [Releases](../../releases), or build it: `go build -o fkfc-bridge ./cmd/htnbridge`
2. Start it. With no `config.yaml` in the folder it writes one with default settings.
3. Set your node in `config.yaml` (`hoosat_address`), or press `S` in the interface.
4. Point your miners at `stratum+tcp://<this machine>:5555` with your wallet as the user name: `hoosat:yourwallet.workername`

A `config.yaml` from the official bridge works as it is.

```yaml
hoosat_address: "127.0.0.1:42420"
backup_nodes:
  - "192.168.1.20:42420"
auto_tune: true
shares_per_min: 20
```

Licence: MIT, as the original. The original README follows.

---

# Hoosat (HTN) Stratum Bridge

This is a [forked](https://github.com/onemorebsmith/kaspa-stratum-bridge) lightweight daemon that allows mining to a local (or remote) hoosat node using stratum-base miners.

This daemon is confirmed working with the miners below
* [hoo_cpu](https://htn.foztor.net/)
* [hoo_gpu](https://htn.foztor.net/)
* [hoo_gpu_amd](https://htn.foztor.net/)
* [hoo_cpu_arm](https://htn.foztor.net/)
* [hoodroid](https://hoodroid.htn.foztor.net/)
* [hoominer](https://github.com/HoosatNetwork/hoominer/releases)



Huge shoutout to https://github.com/onemorebsmith/kaspa-stratum-bridgev and https://github.com/KaffinPX/KStratum for the work
Tips appreciated: `kaspa:qp9v6090sr8jjlkq7r3f4h9un5rtfhu3raknfg3cca9eapzee57jzew0kxwlp`


## Hive Setup
[detailed instructions here](hive-setup.md) 


# Features:

Shares-based work allocation with miner-like periodic stat output:

![image](https://user-images.githubusercontent.com/59971111/191983487-479e19ec-a8cb-4edb-afc4-55a1165e79fc.png)



Optional monitoring UI:

https://github.com/HoosatNetwork/htn-stratum-bridge/blob/main/monitoring-setup.md

![image](https://user-images.githubusercontent.com/59971111/192025446-f20d74a5-f9e0-4290-b98b-9f56af8f23b4.png)

![image](https://user-images.githubusercontent.com/59971111/191980688-2d0faf6b-d551-4880-a316-de2303cfeb7d.png)


Prometheus API:

If the app is run with the `-prom={port}` flag the application will host stats on the port specified by `{port}`, these stats are documented in the file [prom.go](src/htnstratum/prom.go). This is intended to be use by prometheus but the stats can be fetched and used independently if desired. `curl http://localhost:2114/metrics | grep htn_` will get a listing of current stats. All published stats have a `htn_` prefix for ease of use.

```
user:~$ curl http://localhost:2114/metrics | grep htn_
# HELP htn_estimated_network_hashrate_gauge Gauge representing the estimated network hashrate
# TYPE htn_estimated_network_hashrate_gauge gauge
htn_estimated_network_hashrate_gauge 2.43428982879776e+14
# HELP htn_network_block_count Gauge representing the network block count
# TYPE htn_network_block_count gauge
htn_network_block_count 271966
# HELP htn_network_difficulty_gauge Gauge representing the network difficulty
# TYPE htn_network_difficulty_gauge gauge
htn_network_difficulty_gauge 1.2526479386202519e+14
# HELP htn_valid_share_counter Number of shares found by worker over time
# TYPE htn_valid_share_counter counter
htn_valid_share_counter{ip="192.168.0.17",miner="SRBMiner-MULTI/2.4.4",wallet="hoosat:qzk3uh2twkhu0fmuq50mdy3r2yzuwqvstq745hxs7tet25hfd4egcafcdmpdl",worker="002"} 276
# HELP htn_worker_job_counter Number of jobs sent to the miner by worker over time
# TYPE htn_worker_job_counter counter
htn_worker_job_counter{ip="192.168.0.17",miner="SRBMiner-MULTI/2.4.4",wallet="hoosat:qzk3uh2twkhu0fmuq50mdy3r2yzuwqvstq745hxs7tet25hfd4egcafcdmpdl",worker="002"} 3471

```

# Install

## Docker All-in-one

Note: This does requires that docker is installed.

  

`docker compose -f docker-compose-all.yml up -d` will run the bridge with default settings. This assumes a local hoosat node with default port settings and exposes port 5555 to incoming stratum connections.

  

This also spins up a local prometheus and grafana instance that gather stats and host the metrics dashboard. Once the services are up and running you can view the dashboard using `http://127.0.0.1:3000/d/x7cE7G74k/monitoring`

Default grafana user/pass: admin/admin

Most of the stats on the graph are averaged over an hour time period, so keep in mind that the metrics might be inaccurate for the first hour or so that the bridge is up.


## Docker (non-compose)

Note: This does not require pulling down the repo, it only requires that docker is installed.

`docker run -p 5555:5555 Hoosat-Oy/htn-stratum-bridge:latest --log=false` will run the bridge with default settings. This assumes a local hoosat node with default port settings and exposes port 5555 to incoming stratum connections.


Detailed:

`docker run -p {stratum_port}:5555 Hoosat-Oy/htn-stratum-bridge  --log=false --hoosat={hoosat_address} --stats={false}` will run the bridge targeting a hoosat node at {hoosat_address}. stratum port accepting connections on {stratum_port}, and only logging connection activity, found blocks, and errors

  

## Manual build

Install go 1.25 (or higher) using whatever package manager is approprate for your system

  

run `cd cmd/htnbridge ;go build .`

  

Modify the config file in ./cmd/htnbridge/config.yaml with your setup, the file comments explain the various flags

  

run `./htnbridge` in the `cmd/htnbridge` directory

  

all-in-one (build + run) `cd cmd/htnbridge/;go build .;./htnbridge`
