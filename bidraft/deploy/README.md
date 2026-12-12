# bidraft/deploy

The deployment plan for the three svm machines (decisions D23/D24, SPECS "Deployment").

| File | Content |
|---|---|
| `plan.py` | which process runs where: ports (node 47001, name server 47002, launcher 47003, edge `eN` on 47010+N, extra voters n4 and n5 on 47021 and 47022 for 4 and 5 voter runs, deviation V12), the `~/bidraft/{code,conf,data,run}` layout, the generated node/launcher/edge-template configs, and the SSH tunnel map from the laptop. Every node config carries `zone` = its machine alias, and `zone_problems` checks a voter layout (D35): `deploy.py files/sync/up` refuse one zone with a majority of voters and warn when losing one zone leaves less than a quorum (4 voters) |

Cluster key (D35, S27): `tools/deploy.py files` creates `deploy/generated/cluster.key` once
(git-ignored, never overwritten), `sync` copies it to `~/bidraft/conf/cluster.key` with mode 600,
and the generated node configs (`cluster_key_file`), the launcher and name-server command lines
and every `ctl` call (`--key-file`) point at it. Both cluster.json files name it in `key_file`
(next to the file). A launcher started before this change runs without the key and its
replies are unsigned: `deploy.py down` then falls back to unsigned `ctl` calls for that machine,
so `down`, `sync`, `up` moves an old deployment over.

`plan.py` is pure data and string building (no I/O), so it is unit tested without any machine. The
operator tools that use it are `tools/deploy.py` (files, sync, up, status, tunnels, down, check,
clean; `--demo`, `--no-autoscale`, `--voters 3|4|5`, `--no-key` for the S29 baseline without the
cluster key), `tools/measure.py` (load sweep, fan-out, failover, experiments `e1|e2|e3|e5`; it
signs launcher commands when `deploy/generated/cluster.json` names a key, ISSUE-434) and `tools/demo.py` (the demo steps). The values are listed in `docs/SPECS.md`
("Deployment" and "Demo and voter counts"). Nodes still use the standard library only and
never read the hostname (all svm VMs report `svm-11`); identity comes from the generated config.
