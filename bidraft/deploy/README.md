# bidraft/deploy

The deployment plan for the three svm machines (decisions D23/D24, SPECS "Deployment").

| File | Content |
|---|---|
| `plan.py` | which process runs where: ports (node 47001, name server 47002, launcher 47003, edge `eN` on 47010+N, extra voters n4 and n5 on 47021 and 47022 for 4 and 5 voter runs, deviation V12), the `~/bidraft/{code,conf,data,run}` layout, the generated node/launcher/edge-template configs, and the SSH tunnel map from the laptop. Every node config carries `zone` = its machine alias, and `zone_problems` checks a voter layout (D35): `deploy.py files/sync/up` refuse one zone with a majority of voters and warn when losing one zone leaves less than a quorum (4 voters) |

`plan.py` is pure data and string building (no I/O), so it is unit tested without any machine. The
operator tools that use it are `tools/deploy.py` (files, sync, up, status, tunnels, down, check,
clean; `--demo`, `--no-autoscale`, `--voters 3|4|5`), `tools/measure.py` (load sweep, fan-out,
failover) and `tools/demo.py` (the demo steps). The values are listed in `docs/SPECS.md`
("Deployment" and "Demo and voter counts"). Nodes still use the standard library only and
never read the hostname (all svm VMs report `svm-11`); identity comes from the generated config.
