# bidraft/deploy

The deployment plan for the three svm machines (decisions D23/D24, SPECS "Deployment").

| File | Content |
|---|---|
| `plan.py` | which process runs where: ports (node 47001, name server 47002, launcher 47003, edge `eN` on 47010+N), the `~/bidraft/{code,conf,data,run}` layout, the generated node/launcher/edge-template configs, and the SSH tunnel map from the laptop |

`plan.py` is pure data and string building (no I/O), so it is unit tested without any machine. The
operator tools that use it are `tools/deploy.py` (sync, up, down, status, clean) and
`tools/measure.py` (load sweep, fan-out, failover). Nodes still use the standard library only and
never read the hostname (all svm VMs report `svm-11`); identity comes from the generated config.
