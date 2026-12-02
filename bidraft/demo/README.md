# bidraft/demo

The demo as code: every step of the presentation (plan Section 8) is an async function that does
what the presenter does and asserts what the audience should see. The same steps run on the three
svm machines (`tools/demo.py`) and in the scenario tests against a localhost cluster, so a step that
passes in CI is a step that works on stage.

| File | Content |
|---|---|
| `env.py` | `DemoEnv` (cluster, timings, operator hooks) and `StepResult` |
| `steps.py` | the steps (`ready`, `bid`, `proxy`, `feed`, `race`, `snipe`, `close`, `kill`, `restart`, `partition`, `nsdown`; opt-in: `quorum`, `edges`) and `run_steps`, which also restores nodes, faults and the name server after a failed step (ISSUE-419) |
| `ops.py` | `LauncherOps`: kill / spawn / name-server hooks through the per-machine launchers |

The invariant checker runs after every step that injects a failure (`kill`, `restart`,
`partition`, `nsdown`, `quorum`). `docs/DEMO_SCRIPT.md` is the presenter's version with talking
points and fallbacks. The steps whose payments are checked exactly (`bid`, `kill`) use a buyer and
a seller made unique per run (`fresh_user`), so a leftover auction of an earlier rehearsal cannot
disturb the balances; the other steps use fixed names (`sally`, `alice`, ...) and check no balance.
