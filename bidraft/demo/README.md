# bidraft/demo

The demo as code: every step of the presentation (plan Section 8) is an async function that does
what the presenter does and asserts what the audience should see. The same steps run on the three
svm machines (`tools/demo.py`) and in the scenario tests against a localhost cluster, so a step that
passes in CI is a step that works on stage.

| File | Content |
|---|---|
| `env.py` | `DemoEnv` (cluster, timings, operator hooks) and `StepResult` |
| `steps.py` | the steps (`ready`, `bid`, `proxy`, `feed`, `race`, `snipe`, `close`, `kill`, `restart`, `partition`, `nsdown`, `edges`) and `run_steps` |
| `ops.py` | `LauncherOps`: kill / spawn / name-server hooks through the per-machine launchers |

The invariant checker runs after every step that injects a failure (`kill`, `restart`,
`partition`, `nsdown`). `docs/DEMO_SCRIPT.md` is the presenter's version with talking points and
fallbacks. Steps use their own sellers (`lena`, `kurt`, `sally`) so payments can be checked exactly.
