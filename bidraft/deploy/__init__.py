"""Deployment plan for the three svm machines: configs, port map and SSH tunnel map.

Role: pure data generation (no ssh here) so it can be unit-tested. `tools/deploy.py` takes a
`DeployPlan`, writes the files it generates and runs ssh/scp. See `plan.py` for the layout.
"""
from bidraft.deploy.plan import DEFAULT_MACHINES, DeployPlan, Machine

__all__ = ["DEFAULT_MACHINES", "DeployPlan", "Machine"]
