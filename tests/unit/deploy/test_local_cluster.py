"""tools/local_cluster.py: the config files and cluster.json it writes (no processes started)."""
import json
from pathlib import Path

from bidraft.cli.cluster import Cluster
from bidraft.node.config import NodeConfig
from tools.local_cluster import LocalCluster


def test_configs_are_valid_and_cluster_json_names_every_voter(tmp_path: Path) -> None:
    lc = LocalCluster(tmp_path, voters=5, base_port=47300)
    assert sorted(lc.configs) == ["n1", "n2", "n3", "n4", "n5"]
    for nid in lc.configs:
        cfg = NodeConfig.from_dict(json.loads((tmp_path / ("%s.json" % nid)).read_text("utf-8")))
        assert cfg.id == nid and cfg.expected_voters == 5
        assert cfg.port == 47300 + int(nid[1:])
        assert cfg.name_server == {"host": "127.0.0.1", "port": 47300}
        assert Path(cfg.data_dir) == tmp_path / "data" / nid
    cluster = Cluster.load(lc.cluster_json)
    assert cluster.node_ids() == ["n1", "n2", "n3", "n4", "n5"]
    assert cluster.resolve("n3") == ("127.0.0.1", 47303)
    assert cluster.name_server_addr() == ("127.0.0.1", 47300)
    assert lc.procs == {}
