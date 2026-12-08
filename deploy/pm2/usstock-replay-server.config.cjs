const root = "/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy";

module.exports = {
  apps: [{
    name: "usstock-replay-server",
    namespace: "market_replay",
    cwd: root,
    script: `${root}/current/scripts/usstock_replay_server.py`,
    interpreter: `${root}/venv/bin/python`,
    args: "--config /home/fanghaizhou/market_replay/config/usstock_replay_server.toml serve",
    autorestart: true,
    restart_delay: 5000,
    kill_timeout: 180000,
    env: { PYTHONUNBUFFERED: "1", OMP_NUM_THREADS: "2", OPENBLAS_NUM_THREADS: "2" },
  }],
};
