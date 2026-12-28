"""Два процесса из смонтированного config, без Docker и подключений к БД."""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest


ENTRYPOINT = Path(__file__).resolve().parents[1] / 'docker-entrypoint.sh'
WORKER = '''
import os
import signal
import sys
from pathlib import Path

def stop(*args):
    Path(__file__).with_suffix('.stopped').touch()
    sys.exit(0)

signal.signal(signal.SIGTERM, stop)
Path(__file__).with_suffix('.ready').write_text(str(os.getpid()))
signal.pause()
'''


@pytest.fixture
def env(tmp_path):
    for name in ('runner', 'marts'):
        (tmp_path / name).symlink_to(ENTRYPOINT.with_name('docker-supervisor.py'))
    with TemporaryDirectory(dir='/tmp') as tmp:
        yield {**os.environ, 'TMPDIR': tmp, 'ONECDC_RUNNER': str(tmp_path / 'runner.py')}


@pytest.mark.parametrize('mode', ['empty', 'active', 'failure', 'absent'])
def test_docker_runners(tmp_path, mode, env):
    runner = tmp_path / 'runner.py'
    marts = tmp_path / 'runner_marts.py'
    runner.write_text(WORKER)
    marts.write_text(WORKER if mode == 'active' else '''
import time
from pathlib import Path
while not Path('runner.ready').exists():
    time.sleep(0.01)
Path('runner_marts.ready').touch()
''' + ('raise SystemExit(17)' if mode == 'failure' else ''))
    if mode == 'absent':
        marts.unlink()
    proc = subprocess.Popen(['bash', ENTRYPOINT], cwd=tmp_path, start_new_session=True, env=env)

    def restart(name, success=True):
        result = subprocess.run([sys.executable, tmp_path / name, '--restart'], env=env,
                                capture_output=True, text=True, timeout=8)
        assert (result.returncode == 0) == success, result
        if success:
            assert 'PID' in result.stdout

    def pid(script):
        return int(script.with_suffix('.ready').read_text())

    try:
        deadline = time.monotonic() + 10
        while not all(p.with_suffix('.ready').exists() for p in (runner, marts) if p.exists()):
            assert proc.poll() is None and time.monotonic() < deadline
            time.sleep(0.02)
        old = pid(runner)
        if mode == 'failure':
            marts.write_text('import nonexistent_onecdc_handler')
            restart('marts', success=False)
        if mode == 'absent':
            restart('marts', success=False)
        marts.write_text(WORKER)
        restart('marts')
        assert pid(runner) == old and not runner.with_suffix('.stopped').exists()
        if mode == 'active':
            assert marts.with_suffix('.stopped').exists()
            marts.with_suffix('.stopped').unlink()
        active = pid(marts)
        restart('runner')
        assert pid(runner) != old and pid(marts) == active
        assert runner.with_suffix('.stopped').exists()
        assert not marts.with_suffix('.stopped').exists()
        runner.with_suffix('.stopped').unlink()
        proc.terminate()
        assert proc.wait(timeout=5) == 0
        assert runner.with_suffix('.stopped').exists()
        assert marts.with_suffix('.stopped').exists()
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()


def test_runner_failure_exits_container(tmp_path, env):
    (tmp_path / 'runner.py').write_text('raise SystemExit(17)')
    (tmp_path / 'runner_marts.py').write_text(WORKER)
    result = subprocess.run(['bash', ENTRYPOINT], cwd=tmp_path, env=env, timeout=5)
    assert result.returncode == 17