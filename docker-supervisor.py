#!/usr/bin/env python3
"""Управление двумя процессами образа. runner и marts — ссылки на этот файл."""

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from tempfile import gettempdir


RUNNER = Path(os.environ.get('ONECDC_RUNNER') or '/config/runner.py')
SCRIPTS = {'runner': RUNNER, 'marts': RUNNER.with_name('runner_marts.py')}
SOCKET = str(Path(gettempdir()) / 'onecdc-control.sock')


def command(name, args):
    if '--restart' not in args:
        os.execv(sys.executable, [sys.executable, str(SCRIPTS[name]), *args])
    if args != ['--restart']:
        sys.exit('--restart используется отдельно от других аргументов')
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
            client.connect(SOCKET)
            client.sendall(name.encode())
            reply = client.recv(4096).decode()
    except OSError as exc:
        sys.exit(f'Перезапуск недоступен. Проверьте, запущен ли контейнер с runner.py: {exc}')
    if not reply.startswith('OK:'):
        sys.exit(reply or 'Контейнер останавливается')
    print(reply)


def report(client, message):
    print(message, flush=True)
    try:
        client.sendall(message.encode())
    except OSError:
        pass  # docker exec уже отключился
    finally:
        client.close()


def supervise():
    stopping = False
    workers = {}
    # Пока старый процесс завершает операции, второй продолжает работать.
    pending = {}
    started = {}

    def stop(*_):
        nonlocal stopping
        stopping = True

    def start(name):
        workers[name] = subprocess.Popen([sys.executable, str(SCRIPTS[name])])

    def available(name):
        path = SCRIPTS[name]
        return path.is_file() and (name == 'runner' or not RUNNER.exists() or not path.samefile(RUNNER))

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        Path(SOCKET).unlink(missing_ok=True)
        server.bind(SOCKET)
        os.chmod(SOCKET, 0o600)
        server.listen()
        server.settimeout(0.2)
        try:
            start('runner')
            if available('marts'):
                start('marts')
            while not stopping:
                for name, worker in list(workers.items()):
                    code = worker.poll()
                    if code is None:
                        continue
                    del workers[name]
                    if name in pending and name not in started:
                        continue  # штатная остановка перед заменой
                    message = f'{name}: процесс завершился с кодом {code}'
                    if name in started:
                        del started[name]
                        if name == 'marts' and code == 0:
                            message = 'OK: marts завершился штатно (нет активных витрин)'
                        report(pending.pop(name), message)
                    elif code:
                        print(message, file=sys.stderr, flush=True)
                    if name == 'runner':
                        return code if code >= 0 else 128 - code

                for name, client in list(pending.items()):
                    if stopping:
                        break
                    if name not in workers:
                        start(name)
                        # Дать время обнаружить быстрый выход (пустой список, ошибка импорта).
                        started[name] = time.monotonic()
                    elif name in started and time.monotonic() - started[name] >= 1:
                        report(client, f'OK: {name} запущен, PID {workers[name].pid}')
                        del pending[name], started[name]

                try:
                    client, _ = server.accept()
                except socket.timeout:
                    continue
                client.settimeout(1)
                try:
                    name = client.recv(32).decode('ascii')
                except (OSError, UnicodeError):
                    client.close()
                    continue
                if stopping or name not in SCRIPTS or not available(name):
                    report(client, 'Перезапуск недоступен: проверьте скрипт и состояние контейнера')
                elif name in pending:
                    report(client, f'{name}: перезапуск уже выполняется')
                else:
                    pending[name] = client
                    if name in workers:
                        workers[name].terminate()
        finally:
            server.close()
            Path(SOCKET).unlink(missing_ok=True)
            for client in pending.values():
                report(client, 'Контейнер останавливается')
            for worker in workers.values():
                worker.terminate()
            for worker in workers.values():
                worker.wait()


if __name__ == '__main__':
    name = Path(sys.argv[0]).name
    if name in SCRIPTS:
        command(name, sys.argv[1:])
    else:
        sys.exit(supervise())