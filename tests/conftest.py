import os, socket, subprocess, time, uuid, urllib.request
import pytest

def _free_port() -> int:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def _wait(host: str, port: int, timeout: float = 60.0) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(1)
    raise RuntimeError(f"timeout waiting for {host}:{port}")

@pytest.fixture(scope="session")
def emqx():
    if os.system("docker info >/dev/null 2>&1") != 0:
        pytest.skip("docker not available")
    mqtt_port, api_port = _free_port(), _free_port()
    name = f"agentbus-test-emqx-{uuid.uuid4().hex[:8]}"
    subprocess.run([
        "docker", "run", "-d", "--rm", "--name", name,
        "-p", f"{mqtt_port}:1883", "-p", f"{api_port}:18083",
        "-e", "EMQX_ALLOW_ANONYMOUS=true",
        "emqx/emqx:5.8",
    ], check=True)
    try:
        _wait("127.0.0.1", mqtt_port)
        _wait("127.0.0.1", api_port)
        time.sleep(3)  # let the dashboard API come up
        yield {"host": "127.0.0.1", "port": mqtt_port,
               "api_port": api_port, "api_url": f"http://127.0.0.1:{api_port}"}
    finally:
        subprocess.run(["docker", "stop", name], check=False)

def mqtt_url(emqx) -> str:
    return f"mqtt://{emqx['host']}:{emqx['port']}"
