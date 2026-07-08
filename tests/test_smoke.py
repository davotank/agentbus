import socket
def test_emqx_fixture_up(emqx):
    with socket.create_connection((emqx["host"], emqx["port"]), timeout=5):
        pass
