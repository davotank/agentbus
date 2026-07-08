from agentbus.installer.services import render


def test_render_each_kind():
    for kind, needle in [("launchd", "<plist"), ("systemd", "[Service]"),
                         ("taskscheduler", "<Task")]:
        text = render(kind, "mini-hermes", "/usr/bin/python3", ["-m", "agentbus.cli", "dispatch"])
        assert needle in text and "mini-hermes" in text
