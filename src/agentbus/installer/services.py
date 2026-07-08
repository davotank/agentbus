from __future__ import annotations


def render(kind: str, agent_id: str, python_exe: str, args: list[str]) -> str:
    argline = " ".join([python_exe, *args])
    if kind == "launchd":
        arr = "".join(f"    <string>{a}</string>\n" for a in [python_exe, *args])
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
  <key>Label</key><string>com.agentbus.{agent_id}</string>
  <key>ProgramArguments</key><array>
{arr}  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
</dict></plist>
"""
    if kind == "systemd":
        return f"""[Unit]
Description=AgentBus dispatcher ({agent_id})
After=network-online.target

[Service]
ExecStart={argline}
Restart=always
EnvironmentFile=-/etc/agentbus/{agent_id}.env

[Install]
WantedBy=multi-user.target
"""
    if kind == "taskscheduler":
        return f"""<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo><Description>AgentBus dispatcher {agent_id}</Description></RegistrationInfo>
  <Triggers><BootTrigger><Enabled>true</Enabled></BootTrigger></Triggers>
  <Actions><Exec><Command>{python_exe}</Command><Arguments>{" ".join(args)}</Arguments></Exec></Actions>
</Task>
"""
    raise ValueError(f"unknown service kind: {kind}")
