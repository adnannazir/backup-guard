# systemd timer

```bash
sudo cp pgbackup-guard.service pgbackup-guard.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pgbackup-guard.timer
systemctl list-timers pgbackup-guard.timer     # next run
journalctl -u pgbackup-guard.service -n 50     # last run's log
```

`Persistent=true` runs a missed backup at the next boot. For the hourly stale check, copy the
pair as `pgbackup-guard-check.*` with `ExecStart=... check` and `OnCalendar=hourly`.
