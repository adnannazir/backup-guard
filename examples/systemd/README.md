# systemd timer

```bash
sudo cp backup-guard.service backup-guard.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now backup-guard.timer
systemctl list-timers backup-guard.timer     # next run
journalctl -u backup-guard.service -n 50     # last run's log
```

To receive WAL all the time as well (`physical.wal`, see
[Recovery to an exact moment](../../docs/point-in-time.md)):

```bash
sudo cp backup-guard-wal.service /etc/systemd/system/
sudo systemctl enable --now backup-guard-wal.service
```

`Persistent=true` runs a missed backup at the next boot. For the hourly stale check, copy the
pair as `backup-guard-check.*` with `ExecStart=... check` and `OnCalendar=hourly`.
