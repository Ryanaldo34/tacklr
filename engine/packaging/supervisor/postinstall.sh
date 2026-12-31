#!/bin/sh
# Makes the supervisor's user, loads its AppArmor profile and restarts a
# running supervisor on an upgrade.
set -e
systemd-sysusers /usr/lib/sysusers.d/tacklr-supervisor.conf
if command -v apparmor_parser >/dev/null && [ -d /sys/kernel/security/apparmor ]; then
	apparmor_parser -r /etc/apparmor.d/tacklr-supervisor ||
		echo "tacklr-supervisor: its AppArmor profile did not load, so the host may refuse it user namespaces" >&2
fi
if [ -d /run/systemd/system ]; then
	systemctl daemon-reload
	systemctl try-restart tacklr-supervisor.service
fi
