#!/bin/sh
# Stops the supervisor when the package is removed, not upgraded.
set -e
case "$1" in
remove | 0)
	if [ -d /run/systemd/system ]; then
		systemctl disable --now tacklr-supervisor.service || true
	fi
	;;
esac
