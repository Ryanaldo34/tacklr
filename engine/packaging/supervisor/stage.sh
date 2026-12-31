#!/bin/sh
# Stages the sandbox supervisor's release files in ROOT as they install:
# BINARY, Firecracker and the guest of make sandbox-image in GUEST
# (sandbox/image/out), the service and its configuration, and the licenses
# and source notice of release TAG. The tarball and the packages are made
# from ROOT.
#
#	packaging/supervisor/stage.sh TAG BINARY GUEST ROOT
set -eu

tag=$1 binary=$2 guest=$3 root=$4
here=$(cd "$(dirname "$0")" && pwd)
firecracker=$(cut -d' ' -f1 "$guest/firecracker.stamp")
linux=$(cut -d' ' -f1 "$guest/vmlinux.stamp")
doc=$root/usr/share/doc/tacklr-supervisor

install -D -m 0755 "$binary" "$root/usr/bin/tacklr-supervisor"
install -D -m 0755 "$guest/firecracker" "$root/usr/libexec/tacklr/firecracker"
install -D -m 0644 "$guest/vmlinux" "$root/var/lib/tacklr/vmlinux"
install -D -m 0644 "$guest/rootfs.ext4" "$root/var/lib/tacklr/rootfs.ext4"
install -D -m 0644 "$here/tacklr-supervisor.service" "$root/usr/lib/systemd/system/tacklr-supervisor.service"
install -D -m 0644 "$here/sysusers.conf" "$root/usr/lib/sysusers.d/tacklr-supervisor.conf"
install -D -m 0644 "$here/apparmor" "$root/etc/apparmor.d/tacklr-supervisor"
install -D -m 0644 "$here/supervisor.env" "$root/etc/tacklr/supervisor.env"
install -D -m 0644 "$here/../../../LICENSE" "$doc/LICENSE"
install -d -m 0755 "$doc/firecracker"
for f in LICENSE NOTICE; do
	curl -sSfL "https://raw.githubusercontent.com/firecracker-microvm/firecracker/$firecracker/$f" -o "$doc/firecracker/$f"
	chmod 0644 "$doc/firecracker/$f"
done
cat >"$doc/SOURCES" <<NOTICE
tacklr-supervisor $tag is Apache-2.0 (LICENSE).

/usr/libexec/tacklr/firecracker is Firecracker $firecracker, Apache-2.0
(firecracker/LICENSE, firecracker/NOTICE):
https://github.com/firecracker-microvm/firecracker/releases/tag/$firecracker

/var/lib/tacklr/vmlinux is Linux $linux, GPL-2.0, built with Firecracker's
microVM configuration and Tacklr's engine/sandbox/image/kernel.config. Its
complete source is the release's linux-$linux.tar.xz and
tacklr-guest-kernel-build.tar.gz (the configurations and the build script):
https://github.com/Ryanaldo34/tacklr/releases/tag/$tag

/var/lib/tacklr/rootfs.ext4 is Debian's packages, each under its own
license (/usr/share/doc/*/copyright in the image), with source at
https://sources.debian.org, and Tacklr's sandbox worker as its init.
NOTICE
