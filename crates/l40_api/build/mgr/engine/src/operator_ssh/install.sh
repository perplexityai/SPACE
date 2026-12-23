set -eu
umask 022
dir=/etc/space/operator-ssh
units=/etc/systemd/system
# sshd refuses a principals file the image left writable to others.
rm -rf "$dir" "$units"/space-operator-ssh*
mkdir -p "$dir" "$units/space.target.wants"
cat > "$dir/ca.pub"
echo space-operator > "$dir/principals"

# Separate from /etc/ssh/sshd_config, so nothing the image configures there can
# widen or break this login. Without PAM, sshd refuses root once the image locks
# its password.
cat > "$dir/sshd_config" <<'EOF'
TrustedUserCAKeys /etc/space/operator-ssh/ca.pub
AuthorizedPrincipalsFile /etc/space/operator-ssh/principals
AuthorizedKeysFile none
AuthenticationMethods publickey
AllowUsers root
PermitRootLogin prohibit-password
UsePAM yes
DisableForwarding yes
LoginGraceTime 30
Subsystem sftp internal-sftp
EOF

# Not ordered after spaced.service: this login has to work when spaced does not.
cat > "$units/space-operator-ssh.socket" <<'EOF'
[Unit]
Description=SPACE operator SSH over vsock
DefaultDependencies=no
Conflicts=shutdown.target
Before=shutdown.target

[Socket]
ListenStream=vsock::22
Accept=yes
# Repeated connections must not stop the socket for good.
TriggerLimitIntervalSec=0

[Install]
WantedBy=space.target
EOF

# Outside space.slice, so exhausted user work cannot starve it. The host key
# lives for one connection: snapshots of this guest never share one, and the
# operator reaches the guest through the VM's own socket, not by address.
cat > "$units/space-operator-ssh@.service" <<'EOF'
[Unit]
Description=SPACE operator SSH session
DefaultDependencies=no
CollectMode=inactive-or-failed
Conflicts=shutdown.target
Before=shutdown.target

[Service]
RuntimeDirectory=space-operator-ssh/%i
RuntimeDirectoryMode=0700
ExecStartPre=/bin/mkdir -p /run/sshd
ExecStartPre=/usr/bin/ssh-keygen -q -t ed25519 -N "" -f ${RUNTIME_DIRECTORY}/host_key
ExecStart=-/usr/sbin/sshd -i -e -f /etc/space/operator-ssh/sshd_config -h ${RUNTIME_DIRECTORY}/host_key
StandardInput=socket
# Not every guest runs journald.
StandardError=append:/dev/kmsg
OOMScoreAdjust=-900
OOMPolicy=continue
EOF

ln -sfn "$units/space-operator-ssh.socket" "$units/space.target.wants/space-operator-ssh.socket"
