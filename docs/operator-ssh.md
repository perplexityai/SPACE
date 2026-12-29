# Operator break-glass SSH

[Documentation](../README.md)

A root shell in a running Linux sandbox for the node's operators, for when `spaced`, the guest's daemon, is dead or stuck. The login runs over the VM's vsock: systemd in the guest starts `sshd` for each connection, so it needs neither `spaced`, guest networking, sandbox-manager nor the API. It needs a working guest kernel and systemd.

It is separate from [the SSH access sandbox owners control](sandbox-ssh.md). Owners cannot turn it on or reach it from outside the node, but root in the guest can disable it.

## Set up

1. Create a CA key pair and keep the private key away from workers. Do not reuse the API's `SPACE_SSH_USER_CA_PRIVATE_KEY_FILE` key: `sshd` does not check which sandbox a certificate was made for.

   ```sh
   ssh-keygen -t ed25519 -f operator_ca
   ```

2. Put `operator_ca.pub` on each builder and name it in build-manager's `SPACE_BUILDER_OPERATOR_SSH_CA_FILE`. To rotate, list the current and the next public key, one per line.
3. Rebuild your templates from the base template up. Each build installs the login and the keys, including a build of the base template. Sandboxes made from older builds do not have it.

A prebuilt seed marked immutable (`SPACE_SEED_PREBUILT_IMMUTABLE`) is published exactly as supplied, so it does not get the login. Build a template from it and start sandboxes from that one. No build removes a login that a prebuilt seed already has: replace that seed.

A template inherits the login from the one it is built from. To remove it, unset the variable and rebuild from the base template up; to withdraw a CA, list only the new one and rebuild the same way. Existing sandboxes keep what they were built with.

## Log in

1. On the sandbox's worker, as root, make a key for this login:

   ```sh
   dir=$(mktemp -d) && ssh-keygen -q -t ed25519 -N '' -f "$dir/key" && cat "$dir/key.pub"
   ```

2. Where the CA key is, save the printed key as `key.pub` and sign it for a few minutes. The principal must be `space-operator`; `-I` is what the guest's kernel log (`dmesg`) shows for the login.

   ```sh
   ssh-keygen -s operator_ca -I "$USER incident-123" -n space-operator -V -1m:+10m key.pub
   ```

3. Copy `key-cert.pub` back beside the key on the worker and connect with the full sandbox ID:

   ```sh
   ssh -F none -i "$dir/key" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
     -o ProxyCommand="space-sbxmgr guest-vsock <sandbox-id>" root@sandbox
   ```

   The host key is new for each connection. What identifies the guest is the VM's socket on the worker: `guest-vsock` refuses to connect unless that sandbox's VM process holds it.

4. When you are done, `rm -r "$dir"`.

A certificate opens every sandbox built with that CA, on any worker where its holder is root. It stops working for new logins when it expires; an open session continues.

## When it does not connect

- `no running VM for this sandbox on this node`: the sandbox is suspended, or on another worker.
- The connection closes at once: the template was built without the CA, or root in the guest turned the login off.
- `Permission denied`: the certificate expired, has another principal, or comes from a CA the template does not list; or the image's PAM rules for `sshd` refuse root.
