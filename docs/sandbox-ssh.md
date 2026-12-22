# SSH and VS Code

[Documentation](../README.md)

Open a running sandbox with plain `ssh`, or with VS Code and its Remote - SSH extension. `space-ssh` runs on your computer. It saves your login once and gets a new certificate for each connection.

SSH is off until you open it, and it closes by itself when the time you chose runs out. Connecting never opens it.

## Before you start

You need:

- An API key that owns the sandbox. SSH works for ordinary Linux sandboxes; the deployment needs an [SSH signing key](configuration.md), or signing in fails with "SSH access is not configured on this deployment".
- OpenSSH on macOS or Linux.
- A checkout of this repository, with Rust from [rustup](https://rustup.rs), `protoc` and a C compiler. There is no prebuilt `space-ssh`.

Build it and put it on your `PATH`:

```sh
cargo install --locked --path crates/l50_app/ssh/cli
```

## Set up once

```sh
read -rs SPACE_API_KEY && export SPACE_API_KEY   # paste the key, then Enter
space-ssh setup --api-url https://space.example.com
unset SPACE_API_KEY
```

This checks the key, then saves it in `~/.config/space-ssh/login.json` (under `$XDG_CONFIG_HOME` if you set it), readable only by you. It adds one `Include` to the top of `~/.ssh/config`. The key never appears in that file or in a command line. Run `setup` again to change the login, or after moving `space-ssh`.

## Open a sandbox

```sh
space-ssh enable sbx_123 --for 8h
ssh sbx_123.space
```

Replace `sbx_123` with your sandbox's full ID. Without `--for`, SSH stays open for 5 minutes. The most is `24h`, or `none` for no limit. Run `enable` again to set a new time, counted from now; open connections stay up. The exception is `root`: if someone allowed root login through the API, `enable` turns it off and ends root sessions.

`sftp`, `scp`, `rsync` and `ssh -L` work with the same name. `ssh -L` reaches services that listen on the sandbox's loopback address. You sign in as `user`; signing in as `root` is refused unless someone allows it through the API.

Close SSH early with:

```sh
space-ssh disable sbx_123
```

## Open it in VS Code

Tested with VS Code 1.151 and Remote - SSH 0.128 on macOS.

1. Install Microsoft's [Remote - SSH](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-ssh) extension.
2. Run `space-ssh enable sbx_123 --for 8h`, with enough time for your session.
3. Run **Remote-SSH: Connect to Host** from the Command Palette and pick `sbx_123.space`. If VS Code asks for the platform, choose Linux.
4. Choose **Open Folder** and pick a folder under `/home/user`.

Or start from a terminal:

```sh
code --remote ssh-remote+sbx_123.space /home/user
```

The first connection installs VS Code's server in the sandbox. If the sandbox has no internet access, VS Code downloads it on your computer and copies it over; extensions that need the internet may not work.

A server you start in the VS Code terminal appears under **Ports**, and VS Code forwards it to your computer.

## When a connection ends

| What happened | What happens to your programs |
|---|---|
| The connection dropped, for example your laptop slept | VS Code reconnects to the same terminals. A plain `ssh` terminal ends; use `tmux` to keep one. A program started without a terminal is not stopped, but one that still writes to the closed connection usually ends; send its output to a file. |
| The host applies a disable or the access window expires | The host cuts off every connection, even if the guest stops responding. The guest normally stops the foreground programs, but closing access does not guarantee that processes in the sandbox have exited. |
| The sandbox was suspended | Connections end. Wake the sandbox, then connect again. |

The API records desired state. If you reopen SSH before the host observes a disable, existing connections can survive. Wait for `space-ssh disable` to confirm closure before reopening if you need to disconnect everyone. Extending an active window preserves connections if the host applies the renewal before expiry.

## If it does not connect

- "SSH access is disabled": run `space-ssh enable` for that sandbox. After an update of the sandbox's agent, SSH can take about a minute to come back by itself.
- VS Code only says that it could not connect: run `ssh sbx_123.space` in a terminal, which prints the reason.
- The connection stops responding: disconnect and connect again. This can happen when a program stops reading while you send it a lot of data.
