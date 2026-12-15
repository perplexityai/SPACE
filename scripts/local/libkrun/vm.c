// macOS/arm64 development runtime. One helper owns one VM, not a system daemon.
#include <Hypervisor/Hypervisor.h>
#include <libkrun.h>
#include <sys/socket.h>
#include <sys/clonefile.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include <string.h>
#include <unistd.h>

static int lifetime, power_button;
static void *watch(void *unused) {
    (void)unused;
    char byte;
    while (read(lifetime, &byte, 1) < 0 && errno == EINTR) {}
    // On worker death the pipe closes too. Bound a wedged boot or guest shutdown.
    alarm(9);
    while (write(power_button, "S", 1) < 0 && errno == EINTR) {}
    return NULL;
}
#define CHECK(x) do { int rc_ = (x); if (rc_ < 0) { fprintf(stderr, "%s: %d\n", #x, rc_); return 1; } } while (0)
// The worker owns the replaceable peer. This process owns just the VM endpoint.
static int network(int ctx, const char *arg, uint8_t interface_id) {
    if (!arg) return -1;
    char *end;
    long fd = strtol(arg, &end, 10);
    int type;
    socklen_t len = sizeof type;
    if (*end || fd < 3 || fd > INT_MAX ||
        getsockopt((int)fd, SOL_SOCKET, SO_TYPE, &type, &len) || type != SOCK_DGRAM ||
        fcntl((int)fd, F_SETFD, FD_CLOEXEC) < 0) return -1;
    uint8_t mac[6] = {0x02,0x53,0x50,0,0,interface_id};
    return krun_add_net_unixgram(ctx, NULL, (int)fd, mac, 0, 0);
}
int main(int argc, char **argv) {
    if (argc == 2 && !strcmp(argv[1], "--probe"))
        return hv_vm_create(NULL) != HV_SUCCESS || hv_vm_destroy() != HV_SUCCESS;
    if ((argc != 6 && !(argc == 8 && !strcmp(argv[6], "--nic-dgram-fd"))) ||
        strlen(argv[2]) >= sizeof(((struct sockaddr_un *)0)->sun_path)) return 2;
    umask(0077);
    // This VM process (not its parent) holds ownership for the entire disk lifetime.
    int lock = open(argv[3], O_CREAT | O_RDWR | O_NOFOLLOW, 0600);
    if (lock < 0) { perror("instance lock"); return 1; }
    for (int i = 0; flock(lock, LOCK_EX | LOCK_NB); i++) {
        if (errno != EWOULDBLOCK || i >= 240) { perror("lock instance"); return 1; }
        usleep(50000);
    }
    struct stat st;
    if (lstat(argv[1], &st) < 0) {
        if (errno != ENOENT || strcmp(argv[5], "create") || clonefile(argv[4], argv[1], CLONE_NOFOLLOW)) {
            perror("clone template to private disk"); return 1;
        }
    } else if (!S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_uid != getuid()) {
        fprintf(stderr, "invalid instance disk\n"); return 1;
    }
    char host_bridge[sizeof(((struct sockaddr_un *)0)->sun_path)];
    strlcpy(host_bridge, argv[2], sizeof host_bridge);
    char *suffix = strrchr(host_bridge, '.');
    if (!suffix || strcmp(suffix, ".sock")) return 2;
    strcpy(suffix, ".host");
    lifetime = dup(STDIN_FILENO);
    if (lifetime < 0 || !freopen("/dev/null", "r", stdin)) return 1;
    signal(SIGPIPE, SIG_IGN);
    int ctx = krun_create_ctx();
    CHECK(ctx);
    // Fixed one-way power signal. No host API or guest data is multiplexed on it.
    int power[2];
    if (pipe(power)) return 1;
    power_button = power[1];
    int console = krun_add_virtio_console_multiport(ctx);
    CHECK(console);
    CHECK(krun_add_console_port_inout(ctx, console, "space.power", power[0], open("/dev/null", O_WRONLY)));
    pthread_t monitor;
    if (pthread_create(&monitor, NULL, watch, NULL)) return 1;
    CHECK(krun_set_vm_config(ctx, 2, 512));
    CHECK(krun_add_disk(ctx, "rootfs", argv[1], false));
    CHECK(krun_set_root_disk_remount(ctx, "/dev/vda", "ext4", "rw"));
    const char *seed = getenv("SPACE_LOCAL_SSH_SEED");
    if (seed) {
        // Only the host-side worker sets the seed path; never accept it from a guest.
        CHECK(krun_add_disk(ctx, "ssh-seed", seed, true));
    }
    CHECK(krun_disable_implicit_vsock(ctx));
    CHECK(krun_add_vsock(ctx, 0)); // no transparent socket networking
    if (argc == 8) CHECK(network(ctx, argv[7], 1));
    if (seed) CHECK(network(ctx, getenv("SPACE_LOCAL_SSH_NIC_FD"), 3));
    CHECK(krun_add_vsock_port2(ctx, 5002, argv[2], true)); // SPACE guest bridge
    CHECK(krun_add_vsock_port2(ctx, 5001, host_bridge, false)); // guest to spaced host
    CHECK(krun_set_workdir(ctx, "/"));
    const char *args[] = {"/usr/local/lib/space/boot.py", NULL};
    const char *env[] = {"PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin", "HOME=/root", NULL};
    CHECK(krun_set_exec(ctx, "/usr/local/bin/python3", args, env));
    CHECK(krun_start_enter(ctx));
    return 0;
}
