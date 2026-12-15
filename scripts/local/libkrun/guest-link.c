// Boot-time Linux network setup; the local image doesn't require iproute2 or DHCP.
#include <arpa/inet.h>
#include <net/if.h>
#include <net/route.h>
#include <stdio.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>

static void address(struct sockaddr *out, const char *ip) {
    struct sockaddr_in v4 = {.sin_family = AF_INET};
    inet_pton(AF_INET, ip, &v4.sin_addr);
    memcpy(out, &v4, sizeof v4);
}
int main(int argc, char **argv) {
    if (argc != 2 || strlen(argv[1]) >= IFNAMSIZ) return 1;
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    struct ifreq req = {0};
    strcpy(req.ifr_name, argv[1]);
    if (ioctl(fd, SIOCGIFHWADDR, &req)) goto error;
    const int operator = (unsigned char)req.ifr_hwaddr.sa_data[5] == 3;
    struct rtentry route = {0};
    address(&req.ifr_addr, operator ? "169.254.0.25" : "169.254.0.21");
    if (fd < 0 || ioctl(fd, SIOCSIFADDR, &req)) goto error;
    address(&req.ifr_netmask, "255.255.255.252");
    if (ioctl(fd, SIOCSIFNETMASK, &req) || ioctl(fd, SIOCGIFFLAGS, &req)) goto error;
    req.ifr_flags |= IFF_UP;
    if (ioctl(fd, SIOCSIFFLAGS, &req)) goto error;
    if (operator) return 0; // Connected subnet only. Never a default route.
    address(&route.rt_dst, "0.0.0.0");
    address(&route.rt_genmask, "0.0.0.0");
    address(&route.rt_gateway, "169.254.0.22");
    route.rt_flags = RTF_UP | RTF_GATEWAY;
    route.rt_dev = "eth0";
    if (ioctl(fd, SIOCADDRT, &route)) goto error;
    return 0;
error:
    perror("configure SPACE guest link");
    return 1;
}
