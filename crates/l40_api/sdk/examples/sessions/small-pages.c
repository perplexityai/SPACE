#include <stdio.h>
#include <sys/prctl.h>
#include <unistd.h>

// Process-only sensitivity test. No host or system-wide setting is changed.
int main(int argc, char **argv) {
    if (argc < 2) return 2;
    if (prctl(PR_SET_THP_DISABLE, 1L, 0L, 0L, 0L) != 0) {
        perror("PR_SET_THP_DISABLE");
        return 1;
    }
    execvp(argv[1], argv + 1);
    perror("execvp");
    return 1;
}
