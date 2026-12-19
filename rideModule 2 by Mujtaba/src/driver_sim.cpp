// driver_sim - simulates one trip and reports progress through a pipe
// usage: driver_sim <km>     (1 km = 1 second)
// While it is stopped with SIGSTOP it counts nothing, so paused time is not billed.
#include "common.h"

int main(int argc, char **argv) {
    int ticks = (argc > 1 ? atoi(argv[1]) : 5) * 10;     // 1 tick = 0.1 s
    for (int i = 1; i <= ticks; i++) {
        usleep(100000);
        if (i % 5 == 0 || i == ticks) say("P|%d", i * 100 / ticks);
    }
    say("END|%d", ticks / 10);                            // billed seconds
    return 0;
}
