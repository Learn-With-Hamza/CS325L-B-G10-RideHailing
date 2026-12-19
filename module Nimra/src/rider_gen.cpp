// rider_gen - creates ride requests and writes them into a pipe (stdout)
// usage: rider_gen <count> [gap_ms]
#include "common.h"

int main(int argc, char **argv) {
    int count = argc > 1 ? atoi(argv[1]) : 1;
    int gap = argc > 2 ? atoi(argv[2]) : 500;
    const char *places[] = {"F-6", "F-7", "F-10", "G-9", "G-11", "I-8", "E-9", "H-12", "Blue Area", "Saddar"};
    srand(getpid() ^ time(nullptr));
    for (int i = 0; i < count; i++) {
        int a = rand() % 10, b = (a + 1 + rand() % 9) % 10;
        say("%s|%s|%d|%d", places[a], places[b], 2 + rand() % 14, 1 + rand() % 3);
        usleep(gap * 1000);
    }
    return 0;
}
