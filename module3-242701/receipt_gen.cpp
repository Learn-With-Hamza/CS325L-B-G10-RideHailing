// receipt_gen - writes a receipt and confirms it through a pipe
// usage: receipt_gen <ride> <fare>
#include "common.h"

int main(int argc, char **argv) {
    if (argc < 3) return 1;
    sleep(3);                         // "printing"; gives time to kill it in the demo
    mkdir("receipts", 0755);
    char name[64];
    snprintf(name, sizeof name, "receipts/ride_%s.txt", argv[1]);
    FILE *f = fopen(name, "w");
    if (!f) return 1;
    fprintf(f, "RIDE RECEIPT\nRide : %s\nFare : Rs %s\n", argv[1], argv[2]);
    fclose(f);
    say("RECEIPT|%s", argv[1]);
    return 0;
}
