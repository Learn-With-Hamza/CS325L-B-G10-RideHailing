// MEMBER 3 - Fares & Payments: fare, surge, ledger, wallets, receipts
#include "common.h"
#include "algos.h"
#include <deque>

struct Trip { bool cancelled; int ride, driver, km, secs; };
struct Receipt { pid_t pid; int fd; int ride, driver, rider, km, secs, fare; LineReader in; bool ok; };

static std::deque<Trip> payQueue;
static std::vector<Receipt> receipts;
static std::vector<double> recent;                    // times of recent trips (demand)
static int wallet[11], revenue = 0;
static double surge = 1.0;
static WalletCache cache(3, true);
static pthread_mutex_t ledgerLock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t fifoLock = PTHREAD_MUTEX_INITIALIZER;
static sem_t pendingPayments;
static FifoWriter toRider(FIFO_SURGE);
static int sigPipe[2], wakePipe[2];
static volatile sig_atomic_t quitFlag = 0, reaped = 0;

static void onQuit(int) { quitFlag = 1; char c = 'Q'; if (write(sigPipe[1], &c, 1) < 0) { } }
static void onChild(int) {                            // reap receipt_gen, never block
    int saved = errno;
    while (waitpid(-1, nullptr, WNOHANG) > 0) reaped++;
    char c = 'C'; if (write(sigPipe[1], &c, 1) < 0) { }
    errno = saved;
}

static void tellRider(const std::string &msg) { Critical c(&fifoLock); toRider.send(msg); }

static void record(const char *fmt, ...) {            // permanent ledger file
    FILE *f = fopen("ledger.txt", "a");
    if (!f) return;
    va_list ap; va_start(ap, fmt); vfprintf(f, fmt, ap); va_end(ap);
    fclose(f);
}

static void showTotals() {
    say("S|%.1f|%d|%d|%d|%s", surge, revenue, cache.hits, cache.faults, cache.lru ? "LRU" : "FIFO");
}

static void showPayment(const Receipt &r, const char *status) {
    say("P|%d|%d|%d|%d|%d|%d|%s", r.ride, r.driver, r.rider, r.km, r.secs, r.fare, status);
}

// Ledger thread (detached): takes finished trips, charges the rider, starts receipt_gen
static void *ledgerThread(void *) {
    for (;;) {
        while (sem_wait(&pendingPayments) < 0 && errno == EINTR) { }
        Trip t; Receipt r{};
        {
            Critical c(&ledgerLock);
            t = payQueue.front(); payQueue.pop_front();
            static const int who[14] = {1, 2, 1, 3, 2, 1, 4, 1, 5, 2, 6, 1, 3, 7};
            int rider = who[t.ride % 14];             // some riders travel more often
            r.ride = t.ride; r.driver = t.driver; r.rider = rider; r.km = t.km; r.secs = t.secs;
            cache.access(rider);                      // wallet lookup goes through the cache
            if (t.cancelled) {
                int hold = 100 + 25 * t.km;
                record("REFUND ride=%d rider=%d returned_hold=%d fare=0\n", t.ride, rider, hold);
                r.fare = 0;
                showPayment(r, "cancelled - refunded");
                say("LOG|Ride %d cancelled: hold of Rs %d refunded, nothing charged", t.ride, hold);
                showTotals();
                continue;
            }
            r.fare = (int)((100 + 25 * t.km + 5 * t.secs) * surge);
            wallet[rider] -= r.fare;
            revenue += r.fare;
            recent.push_back(nowSec());
            record("CHARGE ride=%d driver=%d rider=%d km=%d secs=%d surge=%.1f fare=%d wallet=%d\n",
                   t.ride, t.driver, rider, t.km, t.secs, surge, r.fare, wallet[rider]);
            showPayment(r, "charged, printing receipt");
            showTotals();
        }
        tellRider("PAY|" + std::to_string(t.ride) + "|CHARGED");

        int fd[2];
        if (pipe2(fd, O_CLOEXEC) < 0) continue;
        std::string path = beside("receipt_gen"), id = std::to_string(r.ride), fare = std::to_string(r.fare);
        {
            Critical c(&ledgerLock);                  // register before anyone can look
            pid_t pid = fork();
            if (pid == 0) {
                childSignals();
                signal(SIGCHLD, SIG_DFL);
                dup2(fd[1], STDOUT_FILENO);
                execl(path.c_str(), "receipt_gen", id.c_str(), fare.c_str(), (char *)nullptr);
                _exit(127);
            }
            close(fd[1]);
            r.pid = pid; r.fd = fd[0];
            receipts.push_back(r);
        }
        if (write(wakePipe[1], "w", 1) < 0) { }
    }
    return nullptr;
}

// Surge thread (detached): more trips in the last 15 seconds means a higher price
static void *surgeThread(void *) {
    for (;;) {
        double s;
        {
            Critical c(&ledgerLock);
            double t = nowSec();
            size_t i = 0;
            while (i < recent.size() && t - recent[i] > 15) i++;
            recent.erase(recent.begin(), recent.begin() + i);
            int extra = (int)recent.size() - 3;
            surge = extra > 0 ? 1.0 + 0.1 * (extra > 10 ? 10 : extra) : 1.0;
            s = surge;
            showTotals();
        }
        char msg[32]; snprintf(msg, sizeof msg, "SURGE|%.1f", s);
        tellRider(msg);
        sleep(2);
    }
    return nullptr;
}

int main() {
    signal(SIGPIPE, SIG_IGN);
    if (pipe2(sigPipe, O_CLOEXEC | O_NONBLOCK) < 0 || pipe2(wakePipe, O_CLOEXEC | O_NONBLOCK) < 0) return 1;
    for (int &w : wallet) w = 5000;
    sem_init(&pendingPayments, 0, 0);
    int doneFd = openReadFifo(FIFO_DONE);

    maskSignals(SIG_BLOCK);
    startThread(ledgerThread, nullptr, true);
    startThread(surgeThread, nullptr, true);
    setHandler(SIGINT, onQuit);
    setHandler(SIGTERM, onQuit);
    setHandler(SIGCHLD, onChild);
    maskSignals(SIG_UNBLOCK);
    say("LOG|Fares & Payments ready (pid %d)", getpid());

    LineReader cmds, done; std::string line;
    int lastReaped = 0;
    while (!quitFlag) {
        std::vector<pollfd> p = {{STDIN_FILENO, POLLIN, 0}, {doneFd, POLLIN, 0},
                                 {sigPipe[0], POLLIN, 0}, {wakePipe[0], POLLIN, 0}};
        { Critical c(&ledgerLock); for (auto &r : receipts) p.push_back({r.fd, POLLIN, 0}); }
        poll(p.data(), p.size(), 500);
        if (p[0].revents) {
            if (!cmds.fill(STDIN_FILENO)) quitFlag = 1;
            while (cmds.next(line)) {
                Critical c(&ledgerLock);
                if (line == "QUIT") quitFlag = 1;
                else if (line == "POLICY LRU") { cache = WalletCache(3, true); showTotals(); }
                else if (line == "POLICY FIFO") { cache = WalletCache(3, false); showTotals(); }
                else if (line == "KILLRECEIPT") for (auto &r : receipts) kill(r.pid, SIGKILL);
            }
        }
        if (p[1].revents & POLLIN) {
            done.fill(doneFd);
            while (done.next(line)) {
                auto f = split(line);
                if (f.size() < 5) continue;
                {
                    Critical c(&ledgerLock);
                    payQueue.push_back({f[0] == "CANCEL", atoi(f[1].c_str()), atoi(f[2].c_str()),
                                        atoi(f[3].c_str()), atoi(f[4].c_str())});
                }
                sem_post(&pendingPayments);
            }
        }
        char c;
        while (read(sigPipe[0], &c, 1) == 1) { }
        while (read(wakePipe[0], &c, 1) == 1) { }
        if (reaped != lastReaped) { lastReaped = reaped; say("LOG|SIGCHLD: %d receipt process(es) reaped so far", lastReaped); }

        Critical l(&ledgerLock);                      // read the receipt pipes
        for (size_t i = 4; i < p.size(); i++) {
            if (!p[i].revents) continue;
            for (size_t k = 0; k < receipts.size(); k++) {
                Receipt &r = receipts[k];
                if (r.fd != p[i].fd) continue;
                bool open = r.in.fill(r.fd);
                while (r.in.next(line)) if (line.rfind("RECEIPT|", 0) == 0) r.ok = true;
                if (!open) {
                    showPayment(r, r.ok ? "paid" : "no receipt");
                    if (!r.ok) record("NORECEIPT ride=%d\n", r.ride);
                    close(r.fd);
                    receipts.erase(receipts.begin() + k);
                }
                break;
            }
        }
    }
    {
        Critical c(&ledgerLock);
        for (auto &r : receipts) kill(r.pid, SIGKILL);
    }
    while (waitpid(-1, nullptr, 0) > 0) { }
    unlink(FIFO_DONE);
    say("LOG|Fares & Payments stopped cleanly");
    _exit(0);
}
