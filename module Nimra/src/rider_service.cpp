// MEMBER 1 - Rider Service: creates, queues and dispatches ride requests
#include "common.h"

enum State { QUEUED, DISPATCHED, PAUSED, DONE, CANCELLED, EXPIRED };
static const char *NAMES[] = {"queued", "dispatched", "paused", "done", "cancelled", "expired"};

struct Ride {
    int id; std::string from, to; int km, prio;
    State st; bool sent; double born, wait;
};

static std::vector<Ride> rides;                       // the request queue
static pthread_mutex_t qLock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t fifoLock = PTHREAD_MUTEX_INITIALIZER;
static sem_t waiting;                                 // counts requests waiting
static FifoWriter toFleet(FIFO_RIDE);
static int genPipe[2], sigPipe[2];
static bool useSjf = false, autoMode = false;
static int inFlight = 0;
static std::vector<pid_t> gens;

static void onSignal(int sig) {                       // SIGALRM, SIGINT, SIGTERM
    char c = sig == SIGALRM ? 'A' : 'Q';
    if (write(sigPipe[1], &c, 1) < 0) { }
}

static void show(const Ride &r) {
    say("RIDE|%d|%s|%s|%d|%d|%s|%.1f", r.id, r.from.c_str(), r.to.c_str(), r.km, r.prio,
        NAMES[r.st], r.wait);
}

static void showAverage() {
    double total = 0; int n = 0;
    for (auto &r : rides) if (r.sent) { total += r.wait; n++; }
    say("WAIT|%.2f|%d", n ? total / n : 0.0, n);
}

// Intake thread (detached): reads requests from the rider_gen pipe
static void *intake(void *) {
    LineReader in; std::string line;
    while (in.fill(genPipe[0]))
        while (in.next(line)) {
            auto f = split(line);
            if (f.size() < 4) continue;
            {
                Critical c(&qLock);
                Ride r{(int)rides.size() + 1, f[0], f[1], atoi(f[2].c_str()), atoi(f[3].c_str()),
                       QUEUED, false, nowSec(), 0};
                rides.push_back(r);
                show(r);
            }
            sem_post(&waiting);
        }
    return nullptr;
}

// Dispatcher thread (detached): picks the next request (FCFS or SJF)
static void *dispatcher(void *) {
    for (;;) {
        while (sem_wait(&waiting) < 0 && errno == EINTR) { }
        for (;;) {                                    // wait until a driver can take it
            { Critical c(&qLock); if (inFlight < NDRIVERS) break; }
            usleep(100000);
        }
        bool failed = false;
        {
            Critical c(&qLock);
            Ride *pick = nullptr;
            for (auto &r : rides)
                if (r.st == QUEUED && (!pick || (useSjf && r.km < pick->km))) pick = &r;
            if (!pick) continue;                      // it was paused or cancelled
            char msg[200];
            snprintf(msg, sizeof msg, "RIDE|%d|%s|%s|%d|%d", pick->id, pick->from.c_str(),
                     pick->to.c_str(), pick->km, pick->prio);
            Critical f(&fifoLock);
            if (toFleet.send(msg)) {
                pick->st = DISPATCHED; pick->sent = true;
                pick->wait = nowSec() - pick->born;
                inFlight++;
                show(*pick);
                showAverage();
            } else failed = true;
        }
        if (failed) { sem_post(&waiting); usleep(500000); }
    }
    return nullptr;
}

// fork + exec ./rider_gen; its stdout is the write end of our pipe
static void startGenerator(int count) {
    std::string path = beside("rider_gen"), n = std::to_string(count);
    pid_t pid = fork();
    if (pid == 0) {
        childSignals();
        dup2(genPipe[1], STDOUT_FILENO);
        execl(path.c_str(), "rider_gen", n.c_str(), "500", (char *)nullptr);
        _exit(127);
    }
    if (pid > 0) { gens.push_back(pid); say("LOG|Started rider_gen pid %d for %d request(s)", pid, count); }
}

static void reapGenerators() {
    for (size_t i = 0; i < gens.size();) {
        int st;
        if (waitpid(gens[i], &st, WNOHANG) == gens[i]) {
            if (WIFEXITED(st) && WEXITSTATUS(st) == 0) say("LOG|rider_gen %d finished and was reaped", gens[i]);
            else say("LOG|ERROR: rider_gen %d was killed or failed. Reaped it; service keeps running.", gens[i]);
            gens.erase(gens.begin() + i);
        } else i++;
    }
}

// Extra feature: signal the whole process group of one ride with killpg
static pid_t groupOf(int id) {
    char path[64]; snprintf(path, sizeof path, "/tmp/ride_%d.pgid", id);
    FILE *f = fopen(path, "r");
    int g = 0;
    if (f) { if (fscanf(f, "%d", &g) != 1) g = 0; fclose(f); }
    return g > 1 ? g : 0;
}

static void control(const std::string &cmd, int id) {
    Critical c(&qLock);
    if (id < 1 || id > (int)rides.size()) return;
    Ride &r = rides[id - 1];
    if (cmd == "PAUSE" && r.st == QUEUED) r.st = PAUSED;
    else if (cmd == "PAUSE" && r.st == DISPATCHED) {
        pid_t g = groupOf(id);
        if (!g) { say("LOG|Ride %d is not on the road yet, try again", id); return; }
        killpg(g, SIGSTOP); r.st = PAUSED;
        say("LOG|SIGSTOP sent to process group %d (ride %d)", g, id);
    } else if (cmd == "RESUME" && r.st == PAUSED) {
        if (!r.sent) { r.st = QUEUED; sem_post(&waiting); }
        else {
            pid_t g = groupOf(id);
            if (g) killpg(g, SIGCONT);
            r.st = DISPATCHED;
            say("LOG|SIGCONT sent to ride %d", id);
        }
    } else if (cmd == "CANCEL" && (r.st == QUEUED || r.st == PAUSED || r.st == DISPATCHED)) {
        if (r.sent) {
            pid_t g = groupOf(id);
            if (g) { killpg(g, SIGTERM); killpg(g, SIGCONT); say("LOG|SIGTERM sent to ride %d", id); }
            else { Critical f(&fifoLock); toFleet.send("CANCEL|" + std::to_string(id)); }
            inFlight--;
        }
        r.st = CANCELLED;
    } else return;
    show(r);
}

static void command(const std::string &line) {
    auto f = split(line, ' ');
    int n = f.size() > 1 ? atoi(f[1].c_str()) : 0;
    if (f[0] == "GEN" && n > 0) startGenerator(n);
    else if (f[0] == "NEW") startGenerator(1);
    else if (f[0] == "AUTO") { autoMode = n; say("LOG|Automatic requests %s", n ? "ON" : "OFF"); }
    else if (f[0] == "ALGO" && f.size() > 1) { Critical c(&qLock); useSjf = f[1] == "SJF"; say("LOG|Scheduling: %s", useSjf ? "SJF" : "FCFS"); }
    else if (f[0] == "KILLGEN") { for (pid_t p : gens) kill(p, SIGKILL); }
    else if (f[0] == "PAUSE" || f[0] == "RESUME" || f[0] == "CANCEL") control(f[0], n);
}

int main() {
    signal(SIGPIPE, SIG_IGN);
    if (pipe2(genPipe, O_CLOEXEC) < 0 || pipe2(sigPipe, O_CLOEXEC | O_NONBLOCK) < 0) return 1;
    sem_init(&waiting, 0, 0);
    int surgeFd = openReadFifo(FIFO_SURGE);

    maskSignals(SIG_BLOCK);
    startThread(intake, nullptr, true);               // detached (non-default attribute)
    startThread(dispatcher, nullptr, true);
    setHandler(SIGALRM, onSignal);
    setHandler(SIGINT, onSignal);
    setHandler(SIGTERM, onSignal);
    maskSignals(SIG_UNBLOCK);

    itimerval tick = {{1, 0}, {1, 0}};                // SIGALRM every second
    setitimer(ITIMER_REAL, &tick, nullptr);
    say("LOG|Rider Service ready (pid %d)", getpid());

    LineReader cmds, surge; std::string line;
    bool quit = false; int ticks = 0;
    while (!quit) {
        pollfd p[3] = {{STDIN_FILENO, POLLIN, 0}, {surgeFd, POLLIN, 0}, {sigPipe[0], POLLIN, 0}};
        poll(p, 3, 200);
        if (p[0].revents) {
            if (!cmds.fill(STDIN_FILENO)) quit = true;
            while (cmds.next(line)) { if (line == "QUIT") quit = true; else command(line); }
        }
        if (p[1].revents & POLLIN) {
            surge.fill(surgeFd);
            while (surge.next(line)) {
                auto f = split(line);
                if (f[0] == "PAY" && f.size() > 2) {  // payment status: driver is free again
                    Critical c(&qLock);
                    int id = atoi(f[1].c_str());
                    if (id >= 1 && id <= (int)rides.size() &&
                        (rides[id - 1].st == DISPATCHED || rides[id - 1].st == PAUSED)) {
                        rides[id - 1].st = DONE; inFlight--; show(rides[id - 1]);
                    }
                } else if (f[0] == "SURGE" && f.size() > 1) say("SURGEIN|%s", f[1].c_str());
            }
        }
        if (p[2].revents & POLLIN) {
            char c;
            while (read(sigPipe[0], &c, 1) == 1) {
                if (c == 'Q') { quit = true; continue; }
                ticks++;
                if (autoMode && ticks % 3 == 0) startGenerator(1);   // tick creates requests
                Critical l(&qLock);
                for (auto &r : rides)                                // and expires old ones
                    if (r.st == QUEUED && nowSec() - r.born > 120) { r.st = EXPIRED; show(r); }
            }
        }
        reapGenerators();
    }
    for (pid_t g : gens) kill(g, SIGTERM);
    for (pid_t g : gens) waitpid(g, nullptr, 0);
    unlink(FIFO_SURGE);
    say("LOG|Rider Service stopped cleanly");
    _exit(0);
}
