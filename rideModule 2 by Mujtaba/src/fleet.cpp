// MEMBER 2 - Driver Fleet: one thread per driver, each trip is a ./driver_sim process
#include "common.h"
#include <deque>

struct Job { int ride, km; };
struct Driver {
    int id; bool offline = false, busy = false, broken = false;
    pid_t sim = 0; Job job{0, 0};
    sem_t wake; pthread_t thread;
};

static Driver drivers[NDRIVERS];                      // the driver table
static std::deque<Job> pending;
static pthread_mutex_t tableLock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t outLock = PTHREAD_MUTEX_INITIALIZER;
static sem_t freeDrivers, ridesPending;
static FifoWriter toPay(FIFO_DONE);
static std::deque<std::string> outbox;                // messages not yet delivered
static volatile sig_atomic_t quitFlag = 0, breakFlag = 0;
static int breakTarget = 0;
static int sigPipe[2];

static void onQuit(int) { quitFlag = 1; char c = 'Q'; if (write(sigPipe[1], &c, 1) < 0) { } }
static void onBreakdown(int) { breakFlag = 1; char c = 'B'; if (write(sigPipe[1], &c, 1) < 0) { } }

static void showDriver(const Driver &d, int pct) {
    say("D|%d|%s|%d|%d", d.id, d.offline ? "offline" : d.busy ? "busy" : "idle",
        d.busy ? d.job.ride : 0, pct);
}

static void flushOutbox() {
    Critical c(&outLock);
    while (!outbox.empty() && toPay.send(outbox.front())) outbox.pop_front();
}
static void report(const std::string &msg) {
    { Critical c(&outLock); outbox.push_back(msg); }
    flushOutbox();
}

// fork + exec ./driver_sim in its own process group, read its progress, wait for it
static void runTrip(Driver &d, Job job) {
    int fd[2];
    if (pipe2(fd, O_CLOEXEC) < 0) return;
    std::string path = beside("driver_sim"), km = std::to_string(job.km);
    pid_t pid = fork();
    if (pid == 0) {
        setpgid(0, 0);
        childSignals();
        dup2(fd[1], STDOUT_FILENO);
        execl(path.c_str(), "driver_sim", km.c_str(), (char *)nullptr);
        _exit(127);
    }
    setpgid(pid, pid);                                // set in both to avoid a race
    close(fd[1]);
    char file[64]; snprintf(file, sizeof file, "/tmp/ride_%d.pgid", job.ride);
    {
        Critical c(&tableLock);
        d.sim = pid;
        if (d.broken || quitFlag) killpg(pid, SIGKILL);
    }
    if (FILE *f = fopen(file, "w")) { fprintf(f, "%d\n", pid); fclose(f); }
    say("T|%d|%d|%d|0|driving", job.ride, d.id, job.km);

    LineReader in; std::string line; int billed = 0;
    while (in.fill(fd[0]))
        while (in.next(line)) {
            auto f = split(line);
            if (f[0] == "P") {
                int pct = atoi(f[1].c_str());
                say("T|%d|%d|%d|%d|driving", job.ride, d.id, job.km, pct);
                Critical c(&tableLock);
                showDriver(d, pct);
            } else if (f[0] == "END") billed = atoi(f[1].c_str());
        }
    close(fd[0]);
    int st = 0;
    waitpid(pid, &st, 0);
    unlink(file);

    bool broken;
    { Critical c(&tableLock); broken = d.broken; d.broken = false; d.sim = 0; }
    if (quitFlag) return;
    char msg[128];
    if (broken) {
        say("LOG|Ride %d reassigned after breakdown of driver %d", job.ride, d.id);
        say("T|%d|%d|%d|0|reassigning", job.ride, d.id, job.km);
        { Critical c(&tableLock); pending.push_front(job); }
        sem_post(&ridesPending);
    } else if (WIFEXITED(st) && WEXITSTATUS(st) == 0) {
        say("T|%d|%d|%d|100|done", job.ride, d.id, job.km);
        snprintf(msg, sizeof msg, "DONE|%d|%d|%d|%d", job.ride, d.id, job.km, billed);
        report(msg);
    } else {
        say("T|%d|%d|%d|0|cancelled", job.ride, d.id, job.km);
        snprintf(msg, sizeof msg, "CANCEL|%d|%d|%d|0", job.ride, d.id, job.km);
        report(msg);
    }
}

static void *driverThread(void *arg) {
    Driver &d = *(Driver *)arg;
    for (;;) {
        while (sem_wait(&d.wake) < 0 && errno == EINTR) { }
        if (quitFlag) break;
        Job job;
        { Critical c(&tableLock); job = d.job; showDriver(d, 0); }
        runTrip(d, job);
        bool freeAgain;
        { Critical c(&tableLock); d.busy = false; freeAgain = !d.offline; showDriver(d, 0); }
        if (freeAgain) sem_post(&freeDrivers);        // a cancelled trip frees the driver at once
    }
    return nullptr;
}

// Gives the next waiting ride to a free driver
static void *assigner(void *) {
    for (;;) {
        while (sem_wait(&ridesPending) < 0 && errno == EINTR) { }
        if (quitFlag) return nullptr;
        for (;;) {
            while (sem_wait(&freeDrivers) < 0 && errno == EINTR) { }
            if (quitFlag) return nullptr;
            Critical c(&tableLock);
            if (pending.empty()) { sem_post(&freeDrivers); break; }
            Driver *pick = nullptr;
            for (auto &d : drivers) if (!d.busy && !d.offline) { pick = &d; break; }
            if (!pick) continue;                      // that driver went offline
            pick->job = pending.front(); pending.pop_front();
            pick->busy = true;
            sem_post(&pick->wake);
            break;
        }
    }
}

static void breakDriver(int id) {
    Critical c(&tableLock);
    for (auto &d : drivers) {
        if (d.offline || (id ? d.id != id : !d.busy)) continue;
        d.offline = true;
        if (d.busy) { d.broken = true; if (d.sim) killpg(d.sim, SIGKILL); }
        say("LOG|SIGUSR1: driver %d is offline (breakdown)", d.id);
        showDriver(d, 0);
        return;
    }
}

static void command(const std::string &line) {
    auto f = split(line, ' ');
    int n = f.size() > 1 ? atoi(f[1].c_str()) : 0;
    if (f[0] == "BREAK") { breakTarget = n; raise(SIGUSR1); }
    else if (f[0] == "REPAIR" && n >= 1 && n <= NDRIVERS) {
        bool post = false;
        {
            Critical c(&tableLock);
            Driver &d = drivers[n - 1];
            if (d.offline) { d.offline = false; post = !d.busy; showDriver(d, 0); }
        }
        if (post) sem_post(&freeDrivers);
    }
}

static void fromService(const std::string &line) {
    auto f = split(line);
    if (f[0] == "RIDE" && f.size() >= 6) {
        { Critical c(&tableLock); pending.push_back({atoi(f[1].c_str()), atoi(f[4].c_str())}); }
        sem_post(&ridesPending);
    } else if (f[0] == "CANCEL" && f.size() >= 2) {   // ride that had no process yet
        int id = atoi(f[1].c_str());
        Critical c(&tableLock);
        for (auto it = pending.begin(); it != pending.end(); ++it)
            if (it->ride == id) { pending.erase(it); break; }
        for (auto &d : drivers)
            if (d.busy && d.job.ride == id && d.sim) killpg(d.sim, SIGTERM);
    }
}

int main() {
    signal(SIGPIPE, SIG_IGN);                         // broken pipe gives EPIPE, no crash
    if (pipe2(sigPipe, O_CLOEXEC | O_NONBLOCK) < 0) return 1;
    int reqFd = openReadFifo(FIFO_RIDE);
    sem_init(&freeDrivers, 0, NDRIVERS);
    sem_init(&ridesPending, 0, 0);

    maskSignals(SIG_BLOCK);
    pthread_t assignThread;
    for (int i = 0; i < NDRIVERS; i++) {
        drivers[i].id = i + 1;
        sem_init(&drivers[i].wake, 0, 0);
        startThread(driverThread, &drivers[i], false, 256 * 1024, &drivers[i].thread);  // custom stack
    }
    startThread(assigner, nullptr, false, 0, &assignThread);
    setHandler(SIGINT, onQuit);
    setHandler(SIGTERM, onQuit);
    setHandler(SIGUSR1, onBreakdown);
    maskSignals(SIG_UNBLOCK);

    say("LOG|Driver Fleet ready (pid %d)", getpid());
    for (auto &d : drivers) showDriver(d, 0);

    LineReader cmds, req; std::string line;
    while (!quitFlag) {
        pollfd p[3] = {{STDIN_FILENO, POLLIN, 0}, {reqFd, POLLIN, 0}, {sigPipe[0], POLLIN, 0}};
        poll(p, 3, 500);
        if (p[0].revents) {
            if (!cmds.fill(STDIN_FILENO)) quitFlag = 1;
            while (cmds.next(line)) { if (line == "QUIT") quitFlag = 1; else command(line); }
        }
        if (p[1].revents & POLLIN) {
            req.fill(reqFd);
            while (req.next(line)) fromService(line);
        }
        char c; while (read(sigPipe[0], &c, 1) == 1) { }
        if (breakFlag) { breakFlag = 0; breakDriver(breakTarget); breakTarget = 0; }
        flushOutbox();
    }

    { Critical c(&tableLock); for (auto &d : drivers) if (d.sim) killpg(d.sim, SIGKILL); }
    for (auto &d : drivers) sem_post(&d.wake);
    sem_post(&ridesPending);
    sem_post(&freeDrivers);
    pthread_join(assignThread, nullptr);
    for (auto &d : drivers) pthread_join(d.thread, nullptr);
    unlink(FIFO_RIDE);
    say("LOG|Driver Fleet stopped cleanly");
    return 0;
}
